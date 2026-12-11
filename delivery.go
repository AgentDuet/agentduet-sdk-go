package agentduet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"runtime/debug"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// MessageHandler processes one incoming message under the delivery context.
type MessageHandler func(context.Context, IncomingMessage) error

// IncomingCallHandler receives participant-originated call announcements.
type IncomingCallHandler func(context.Context, IncomingCallNotification) error

// OutgoingCallHandler receives subscriber-originated call announcements.
type OutgoingCallHandler func(context.Context, OutgoingCallNotification) error

// FunctionHandler processes an incoming function before its deadline.
type FunctionHandler func(context.Context, *IncomingFunctionCall) error

type deliveryState struct {
	messages  []MessageHandler
	incoming  []IncomingCallHandler
	outgoing  []OutgoingCallHandler
	functions map[string]FunctionHandler
	gate      []push
}
type push struct {
	f       Object
	at      time.Time
	l       *smLink
	r       *managerRun
	frameNo uint64
}

// OnIncomingMessage registers a message handler. Handlers for each message run in registration order.
func (sm *SessionManager) OnIncomingMessage(h MessageHandler) {
	if h != nil {
		sm.mu.Lock()
		sm.delivery.messages = append(sm.delivery.messages, h)
		sm.mu.Unlock()
	}
}

// OnIncomingCall registers a handler for participant-originated calls.
func (sm *SessionManager) OnIncomingCall(h IncomingCallHandler) {
	if h != nil {
		sm.mu.Lock()
		sm.delivery.incoming = append(sm.delivery.incoming, h)
		sm.mu.Unlock()
	}
}

// OnOutgoingCall registers a handler for subscriber-originated calls.
func (sm *SessionManager) OnOutgoingCall(h OutgoingCallHandler) {
	if h != nil {
		sm.mu.Lock()
		sm.delivery.outgoing = append(sm.delivery.outgoing, h)
		sm.mu.Unlock()
	}
}

// OnFunctionCall registers a handler for one unique function name.
func (sm *SessionManager) OnFunctionCall(name string, h FunctionHandler) error {
	if name == "" || h == nil {
		return ErrInvalidRequest
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.delivery.functions == nil {
		sm.delivery.functions = make(map[string]FunctionHandler)
	}
	if sm.delivery.functions[name] != nil {
		return fmt.Errorf("%w: duplicate function handler", ErrInvalidRequest)
	}
	sm.delivery.functions[name] = h
	return nil
}
func clipUTF16(s string, limit int) string {
	used := 0
	for i, r := range s {
		n := 1
		if r > 0xffff {
			n = 2
		}
		if used+n > limit {
			return s[:i]
		}
		used += n
	}
	return s
}

// Queue evidence in receive order. Socket writes never run on the delivery path.
func (e push) report(name string, attrs Object) {
	f := Object{"type": "sdk.event", "name": name, "ref": clipUTF16(str(e.f, "id"), 128)}
	if len(attrs) > 0 {
		f["attrs"] = attrs
	}
	e.l.sendSoon(f)
}
func (l *smLink) sendSoon(f Object) {
	l.eventsMu.Lock()
	l.events = append(l.events, f)
	if !l.reporting {
		l.reporting = true
		go l.reportEvents()
	}
	l.eventsMu.Unlock()
}
func (l *smLink) reportEvents() {
	for {
		l.eventsMu.Lock()
		if len(l.events) == 0 {
			l.reporting = false
			l.eventsMu.Unlock()
			return
		}
		f := l.events[0]
		l.events[0] = nil
		l.events = l.events[1:]
		l.eventsMu.Unlock()
		b, _ := json.Marshal(f)
		if err := l.write(context.Background(), websocket.TextMessage, b); err != nil {
			l.eventsMu.Lock()
			l.events = nil
			l.reporting = false
			l.eventsMu.Unlock()
			return
		}
	}
}
func (e push) drop(reason string) {
	if str(e.f, "type") == "msg.in" {
		e.report("msg.done", Object{"outcome": "dropped", "reason": reason})
	}
}
func (sm *SessionManager) receiveEvent(r *managerRun, l *smLink, f Object, frameNo uint64) {
	e := push{f, time.Now(), l, r, frameNo}
	if str(f, "type") == "msg.in" {
		e.report("msg.received", nil)
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if r.ctx.Err() != nil {
		return
	}
	if !sm.started {
		if len(sm.delivery.gate) == 1000 {
			sm.delivery.gate[0].drop("buffer_overflow")
			sm.delivery.gate[0] = push{}
			sm.delivery.gate = sm.delivery.gate[1:]
		}
		sm.delivery.gate = append(sm.delivery.gate, e)
		return
	}
	sm.dispatch(e)
}
func (sm *SessionManager) startDelivery(r *managerRun) {
	sm.mu.Lock()
	if sm.started || sm.run != r || r.ctx.Err() != nil {
		sm.mu.Unlock()
		return
	}
	sm.started = true
	for _, e := range sm.delivery.gate {
		sm.dispatch(e)
	}
	sm.delivery.gate = nil
	sm.scheduleRecordingsLocked()
	sm.scheduleDeclareLocked(r, sm.link, false)
	sm.mu.Unlock()
	go func() {
		t := time.NewTicker(10 * time.Minute)
		defer t.Stop()
		for {
			select {
			case <-r.ctx.Done():
				return
			case <-t.C:
				sm.triggerRecordings()
			}
		}
	}()
}

// dispatch is called under sm.mu. Application callbacks always run outside it.
func (sm *SessionManager) dispatch(e push) {
	f := e.f
	r := e.r
	network := parseNetwork(str(f, "channel"))
	peer := Address{network, str(f, "participant")}
	sub := str(f, "subscriber")
	us := Address{network, sub}
	sessionID, conv := optional(str(f, "sessionId")), optional(str(f, "conversation"))
	switch str(f, "type") {
	case "msg.in":
		handlers := append([]MessageHandler(nil), sm.delivery.messages...)
		if len(handlers) == 0 {
			e.drop("no_handler")
			return
		}
		msg := IncomingMessage{str(f, "id"), sub, peer, us, object(f["payload"]), sessionID, conv}
		task := messageTask{e, msg, handlers}
		if len(r.messages) == cap(r.messages) {
			select {
			case old := <-r.messages:
				old.event.drop("queue_overflow")
			default:
			}
		}
		r.messages <- task
	case "call.notify":
		n := IncomingCallNotification{str(f, "txnUuid"), sub, peer, us, wireTime(f["createdAt"]), sessionID, conv}
		if str(f, "direction") == "outgoing" {
			n.FromAddress, n.ToAddress = us, peer
			for _, h := range sm.delivery.outgoing {
				go runHandler(sm.config.Logger, "outgoing call", "callId", n.CallID, func() error { return h(r.ctx, OutgoingCallNotification(n)) })
			}
		} else {
			for _, h := range sm.delivery.incoming {
				go runHandler(sm.config.Logger, "incoming call", "callId", n.CallID, func() error { return h(r.ctx, n) })
			}
		}
	case "fn.in":
		p := object(f["payload"])
		if p == nil {
			p = Object{}
		}
		args := object(p["args"])
		if args == nil {
			args = Object{}
		}
		rawArgs, _ := json.Marshal(args)
		fn := &IncomingFunctionCall{
			ID: str(f, "id"), Channel: str(f, "channel"), SubscriberID: sub,
			FromAddress: peer, ToAddress: us, Name: str(p, "call"), Args: rawArgs,
			IdempotencyUID: str(p, "idempotencyUid"), UserUID: str(p, "userUid"), SessionUID: convo(p),
			SessionID: sessionID, Conversation: conv, Payload: p,
			functionState: &functionState{manager: sm, link: e.l, done: make(chan struct{}), disconnecting: make(chan struct{})},
		}
		if fn.ID == "" || fn.Channel == "" || peer.Value == "" {
			sm.config.Logger.Warn("unaddressable function call", "id", fn.ID)
			return
		}
		if n := integer(p["timeoutMs"]); n > 0 {
			fn.Timeout = wireDuration(n)
			fn.Deadline = e.at.Add(fn.Timeout)
		}
		if fn.expired() {
			sm.config.Logger.Debug("expired function call", "id", fn.ID)
			return
		}
		if _, found := r.active[fn.ID]; found {
			sm.config.Logger.Warn("duplicate active function call", "id", fn.ID)
			return
		}
		r.active[fn.ID] = fn
		go sm.handleFunction(r, fn, sm.delivery.functions[fn.Name])
	case "schedule.fire":
		sm.dispatchScheduleFireLocked(e)
	case "schedule.notice":
		sm.dispatchScheduleNoticeLocked(e)
	}
}

type messageTask struct {
	event    push
	msg      IncomingMessage
	handlers []MessageHandler
}

func (sm *SessionManager) handleMessages(r *managerRun) {
	for {
		select {
		case <-r.ctx.Done():
			return
		case t := <-r.messages:
			if r.ctx.Err() != nil {
				return
			}
			start := time.Now()
			var first error
			for _, h := range t.handlers {
				if err := runHandler(sm.config.Logger, "message", "messageId", t.msg.ID, func() error { return h(r.ctx, t.msg) }); err != nil && first == nil {
					first = err
				}
			}
			a := Object{"outcome": "ok", "handlerMs": time.Since(start).Milliseconds()}
			if first != nil {
				a["outcome"] = "error"
				a["error"] = clipUTF16(messageError(first), 512)
			}
			t.event.report("msg.done", a)
		}
	}
}

// messageError keeps the full context and identifies the most specific named cause.
func messageError(err error) string {
	name := "error"
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		t := reflect.TypeOf(cause)
		if t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		if t.PkgPath() != "errors" && t.PkgPath() != "fmt" && t.Name() != "" {
			name = t.Name()
		}
	}
	return name + ": " + err.Error()
}

type handlerPanic struct {
	kind  string
	stack []byte
}

func (p *handlerPanic) Error() string { return "handler panic (" + p.kind + ")" }

// Function handlers use invokeHandler separately to keep their diagnostics confidential.
func runHandler(logger *slog.Logger, kind, key, id string, f func() error) (err error) {
	err = invokeHandler(f)
	if err != nil {
		attrs := []any{"handler", kind, key, id, "error", err}
		var p *handlerPanic
		if errors.As(err, &p) {
			attrs = append(attrs, "stack", string(p.stack))
		}
		logger.Warn("handler failed", attrs...)
	}
	return err
}
func invokeHandler(f func() error) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = &handlerPanic{fmt.Sprintf("%T", v), debug.Stack()}
		}
	}()
	return f()
}

// FunctionResultOutcome reports whether the server accepted a function result.
type FunctionResultOutcome struct {
	Success      bool
	ErrorCode    MessageErrorCode
	ErrorContent any
}

// IncomingFunctionCall contains a function invocation. Args and Payload are confidential.
type IncomingFunctionCall struct {
	ID, Channel, SubscriberID                                    string
	FromAddress, ToAddress                                       Address
	Name                                                         string
	Args                                                         json.RawMessage `json:"-"`
	IdempotencyUID, UserUID, SessionUID, SessionID, Conversation string
	Timeout                                                      time.Duration
	Deadline                                                     time.Time
	Payload                                                      Object `json:"-"`
	*functionState
}
type functionContextKey struct{}
type functionState struct {
	done, disconnecting chan struct{}
	finishAfterShutdown bool // guarded by manager.mu
	manager             *SessionManager
	link                *smLink
	mu                  sync.Mutex
	claimed             string
	settled             bool
}

// String uses a value receiver so formatted copies also redact confidential data.
func (fn IncomingFunctionCall) String() string {
	return fmt.Sprintf("IncomingFunctionCall(%q, %q)", fn.ID, fn.Name)
}

// GoString formats identifying metadata for Go-syntax diagnostics.
func (fn IncomingFunctionCall) GoString() string { return fn.String() }

// LogValue exposes only the metadata needed to identify a function call.
func (fn IncomingFunctionCall) LogValue() slog.Value {
	return slog.GroupValue(slog.String("id", fn.ID), slog.String("name", fn.Name))
}

// ConvoID returns the DDUET conversation identifier.
func (fn *IncomingFunctionCall) ConvoID() string { return fn.SessionUID }

// Remaining returns the time left to answer and whether the server supplied a deadline.
func (fn *IncomingFunctionCall) Remaining() (time.Duration, bool) {
	if fn.Deadline.IsZero() {
		return 0, false
	}
	d := max(time.Duration(0), time.Until(fn.Deadline))
	return d, true
}
func (fn *IncomingFunctionCall) expired() bool {
	return !fn.Deadline.IsZero() && !time.Now().Before(fn.Deadline)
}

// ProcessFunctionCall claims a delivered function for this subscriber session.
func (s *Session) ProcessFunctionCall(ctx context.Context, fn *IncomingFunctionCall) error {
	if fn == nil || fn.functionState == nil || s.sm != fn.manager {
		return ErrInvalidRequest
	}
	if fn.SubscriberID != s.subscriberID {
		return ErrSubscriberMismatch
	}
	fn.mu.Lock()
	defer fn.mu.Unlock()
	if fn.claimed != "" && fn.claimed != s.id {
		return ErrInvalidRequest
	}
	l, err := s.sm.currentLink()
	if err != nil {
		return err
	}
	_, err = s.attach(ctx, l, Object{"type": "fn.claim", "callId": fn.ID}, requestTimeout)
	if errors.Is(err, ErrFunctionCallNotFound) {
		fn.settled = true
	}
	if err == nil {
		fn.claimed = s.id
	}
	return err
}

// SendFunctionResult submits a result for a function claimed by this session.
func (s *Session) SendFunctionResult(ctx context.Context, fn *IncomingFunctionCall, status int, result any) (FunctionResultOutcome, error) {
	if fn == nil || fn.functionState == nil || fn.manager != s.sm {
		return FunctionResultOutcome{}, ErrInvalidRequest
	}
	fn.mu.Lock()
	defer fn.mu.Unlock()
	if fn.claimed != s.id || fn.SubscriberID != s.subscriberID || status < 100 || status > 599 || status == 202 {
		return FunctionResultOutcome{}, ErrInvalidRequest
	}
	return fn.answer(ctx, status, result)
}

// Reject declines an unclaimed function with a 4xx or 5xx status.
func (fn *IncomingFunctionCall) Reject(ctx context.Context, status int) (FunctionResultOutcome, error) {
	if fn == nil || fn.functionState == nil {
		return FunctionResultOutcome{}, ErrInvalidRequest
	}
	fn.mu.Lock()
	defer fn.mu.Unlock()
	if status < 400 || status > 599 {
		return FunctionResultOutcome{}, ErrInvalidRequest
	}
	return fn.answer(ctx, status, nil)
}
func (fn *IncomingFunctionCall) answer(ctx context.Context, status int, result any) (FunctionResultOutcome, error) {
	b, err := json.Marshal(result)
	if err != nil {
		return FunctionResultOutcome{}, fmt.Errorf("%w: unserializable result of type %T", ErrInvalidRequest, result)
	}
	_, err = fn.manager.request(ctx, fn.answerFrame(status, json.RawMessage(b)), requestTimeout)
	var out FunctionResultOutcome
	if err == nil {
		fn.settled = true
		out.Success = true
		return out, nil
	}
	var e *SDKError
	if errors.As(err, &e) {
		if errors.Is(err, ErrFunctionCallNotFound) {
			fn.settled = true
		}
		out.ErrorCode = messageCode(e)
		if e.Code == CodeInvalidRequest {
			out.ErrorContent = e.Detail
		}
		return out, nil
	}
	return out, err
}
func (sm *SessionManager) handleFunction(r *managerRun, fn *IncomingFunctionCall, h FunctionHandler) {
	defer func() { sm.mu.Lock(); delete(r.active, fn.ID); close(fn.done); sm.retireRunLocked(r); sm.mu.Unlock() }()
	if r.ctx.Err() != nil || fn.expired() {
		return
	}
	ctx, cancel := context.WithCancel(context.WithValue(context.WithoutCancel(r.ctx), functionContextKey{}, fn))
	stop := context.AfterFunc(r.ctx, func() {
		sm.mu.Lock()
		keep := fn.finishAfterShutdown
		sm.mu.Unlock()
		if !keep {
			cancel()
		}
	})
	defer func() { stop(); cancel() }()
	status := 500
	if h == nil {
		status = 501
		sm.config.Logger.Warn("no function handler", "id", fn.ID, "name", fn.Name)
	} else if err := invokeHandler(func() error { return h(ctx, fn) }); err != nil {
		if errors.Is(err, ErrFunctionCallNotFound) {
			fn.mu.Lock()
			settled := fn.settled
			fn.mu.Unlock()
			if settled {
				sm.config.Logger.Debug("function call already settled", "id", fn.ID)
				return
			}
		}
		if ctx.Err() != nil {
			return
		}
		kind := fmt.Sprintf("%T", err)
		if p, ok := err.(*handlerPanic); ok {
			kind = p.kind
		}
		sm.config.Logger.Warn("function handler failed", "id", fn.ID, "errorType", kind)
	}
	fn.mu.Lock()
	defer fn.mu.Unlock()
	if fn.settled || fn.expired() || r.ctx.Err() != nil {
		return
	}
	select {
	case <-fn.link.done:
		return
	default:
	}
	// Pin the safety net to the delivery socket, including across a reconnect race.
	if h != nil {
		sm.config.Logger.Warn("function call ended without a final answer", "id", fn.ID)
	}
	_, _ = fn.link.request(r.ctx, fn.answerFrame(status, nil), requestTimeout)
}

func (fn *IncomingFunctionCall) answerFrame(status int, result any) Object {
	return Object{"type": "fn.out", "callId": fn.ID, "channel": fn.Channel, "participant": fn.FromAddress.Value,
		"data": Object{"status": status, "result": result},
	}
}
