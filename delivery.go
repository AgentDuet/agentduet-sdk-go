package agentduet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type MessageHandler func(context.Context, IncomingMessage) error
type IncomingCallHandler func(context.Context, IncomingCallNotification) error
type OutgoingCallHandler func(context.Context, OutgoingCallNotification) error
type FunctionHandler func(context.Context, *IncomingFunctionCall) error

type deliveryState struct {
	messages  []MessageHandler
	incoming  []IncomingCallHandler
	outgoing  []OutgoingCallHandler
	functions map[string]FunctionHandler
	gate      []push
}
type push struct {
	f  Object
	at time.Time
	l  *smLink
	r  *managerRun
}

func (sm *SessionManager) OnIncomingMessage(h MessageHandler) {
	if h != nil {
		sm.mu.Lock()
		sm.delivery.messages = append(sm.delivery.messages, h)
		sm.mu.Unlock()
	}
}
func (sm *SessionManager) OnIncomingCall(h IncomingCallHandler) {
	if h != nil {
		sm.mu.Lock()
		sm.delivery.incoming = append(sm.delivery.incoming, h)
		sm.mu.Unlock()
	}
}
func (sm *SessionManager) OnOutgoingCall(h OutgoingCallHandler) {
	if h != nil {
		sm.mu.Lock()
		sm.delivery.outgoing = append(sm.delivery.outgoing, h)
		sm.mu.Unlock()
	}
}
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
	l := e.l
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
func (sm *SessionManager) receiveEvent(r *managerRun, l *smLink, f Object) {
	e := push{f, time.Now(), l, r}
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
		n := IncomingCallNotification{str(f, "txnUuid"), sub, peer, us, integer(f["createdAt"]), sessionID, conv}
		if str(f, "direction") == "outgoing" {
			n.FromAddress, n.ToAddress = us, peer
			for _, h := range sm.delivery.outgoing {
				go invokeHandler(func() error { return h(r.ctx, OutgoingCallNotification(n)) })
			}
		} else {
			for _, h := range sm.delivery.incoming {
				go invokeHandler(func() error { return h(r.ctx, n) })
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
		fn := &IncomingFunctionCall{
			ID: str(f, "id"), Channel: str(f, "channel"), SubscriberID: sub,
			FromAddress: peer, ToAddress: us, Name: str(p, "call"), Args: args,
			IdempotencyUID: str(p, "idempotencyUid"), UserUID: str(p, "userUid"), SessionUID: convo(p),
			SessionID: sessionID, Conversation: conv, Payload: p,
			functionState: &functionState{manager: sm, link: e.l},
		}
		if fn.ID == "" || fn.Channel == "" || peer.Value == "" {
			slog.Warn("unaddressable function call", "id", fn.ID)
			return
		}
		if n := integer(p["timeoutMs"]); n > 0 {
			fn.TimeoutMs = &n
			d := time.Duration(min(n, int64(math.MaxInt64/time.Millisecond))) * time.Millisecond
			fn.Deadline = e.at.Add(d)
		}
		if fn.expired() {
			slog.Debug("expired function call", "id", fn.ID)
			return
		}
		if _, found := r.active[fn.ID]; found {
			slog.Warn("duplicate active function call", "id", fn.ID)
			return
		}
		r.active[fn.ID] = fn
		go sm.handleFunction(r, fn, sm.delivery.functions[fn.Name])
	}
}

type messageTask struct {
	event    push
	msg      IncomingMessage
	handlers []MessageHandler
}

func (r *managerRun) handleMessages() {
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
				if err := invokeHandler(func() error { return h(r.ctx, t.msg) }); err != nil && first == nil {
					first = err
				}
			}
			a := Object{"outcome": "ok", "handlerMs": time.Since(start).Milliseconds()}
			if first != nil {
				a["outcome"] = "error"
				a["error"] = clipUTF16(fmt.Sprintf("%T: %v", first, first), 512)
			}
			t.event.report("msg.done", a)
		}
	}
}
func invokeHandler(f func() error) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("handler panic (%T)", v)
		}
	}()
	return f()
}

type FunctionResultOutcome struct {
	Success      bool
	ErrorCode    MessageErrorCode
	ErrorContent any
}

type IncomingFunctionCall struct {
	ID, Channel, SubscriberID                                    string
	FromAddress, ToAddress                                       Address
	Name                                                         string
	Args                                                         Object `json:"-"`
	IdempotencyUID, UserUID, SessionUID, SessionID, Conversation string
	TimeoutMs                                                    *int64
	Deadline                                                     time.Time
	Payload                                                      Object `json:"-"`
	*functionState
}
type functionContextKey struct{}
type functionState struct {
	finishAfterShutdown bool // guarded by manager.mu
	manager             *SessionManager
	link                *smLink
	mu                  sync.Mutex
	claimed             string
	settled             bool
}

func (fn IncomingFunctionCall) String() string {
	return fmt.Sprintf("IncomingFunctionCall(%q, %q)", fn.ID, fn.Name)
}
func (fn IncomingFunctionCall) GoString() string { return fn.String() }

// LogValue exposes only the metadata needed to identify a function call.
func (fn IncomingFunctionCall) LogValue() slog.Value {
	return slog.GroupValue(slog.String("id", fn.ID), slog.String("name", fn.Name))
}

func (fn *IncomingFunctionCall) ConvoID() string { return fn.SessionUID }
func (fn *IncomingFunctionCall) Remaining() *time.Duration {
	if fn.Deadline.IsZero() {
		return nil
	}
	d := max(time.Duration(0), time.Until(fn.Deadline))
	return &d
}
func (fn *IncomingFunctionCall) expired() bool {
	return !fn.Deadline.IsZero() && !time.Now().Before(fn.Deadline)
}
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
	defer func() { sm.mu.Lock(); delete(r.active, fn.ID); sm.mu.Unlock() }()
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
		slog.Warn("no function handler", "id", fn.ID, "name", fn.Name)
	} else if err := invokeHandler(func() error { return h(ctx, fn) }); err != nil {
		if errors.Is(err, ErrFunctionCallNotFound) {
			fn.mu.Lock()
			settled := fn.settled
			fn.mu.Unlock()
			if settled {
				slog.Debug("function call already settled", "id", fn.ID)
				return
			}
		}
		if ctx.Err() != nil {
			return
		}
		slog.Warn("function handler failed", "id", fn.ID, "errorType", fmt.Sprintf("%T", err))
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
		slog.Warn("function call ended without a final answer", "id", fn.ID)
	}
	_, _ = fn.link.request(r.ctx, fn.answerFrame(status, nil), requestTimeout)
}

func (fn *IncomingFunctionCall) answerFrame(status int, result any) Object {
	return Object{"type": "fn.out", "callId": fn.ID, "channel": fn.Channel, "participant": fn.FromAddress.Value,
		"data": Object{"status": status, "result": result},
	}
}
