package agentduet

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type callBlob struct {
	ID           string          `json:"id"`
	Origin       CallOrigin      `json:"origin"`
	Participant  Address         `json:"participant"`
	Subscriber   string          `json:"subscriber"`
	Caller       string          `json:"caller"`
	Callee       string          `json:"callee"`
	URL          string          `json:"session_url"`
	Token        string          `json:"session_token"`
	Audio        CallAudioConfig `json:"audio_config"`
	Conversation string          `json:"conversation,omitempty"`
}

// CallParty provides the address and received audio for one call leg.
type CallParty struct {
	value string
	audio chan []byte
}

// Value returns the wire address of the call leg.
func (p *CallParty) Value() string { return p.value }

// AudioStream closes when the call terminates. Each chunk is signed little-endian mono PCM.
func (p *CallParty) AudioStream() <-chan []byte { return p.audio }

// Call owns a per-call voice socket, its parties and its audio buffers.
type Call struct {
	logger         *slog.Logger
	blob           callBlob
	caller, callee CallParty

	mu           sync.Mutex
	state        CallState
	voice        *socket
	opened, done chan struct{}
	pending      map[string]chan CommandResult
	handlers     map[CallEvent][]func(CallEventData)

	audioWrite                                       sync.Mutex
	wake                                             chan struct{}
	buffer                                           bytes.Buffer
	frameBytes, drainedBytes, windowBytes, sentBytes int64
	haveFlow                                         bool
	seq                                              uint16
}

func newCall(b callBlob, logger *slog.Logger) (*Call, error) {
	if b.Origin != OriginAgent && b.Origin != OriginParticipant && b.Origin != OriginSubscriber {
		return nil, fmt.Errorf("%w: missing or unknown call origin", ErrCallState)
	}
	if b.ID == "" || b.URL == "" || b.Token == "" {
		return nil, fmt.Errorf("%w: incomplete call credentials", ErrCall)
	}
	var err error
	b.Audio, err = b.Audio.defaults()
	if err != nil {
		return nil, err
	}
	b.Conversation = optional(b.Conversation)
	b.Participant.Network = parseNetwork(string(b.Participant.Network))
	party := func(value string) CallParty { return CallParty{value, make(chan []byte, b.Audio.InboundQueueMaxsize)} }
	return &Call{
		logger: logger, blob: b, caller: party(b.Caller), callee: party(b.Callee), state: CallStateNew,
		opened: make(chan struct{}), done: make(chan struct{}), wake: make(chan struct{}, 1),
		pending: make(map[string]chan CommandResult), handlers: make(map[CallEvent][]func(CallEventData)),
	}, nil
}

// ID returns the platform call identifier.
func (c *Call) ID() string { return c.blob.ID }

// State returns a snapshot of the local voice connection state.
func (c *Call) State() CallState { c.mu.Lock(); defer c.mu.Unlock(); return c.state }

// Origin identifies who initiated the call.
func (c *Call) Origin() CallOrigin { return c.blob.Origin }

// Caller returns the originating leg, track 0.
func (c *Call) Caller() *CallParty { return &c.caller }

// Callee returns the destination leg, track 1.
func (c *Call) Callee() *CallParty { return &c.callee }

// Participant returns the remote participant address.
func (c *Call) Participant() Address { return c.blob.Participant }

// SubscriberID returns the subscriber associated with this operation.
func (c *Call) SubscriberID() string { return c.blob.Subscriber }

// Conversation returns the conversation identifier or an empty string if none was supplied.
func (c *Call) Conversation() string { return c.blob.Conversation }

// AudioConfig returns the PCM configuration negotiated for this call.
func (c *Call) AudioConfig() CallAudioConfig { return c.blob.Audio }

// String returns the call ID and current state for display.
func (c *Call) String() string { return fmt.Sprintf("Call(%q, %s)", c.ID(), c.State()) }

// GoString formats identifying metadata for Go-syntax diagnostics.
func (c *Call) GoString() string { return c.String() }

// ToJSON deliberately requires explicit serialization because the handoff contains bearer credentials. Hand the result to the receiving node privately.
func (c *Call) ToJSON() ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != CallStateNew {
		return nil, ErrCallState
	}
	var conversation *string
	if c.blob.Conversation != "" {
		conversation = &c.blob.Conversation
	}
	return json.Marshal(struct {
		callBlob
		Conversation *string `json:"conversation"`
	}{c.blob, conversation})
}

// CallFromJSON restores a new call without opening its voice connection.
func CallFromJSON(data []byte, audio *CallAudioConfig) (*Call, error) {
	var b callBlob
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, fmt.Errorf("%w: invalid handoff JSON", ErrInvalidRequest)
	}
	if audio != nil {
		b.Audio = *audio
	}
	return newCall(b, slog.Default())
}

// OnCallEvent registers an asynchronous callback for the selected event.
func (c *Call) OnCallEvent(event CallEvent, h func(CallEventData)) {
	if h != nil {
		c.mu.Lock()
		c.handlers[event] = append(c.handlers[event], h)
		c.mu.Unlock()
	}
}

// OnHangup registers a callback for call termination, including a closed transport.
func (c *Call) OnHangup(h func(CallEventData)) { c.OnCallEvent(CallEventHangup, h) }
func (c *Call) fire(event CallEvent, handlers []func(CallEventData), data Object) {
	for _, h := range handlers {
		// Give each callback its own top-level event object.
		d := make(Object, len(data))
		for k, v := range data {
			d[k] = v
		}
		e := CallEventData{Reason: str(d, "reason"), Code: str(d, "code"), Message: str(d, "message"), Raw: d}
		go runHandler(c.logger, string(event), "callId", c.ID(), func() error { h(e); return nil })
	}
}
func (c *Call) terminate(data Object) {
	c.mu.Lock()
	if c.state == CallStateTerminated {
		c.mu.Unlock()
		return
	}
	c.state = CallStateTerminated
	v := c.voice
	c.buffer.Reset()
	close(c.done)
	close(c.caller.audio)
	close(c.callee.audio)
	handlers := append([]func(CallEventData){}, c.handlers[CallEventHangup]...)
	c.mu.Unlock()
	if v != nil {
		v.close()
	}
	c.fire(CallEventHangup, handlers, data)
}
func (c *Call) open(ctx context.Context, command string) error {
	dial := command == "call.dial"
	cleanup := command == "call.close" || command == "call.disconnect"
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	switch {
	case c.state == CallStateTerminated:
		c.mu.Unlock()
		return ErrCallClosed
	case dial && (c.blob.Origin != OriginAgent || c.state != CallStateNew):
		c.mu.Unlock()
		return ErrCallState
	case c.state == CallStateOpening:
		c.mu.Unlock()
		select {
		case <-c.opened:
			return c.open(ctx, command)
		case <-ctx.Done():
			return ctx.Err()
		case <-c.done:
			return ErrCallClosed
		}
	case c.state != CallStateNew:
		c.mu.Unlock()
		return nil
	case c.blob.Origin == OriginAgent && !dial && !cleanup:
		c.mu.Unlock()
		return ErrCallState
	}
	c.state = CallStateOpening
	c.mu.Unlock()
	h := sdkHeaders()
	h.Set("Authorization", "Bearer "+c.blob.Token)
	conn, resp, err := websocket.DefaultDialer.DialContext(ctx, c.blob.URL, h)
	if err != nil {
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		c.terminate(Object{"reason": "transport_closed"})
		close(c.opened)
		return fmt.Errorf("%w: failed to open voice session (%T): %w", ErrCall, err, connectionError(err, resp))
	}
	v := newSocket(conn)
	conn.SetReadLimit(32 << 20)
	v.heartbeat(20*time.Second, 20*time.Second)
	c.mu.Lock()
	if c.state == CallStateTerminated {
		c.mu.Unlock()
		v.close()
		close(c.opened)
		return ErrCallClosed
	}
	c.voice = v
	if dial {
		c.state = CallStateRinging
	} else {
		c.state = CallStateLive
	}
	close(c.opened)
	c.mu.Unlock()
	go c.readVoice(v)
	go c.pumpAudio(v)
	return nil
}
func (c *Call) readVoice(v *socket) {
	defer c.terminate(Object{"reason": "transport_closed"})
	for {
		op, p, err := v.conn.ReadMessage()
		if err != nil {
			return
		}
		if op == websocket.BinaryMessage {
			c.receiveAudio(p)
			continue
		}
		if op != websocket.TextMessage {
			continue
		}
		var f Object
		if decode(p, &f) != nil {
			continue
		}
		d := object(f["data"])
		switch str(f, "type") {
		case "config", "flow":
			c.updateFlow(str(f, "type"), d)
		case "command_response":
			success, _ := d["success"].(bool)
			r := CommandResult{success, str(d, "error_code"), str(d, "error_message"), d["result"]}
			c.mu.Lock()
			if ch := c.pending[str(d, "command_id")]; ch != nil {
				select {
				case ch <- r:
				default:
				}
			}
			c.mu.Unlock()
		case "call_event":
			switch CallEvent(str(d, "event")) {
			case CallEventHangup:
				c.terminate(d)
				return
			case CallEventError:
				c.mu.Lock()
				handlers := append([]func(CallEventData){}, c.handlers[CallEventError]...)
				c.mu.Unlock()
				c.fire(CallEventError, handlers, d)
			}
		case "command": // Reserved server command.
		default:
			c.logger.Debug("ignored voice frame", "type", str(f, "type"))
		}
	}
}
func (c *Call) command(ctx context.Context, name string, data Object, timeout time.Duration) (CommandResult, error) {
	cleanup := name == "call.close" || name == "call.disconnect"
	if cleanup && c.State() == CallStateTerminated {
		return CommandResult{Success: true}, nil
	}
	if (name == "call.answer" || name == "call.connect") && c.Origin() == OriginAgent && c.State() != CallStateTerminated {
		return CommandResult{}, ErrCallState
	}
	dial := name == "call.dial"
	if err := c.open(ctx, name); err != nil {
		if cleanup && err == ErrCallClosed {
			return CommandResult{Success: true}, nil
		}
		return CommandResult{}, err
	}
	r, err := c.exchange(ctx, name, data, timeout)
	if dial {
		if err != nil || !r.Success {
			c.terminate(Object{"reason": "dial_failed"})
		} else {
			c.mu.Lock()
			if c.state != CallStateTerminated {
				c.state = CallStateLive
			}
			c.mu.Unlock()
		}
	}
	if cleanup && r.Success {
		c.terminate(Object{"reason": name})
	}
	return r, err
}
func (c *Call) exchange(ctx context.Context, name string, data Object, timeout time.Duration) (CommandResult, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout+30*time.Second)
	defer cancel()
	id := NewSessionID()
	d := Object{"command": name, "command_id": id, "timeout_ms": timeout.Milliseconds()}
	if data != nil {
		d["data"] = data
	}
	frame, _ := json.Marshal(Object{"type": "command", "data": d})
	ch := make(chan CommandResult, 1)
	c.mu.Lock()
	if c.state == CallStateTerminated {
		c.mu.Unlock()
		return CommandResult{}, ErrCallClosed
	}
	v := c.voice
	c.pending[id] = ch
	c.mu.Unlock()
	defer func() { c.mu.Lock(); delete(c.pending, id); c.mu.Unlock() }()
	var err error
	if name == "agent.interrupt" {
		c.audioWrite.Lock()
		c.mu.Lock()
		c.buffer.Reset()
		c.mu.Unlock()
		err = v.write(ctx, websocket.TextMessage, frame)
		c.audioWrite.Unlock()
	} else {
		err = v.write(ctx, websocket.TextMessage, frame)
	}
	if err != nil {
		if ctx.Err() != nil {
			return CommandResult{}, ctx.Err()
		}
		c.terminate(Object{"reason": "transport_closed"})
		return CommandResult{}, ErrCallClosed
	}
	var r CommandResult
	select {
	case r = <-ch:
	case <-c.done:
		select {
		case r = <-ch:
		default:
			return CommandResult{}, ErrCallClosed
		}
	case <-ctx.Done():
		if ctx.Err() == context.DeadlineExceeded {
			return CommandResult{}, fmt.Errorf("%w: %w", ErrCallCommandTimeout, ctx.Err())
		}
		return CommandResult{}, ctx.Err()
	}
	if !r.Success {
		kind := ErrCallCommand
		if r.ErrorCode == "TIMEOUT" {
			kind = ErrCallCommandTimeout
		}
		return r, &SDKError{Kind: kind, Operation: name, Code: MessageErrorCode(r.ErrorCode), Detail: r.ErrorMessage}
	}
	return r, nil
}

// Answer answers a claimed call and waits for the command response.
func (c *Call) Answer(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "call.answer", nil, 10*time.Second)
}
func (c *Call) ring(ctx context.Context, name string, timeout time.Duration) (CommandResult, error) {
	n, err := ringSeconds(timeout)
	if err != nil {
		return CommandResult{}, err
	}
	return c.command(ctx, name, Object{"ringTimeSeconds": n}, time.Duration(n)*time.Second)
}
func ringSeconds(timeout time.Duration) (int, error) {
	if timeout == 0 {
		return 30, nil
	}
	if timeout%time.Second != 0 {
		return 0, ErrInvalidRequest
	}
	n := int(timeout / time.Second)
	if n < 1 || n > 120 {
		return 0, fmt.Errorf("%w: ring time must be 1 to 120 seconds", ErrInvalidRequest)
	}
	return n, nil
}

// Dial rings an agent-originated call. Timeout is a whole number of seconds from 1 to 120, or zero for 30 seconds.
func (c *Call) Dial(ctx context.Context, timeout time.Duration) (CommandResult, error) {
	return c.ring(ctx, "call.dial", timeout)
}

// Connect rings the destination of a notified call. A zero timeout selects 30 seconds.
func (c *Call) Connect(ctx context.Context, timeout time.Duration) (CommandResult, error) {
	return c.ring(ctx, "call.connect", timeout)
}

// Whisper switches the agent to whisper mode on this call.
func (c *Call) Whisper(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "agent.whisper", nil, 10*time.Second)
}

// Barge lets the agent speak to both parties.
func (c *Call) Barge(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "agent.barge", nil, 10*time.Second)
}

// Spy lets the agent monitor the call.
func (c *Call) Spy(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "agent.spy", nil, 10*time.Second)
}

func validDTMFDigits(digits string) bool {
	if len(digits) == 0 || len(digits) > 32 {
		return false
	}
	for i := range len(digits) {
		if b := digits[i]; !((b >= '0' && b <= '9') || b == '*' || b == '#' || (b >= 'A' && b <= 'D') || (b >= 'a' && b <= 'd')) {
			return false
		}
	}
	return true
}

// SendDTMF queues keypad digits on an answered TELCO call over SIP.
// Digits must be 1 to 32 ASCII characters from 0-9, *, #, and A-D (either case).
// Digits are never logged or included in error messages.
func (c *Call) SendDTMF(ctx context.Context, digits string) (CommandResult, error) {
	if !validDTMFDigits(digits) {
		return CommandResult{}, fmt.Errorf("%w: digits must be 1 to 32 characters from 0-9, *, #, A-D", ErrInvalidRequest)
	}
	return c.command(ctx, "call.send_dtmf", Object{"digits": digits}, 10*time.Second)
}

// Close sends call.close and waits for its protocol result. It is safe to call after termination.
func (c *Call) Close(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "call.close", nil, 10*time.Second)
}

// Disconnect sends call.disconnect and waits for the voice command response.
func (c *Call) Disconnect(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "call.disconnect", nil, 10*time.Second)
}

// ClearSendAudioBuffer interrupts playback and clears locally queued audio.
func (c *Call) ClearSendAudioBuffer(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "agent.interrupt", nil, 10*time.Second)
}
