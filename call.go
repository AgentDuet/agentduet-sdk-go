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

type CallParty struct {
	value string
	audio chan []byte
}

func (p *CallParty) Value() string { return p.value }

// AudioStream closes when the call terminates. Each chunk is signed little-endian mono PCM.
func (p *CallParty) AudioStream() <-chan []byte { return p.audio }

type Call struct {
	blob           callBlob
	caller, callee CallParty

	mu           sync.Mutex
	state        CallState
	voice        *socket
	opened, done chan struct{}
	pending      map[string]chan CommandResult
	handlers     map[CallEvent][]func(Object)

	audioWrite                                       sync.Mutex
	wake                                             chan struct{}
	buffer                                           bytes.Buffer
	frameBytes, drainedBytes, windowBytes, sentBytes int64
	haveFlow                                         bool
	seq                                              uint16
}

func newCall(b callBlob) (*Call, error) {
	if b.Origin != Agent && b.Origin != Participant && b.Origin != Subscriber {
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
		blob: b, caller: party(b.Caller), callee: party(b.Callee), state: New,
		opened: make(chan struct{}), done: make(chan struct{}), wake: make(chan struct{}, 1),
		pending: make(map[string]chan CommandResult), handlers: make(map[CallEvent][]func(Object)),
	}, nil
}
func (c *Call) ID() string                   { return c.blob.ID }
func (c *Call) State() CallState             { c.mu.Lock(); defer c.mu.Unlock(); return c.state }
func (c *Call) Origin() CallOrigin           { return c.blob.Origin }
func (c *Call) Caller() *CallParty           { return &c.caller }
func (c *Call) Callee() *CallParty           { return &c.callee }
func (c *Call) Participant() Address         { return c.blob.Participant }
func (c *Call) SubscriberID() string         { return c.blob.Subscriber }
func (c *Call) Conversation() string         { return c.blob.Conversation }
func (c *Call) AudioConfig() CallAudioConfig { return c.blob.Audio }
func (c *Call) String() string               { return fmt.Sprintf("Call(%q, %s)", c.ID(), c.State()) }
func (c *Call) GoString() string             { return c.String() }

// ToJSON exports bearer credentials. Hand the result to the receiving node privately.
func (c *Call) ToJSON() ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != New {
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
func CallFromJSON(data []byte, audio ...CallAudioConfig) (*Call, error) {
	var b callBlob
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, fmt.Errorf("%w: invalid handoff JSON", ErrInvalidRequest)
	}
	if len(audio) > 1 {
		return nil, ErrInvalidRequest
	}
	if len(audio) == 1 {
		b.Audio = audio[0]
	}
	return newCall(b)
}
func (c *Call) OnCallEvent(event CallEvent, h func(Object)) {
	if h != nil {
		c.mu.Lock()
		c.handlers[event] = append(c.handlers[event], h)
		c.mu.Unlock()
	}
}
func (c *Call) OnHangup(h func(Object)) { c.OnCallEvent(Hangup, h) }
func fire(handlers []func(Object), data Object) {
	for _, h := range handlers {
		// Give each callback its own top-level event object.
		d := make(Object, len(data))
		for k, v := range data {
			d[k] = v
		}
		go invokeHandler(func() error { h(d); return nil })
	}
}
func (c *Call) terminate(data Object) {
	c.mu.Lock()
	if c.state == Terminated {
		c.mu.Unlock()
		return
	}
	c.state = Terminated
	v := c.voice
	c.buffer.Reset()
	close(c.done)
	close(c.caller.audio)
	close(c.callee.audio)
	handlers := append([]func(Object){}, c.handlers[Hangup]...)
	c.mu.Unlock()
	if v != nil {
		v.close()
	}
	fire(handlers, data)
}
func (c *Call) open(ctx context.Context, dial, cleanup bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	switch {
	case c.state == Terminated:
		c.mu.Unlock()
		return ErrCallClosed
	case dial && (c.blob.Origin != Agent || c.state != New):
		c.mu.Unlock()
		return ErrCallState
	case c.state == Opening:
		c.mu.Unlock()
		select {
		case <-c.opened:
			return c.open(ctx, false, cleanup)
		case <-ctx.Done():
			return ctx.Err()
		case <-c.done:
			return ErrCallClosed
		}
	case c.state != New:
		c.mu.Unlock()
		return nil
	case c.blob.Origin == Agent && !dial && !cleanup:
		c.mu.Unlock()
		return ErrCallState
	}
	c.state = Opening
	c.mu.Unlock()
	h := sdkHeaders()
	h.Set("Authorization", "Bearer "+c.blob.Token)
	conn, resp, err := websocket.DefaultDialer.DialContext(ctx, c.blob.URL, h)
	if err != nil {
		c.terminate(Object{"reason": "transport_closed"})
		close(c.opened)
		return connectionError(err, resp)
	}
	v := newSocket(conn)
	conn.SetReadLimit(32 << 20)
	v.heartbeat(20*time.Second, 20*time.Second)
	c.mu.Lock()
	if c.state == Terminated {
		c.mu.Unlock()
		v.close()
		close(c.opened)
		return ErrCallClosed
	}
	c.voice = v
	if dial {
		c.state = Ringing
	} else {
		c.state = Live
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
			case Hangup:
				c.terminate(d)
				return
			case CallEventError:
				c.mu.Lock()
				handlers := append([]func(Object){}, c.handlers[CallEventError]...)
				c.mu.Unlock()
				fire(handlers, d)
			}
		case "command": // Reserved server command.
		default:
			slog.Debug("ignored voice frame", "type", str(f, "type"))
		}
	}
}
func (c *Call) command(ctx context.Context, name string, data Object, timeout time.Duration) (CommandResult, error) {
	cleanup := name == "call.close" || name == "call.disconnect"
	if cleanup && c.State() == Terminated {
		return CommandResult{Success: true}, nil
	}
	if (name == "call.answer" || name == "call.connect") && c.Origin() == Agent && c.State() != Terminated {
		return CommandResult{}, ErrCallState
	}
	dial := name == "call.dial"
	if err := c.open(ctx, dial, cleanup); err != nil {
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
			if c.state != Terminated {
				c.state = Live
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
	if c.state == Terminated {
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
		return r, &SDKError{Kind: kind, Code: MessageErrorCode(r.ErrorCode), Detail: r.ErrorMessage}
	}
	return r, nil
}
func (c *Call) Answer(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "call.answer", nil, 10*time.Second)
}
func (c *Call) ring(ctx context.Context, name string, seconds []int) (CommandResult, error) {
	n, err := ringSeconds(seconds)
	if err != nil {
		return CommandResult{}, err
	}
	return c.command(ctx, name, Object{"ringTimeSeconds": n}, time.Duration(n)*time.Second)
}
func ringSeconds(seconds []int) (int, error) {
	n := 30
	if len(seconds) > 1 {
		return 0, ErrInvalidRequest
	}
	if len(seconds) == 1 {
		n = seconds[0]
	}
	if n < 1 || n > 120 {
		return 0, fmt.Errorf("%w: ring time must be 1 to 120 seconds", ErrInvalidRequest)
	}
	return n, nil
}
func (c *Call) Dial(ctx context.Context, ringTimeSeconds ...int) (CommandResult, error) {
	return c.ring(ctx, "call.dial", ringTimeSeconds)
}
func (c *Call) Connect(ctx context.Context, ringTimeSeconds ...int) (CommandResult, error) {
	return c.ring(ctx, "call.connect", ringTimeSeconds)
}
func (c *Call) Whisper(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "agent.whisper", nil, 10*time.Second)
}
func (c *Call) Barge(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "agent.barge", nil, 10*time.Second)
}
func (c *Call) Spy(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "agent.spy", nil, 10*time.Second)
}
func (c *Call) Close(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "call.close", nil, 10*time.Second)
}
func (c *Call) Disconnect(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "call.disconnect", nil, 10*time.Second)
}
func (c *Call) ClearSendAudioBuffer(ctx context.Context) (CommandResult, error) {
	return c.command(ctx, "agent.interrupt", nil, 10*time.Second)
}
