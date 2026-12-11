package agentduet

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func (f *fixture) testCall(t *testing.T, origin CallOrigin, config CallAudioConfig) *Call {
	t.Helper()
	c, err := newCall(callBlob{"id", origin, Telco("remote"), "ba", "caller", "callee", wsURL(f.server.URL) + "/voice", "voice-token", config, ""}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.terminate(Object{"reason": "test_cleanup"}) })
	return c
}
func (p *peer) command(t *testing.T, name string) Object {
	t.Helper()
	d := object(p.read(t, "command")["data"])
	if d["command"] != name || len(str(d, "command_id")) != 36 {
		t.Fatalf("expected %s: %v", name, d)
	}
	return d
}
func (p *peer) commandResponse(t *testing.T, d Object, code string) {
	t.Helper()
	p.send(t, Object{"type": "command_response", "data": Object{"command_id": d["command_id"], "success": code == "", "error_code": code}})
}
func (p *peer) flow(t *testing.T, track, drained, window int) {
	p.send(t, Object{"type": "flow", "data": Object{"track_id": track, "drained_ms": drained, "window_ms": window}})
}
func (p *peer) audio(t *testing.T, seq uint16, ms uint32, data []byte) {
	t.Helper()
	pkt := receive(t, p.frames)
	b := pkt.data
	if pkt.op != websocket.BinaryMessage || len(b) < 8 || b[0] != 0 || b[1] != 0 || binary.BigEndian.Uint16(b[2:]) != seq || binary.BigEndian.Uint32(b[4:]) != ms || !bytes.Equal(b[8:], data) {
		t.Fatalf("incorrect audio packet (%d bytes)", len(b))
	}
}
func TestVoiceCreditsInterruptAndTermination(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	c := f.testCall(t, OriginParticipant, CallAudioConfig{BufferSize: 4096, InboundQueueMaxsize: 2})
	hung := make(chan Object, 2)
	c.OnHangup(func(d CallEventData) { hung <- d.Raw })
	if _, err := c.Dial(f.ctx, 10*time.Second); !errors.Is(err, ErrCallState) {
		t.Fatal("dialed notified call", err)
	}
	answer := async(func() (CommandResult, error) { return c.Answer(f.ctx) })
	p := receive(t, f.voices)
	if p.header.Get("Authorization") != "Bearer voice-token" || p.header.Get("x-sdk-version") != ProtocolVersion || p.header.Get("x-api-key") != "" {
		t.Fatal(p.header)
	}
	d := p.command(t, "call.answer")
	if _, ok := d["data"]; ok {
		t.Fatal(d)
	}
	p.commandResponse(t, d, "")
	success(t, answer)
	if _, err := c.ToJSON(); !errors.Is(err, ErrCallState) {
		t.Fatal(err)
	}
	pcm := bytes.Repeat([]byte{42, 1}, 1000)
	if err := c.SendAudio(f.ctx, pcm); err != nil {
		t.Fatal(err)
	}
	p.flow(t, 1, 0, 100)
	p.send(t, Object{"type": "config", "data": Object{"frame_ms": 20, "future": true}})
	noFrame(t, p)
	p.flow(t, 0, 0, 30)
	p.audio(t, 0, 0, pcm[:640])
	p.audio(t, 1, 20, pcm[640:960])
	noFrame(t, p)
	p.flow(t, 0, 20, 30)
	p.audio(t, 2, 30, pcm[960:1600])
	if c.SendAudioBufferLen() != 400 {
		t.Fatal("buffer accounting")
	}
	cut := async(func() (CommandResult, error) { return c.ClearSendAudioBuffer(f.ctx) })
	d = p.command(t, "agent.interrupt")
	if c.SendAudioBufferLen() != 0 {
		t.Fatal("interrupt left buffered PCM")
	}
	p.commandResponse(t, d, "")
	success(t, cut)
	// A malformed extension and a silence marker must both be discarded. The next
	// valid frame has an unknown TLV and still delivers the PCM on the callee track.
	for _, b := range [][]byte{{1, 0x80, 0, 0, 0, 0, 0, 0, 2, 12, 10, 4, 5}, {1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 20}, {1, 0x80, 0, 3, 0, 0, 0, 0, 3, 99, 1, 8, 9, 10}} {
		if err := p.conn.WriteMessage(websocket.BinaryMessage, b); err != nil {
			t.Fatal(err)
		}
	}
	if got := receive(t, c.Callee().AudioStream()); !bytes.Equal(got, []byte{9, 10}) {
		t.Fatal(got)
	}
	conference := async(func() (CommandResult, error) { return c.Connect(f.ctx, 7*time.Second) })
	d = p.command(t, "call.connect")
	if integer(d["timeout_ms"]) != 7000 || integer(object(d["data"])["ringTimeSeconds"]) != 7 {
		t.Fatal(d)
	}
	p.commandResponse(t, d, "CALL_UNANSWERED")
	if r := receive(t, conference); r.v.Success || !errors.Is(r.err, ErrCallCommand) || c.State() != CallStateLive {
		t.Fatal(r, c.State())
	}
	pending := async(func() (CommandResult, error) { return c.Whisper(f.ctx) })
	p.command(t, "agent.whisper")
	p.conn.Close()
	if !errors.Is(receive(t, pending).err, ErrCallClosed) {
		t.Fatal("pending voice command survived hangup")
	}
	if receive(t, hung)["reason"] != "transport_closed" || c.State() != CallStateTerminated {
		t.Fatal("missing terminal event")
	}
	if r, err := c.Close(f.ctx); err != nil || !r.Success {
		t.Fatal(r, err)
	}
	if _, err := c.Spy(f.ctx); !errors.Is(err, ErrCallClosed) {
		t.Fatal(err)
	}
}
func TestDialAndHandoff(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	for _, code := range []string{"", "TIMEOUT", "CALL_UNANSWERED", "FUTURE"} {
		c := f.testCall(t, OriginAgent, CallAudioConfig{})
		blob, err := c.ToJSON()
		if err != nil {
			t.Fatal(err)
		}
		var parsed Object
		if err = json.Unmarshal(blob, &parsed); err != nil || parsed["origin"] != "AGENT" || parsed["session_token"] != "voice-token" || parsed["conversation"] != nil {
			t.Fatal("bad handoff")
		}
		call := async(func() (CommandResult, error) { return c.Dial(f.ctx, 6*time.Second) })
		p := receive(t, f.voices)
		cmd := p.command(t, "call.dial")
		if c.State() != CallStateRinging || integer(cmd["timeout_ms"]) != 6000 {
			t.Fatal(c.State(), cmd)
		}
		if _, err = c.Dial(f.ctx, 0); !errors.Is(err, ErrCallState) {
			t.Fatal("second dial", err)
		}
		p.commandResponse(t, cmd, code)
		res := receive(t, call)
		if code != "" {
			if res.err == nil || res.v.ErrorCode != code || c.State() != CallStateTerminated {
				t.Fatal(res, c.State())
			}
			continue
		}
		if c.State() != CallStateLive || !res.v.Success {
			t.Fatal(res, c.State())
		}
		closeCall := async(func() (CommandResult, error) { return c.Disconnect(f.ctx) })
		cmd = p.command(t, "call.disconnect")
		p.commandResponse(t, cmd, "")
		success(t, closeCall)
		if c.State() != CallStateTerminated {
			t.Fatal(c.State())
		}
	}
}

type fakeModel struct {
	session *fakeSession
	opens   atomic.Int32
}
type fakeSession struct {
	events chan ModelEvent
	pcm    chan []byte
	tools  chan any
	closed atomic.Int32
}

func (m *fakeModel) Open(context.Context) (ModelSession, error) {
	m.opens.Add(1)
	return m.session, nil
}
func (m *fakeSession) Close() error                                { m.closed.Add(1); return nil }
func (m *fakeSession) Events() <-chan ModelEvent                   { return m.events }
func (m *fakeSession) PushAudio(_ context.Context, b []byte) error { m.pcm <- b; return nil }
func (m *fakeSession) SendToolResult(_ context.Context, _ string, v any) error {
	m.tools <- v
	return nil
}
func TestVoiceAgentServeAndPlaceCall(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	model := &fakeModel{session: &fakeSession{events: make(chan ModelEvent, 5), pcm: make(chan []byte, 1), tools: make(chan any, 1)}}
	a, err := NewVoiceAgent(f.sm.config, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(f.ctx)
	defer stop()
	serve := make(chan error, 1)
	go func() { serve <- a.Serve(ctx, model) }()
	link := receive(t, f.links)
	setup := link.read(t, "trigger_conditions.setup")
	if object(setup["data"])["inboundCall"] != "ALL" {
		t.Fatal(setup)
	}
	link.reply(t, setup, nil, "")
	link.send(t, Object{"type": "call.notify", "txnUuid": "external", "subscriber": "ba", "participant": "user", "channel": "TELCO"})
	link.reply(t, link.read(t, "session.open"), nil, "")
	link.reply(t, link.read(t, "session.claim"), Object{"url": wsURL(f.server.URL) + "/voice", "token": "jwt"}, "")
	p := receive(t, f.voices)
	d := p.command(t, "call.answer")
	if model.opens.Load() != 1 {
		t.Fatal("inbound model must open before answer")
	}
	p.commandResponse(t, d, "")
	model.session.events <- ToolCall{ID: "tool", Name: "missing"}
	if receive(t, model.session.tools).(Object)["error"] == nil {
		t.Fatal("missing tool response")
	}
	if err = p.conn.WriteMessage(websocket.BinaryMessage, []byte{0, 0, 0, 0, 0, 0, 0, 0, 6, 9}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(receive(t, model.session.pcm), []byte{6, 9}) {
		t.Fatal("wrong model input")
	}
	p.send(t, Object{"type": "call_event", "data": Object{"event": "call.terminated"}})
	if err = a.PlaceCall(ctx, Telco("remote"), model, "ba", time.Second); err != nil {
		t.Fatal(err)
	}
	link.reply(t, link.read(t, "session.open"), nil, "")
	link.reply(t, link.read(t, "session.create_call"), Object{"callId": "out", "url": wsURL(f.server.URL) + "/voice", "token": "jwt"}, "")
	p = receive(t, f.voices)
	d = p.command(t, "call.dial")
	if model.opens.Load() != 1 {
		t.Fatal("outbound model opened before answer")
	}
	p.commandResponse(t, d, "")
	// Send the subscriber track first to detect a bridge listening to the wrong leg.
	for _, track := range []byte{0, 1} {
		if err := p.conn.WriteMessage(websocket.BinaryMessage, []byte{track, 0, 0, 0, 0, 0, 0, 0, track, 9}); err != nil {
			t.Fatal(err)
		}
	}
	if got := receive(t, model.session.pcm); !bytes.Equal(got, []byte{1, 9}) {
		t.Fatalf("outbound model received %v", got)
	}
	model.session.events <- AudioOut{PCM: []byte{1, 2}}
	p.send(t, Object{"type": "config", "data": Object{"frame_ms": 20}})
	p.flow(t, 0, 0, 20)
	p.audio(t, 0, 0, []byte{1, 2})
	p.conn.Close()
	until := time.Now().Add(time.Second)
	for model.session.closed.Load() != 2 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if model.session.closed.Load() != 2 {
		t.Fatal("sessions not closed")
	}
	stop()
	if err = receive(t, serve); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestVoiceAgentServeIgnoresOutgoingAnnouncements(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	// Keep existing routing, including any outgoing-call notifications, untouched.
	a, err := NewVoiceAgent(f.sm.config, &VoiceAgentOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	m := &fakeModel{session: &fakeSession{events: make(chan ModelEvent), pcm: make(chan []byte, 1)}}
	finished := make(chan error, 1)
	go func() { finished <- a.Serve(ctx, m) }()
	p := receive(t, f.links)
	p.send(t, Object{"type": "call.notify", "direction": "outgoing", "txnUuid": "out", "sessionId": "outgoing-session", "channel": "TELCO", "subscriber": "ba", "participant": "peer"})
	noFrame(t, p)
	if m.opens.Load() != 0 {
		t.Fatal("Serve opened a model for an outgoing announcement")
	}
	// An incoming call on the same connection must still be claimed and answered.
	p.send(t, Object{"type": "call.notify", "direction": "incoming", "txnUuid": "in", "sessionId": "incoming-session", "channel": "TELCO", "subscriber": "ba", "participant": "peer"})
	open := p.read(t, "session.open")
	if open["sessionId"] != "incoming-session" {
		t.Fatal("Serve claimed the outgoing announcement", open)
	}
	p.reply(t, open, nil, "")
	p.reply(t, p.read(t, "session.claim"), Object{"url": wsURL(f.server.URL) + "/voice", "token": "jwt"}, "")
	v := receive(t, f.voices)
	v.commandResponse(t, v.command(t, "call.answer"), "")
	if m.opens.Load() != 1 {
		t.Fatal("expected one incoming model session")
	}
	v.conn.Close()
	cancel()
	if err := receive(t, finished); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestCallSendDTMFAndVoiceOpenCause(t *testing.T) {
	records := make(logRecords, 8)
	f := newFixture(t, nil, SessionManagerConfig{})
	c := f.testCall(t, OriginParticipant, CallAudioConfig{})
	c.logger = slog.New(slog.NewJSONHandler(records, nil))
	for _, bad := range []string{"", "987654E", strings.Repeat("1", 33), "12\n", "1,2", "１"} {
		if _, err := c.SendDTMF(f.ctx, bad); !errors.Is(err, ErrInvalidRequest) || (bad != "" && strings.Contains(err.Error(), bad)) {
			t.Fatalf("bad digits %q: %v", bad, err)
		}
	}
	select {
	case <-f.voices:
		t.Fatal("opened voice socket on invalid digits")
	default:
	}
	ans := async(func() (CommandResult, error) { return c.Answer(f.ctx) })
	p := receive(t, f.voices)
	p.commandResponse(t, p.command(t, "call.answer"), "")
	success(t, ans)
	pin := "0123456789*#ABCDabcd"
	dtmf := async(func() (CommandResult, error) { return c.SendDTMF(f.ctx, pin) })
	if d := p.command(t, "call.send_dtmf"); object(d["data"])["digits"] != pin || integer(d["timeout_ms"]) != 10000 {
		t.Fatal(d)
	} else {
		p.commandResponse(t, d, "")
	}
	if !success(t, dtmf).Success {
		t.Fatal("dtmf failed")
	}
	for _, code := range []MessageErrorCode{CodeDTMFQueueFull, CodeDTMFNotSupported} {
		req := async(func() (CommandResult, error) { return c.SendDTMF(f.ctx, "1234") })
		p.commandResponse(t, p.command(t, "call.send_dtmf"), string(code))
		var se *SDKError
		if r := receive(t, req); r.v.Success || !errors.Is(r.err, ErrCallCommand) || !errors.As(r.err, &se) || se.Code != code || strings.Contains(r.err.Error(), "1234") {
			t.Fatalf("dtmf refusal %s: %v", code, r)
		}
	}
	if len(records) != 0 {
		t.Fatalf("unexpected logs during DTMF: %d", len(records))
	}
	// Undialed agent-originated call rejects SendDTMF with ErrCallState; terminated call returns ErrCallClosed.
	agentCall := f.testCall(t, OriginAgent, CallAudioConfig{})
	if _, err := agentCall.SendDTMF(f.ctx, "1#"); !errors.Is(err, ErrCallState) {
		t.Fatalf("undialed agent call DTMF: %v", err)
	}
	c.terminate(Object{"reason": "done"})
	if _, err := c.SendDTMF(f.ctx, "1#"); !errors.Is(err, ErrCallClosed) {
		t.Fatalf("terminated call DTMF: %v", err)
	}
	badCall, _ := newCall(callBlob{"id", OriginParticipant, Telco("r"), "ba", "c", "d", "ws://127.0.0.1:1/voice", "tok", CallAudioConfig{}, ""}, slog.Default())
	if _, err := badCall.Answer(f.ctx); !errors.Is(err, ErrCall) || !errors.Is(err, ErrTransport) || !strings.Contains(err.Error(), "OpError") {
		t.Fatalf("voice open error: %v", err)
	}
}
