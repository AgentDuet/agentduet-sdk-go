package agentduet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type packet struct {
	op   int
	data []byte
}
type peer struct {
	conn   *websocket.Conn
	header http.Header
	frames chan packet
}
type fixture struct {
	sm            *SessionManager
	server        *httptest.Server
	links, voices chan *peer
	ctx           context.Context
}

func newFixture(t *testing.T, extra http.Handler, cfg SessionManagerConfig) *fixture {
	t.Helper()
	return fixtureWithTimeout(t, extra, cfg, 8*time.Second)
}
func fixtureWithTimeout(t *testing.T, extra http.Handler, cfg SessionManagerConfig, timeout time.Duration) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	f := &fixture{ctx: ctx, links: make(chan *peer, 10), voices: make(chan *peer, 10)}
	up := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sm := r.URL.Path == "/v1/agent/session-manager"
		if !sm && r.URL.Path != "/voice" {
			if extra != nil {
				extra.ServeHTTP(w, r)
			} else {
				http.NotFound(w, r)
			}
			return
		}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		p := &peer{c, r.Header.Clone(), make(chan packet, 128)}
		defer close(p.frames)
		if sm {
			var setup Object
			if err = c.ReadJSON(&setup); err != nil {
				return
			}
			d := object(setup["data"])
			if str(setup, "type") != "setup" || len(d) != 3 || integer(d["mediaProtocolVersion"]) != 2 || integer(d["sampleRate"]) != 16000 || !reflect.DeepEqual(d["mediaCapabilities"], []any{"credit_push", "framed_audio_v1"}) {
				t.Errorf("bad setup %v", setup)
				return
			}
			if err = c.WriteJSON(Object{"type": "setup.done", "smWsId": "sm-test"}); err != nil {
				return
			}
			f.links <- p
		} else {
			f.voices <- p
		}
		for {
			op, b, err := c.ReadMessage()
			if err != nil {
				return
			}
			select {
			case p.frames <- packet{op, b}:
			case <-ctx.Done():
				return
			}
		}
	}))
	f.server = server
	cfg.BaseURL = wsURL(server.URL)
	if cfg.TokenProvider == nil && cfg.CertPath == "" {
		cfg.APIKey = "key"
		cfg.ConnectorUUID = "connector"
	}
	var err error
	f.sm, err = NewSessionManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.sm.Close(); cancel(); server.Close() })
	return f
}
func wsURL(httpURL string) string { return "ws" + strings.TrimPrefix(httpURL, "http") }
func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v, ok := <-ch:
		if !ok {
			t.Fatal("channel closed")
		}
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for fixture")
	}
	var zero T
	return zero
}
func (f *fixture) connect(t *testing.T) *peer {
	t.Helper()
	if err := f.sm.Connect(f.ctx); err != nil {
		t.Fatal(err)
	}
	p := receive(t, f.links)
	if f.sm.ID() != "sm-test" {
		t.Fatal("setup id")
	}
	return p
}
func (p *peer) send(t *testing.T, f Object) {
	t.Helper()
	if err := p.conn.WriteJSON(f); err != nil {
		t.Fatal(err)
	}
}
func (p *peer) read(t *testing.T, kind string) Object {
	t.Helper()
	pkt := receive(t, p.frames)
	var f Object
	if pkt.op != websocket.TextMessage || decode(pkt.data, &f) != nil || str(f, "type") != kind {
		t.Fatalf("wanted %s, got %s", kind, pkt.data)
	}
	return f
}
func (p *peer) reply(t *testing.T, req Object, content Object, code string) {
	t.Helper()
	if len(str(req, "reqId")) != 36 {
		t.Fatalf("missing request ID: %v", req)
	}
	p.send(t, Object{"type": "response", "reqId": req["reqId"], "ok": code == "", "content": content, "errorCode": code})
}

type result[T any] struct {
	v   T
	err error
}

func async[T any](f func() (T, error)) <-chan result[T] {
	ch := make(chan result[T], 1)
	go func() { v, err := f(); ch <- result[T]{v, err} }()
	return ch
}
func success[T any](t *testing.T, ch <-chan result[T]) T {
	t.Helper()
	r := receive(t, ch)
	if r.err != nil {
		t.Fatal(r.err)
	}
	return r.v
}
func (f *fixture) session(t *testing.T, p *peer) *Session {
	t.Helper()
	ch := async(func() (*Session, error) { return f.sm.OpenSession(f.ctx, "sid", "ba", &Address{NetworkDDUET, "user"}) })
	r := p.read(t, "session.open")
	if r["participant"] != "user" || r["channel"] != "DDUET" {
		t.Fatal(r)
	}
	p.reply(t, r, nil, "")
	return success(t, ch)
}
func noFrame(t *testing.T, p *peer) {
	t.Helper()
	select {
	case pkt := <-p.frames:
		t.Fatalf("unexpected frame %s", pkt.data)
	case <-time.After(25 * time.Millisecond):
	}
}

func TestSessionMessagingAndConversation(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	s := f.session(t, p)
	if p.header.Get("x-api-key") != "key" || p.header.Get("x-connector-uuid") != "connector" || p.header.Get("x-sdk-client") != "go/"+ProtocolVersion || p.header.Get("x-sdk-version") != ProtocolVersion {
		t.Fatal(p.header)
	}
	ch := async(func() (SendMessageResult, error) {
		return s.SendMessage(f.ctx, DduetText("hello", "user", "conv"), SendMessageOptions{ClientMsgID: "logical-message"})
	})
	r := p.read(t, "msg.out")
	data := object(r["data"])
	if r["subscriber"] != "ba" || data["baUid"] != "ba" || data["sessionUid"] != "conv" || r["participant"] != "user" {
		t.Fatal(r)
	}
	p.reply(t, r, nil, "SESSION_NOT_FOUND")
	open := p.read(t, "session.open")
	if len(open) != 4 || open["sessionId"] != "sid" {
		t.Fatal(open)
	}
	p.reply(t, open, nil, "")
	retry := p.read(t, "msg.out")
	if retry["reqId"] == r["reqId"] || retry["clientMsgId"] != r["clientMsgId"] {
		t.Fatal(retry)
	}
	p.reply(t, retry, Object{"sessionUid": "old", "convoId": "new"}, "")
	if got := success(t, ch); !got.Success || got.DduetSessionUID() != "new" {
		t.Fatal(got)
	}
	for _, tt := range []struct {
		request string
		reply   any
		want    string
	}{{"", "minted", "minted"}, {"given", nil, "given"}, {"given", "  ", "given"}} {
		next := async(func() (*Call, error) {
			if tt.request == "" {
				return s.MakeCall(f.ctx, Dduet("user"), MakeCallOptions{})
			}
			return s.MakeCall(f.ctx, Dduet("user"), MakeCallOptions{Conversation: tt.request})
		})
		r = p.read(t, "session.create_call")
		if (r["conversation"] != nil) != (tt.request != "") || r["subscriber"] != "ba" {
			t.Fatal(r)
		}
		p.reply(t, r, Object{"callId": "call", "url": wsURL(f.server.URL) + "/voice", "token": "jwt", "conversation": tt.reply}, "")
		call := success(t, next)
		b, err := call.ToJSON()
		if err != nil {
			t.Fatal(err)
		}
		restored, err := CallFromJSON(b, nil)
		if err != nil || restored.Conversation() != tt.want || restored.Origin() != OriginAgent {
			t.Fatalf("handoff: %v, %v", restored, err)
		}
	}
	failed := async(func() (*Call, error) { return s.MakeCall(f.ctx, Dduet("user"), MakeCallOptions{}) })
	p.reply(t, p.read(t, "session.create_call"), nil, "NOT_SUBSCRIBED")
	if !errors.Is(receive(t, failed).err, ErrNotSubscribed) {
		t.Fatal("missing NOT_SUBSCRIBED")
	}
	hand := async(func() (ConversationHandoverResult, error) {
		return s.HandOverConversation(f.ctx, Dduet("user"), "conv", "notes")
	})
	r = p.read(t, "conversation.handover")
	if object(r["data"])["summary"] == nil {
		t.Fatal(r)
	}
	p.reply(t, r, nil, "SESSION_NOT_FOUND")
	if success(t, hand).ErrorCode != CodeSessionNotFound {
		t.Fatal("handover refusal")
	}
	noFrame(t, p)
}

func TestDeliveryGateAndFunctionSafetyNet(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	s := f.session(t, p)
	msg := Object{"type": "msg.in", "channel": "DDUET", "id": "m", "subscriber": "ba", "participant": "user", "conversation": "  ", "payload": Object{"convoId": "new", "sessionUid": "old", "future": true}}
	p.send(t, msg)
	received := p.read(t, "sdk.event")
	if received["name"] != "msg.received" || len(received) != 3 {
		t.Fatal(received)
	}
	got := make(chan IncomingMessage, 1)
	f.sm.OnIncomingMessage(func(_ context.Context, m IncomingMessage) error { got <- m; return nil })
	if err := f.sm.Start(f.ctx); err != nil {
		t.Fatal(err)
	}
	m := receive(t, got)
	if m.Conversation != "" || m.Dduet().SessionUID != "new" || m.Dduet().Raw["future"] != true {
		t.Fatal(m)
	}
	done := p.read(t, "sdk.event")
	if object(done["attrs"])["outcome"] != "ok" {
		t.Fatal(done)
	}
	calls := make(chan string, 3)
	if err := f.sm.OnFunctionCall("work", func(ctx context.Context, fn *IncomingFunctionCall) error {
		if strings.Contains(fmt.Sprintf("%#v %+v", fn, fn), "secret-payload") {
			return fmt.Errorf("format leaked args")
		}
		if err := s.ProcessFunctionCall(ctx, fn); err != nil {
			return err
		}
		calls <- fn.ID
		_, err := s.SendFunctionResult(ctx, fn, 200, Object{"value": 42})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	fn := Object{"type": "fn.in", "id": "f1", "channel": "FUTURE_CHANNEL", "subscriber": "ba", "participant": "user", "payload": Object{"call": "work", "args": Object{"key": "secret-payload"}, "timeoutMs": 5000}}
	p.send(t, fn)
	claim := p.read(t, "fn.claim")
	if len(claim) != 4 || claim["callId"] != "f1" {
		t.Fatal(claim)
	}
	p.reply(t, claim, nil, "")
	if receive(t, calls) != "f1" {
		t.Fatal("wrong call")
	}
	answer := p.read(t, "fn.out")
	if _, ok := answer["sessionId"]; ok || answer["channel"] != "FUTURE_CHANNEL" || integer(object(answer["data"])["status"]) != 200 {
		t.Fatal(answer)
	}
	p.reply(t, answer, nil, "")
	fn["id"] = "f2"
	p.send(t, fn)
	p.reply(t, p.read(t, "fn.claim"), nil, "FN_CALL_NOT_FOUND")
	noFrame(t, p)
	fn["id"] = "f3"
	fn["payload"] = Object{"call": "unknown"}
	p.send(t, fn)
	missing := p.read(t, "fn.out")
	if d := object(missing["data"]); integer(d["status"]) != 501 || d["result"] != nil {
		t.Fatal(missing)
	}
	p.reply(t, missing, nil, "")
}

func TestFunctionCallLogRedaction(t *testing.T) {
	fn := IncomingFunctionCall{
		ID: "call-id", Name: "call-name",
		Args: json.RawMessage(`{"arg":"private-argument"}`), Payload: Object{"key": "private-payload"},
	}
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	logger.Info("dispatch", "fn", &fn)
	// A nested value may go straight through encoding/json inside a logger.
	nested, err := json.Marshal([]IncomingFunctionCall{fn})
	if err != nil {
		t.Fatal(err)
	}
	for _, data := range []string{buf.String(), string(nested)} {
		if strings.Contains(data, "private-argument") || strings.Contains(data, "private-payload") {
			t.Fatal("function call representation exposed confidential data")
		}
		if !strings.Contains(data, fn.ID) || !strings.Contains(data, fn.Name) {
			t.Fatal("function call representation omitted identifying metadata")
		}
	}
}

func TestFunctionHandlerChildCancellation(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	if err := f.sm.OnFunctionCall("cancel-child", func(ctx context.Context, _ *IncomingFunctionCall) error {
		child, cancel := context.WithCancel(ctx)
		cancel()
		return fmt.Errorf("downstream request: %w", child.Err())
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.sm.Start(f.ctx); err != nil {
		t.Fatal(err)
	}
	p.send(t, Object{"type": "fn.in", "channel": "DDUET", "participant": "peer", "subscriber": "ba", "id": "child", "payload": Object{"call": "cancel-child"}})
	reply := p.read(t, "fn.out")
	data := object(reply["data"])
	value, present := data["result"]
	if reply["callId"] != "child" || integer(data["status"]) != 500 || !present || value != nil {
		t.Fatal("expected one 500 answer with null result", reply)
	}
	p.reply(t, reply, nil, "")
	noFrame(t, p)
}

func TestTokenRefreshAndLoss(t *testing.T) {
	var n atomic.Int32
	signedOut := errors.New("signed out")
	extra := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("subscriber") != "ba" || r.Header.Get("Authorization") != "Bearer t2" || r.Header.Get("x-sdk-version") != ProtocolVersion {
			t.Error("incorrect REST request")
		}
		fmt.Fprint(w, `{"items":[{"sessionId":"sid","subscriber":"ba","participants":[{"network":"FUTURE","value":"x"}]}]}`)
	})
	f := newFixture(t, extra, SessionManagerConfig{TokenProvider: func(context.Context) (string, error) {
		i := n.Add(1)
		if i >= 4 {
			return "", signedOut
		}
		return fmt.Sprintf("t%d", i), nil
	}})
	p := f.connect(t)
	if p.header.Get("Authorization") != "Bearer t1" || p.header.Get("x-connector-uuid") != "" {
		t.Fatal(p.header)
	}
	items, err := f.sm.ListSessions(f.ctx, "ba", 0, 50)
	if err != nil || len(items) != 1 || items[0].Participants[0].Network != NetworkUnknown {
		t.Fatal(items, err)
	}
	loop := make(chan error, 1)
	go func() { loop <- f.sm.Run(f.ctx) }()
	pending := async(func() (*Session, error) { return f.sm.OpenSession(f.ctx, "unanswered", "ba", nil) })
	p.read(t, "session.open")
	p.conn.Close()
	if !errors.Is(receive(t, pending).err, ErrTransport) {
		t.Fatal("pending request survived lost link")
	}
	p = receive(t, f.links)
	if p.header.Get("Authorization") != "Bearer t3" {
		t.Fatal(p.header)
	}
	p.conn.Close()
	if err = receive(t, loop); !errors.Is(err, ErrTokenProvider) || !errors.Is(f.sm.FatalError(), ErrAuthentication) {
		t.Fatal(err, f.sm.FatalError())
	}
	if !errors.Is(err, signedOut) || !errors.Is(f.sm.FatalError(), signedOut) {
		t.Fatal("lost provider error")
	}
}

func TestConfigAndValidation(t *testing.T) {
	for _, c := range []SessionManagerConfig{{}, {APIKey: "x"}, {CertPath: "x"}, {APIKey: "x", ConnectorUUID: "id", TokenProvider: func(context.Context) (string, error) { return "", nil }}} {
		if _, err := c.normalized(); err == nil {
			t.Fatal("accepted conflicting or incomplete auth")
		}
	}
	if _, err := CallFromJSON([]byte(`{"id":"id","session_url":"ws://host","session_token":"x"}`), nil); !errors.Is(err, ErrCallState) {
		t.Fatal(err)
	}
	msg, record := " goodbye ", false
	c := TriggerConditions{CallFallback: FallbackDrop, DropMessage: &msg, FallbackRecording: &record}
	err := c.Validate()
	if err != nil {
		t.Fatal(err)
	}
	d, err := c.frameData()
	if err != nil || d["dropMessage"] != "goodbye" || d["fallbackRecording"] != false {
		t.Fatal(d, err)
	}
	if err = (TriggerConditions{DropMessage: &msg}).Validate(); err == nil {
		t.Fatal("missing fallback")
	}
	if got := clipUTF16(strings.Repeat("a", 511)+"🙂", 512); len(got) != 511 {
		t.Fatal("split UTF-16 character")
	}
}
func TestConcurrentResponseCorrelation(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	start := func(id string) <-chan result[*Session] {
		return async(func() (*Session, error) { return f.sm.OpenSession(f.ctx, id, "ba", nil) })
	}
	a, b := start("A"), start("B")
	first, second := p.read(t, "session.open"), p.read(t, "session.open")
	for _, r := range []Object{second, first} {
		code := ""
		if r["sessionId"] == "A" {
			code = "FUTURE_CODE"
		}
		p.reply(t, r, nil, code)
	}
	err := receive(t, a).err
	if !errors.Is(err, ErrAgentDuet) || !strings.Contains(err.Error(), "[FUTURE_CODE]") {
		t.Fatal(err)
	}
	if success(t, b).ID() != "B" {
		t.Fatal("mismatched response")
	}
}
