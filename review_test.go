package agentduet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Each Write is one JSON log record from the configured handler.
type logRecords chan []byte

func (r logRecords) Write(p []byte) (int, error) { r <- bytes.Clone(p); return len(p), nil }
func (r logRecords) next(t *testing.T) Object {
	t.Helper()
	var fields Object
	if err := json.Unmarshal(receive(t, r), &fields); err != nil {
		t.Fatal(err)
	}
	return fields
}

func TestHandlerDiagnostics(t *testing.T) {
	records := make(logRecords, 12)
	f := newFixture(t, nil, SessionManagerConfig{Logger: slog.New(slog.NewJSONHandler(records, nil))})
	p := f.connect(t)
	f.sm.OnIncomingCall(func(context.Context, IncomingCallNotification) error { return errors.New("incoming failed") })
	f.sm.OnOutgoingCall(func(context.Context, OutgoingCallNotification) error { panic("private panic value") })
	f.sm.OnIncomingMessage(func(context.Context, IncomingMessage) error { return errors.New("boom") })
	if err := f.sm.Start(f.ctx); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"incoming", "outgoing"} {
		p.send(t, Object{"type": "call.notify", "direction": dir, "txnUuid": dir})
		got := records.next(t)
		if got["callId"] != dir || got["handler"] != dir+" call" {
			t.Fatal(got)
		}
		if dir == "incoming" && got["error"] != "incoming failed" {
			t.Fatal(got)
		}
		if dir == "outgoing" && (str(got, "stack") == "" || str(got, "error") != "handler panic (string)") {
			t.Fatal(got)
		}
	}
	p.send(t, Object{"type": "msg.in", "id": "msg"})
	got := records.next(t)
	if got["messageId"] != "msg" || got["error"] != "boom" {
		t.Fatal(got)
	}
	p.read(t, "sdk.event")
	done := p.read(t, "sdk.event")
	if object(done["attrs"])["error"] != "error: boom" {
		t.Fatal(done)
	}
}

type failingModel struct{}

func (failingModel) Open(context.Context) (ModelSession, error) {
	return nil, errors.New("model unavailable")
}

func TestVoiceModelFailureCarriesCallID(t *testing.T) {
	records := make(logRecords, 8)
	f := newFixture(t, nil, SessionManagerConfig{Logger: slog.New(slog.NewJSONHandler(records, nil))})
	a, err := NewVoiceAgent(f.sm.config, &VoiceAgentOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- a.Serve(ctx, failingModel{}) }()
	link := receive(t, f.links)
	link.send(t, Object{"type": "call.notify", "txnUuid": "incoming-id", "subscriber": "ba", "participant": "peer", "channel": "TELCO"})
	link.reply(t, link.read(t, "session.open"), nil, "")
	link.reply(t, link.read(t, "session.claim"), Object{"url": wsURL(f.server.URL) + "/voice", "token": "jwt"}, "")
	voice := receive(t, f.voices)
	voice.commandResponse(t, voice.command(t, "call.close"), "")
	record := records.next(t)
	if record["callId"] != "incoming-id" || record["error"] != "model unavailable" {
		t.Fatal(record)
	}
	cancel()
	receive(t, finished)
}

func TestVoiceAgentRemoteAudio(t *testing.T) {
	for _, origin := range []CallOrigin{OriginAgent, OriginParticipant} {
		t.Run(string(origin), func(t *testing.T) {
			f := newFixture(t, nil, SessionManagerConfig{})
			a, err := NewVoiceAgent(f.sm.config, &VoiceAgentOptions{})
			if err != nil {
				t.Fatal(err)
			}
			ctx, stop := context.WithCancel(f.ctx)
			defer stop()
			m := &fakeModel{session: &fakeSession{events: make(chan ModelEvent), pcm: make(chan []byte, 2)}}
			finished := make(chan error, 1)
			if origin == OriginAgent {
				go func() { finished <- a.Dial(ctx, Telco("peer"), m, "ba", 0) }()
			} else {
				go func() { finished <- a.Serve(ctx, m) }()
			}
			p := receive(t, f.links)
			command := "call.dial"
			claim := "session.create_call"
			if origin == OriginParticipant {
				p.send(t, Object{"type": "call.notify", "direction": "incoming", "txnUuid": "in", "channel": "TELCO", "subscriber": "ba", "participant": "peer"})
				command = "call.answer"
				claim = "session.claim"
			}
			p.reply(t, p.read(t, "session.open"), nil, "")
			p.reply(t, p.read(t, claim), Object{"url": wsURL(f.server.URL) + "/voice", "token": "jwt", "callId": "out"}, "")
			v := receive(t, f.voices)
			v.commandResponse(t, v.command(t, command), "")
			for _, track := range []byte{0, 1} {
				if err := v.conn.WriteMessage(websocket.BinaryMessage, []byte{track, 0, 0, 0, 0, 0, 0, 0, track, 42}); err != nil {
					t.Fatal(err)
				}
			}
			track := byte(1)
			if origin == OriginParticipant {
				track = 0
			}
			if got := receive(t, m.session.pcm); !bytes.Equal(got, []byte{track, 42}) {
				t.Fatal(got)
			}
			v.conn.Close()
			if origin == OriginParticipant {
				stop()
			}
			if err := receive(t, finished); err != nil && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}

func TestResponseErrorText(t *testing.T) {
	for _, tt := range []struct {
		e    SDKError
		want string
	}{
		{SDKError{Code: CodeQuotaExceeded}, "agentduet: [QUOTA_EXCEEDED]"},
		{SDKError{StatusCode: 502, Detail: ""}, "agentduet: HTTP 502"},
		{SDKError{Operation: "session.open", Code: CodeInvalidRequest, Detail: "missing subscriber"}, "agentduet: session.open: [INVALID_REQUEST]: missing subscriber"},
		{SDKError{Kind: ErrRemote, Detail: Object{"reason": "busy"}}, "agentduet: remote: map[reason:busy]"},
	} {
		if got := tt.e.Error(); got != tt.want {
			t.Errorf("got %q, want %q", got, tt.want)
		}
	}
}

func TestQueueOverflowReportsEvictedMessage(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	f.sm.OnIncomingMessage(func(ctx context.Context, m IncomingMessage) error {
		if m.ID == "hold" {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return nil
	})
	if err := f.sm.Start(f.ctx); err != nil {
		t.Fatal(err)
	}
	p.send(t, Object{"type": "msg.in", "id": "hold"})
	p.read(t, "sdk.event")
	select {
	case <-started:
	case <-f.ctx.Done():
		t.Fatal("timed out waiting for started")
	}
	for i := range 1001 {
		p.send(t, Object{"type": "msg.in", "id": fmt.Sprint(i)})
		p.read(t, "sdk.event")
	}
	d := p.read(t, "sdk.event")
	if d["name"] != "msg.done" || d["ref"] != "0" || object(d["attrs"])["reason"] != "queue_overflow" {
		t.Fatal(d)
	}
}

func TestActualDownloadLimitAndStream(t *testing.T) {
	f := newFixture(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "123456") }), SessionManagerConfig{})
	p := f.connect(t)
	s := f.session(t, p)
	batch := async(func() ([]DownloadedMedia, error) {
		return s.DownloadMediaAll(f.ctx, []MediaUID{DduetMediaAttachment{MediaUID: "m", SessionUID: "s", Size: 1}}, DownloadMediaOptions{MaxTotalBytes: 5})
	})
	p.reply(t, p.read(t, "dduet.media.urls"), Object{"media": []Object{{"mediaUid": "m", "token": "jwt", "downloadUrl": f.server.URL + "/media"}}}, "")
	if r := success(t, batch)[0]; r.Data != nil || !errors.Is(r.Error, ErrMediaTooLarge) {
		t.Fatal(r)
	}
	var dst bytes.Buffer
	finished := make(chan error, 1)
	go func() { finished <- f.sm.DownloadRecordingTo(f.ctx, "r", &dst) }()
	p.reply(t, p.read(t, "call.recording.url"), Object{"url": f.server.URL + "/recording", "token": "jwt"}, "")
	if err := receive(t, finished); err != nil || dst.String() != "123456" {
		t.Fatal(dst.String(), err)
	}
}

func TestShutdownWaitsForFunction(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	if err := f.sm.OnFunctionCall("wait", func(ctx context.Context, _ *IncomingFunctionCall) error {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-release
		return ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.sm.Start(f.ctx); err != nil {
		t.Fatal(err)
	}
	p.send(t, Object{"type": "fn.in", "channel": "DDUET", "participant": "p", "id": "f", "payload": Object{"call": "wait"}})
	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatal("timed out waiting for entered")
	}
	finished := make(chan error, 1)
	go func() { finished <- f.sm.Close() }()
	select {
	case <-canceled:
	case <-f.ctx.Done():
		t.Fatal("timed out waiting for canceled")
	}
	ctx, stop := context.WithTimeout(f.ctx, 10*time.Millisecond)
	defer stop()
	if err := f.sm.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown returned before handler: %v", err)
	}
	select {
	case <-finished:
		t.Fatal("Close returned during callback")
	default:
	}
	close(release)
	if err := receive(t, finished); err != nil {
		t.Fatal(err)
	}
}

func TestRejectKeepAliveAndCompose(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	s := f.session(t, p)
	stop := s.KeepAlive(f.ctx, time.Millisecond)
	req := p.read(t, "session.open")
	stop()
	p.reply(t, req, nil, "")
	if err := f.sm.OnFunctionCall("decline", func(ctx context.Context, fn *IncomingFunctionCall) error { _, err := fn.Reject(ctx, 403); return err }); err != nil {
		t.Fatal(err)
	}
	if err := f.sm.Start(f.ctx); err != nil {
		t.Fatal(err)
	}
	p.send(t, Object{"type": "fn.in", "channel": "DDUET", "participant": "p", "id": "declined", "payload": Object{"call": "decline"}})
	reply := p.read(t, "fn.out")
	if integer(object(reply["data"])["status"]) != 403 {
		t.Fatal(reply)
	}
	p.reply(t, reply, nil, "")
	m, err := DduetCompose("caption", []UploadedMedia{{MediaUID: "m", MimeType: "image/png"}}, "peer", "conv")
	if err != nil || len(m.Parts) != 2 || m.Parts[1]["type"] != "image" {
		t.Fatal(m, err)
	}
}

func TestRecordingStatePrunedAfterCompleteListing(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	sm := f.sm
	sm.recordings.handed = map[string]bool{"old": true, "current": true}
	sm.recordings.acked = map[string]bool{"deleted": true}
	sweep := func() <-chan error {
		done := make(chan error, 1)
		go func() {
			done <- sm.listForHandler(f.ctx, func(context.Context, CallRecording) error { return errors.New("unexpected redelivery") }, RecordingOptions{ManualAck: true})
		}()
		return done
	}
	done := sweep()
	p.reply(t, p.read(t, "call.recordings.list"), Object{"recordings": []Object{recording("current")}, "nextCursor": "next"}, "")
	p.reply(t, p.read(t, "call.recordings.list"), nil, "REMOTE_ERROR")
	if err := receive(t, done); err == nil || !sm.recordings.handed["old"] {
		t.Fatal("partial listing pruned history", err)
	}
	done = sweep()
	p.reply(t, p.read(t, "call.recordings.list"), Object{"recordings": []Object{recording("current")}}, "")
	if err := receive(t, done); err != nil || len(sm.recordings.acked) != 0 || !sm.recordings.handed["current"] || len(sm.recordings.handed) != 1 {
		t.Fatal(sm.recordings, err)
	}
}

func TestFunctionPanicRemainsConfidential(t *testing.T) {
	records := make(logRecords, 4)
	f := newFixture(t, nil, SessionManagerConfig{Logger: slog.New(slog.NewJSONHandler(records, nil))})
	p := f.connect(t)
	if err := f.sm.OnFunctionCall("f", func(context.Context, *IncomingFunctionCall) error { panic("private argument") }); err != nil {
		t.Fatal(err)
	}
	if err := f.sm.Start(f.ctx); err != nil {
		t.Fatal(err)
	}
	p.send(t, Object{"type": "fn.in", "channel": "DDUET", "participant": "p", "id": "f1", "payload": Object{"call": "f", "args": Object{"secret": "private argument"}}})
	r := records.next(t)
	if r["id"] != "f1" || r["errorType"] != "string" || r["error"] != nil || r["stack"] != nil || bytes.Contains([]byte(fmt.Sprint(r)), []byte("private argument")) {
		t.Fatal("confidential function data in log")
	}
	reply := p.read(t, "fn.out")
	if integer(object(reply["data"])["status"]) != 500 {
		t.Fatal(reply)
	}
	p.reply(t, reply, nil, "")
}
