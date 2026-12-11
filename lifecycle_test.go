package agentduet

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestMutualTLSOnManagerAndHTTP(t *testing.T) {
	// The test server's localhost certificate is also the client's fixture identity.
	ca := httptest.NewTLSServer(http.NotFoundHandler())
	defer ca.Close()
	cert := ca.TLS.Certificates[0]
	der, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	if err = os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	up := websocket.Upgrader{}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.TLS.PeerCertificates) != 1 || r.Header.Get("x-api-key") != "" || r.Header.Get("Authorization") != "" || r.Header.Get("x-sdk-client") != "go/"+ProtocolVersion {
			t.Error("unexpected mTLS credentials")
		}
		if r.URL.Path == "/public/v1/sessions" {
			fmt.Fprint(w, `{"items":[]}`)
			return
		}
		c, e := up.Upgrade(w, r, nil)
		if e != nil {
			return
		}
		defer c.Close()
		var setup Object
		if c.ReadJSON(&setup) != nil {
			return
		}
		if c.WriteJSON(Object{"type": "setup.done", "smWsId": "tls"}) != nil {
			return
		}
		for {
			if _, _, e = c.ReadMessage(); e != nil {
				return
			}
		}
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAnyClientCert}
	server.StartTLS()
	defer server.Close()
	sm, err := NewSessionManager(SessionManagerConfig{BaseURL: wsURL(server.URL), CertPath: certPath, KeyPath: keyPath})
	if err != nil {
		t.Fatal(err)
	}
	defer sm.Close()
	roots := x509.NewCertPool()
	roots.AddCert(ca.Certificate())
	sm.dialer.TLSClientConfig.RootCAs = roots
	sm.httpClient.Transport.(*http.Transport).TLSClientConfig.RootCAs = roots
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	if err = sm.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = sm.ListSessions(ctx, "", 0, 0); err != nil {
		t.Fatal(err)
	}
}

func TestRequestTimeoutLeavesLinkUsable(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	req := async(func() (Object, error) {
		return f.sm.request(f.ctx, Object{"type": "session.open", "sessionId": "s", "subscriber": "ba"}, 100*time.Millisecond)
	})
	old := p.read(t, "session.open")
	err := receive(t, req).err
	if !errors.Is(err, ErrRequestTimeout) || errors.Is(err, ErrTransport) {
		t.Fatal(err)
	}
	p.reply(t, old, nil, "")
	f.session(t, p)
}
func TestFunctionExpiryFallbackAndShutdown(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	fn := func(id, name string, payload Object) {
		payload["call"] = name
		p.send(t, Object{"type": "fn.in", "id": id, "channel": "DDUET", "subscriber": "ba", "participant": "user", "payload": payload})
	}
	fn("expired", "missing", Object{"timeoutMs": 1})
	// Receiving the next event proves the expiring frame is already in the gate.
	p.send(t, Object{"type": "msg.in", "id": "barrier"})
	p.read(t, "sdk.event")
	time.Sleep(5 * time.Millisecond)
	if err := f.sm.Start(f.ctx); err != nil {
		t.Fatal(err)
	}
	p.read(t, "sdk.event")
	noFrame(t, p)
	var calls atomic.Int32
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	if err := f.sm.OnFunctionCall("fallthrough", func(ctx context.Context, call *IncomingFunctionCall) error {
		calls.Add(1)
		if _, ok := call.Remaining(); ok {
			t.Error("noninteger timeout became a deadline")
		}
		entered <- struct{}{}
		select {
		case <-ctx.Done():
		case <-release:
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	fn("same", "fallthrough", Object{"timeoutMs": "10"})
	receive(t, entered)
	fn("same", "fallthrough", Object{})
	p.send(t, Object{"type": "msg.in", "id": "barrier2"})
	p.read(t, "sdk.event")
	p.read(t, "sdk.event")
	close(release)
	fallback := p.read(t, "fn.out")
	if integer(object(fallback["data"])["status"]) != 500 || calls.Load() != 1 {
		t.Fatal(fallback, calls.Load())
	}
	p.reply(t, fallback, nil, "")
	shutdown := make(chan error, 1)
	if err := f.sm.OnFunctionCall("shutdown", func(ctx context.Context, _ *IncomingFunctionCall) error {
		f.sm.Shutdown(ctx)
		shutdown <- ctx.Err()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	fn("shutdown", "shutdown", Object{})
	if err := receive(t, shutdown); err != nil {
		t.Fatal("shutdown canceled its own function handler", err)
	}
}
func TestGateOverflowReportsOldestMessage(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	p.send(t, Object{"type": "msg.in", "id": "oldest"})
	p.read(t, "sdk.event")
	// Call announcements share the 1000-frame gate and do not generate telemetry.
	for i := 0; i < 1000; i++ {
		p.send(t, Object{"type": "call.notify", "txnUuid": fmt.Sprint(i)})
	}
	d := p.read(t, "sdk.event")
	if d["ref"] != "oldest" || object(d["attrs"])["reason"] != "buffer_overflow" {
		t.Fatal(d)
	}
}
func TestExpiredTokenRejectionRetries(t *testing.T) {
	var attempts atomic.Int32
	up := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer expired" {
			http.Error(w, "expired", http.StatusUnauthorized)
			return
		}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		var setup Object
		if c.ReadJSON(&setup) != nil {
			return
		}
		c.WriteJSON(Object{"type": "setup.done", "smWsId": "fresh"})
		for {
			if _, _, err = c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	sm, err := NewSessionManager(SessionManagerConfig{BaseURL: wsURL(server.URL), TokenProvider: func(context.Context) (string, error) {
		if attempts.Add(1) == 1 {
			return "expired", nil
		}
		return "fresh", nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer sm.Close()
	sm.SetNextReconnectWindow(0)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	running := make(chan error, 1)
	go func() { running <- sm.Run(ctx) }()
	for sm.ID() != "fresh" && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if attempts.Load() != 2 || sm.FatalError() != nil {
		t.Fatal("401 was treated as terminal")
	}
	sm.Close()
	if err = receive(t, running); err != nil {
		t.Fatal(err)
	}
}

func TestHandshakeRefusalsBackoffAndRevocation(t *testing.T) {
	var mode, attempts atomic.Int32 // 0: 401(5th=503), 1: 429+Retry-After, 2: 1008(empty), 3: 1008(reason), 4: 11x401->ok
	var activeSM atomic.Pointer[SessionManager]
	up := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/public/v1/sessions" {
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusTooManyRequests)
			fmt.Fprint(w, `{"code":"FAILED_AUTH_LIMITED","message":"slow down"}`)
			return
		}
		if cur := activeSM.Load(); cur != nil {
			cur.SetNextReconnectWindow(0)
		}
		n := attempts.Add(1)
		switch mode.Load() {
		case 0:
			if n == 5 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusUnauthorized)
			fmt.Fprint(w, "bad key")
			return
		case 1:
			if n == 1 {
				w.Header().Set("Retry-After", "0.08")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
		case 4:
			if n <= 11 {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
		}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		var setup Object
		if c.ReadJSON(&setup) != nil || c.WriteJSON(Object{"type": "setup.done", "smWsId": fmt.Sprintf("c%d", n)}) != nil {
			return
		}
		if m := mode.Load(); m == 2 && n == 1 || m == 3 {
			reason := ""
			if m == 3 {
				reason = "api key revoked"
			}
			_ = c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, reason), time.Now().Add(time.Second))
			return
		}
		for _, _, err = c.ReadMessage(); err == nil; _, _, err = c.ReadMessage() {
		}
	}))
	defer server.Close()
	if _, err := NewSessionManager(SessionManagerConfig{BaseURL: wsURL(server.URL), TokenProvider: func(context.Context) (string, error) { return "t", nil }, RetryRejectedAPIKey: true}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatal("accepted RetryRejectedAPIKey outside API-key mode", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	runUntil := func(cfg SessionManagerConfig, wantID string) time.Duration {
		t.Helper()
		attempts.Store(0)
		sm, _ := NewSessionManager(cfg)
		defer sm.Close()
		activeSM.Store(sm)
		start := time.Now()
		go func() { _ = sm.Run(ctx) }()
		for sm.ID() != wantID && ctx.Err() == nil {
			time.Sleep(time.Millisecond)
		}
		if sm.ID() != wantID {
			t.Fatalf("wanted id %q, got %q", wantID, sm.ID())
		}
		return time.Since(start)
	}
	sm, _ := NewSessionManager(SessionManagerConfig{BaseURL: wsURL(server.URL), APIKey: "k", ConnectorUUID: "c"})
	var se *SDKError
	if _, err := sm.ListSessions(ctx, "", 0, 0); !errors.Is(err, ErrFailedAuthLimited) || !errors.Is(err, ErrAuthentication) || !errors.As(err, &se) || se.RetryAfter == nil || *se.RetryAfter != 7*time.Second {
		t.Fatal(err)
	}
	if err := sm.Connect(ctx); !errors.Is(err, ErrHandshakeRejected) || !errors.Is(err, ErrTransport) || !errors.As(err, &se) || se.StatusCode != 401 {
		t.Fatal(err)
	}
	attempts.Store(0)
	activeSM.Store(sm)
	if err := sm.Run(ctx); !errors.Is(err, ErrHandshakeRejected) || !errors.Is(sm.FatalError(), ErrHandshakeRejected) || attempts.Load() != 11 {
		t.Fatalf("err=%v fatal=%v attempts=%d", err, sm.FatalError(), attempts.Load())
	}
	mode.Store(4)
	runUntil(SessionManagerConfig{BaseURL: wsURL(server.URL), APIKey: "k", ConnectorUUID: "c", RetryRejectedAPIKey: true}, "c12")
	mode.Store(1)
	if elapsed := runUntil(SessionManagerConfig{BaseURL: wsURL(server.URL), APIKey: "k", ConnectorUUID: "c"}, "c2"); elapsed < 70*time.Millisecond {
		t.Fatalf("Retry-After not honored: %v", elapsed)
	}
	mode.Store(2)
	runUntil(SessionManagerConfig{BaseURL: wsURL(server.URL), APIKey: "k", ConnectorUUID: "c"}, "c2")
	mode.Store(3)
	attempts.Store(0)
	smRevoked, _ := NewSessionManager(SessionManagerConfig{BaseURL: wsURL(server.URL), TokenProvider: func(context.Context) (string, error) { return "t", nil }})
	defer smRevoked.Close()
	activeSM.Store(smRevoked)
	if err := smRevoked.Run(ctx); !errors.Is(err, ErrAccessRevoked) || !errors.Is(err, ErrAuthentication) || !errors.As(err, &se) || se.CloseCode != 1008 || se.Reason != "api key revoked" || !errors.Is(smRevoked.FatalError(), ErrAccessRevoked) {
		t.Fatalf("revocation: %v (fatal=%v)", err, smRevoked.FatalError())
	}
}

func TestParseRetryAfterAndResetRules(t *testing.T) {
	for _, tt := range []struct {
		raw  string
		want *time.Duration
	}{
		{"", nil},
		{"-1", nil},
		{"NaN", nil},
		{"Inf", nil},
		{"Wed, 21 Oct 2026 07:28:00 GMT", nil},
		{"0", new(time.Duration(0))},
		{"1.5", new(1500 * time.Millisecond)},
	} {
		got := parseRetryAfter(tt.raw)
		if (got == nil) != (tt.want == nil) || (got != nil && *got != *tt.want) {
			t.Fatalf("parseRetryAfter(%q) = %v, want %v", tt.raw, got, tt.want)
		}
	}
	// Completed connect (setup.done) resets the 401 counter; 503 honors Retry-After (one-shot); 500 ignores it.
	var scenario, attempts atomic.Int32
	var activeSM atomic.Pointer[SessionManager]
	var timestamps [4]time.Time
	up := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cur := activeSM.Load(); cur != nil {
			cur.SetNextReconnectWindow(0)
		}
		n := attempts.Add(1)
		switch scenario.Load() {
		case 0: // 5x 401 -> setup.done (then drop) -> 5x 401 -> setup.done (total 10 401s, NOT terminal)
			if n <= 5 || (n >= 7 && n <= 11) {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
		case 1: // 503 with Retry-After 0.08s -> 500 with Retry-After 5s (ignored) -> ok
			if n <= 3 {
				timestamps[n-1] = time.Now()
			}
			if n == 1 {
				w.Header().Set("Retry-After", "0.08")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if n == 2 {
				w.Header().Set("Retry-After", "5")
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
		}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		var setup Object
		if c.ReadJSON(&setup) != nil || c.WriteJSON(Object{"type": "setup.done", "smWsId": fmt.Sprintf("s%d", n)}) != nil {
			return
		}
		if scenario.Load() == 0 && n == 6 {
			return // drop right after first completed connect
		}
		for _, _, err = c.ReadMessage(); err == nil; _, _, err = c.ReadMessage() {
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sm, _ := NewSessionManager(SessionManagerConfig{BaseURL: wsURL(server.URL), APIKey: "k", ConnectorUUID: "c"})
	defer sm.Close()
	activeSM.Store(sm)
	go func() { _ = sm.Run(ctx) }()
	for sm.ID() != "s12" && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if sm.ID() != "s12" || sm.FatalError() != nil {
		t.Fatalf("setup.done did not reset 401 count: id=%q fatal=%v", sm.ID(), sm.FatalError())
	}
	sm.Close()
	scenario.Store(1)
	attempts.Store(0)
	sm2, _ := NewSessionManager(SessionManagerConfig{BaseURL: wsURL(server.URL), APIKey: "k", ConnectorUUID: "c"})
	defer sm2.Close()
	activeSM.Store(sm2)
	go func() { _ = sm2.Run(ctx) }()
	for sm2.ID() != "s3" && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if sm2.ID() != "s3" {
		t.Fatal("did not recover after 503 + 500")
	}
	if firstGap := timestamps[1].Sub(timestamps[0]); firstGap < 70*time.Millisecond {
		t.Fatalf("503 Retry-After not honored: %v", firstGap)
	}
	if secondGap := timestamps[2].Sub(timestamps[1]); secondGap > 500*time.Millisecond {
		t.Fatalf("500 Retry-After should be ignored and 503 Retry-After is one-shot: %v", secondGap)
	}
}
