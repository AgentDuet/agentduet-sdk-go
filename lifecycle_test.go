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
		if len(r.TLS.PeerCertificates) != 1 || r.Header.Get("x-api-key") != "" || r.Header.Get("Authorization") != "" || r.Header.Get("x-sdk-client") != "go/"+SDKVersion {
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
