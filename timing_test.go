//go:build wiretiming

package agentduet

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Exercise the real v1.1.0b11 response deadlines, including the socket reader and
// correlation table. These take wall-clock time and run separately from the fast suite.
func TestSlowDDUETConversationCreation(t *testing.T) {
	t.Parallel()
	f := fixtureWithTimeout(t, nil, SessionManagerConfig{}, time.Minute)
	p := f.connect(t)
	session := f.session(t, p)
	created := async(func() (*Call, error) { return session.MakeCall(f.ctx, Dduet("user"), MakeCallOptions{}) })
	req := p.read(t, "session.create_call")
	time.Sleep(32 * time.Second)
	p.reply(t, req, Object{"callId": "late", "url": wsURL(f.server.URL) + "/voice", "token": "jwt", "conversation": "minted"}, "")
	if c := success(t, created); c.Conversation() != "minted" {
		t.Fatal(c.Conversation())
	}
}
func TestLateVoiceResponseAfterServerDeadline(t *testing.T) {
	t.Parallel()
	f := fixtureWithTimeout(t, nil, SessionManagerConfig{}, time.Minute)
	c := f.testCall(t, OriginAgent, CallAudioConfig{})
	answered := async(func() (CommandResult, error) { return c.Dial(f.ctx, 5*time.Second) })
	p := receive(t, f.voices)
	req := p.command(t, "call.dial")
	// 32 seconds exceeds the older five-second grace and fits the new 35-second wait.
	time.Sleep(32 * time.Second)
	p.commandResponse(t, req, "")
	if !success(t, answered).Success || c.State() != CallStateLive {
		t.Fatal(c.State())
	}
}

// The first peer suppresses pongs. Only the heartbeat deadline can initiate reconnect.
func TestMissingPongReconnects(t *testing.T) {
	t.Parallel()
	var connections atomic.Int32
	up := websocket.Upgrader{}
	pingAt := make(chan time.Time, 1)
	reconnected := make(chan time.Time, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		attempt := connections.Add(1)
		if attempt == 1 {
			c.SetPingHandler(func(string) error { pingAt <- time.Now(); return nil })
		}
		var setup Object
		if c.ReadJSON(&setup) != nil {
			return
		}
		if c.WriteJSON(Object{"type": "setup.done", "smWsId": "heartbeat"}) != nil {
			return
		}
		if attempt == 2 {
			reconnected <- time.Now()
		}
		for {
			if _, _, err = c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	sm, err := NewSessionManager(SessionManagerConfig{BaseURL: wsURL(server.URL), APIKey: "key", ConnectorUUID: "id"})
	if err != nil {
		t.Fatal(err)
	}
	defer sm.Close()
	sm.SetNextReconnectWindow(0)
	ctx, cancel := context.WithTimeout(context.Background(), 24*time.Second)
	defer cancel()
	if err := sm.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
		t.Fatal("ping never arrived")
	case at := <-pingAt:
		select {
		case <-ctx.Done():
			t.Fatal("manager did not reconnect after missed pong")
		case next := <-reconnected:
			if elapsed := next.Sub(at); elapsed < 4*time.Second || elapsed > 7*time.Second {
				t.Fatalf("reconnected %s after ping", elapsed)
			}
		}
	}
}
