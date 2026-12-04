package agentduet

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// RFC 6455 allows unsolicited pongs. A peer that sends some just before the reply to a ping
// must not make the heartbeat drop that reply and close a healthy connection.
func TestHeartbeatSurvivesUnsolicitedPongs(t *testing.T) {
	t.Parallel()
	up := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		c.SetPingHandler(func(data string) error {
			deadline := time.Now().Add(time.Second)
			for _, p := range []string{"unsolicited-1", "unsolicited-2", data} {
				if err := c.WriteControl(websocket.PongMessage, []byte(p), deadline); err != nil {
					return err
				}
			}
			return nil
		})
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	s := newSocket(conn)
	defer s.close()
	s.heartbeat(20*time.Millisecond, 500*time.Millisecond)
	go func() { // control frames are handled while reading
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	select {
	case <-s.done:
		t.Fatal("heartbeat closed a healthy connection: the reply to a ping was dropped")
	case <-time.After(time.Second): // about 50 pings, each preceded by two unsolicited pongs
	}
}
