//go:build wiretiming

package agentduet

import (
	"testing"
	"time"
)

// Exercise the real v1.1.0b11 response deadlines, including the socket reader and
// correlation table. These take wall-clock time and run separately from the fast suite.
func TestSlowDDUETConversationCreation(t *testing.T) {
	t.Parallel()
	f := fixtureWithTimeout(t, nil, SessionManagerConfig{}, time.Minute)
	p := f.connect(t)
	session := f.session(t, p)
	created := async(func() (*Call, error) { return session.MakeCall(f.ctx, Dduet("user")) })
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
	c := f.testCall(t, Agent, CallAudioConfig{})
	answered := async(func() (CommandResult, error) { return c.Dial(f.ctx, 5) })
	p := receive(t, f.voices)
	req := p.command(t, "call.dial")
	// 32 seconds exceeds the older five-second grace and fits the new 35-second wait.
	time.Sleep(32 * time.Second)
	p.commandResponse(t, req, "")
	if !success(t, answered).Success || c.State() != Live {
		t.Fatal(c.State())
	}
}
