package agentduet_test

import (
	"context"
	"fmt"

	"github.com/AgentDuet/agentduet-golang-sdk"
)

func ExampleSessionManager_OnIncomingCall() {
	sm, err := agentduet.NewSessionManager(agentduet.SessionManagerConfig{APIKey: "example", ConnectorUUID: "example"})
	if err != nil {
		panic(err)
	}
	defer sm.Close()
	sm.OnIncomingCall(func(ctx context.Context, n agentduet.IncomingCallNotification) error {
		if n.Network() != agentduet.NetworkTelco {
			return nil
		}
		id := n.SessionID
		if id == "" {
			id = agentduet.NewSessionID()
		}
		s, err := sm.OpenSession(ctx, id, n.SubscriberID, nil)
		if err != nil {
			return err
		}
		call, err := s.ProcessCall(ctx, n)
		if err != nil {
			return err
		}
		_, err = call.Answer(ctx)
		return err
	})
	fmt.Println("Registered telephone call handler")
	// Output: Registered telephone call handler
}
