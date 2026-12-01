# AgentDuet Go SDK

A Go 1.24+ client for the AgentDuet v1.1.0b11 wire protocol. The package name is `agentduet` and its module path is `github.com/AgentDuet/agentduet-golang-sdk`. The SDK covers the session manager, HTTP session listing, per-call voice sockets, and the optional model adapter interface.

## Install

Use a GitHub account with read access to this private repository. In a consuming Go module, include the SDK in your private module patterns and fetch the default branch.

```sh
export GOPRIVATE="${GOPRIVATE:+${GOPRIVATE},}github.com/AgentDuet/agentduet-golang-sdk"
go get github.com/AgentDuet/agentduet-golang-sdk@main
```

## Receive and reply to a DDUET message

The example registers a handler before starting delivery. It uses the incoming conversation for the reply and derives a stable outbound message ID from the incoming ID, so redelivery of the same message uses the same send key.

```go
package main

import (
    "context"
    "errors"
    "fmt"
    "log"
    "os"
    "os/signal"

    "github.com/AgentDuet/agentduet-golang-sdk"
)

func main() {
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
    defer stop()

    sm, err := agentduet.NewSessionManager(agentduet.SessionManagerConfig{
        APIKey:        os.Getenv("AGENTDUET_API_KEY"),
        ConnectorUUID: os.Getenv("AGENTDUET_CONNECTOR_UUID"),
    })
    if err != nil {
        log.Fatal(err)
    }
    defer sm.Disconnect()

    sm.OnIncomingMessage(func(ctx context.Context, m agentduet.IncomingMessage) error {
        d := m.Dduet()
        if d == nil || d.UserUID == d.BAUID {
            return nil
        }
        id := m.SessionID
        if id == "" {
            id = agentduet.NewSessionID()
        }
        session, err := sm.OpenSession(ctx, id, m.SubscriberID, m.FromAddress)
        if err != nil {
            return err
        }
        opts := agentduet.SendMessageOptions{ClientMsgID: m.ID}
        if m.Conversation != "" {
            opts.Conversation = &m.Conversation
        }
        reply := agentduet.DduetText("Message received.", m.FromAddress.Value, d.SessionUID)
        result, err := session.SendMessage(ctx, reply, opts)
        if err != nil {
            return err
        }
        if !result.Success {
            return fmt.Errorf("reply refused with %s", result.ErrorCode)
        }
        return nil
    })

    if err := sm.RunForever(ctx); err != nil && !errors.Is(err, context.Canceled) {
        log.Print(err)
    }
}
```

## Connections and errors

- Configure one authentication mode with `APIKey` and `ConnectorUUID`, `CertPath` and `KeyPath`, or a `TokenProvider`. The SDK calls the provider before each connection attempt and authenticated HTTP request. A provider failure stops the reconnect loop and is available through `FatalError()`.
- `Connect(ctx)` waits for the setup handshake. `Start(ctx)` opens the delivery gate and returns. `RunForever(ctx)` opens the gate and waits for shutdown or a terminal error. Use `Disconnect()` to stop a manager started with `Start`. Established calls have their own sockets.
- Use `errors.Is` for SDK errors such as `ErrNotSubscribed` and `ErrQuotaExceeded`. Use `errors.As` with `*agentduet.SDKError` for the wire code, structured detail, HTTP status, and retry delay. Messaging, handover, and function answers return server refusals in the result's `Success`, `ErrorCode`, and `ErrorContent` fields.
- Times received from the server are Unix milliseconds. Local timeouts and retry delays use `time.Duration`. An empty optional ID means the server supplied no value. Use a context deadline to shorten an operation's default wait.

## Calls and media

`Session.ProcessCall` claims a notification. Use `Answer` for either incoming or subscriber-originated notifications. For a new outbound call, use `Session.MakeCall` followed by `Call.Dial`. A successful dial response means the destination answered. `Call.Conversation()` gives the conversation returned by the server or supplied by the application. A DDUET call that needs a conversation waits up to 45 seconds for creation.

`Call.SendAudio` accepts mono signed 16-bit little-endian PCM. It copies the samples into a bounded buffer and returns `ErrBufferFull` on backpressure. The sender frames and drains that buffer as the server grants credit. Read the caller and callee separately through `AudioStream()`. Use `ClearSendAudioBuffer` to flush local and server playback. A new call can be handed to another process with `ToJSON` and `CallFromJSON`. The handoff contains the voice bearer token and needs confidential transport.

`Session.DownloadMediaAll` takes the attachments from `IncomingMessage.Dduet().Attachments()` and returns results in input order. `Session.UploadMedia` returns an `UploadedMedia` that can be attached to a message with `DduetCompose`.

## Functions, recordings, and model adapters

- Register DDUET functions with `OnFunctionCall`. Claim a function with `Session.ProcessFunctionCall` before performing its work, then call `Session.SendFunctionResult`. Use `IncomingFunctionCall.Reject` to decline it without opening a session.
- Register a recording handler with `OnCallRecording`. By default, a successful handler return acknowledges and deletes that recording. Pass `false` for manual acknowledgement, then call `AckCallRecordings` after the application has stored the file. Listing and downloading alone preserve the recording.
- Implement `VoiceModel` and `ModelSession` to connect a voice model. `VoiceAgent.Serve` handles inbound calls. `VoiceAgent.PlaceCall` schedules an outbound call on the serving connection. `VoiceAgent.Dial` runs one outbound call on a dedicated manager.

## Verify

```sh
go test -race ./...
go vet ./...
```

The tests use local WebSocket and HTTP servers. They exercise the actual frames without an AgentDuet account.

Run `go test -tags wiretiming -run 'TestSlowDDUET|TestLateVoice' ./...` to exercise the v1.1.0b11 deadlines with real 32-second response delays.
