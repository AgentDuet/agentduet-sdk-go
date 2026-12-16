# AgentDuet Go SDK

Build agents that meet customers on the phone, WhatsApp, and DDUET. Answer and place calls, stream audio to and from your model, and continue a conversation through messages. This module provides the Go client for the AgentDuet v1.2.0b2 protocol.

## Features

- **Voice and messaging:** Handle incoming calls and WhatsApp or DDUET messages through one connector. Place outbound calls and send replies from a subscriber session.
- **Real-time audio:** Stream mono PCM in both directions with flow control. Clear queued playback when the caller interrupts.
- **Bring your own model:** Use raw audio or implement `VoiceModel` and `ModelSession` for `VoiceAgent`. Model provider adapters are supplied by your application; none are bundled with this module.
- **Live call controls:** Answer, dial, monitor with `Spy`, whisper, barge, send keypad tones with `SendDTMF`, and disconnect through the call API.
- **Reliable connections:** Heartbeats, automatic reconnect, and structured SDK errors.
- **Flexible authentication:** API key and connector UUID, mTLS client certificates, or an application token provider.
- **Operational tools:** Configure event routing, declare recurring cron and one-shot timer scheduled tasks, transfer a call between processes, handle media attachments and recordings, and list sessions.

## Installation

Requires Go 1.26 or newer. In your own Go module, run:

```sh
go get github.com/AgentDuet/agentduet-sdk-go@latest
```

Import path: `github.com/AgentDuet/agentduet-sdk-go`; package name: `agentduet`. The Go module is versioned independently of the `v1.2.0b2` protocol it currently implements. For reproducible builds, pin a released Go module version in your application's `go.mod`.

## Quick start: answer a call

Create an API key and connector UUID at [agentduet.com](https://agentduet.com), configure an incoming phone number to route to your connector, and set `AGENTDUET_API_KEY` and `AGENTDUET_CONNECTOR_UUID` in your environment. Keep these credentials out of source control.

Incoming events arrive at the connector. Each notification identifies a subscriber and a participant. Open a `Session` for the subscriber, then claim the call with `ProcessCall`. Reuse a session ID to continue an existing conversation or generate a new one with `NewSessionID`.

Save the Go example below as `main.go` in your application module (outside the SDK repository). If you are starting a new application, initialize its module and install the SDK first:

```sh
mkdir agentduet-example
cd agentduet-example
go mod init example.com/agentduet-example
go get github.com/AgentDuet/agentduet-sdk-go@latest
```

After saving `main.go`, replace the placeholders with your credentials and run these commands from the application directory in a macOS or Linux shell:

```sh
export AGENTDUET_API_KEY="your-api-key"
export AGENTDUET_CONNECTOR_UUID="your-connector-uuid"
go run .
```

When the application logs `Waiting for calls`, call your configured number. The example echoes the caller's audio until the call ends. Press Ctrl+C to stop the application. Keep real credentials out of committed files and shared terminal output.

```go
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"

	"github.com/AgentDuet/agentduet-sdk-go"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	sm, err := agentduet.NewSessionManager(agentduet.SessionManagerConfig{
		APIKey:        os.Getenv("AGENTDUET_API_KEY"),
		ConnectorUUID: os.Getenv("AGENTDUET_CONNECTOR_UUID"),
		CallAudio:     agentduet.CallAudioConfig{SampleRate: 16000},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer sm.Close()

	sm.OnIncomingCall(func(ctx context.Context, n agentduet.IncomingCallNotification) error {
		if n.Network() != agentduet.NetworkTelco {
			return nil
		}
		if err := echoCall(ctx, sm, n); err != nil && ctx.Err() == nil && !errors.Is(err, agentduet.ErrCallClosed) {
			return err
		}
		return nil
	})

	log.Print("Waiting for calls")
	if err := sm.Run(ctx); err != nil && ctx.Err() == nil {
		log.Print(err)
	}
}

func echoCall(ctx context.Context, sm *agentduet.SessionManager, n agentduet.IncomingCallNotification) error {
	id := n.SessionID
	if id == "" {
		id = agentduet.NewSessionID()
	}
	session, err := sm.OpenSession(ctx, id, n.SubscriberID, nil)
	if err != nil {
		return err
	}
	call, err := session.ProcessCall(ctx, n)
	if err != nil {
		return err
	}
	defer call.Close(context.Background())
	if _, err := call.Answer(ctx); err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case pcm, ok := <-call.Caller().AudioStream():
			if !ok {
				return nil
			}
			if err := call.SendAudio(ctx, pcm); err != nil && !errors.Is(err, agentduet.ErrBufferFull) {
				return err
			}
		}
	}
}
```

`SendAudio` accepts mono signed 16-bit little-endian PCM. Configure a supported sample rate of 8000, 16000, or 24000 Hz to match your audio pipeline. `ErrBufferFull` means the bounded playback buffer is full; this example drops that chunk. Use `ClearSendAudioBuffer` to stop queued playback during an interruption.

## Choose a flow

- **Messages:** Register `OnIncomingMessage` on the manager. Open a session using `IncomingMessage.SessionID` (or a new ID) and `SubscriberID`, then call `Session.SendMessage` with `SendWAMessage` or `DduetText`/`DduetCompose`. Inspect `SendMessageResult.Success` and `ErrorCode`: a server refusal can return a result without a Go error.
- **Outbound calls:** Open a session, call `Session.MakeCall` with an address such as `agentduet.Telco("+15551234567")`, then call `Call.Dial`. A successful dial response means the destination answered.
- **Model integration:** Implement `VoiceModel.Open` and the `ModelSession` methods, then pass the model to `VoiceAgent.Serve` for inbound calls. Like Python's `VoiceAgent.serve`, it ignores subscriber-originated outgoing call announcements. `VoiceAgent.Dial` handles one outbound call on a dedicated manager; `PlaceCall` schedules one on an active serving manager. Use `SessionManager.OnOutgoingCall` for custom handling of subscriber-originated calls. The model session emits `AudioOut`, `Interrupted`, `ToolCall`, `TranscriptDelta`, and `Usage` events.
- **Routing:** Use `SessionManager.SetupTriggerConditions` to select the calls and messages delivered to the connector. A sent configuration replaces the connector's current routing configuration, so include all desired conditions.
- **Scheduled tasks:** Register recurring `cron` tasks with `OnScheduled`, one-shot `timer` tasks with `OnTimer`, and missed-fire handlers with `OnScheduleNotice`. Arm or cancel timers with `SessionManager.Schedule().Set` and `Cancel`. Adopt a fire's session slot via `OpenSession` using `fire.SessionID` (or `NewSessionID`) and `&fire.FromAddress` (`NetworkSchedule`).
- **Media and recordings:** Use `Session.UploadMedia` and `DownloadMediaAll` for DDUET attachments. Register `OnCallRecording` to process recordings. By default, a successful handler return acknowledges and deletes the recording; use `RecordingOptions{ManualAck: true}` for manual acknowledgement and call `AckCallRecordings` after durable storage.

Media downloads enforce a shared batch budget of 64 MiB by default, configurable through `DownloadMediaOptions.MaxTotalBytes`. Each attachment with a positive declared size is additionally limited to that size plus 64 KiB, capped at the batch limit. Missing or zero sizes use the batch limit. Limits apply to received bytes, including chunked responses. Size violations return `ErrMediaTooLarge`; failed downloads discard partial data and release its budget. `DownloadMediaAll` reports download failures per item, while a declared total exceeding the budget fails the batch before downloading.

## Connections, errors, and security

Configure exactly one authentication mode in `SessionManagerConfig`: API key plus connector UUID, certificate plus key paths for mTLS, or `TokenProvider`. A provider is called before each connection attempt and authenticated HTTP request. Keep tokens and certificates private.

`Connect(ctx)` waits for setup; `Start(ctx)` starts delivery and returns; `Run(ctx)` starts delivery and waits for shutdown or a terminal error. Call `Close()` when stopping a manager started with `Start`. Use `FatalError()` to inspect a terminal failure (`ErrTokenProvider`, `ErrAccessRevoked` on close `1008` with a reason, 10 consecutive API-key HTTP `401` refusals unless `RetryRejectedAPIKey` is set, or a refused `schedule.declare`). Handshake refusals surface `ErrHandshakeRejected` with `StatusCode` and `RetryAfter`; HTTP `429` `FAILED_AUTH_LIMITED` surfaces `ErrFailedAuthLimited`.

Use `errors.Is` for SDK errors and `errors.As` with `*agentduet.SDKError` to inspect a wire code, detail, HTTP status, or retry delay. Server timestamps use `time.Time` and durations use `time.Duration`. Use context deadlines to limit waits.

Set `SessionManagerConfig.Logger` to route SDK diagnostics to your own `slog.Logger`. For message delivery telemetry, `msg.done.attrs.error` uses the innermost named Go error type and the full error message. Plain and generically wrapped errors use the prefix `error: `. Function handler diagnostics include only identifying metadata and the error type.

Voice commands return a `CommandResult` with the server response. A refusal also returns an `*SDKError` so applications can inspect the failure with `errors.Is` or `errors.As`. `Call.SendDTMF` validates `digits` locally (1 to 32 of `0-9`, `*`, `#`, `A-D`) and never logs them.

`Call.ToJSON` and `CallFromJSON` support moving a call to another process. The serialized value includes a voice bearer token: transfer and store it only through confidential channels, and do not log it.

## Documentation and support

- [Go package reference](https://pkg.go.dev/github.com/AgentDuet/agentduet-sdk-go) (available after the public module is indexed)
- [AgentDuet documentation](https://docs.agentduet.com/)
- [Report an issue](https://github.com/AgentDuet/agentduet-sdk-go/issues)

To run the local protocol tests:

```sh
go test ./...
```

The tests use local WebSocket and HTTP servers and do not require an AgentDuet account.

## License

This SDK is licensed under [Apache-2.0](LICENSE).
