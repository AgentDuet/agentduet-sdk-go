# AgentDuet Go SDK

Build agents that answer phone and WhatsApp calls, exchange messages, and stream audio to your AI model. Use one subscriber session to carry voice and text through a conversation. Handle DDUET chat, media, and function calls through the same connector.

This README covers **Go SDK v0.1.0**, which implements the **AgentDuet 1.2.0b2 protocol**. The module and protocol have independent versions.

Server timing, retention, and quota figures below follow the [AgentDuet Python 1.2.0b2 documentation](https://pypi.org/project/agentduet/1.2.0b2/). Go-specific API behavior and client limits are described separately. Server features require the corresponding server support noted below.

## Features

- **Voice and messaging:** Receive and place calls. Send and receive WhatsApp and DDUET messages.
- **Real-time audio:** Read isolated caller and callee streams. Send PCM audio with flow control and interrupt queued playback.
- **Your choice of model:** Use the audio API directly or implement the interfaces used by `VoiceAgent`.
- **Live call assistance:** Listen, whisper to the subscriber, speak to both parties, or send keypad tones.
- **Authentication:** Use an API key and connector UUID, mTLS certificates, or a token provider.
- **Connection recovery:** The control connection has heartbeats, automatic reconnect, and structured errors.
- **Routing and automation:** Configure notification routing, cron tasks, one-shot timers, and missed-fire handling.
- **Operational APIs:** Transfer an unopened call between processes, inspect sessions, process attachments, and archive recordings.

The Go module does not bundle AI provider adapters. Provider integration tutorials and use cases in the documentation currently use Python. The Go interfaces below are available for your own adapter implementations.

## Installation

Requires **Go 1.26 or newer**. Create an application module outside the SDK repository:

```sh
mkdir agentduet-example
cd agentduet-example
go mod init example.com/agentduet-example
go get github.com/AgentDuet/agentduet-sdk-go@v0.1.0
```

The import path is `github.com/AgentDuet/agentduet-sdk-go`. Its package name is `agentduet`. Pin the module version for reproducible builds; use `@latest` when deliberately upgrading.

## Quick Start

Create an API key and connector UUID at [agentduet.com](https://agentduet.com). Configure your phone number to route incoming calls to that connector.

Set credentials in your local environment:

```sh
export AGENTDUET_API_KEY="your-api-key"
export AGENTDUET_CONNECTOR_UUID="your-connector-uuid"
```

A **connector** identifies your agent's connection to AgentDuet. Incoming notifications arrive on its `SessionManager`. Each notification names a **subscriber**, the identity you act for, and a **participant**, the other party. Open a `Session` for the notification's subscriber before claiming a call or sending a message. The subscriber ID is not the connector UUID.

Reuse the notification's `SessionID` when present. Generate a new ID when it is absent. Creating a new session for every event can consume extra concurrent-session slots.

### Answer a call

Save this complete program as `main.go`. It answers TELCO calls and echoes the caller's audio. It demonstrates the transport; it does not call an AI provider.

```go
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"sync"
	"time"

	"github.com/AgentDuet/agentduet-sdk-go"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	sm, err := agentduet.NewSessionManager(agentduet.SessionManagerConfig{
		APIKey:        os.Getenv("AGENTDUET_API_KEY"),
		ConnectorUUID: os.Getenv("AGENTDUET_CONNECTOR_UUID"),
		CallAudio:     agentduet.CallAudioConfig{SampleRate: 16000},
	})
	if err != nil {
		return err
	}
	defer sm.Close()

	// Call callbacks run concurrently. Track accepted work for graceful shutdown.
	var mu sync.Mutex
	var calls sync.WaitGroup
	stopping := false
	sm.OnIncomingCall(func(ctx context.Context, n agentduet.IncomingCallNotification) error {
		mu.Lock()
		if stopping || ctx.Err() != nil || n.Network() != agentduet.NetworkTelco {
			mu.Unlock()
			return nil
		}
		calls.Add(1)
		mu.Unlock()
		defer calls.Done()
		err := echoCall(ctx, sm, n)
		if ctx.Err() != nil || errors.Is(err, agentduet.ErrCallClosed) {
			return nil
		}
		return err
	})

	if err := sm.Connect(ctx); err != nil {
		return err
	}
	log.Print("Connected. Waiting for calls; press Ctrl+C to stop.")
	err = sm.Run(ctx)
	mu.Lock()
	stopping = true
	mu.Unlock()
	calls.Wait()
	if ctx.Err() != nil {
		return nil
	}
	return err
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
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = call.Close(cleanup)
	}()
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

Run it with `go run .`, then call the configured number. This echo example drops a chunk if its playback buffer fills. In a model bridge, choose an explicit policy for throttling or dropping audio.

A notification can be delayed by up to 15 seconds while the connector is at capacity or its bound session has a live call. The claim window starts when the notification is emitted, rather than when the original call began.

**Claim first.** A call notification has a 10-second claim window. Call `ProcessCall` before slow model initialization or application work. A late or competing claim can return `ErrCallNotFound`. Unclaimed calls follow the connector's fallback policy.

The remaining Go blocks are helper functions or declarations to add to your application. Import `agentduet` using the path above and the standard-library packages referenced by each block. Register handlers before `Run` or `Start`. Functions that perform operations expect a connected manager; registration functions only install callbacks.

### Reply to a WhatsApp message

Filter messages by network so a handler does not reply through the wrong channel. WhatsApp's recipient belongs in the payload's **`to`** field. `Payload` retains the channel's webhook body; inspect its message type before applying application-specific reply rules.

```go
func registerWhatsApp(sm *agentduet.SessionManager) {
	sm.OnIncomingMessage(func(ctx context.Context, msg agentduet.IncomingMessage) error {
		if msg.Network() != agentduet.NetworkWhatsApp {
			return nil
		}
		id := msg.SessionID
		if id == "" {
			id = agentduet.NewSessionID()
		}
		session, err := sm.OpenSession(ctx, id, msg.SubscriberID, nil)
		if err != nil {
			return err
		}
		opts := agentduet.SendMessageOptions{ClientMsgID: "reply:" + msg.ID}
		if msg.Conversation != "" {
			opts.Conversation = &msg.Conversation
		}
		result, err := session.SendMessage(ctx, agentduet.SendWAMessage{
			APIVersion: "v23.0",
			Data: agentduet.Object{
				"messaging_product": "whatsapp",
				"type":              "text",
				"to":                msg.FromAddress.Value,
				"text":              agentduet.Object{"body": "Thanks, we got your message!"},
			},
		}, opts)
		if err != nil {
			return err
		}
		if !result.Success {
			return fmt.Errorf("WhatsApp send refused: %s", result.ErrorCode)
		}
		return nil
	})
}
```

`APIVersion` selects the WhatsApp API version for the forwarded payload; use a version supported by your configured channel. A conversation ID is opaque. Echo it when present; do not construct one. In Go, omit the optional value with `nil`: a non-nil pointer to an empty string is invalid.

Check both `err` and `result.Success`. A server refusal can return `Success: false` with a nil Go error.

### Reply to a chat (DDUET)

DDUET identities are account UIDs. `msg.Dduet()` provides the typed envelope, including `SessionUID`, `BAUID`, `UserUID`, `Parts()`, and `Attachments()`. It returns nil for other channels.

Use the conversation UID to distinguish simultaneous conversations with the same account. The session's subscriber is the acting business account (BA). The SDK supplies that BA on outbound requests.

```go
func registerDDUET(sm *agentduet.SessionManager) {
	sm.OnIncomingMessage(func(ctx context.Context, msg agentduet.IncomingMessage) error {
		d := msg.Dduet()
		if d == nil || d.UserUID == d.BAUID {
			return nil // Do not reply over a human on our own side.
		}
		id := msg.SessionID
		if id == "" {
			id = agentduet.NewSessionID()
		}
		session, err := sm.OpenSession(ctx, id, msg.SubscriberID, nil)
		if err != nil {
			return err
		}
		result, err := session.SendMessage(ctx,
			agentduet.DduetText("Thanks, we got your message!", msg.FromAddress.Value, d.SessionUID),
			agentduet.SendMessageOptions{ClientMsgID: "reply:" + msg.ID},
		)
		if err != nil {
			return err
		}
		if !result.Success {
			return fmt.Errorf("DDUET send refused: %s", result.ErrorCode)
		}
		return nil
	})
}
```

Use `UserUID` versus `BAUID` to identify a human takeover. The `Sender` role string alone does not identify who wrote the message. `FromAddress` still identifies the other party even when a colleague sends the message.

To start a conversation, pass an empty session UID. Save the UID returned on success and supply it on subsequent sends:

```go
func startConversation(ctx context.Context, session *agentduet.Session, participant, messageID string) (string, error) {
	result, err := session.SendMessage(ctx,
		agentduet.DduetText("Hello! How can we help?", participant, ""),
		agentduet.SendMessageOptions{ClientMsgID: messageID},
	)
	if err != nil {
		return "", err
	}
	if !result.Success {
		return "", fmt.Errorf("conversation send refused: %s", result.ErrorCode)
	}
	return result.DduetSessionUID(), nil
}
```

#### Hand a conversation to your staff

`HandOverConversation` transfers a DDUET conversation to human staff. Send any farewell first. The optional summary is for staff, not the customer.

```go
func handToStaff(ctx context.Context, session *agentduet.Session, participant agentduet.Address, conversation string) error {
	// Application policy: stop if the farewell fails, rather than hand over silently.
	sent, err := session.SendMessage(ctx,
		agentduet.DduetText("I’m passing you to a colleague, who will reply here shortly.", participant.Value, conversation),
		agentduet.SendMessageOptions{ClientMsgID: "handover-farewell:" + conversation})
	if err != nil {
		return err
	}
	if !sent.Success {
		return fmt.Errorf("farewell refused: %s", sent.ErrorCode)
	}
	result, err := session.HandOverConversation(ctx, participant, conversation,
		"Customer requested a human. Please review the conversation before replying.")
	if err != nil {
		return err
	}
	if !result.Success {
		return fmt.Errorf("handover refused: %s", result.ErrorCode)
	}
	return nil
}
```

The farewell ID in this example represents one handover per conversation. If staff later hand it back and a new handover is requested, give that new action its own stable message ID. Sending and handover use the same subscriber queue, preserving their order.

This operation is DDUET-only. After handover, ordinary messages stop reaching the agent and sends into that conversation return `FORBIDDEN`. Staff must hand it back before the agent can resume. Function calls can still arrive; DDUET voice calls still follow their call routing.

A timeout or `REMOTE_ERROR` can leave the outcome unknown. The application owns retries. A repeated handover can return `FORBIDDEN` if the first attempt succeeded; check the conversation's state rather than treating every `FORBIDDEN` as proof of success.

#### Outbound retry (application-owned)

The SDK does not automatically retry a failed outbound message. Set `SendMessageOptions.ClientMsgID` once per logical message and retain it across retries. The examples use one reply ID per incoming message; use distinct stable IDs if one event produces several replies.

- On `SEND_IN_PROGRESS`, back off and retry with the same ID.
- On a transient transport failure, wait for reconnection and reuse that ID.
- On `OUTBOUND_MSG_OVERFLOW`, back off before retrying.
- On DDUET `SESSION_EXPIRED`, start a new conversation with an empty session UID and a **new** message ID.
- On `FORBIDDEN`, fix access or routing before attempting another send.

Server deduplication reduces duplicates, but an ambiguous downstream failure can still produce duplicate delivery. Keep retries bounded and persist application state when correctness requires it.

### Downloading DDUET media

Incoming parts contain metadata, not file bytes. `Attachments()` includes the routing needed to download them. The batch method returns results in input order.

```go
func downloadAttachments(ctx context.Context, session *agentduet.Session, msg agentduet.IncomingMessage) ([]agentduet.DownloadedMedia, error) {
	d := msg.Dduet()
	if d == nil {
		return nil, nil
	}
	attachments := d.Attachments()
	if len(attachments) == 0 {
		return nil, nil
	}
	return session.DownloadMediaAll(ctx, attachments, agentduet.DownloadMediaOptions{
		Concurrency:   4,
		MaxTotalBytes: 64 << 20,
	})
}
```

Check the returned error first, then each item's `OK()` or `Error`. Successful items contain `Data`; `Attachment.UID()` identifies the attachment. `DownloadMedia(ctx, attachment)` returns one file's bytes or an error.

The Go batch behavior matters:

- A batch accepts 1–100 attachments. Defaults are four concurrent transfers and 64 MiB total.
- Declared sizes are checked before downloading. Actual received bytes also consume the shared budget.
- An attachment with a positive declared size is limited to that size plus 64 KiB, capped by the batch limit. An unknown size uses the batch limit.
- Ordinary transfer errors appear per item. Invalid inputs, credential-mint failures, context cancellation, and a transfer quota error can fail the whole method.
- `ErrMediaNotFound` identifies an unavailable attachment. `ErrMediaTooLarge` identifies a size violation. Inspect `SDKError.RetryAfter` for a quota retry hint.

The SDK obtains short-lived transfer credentials as each wave starts. Platform API credentials are not forwarded to the media host. `DduetMediaAttachment` exposes `Blurhash` and `ThumbnailMediaUID`; Go v0.1.0 has no Python-style `Thumbnail` convenience property.

#### Previews and transfer limits

`Blurhash` provides a preview without a download. To fetch a thumbnail in Go, construct a sibling attachment from the metadata, preserving its conversation routing and replacing its UID. Unlike Python, Go has no `Thumbnail` property:

```go
func thumbnailAttachment(a agentduet.DduetMediaAttachment) (agentduet.MediaUID, bool) {
	if a.ThumbnailMediaUID == "" {
		return nil, false
	}
	a.MediaUID = a.ThumbnailMediaUID
	a.Size = 0 // The full-size attachment's size is not the thumbnail's size.
	a.ThumbnailMediaUID = ""
	return a, true
}
```

Transfer credentials last at most 60 seconds. Minting happens per wave, so queued work does not consume a token's lifetime before it starts. Each download wave uses one mint frame against the connector's documented 60-per-minute budget. An unreadable or expired media UID returns 404; the reference media retention is seven days. The SDK's byte limits also apply to chunked responses, and failed downloads discard partial bytes.

### Sending DDUET media

Upload first, then include the returned media in a DDUET message. The upload alone does not send a message.

```go
func sendImage(ctx context.Context, session *agentduet.Session, participant, conversation, messageID string, png []byte) error {
	uploaded, err := session.UploadMedia(ctx, agentduet.UploadDduetMedia{
		MediaFile: agentduet.MediaFile{
			Data: png, Filename: "chart.png", MimeType: "image/png",
		},
	})
	if err != nil {
		return err
	}
	message, err := agentduet.DduetCompose("Here is your chart.",
		[]agentduet.UploadedMedia{uploaded}, participant, conversation)
	if err != nil {
		return err
	}
	result, err := session.SendMessage(ctx, message,
		agentduet.SendMessageOptions{ClientMsgID: messageID})
	if err != nil {
		return err
	}
	if !result.Success {
		return fmt.Errorf("media message refused: %s", result.ErrorCode)
	}
	return nil
}
```

Set the file's real MIME type. The server enforces upload limits and can return `ErrMediaTooLarge`. On retry, keep the completed upload's UID so the application can retry the message without uploading the same bytes again.

The reference service caps uploads at 5 MB for images, 16 MB for audio/video, and 100 MB for documents. A size refusal is `ErrMediaTooLarge`; the server enforces these limits. Go's download batch budget is a separate client-side limit.

### Answer a function call (DDUET)

A DDUET function invocation delivers a confidential result to the invoking UI. It is separate from a chat message and from a voice model's `ToolCall`.

Register one handler per function name. Authorize the caller, validate arguments, claim the invocation, perform the work, and return its result. The example below injects your application's session lookup, authorization, and business function. `sessionID` must reuse an existing conversation session or persist a new ID for that conversation; it must not generate a new ID on every tap.

```go
func registerFunction(
	sm *agentduet.SessionManager,
	sessionID func(*agentduet.IncomingFunctionCall) string,
	authorized func(*agentduet.IncomingFunctionCall) bool,
	lookup func(context.Context, string) (any, error),
) error {
	return sm.OnFunctionCall("lookupOrder", func(ctx context.Context, fn *agentduet.IncomingFunctionCall) error {
		if !authorized(fn) {
			out, err := fn.Reject(ctx, 403)
			if err != nil {
				return err
			}
			if !out.Success {
				return fmt.Errorf("function rejection failed: %s", out.ErrorCode)
			}
			return nil
		}
		var args struct {
			OrderID string `json:"order_id"`
		}
		if err := json.Unmarshal(fn.Args, &args); err != nil || args.OrderID == "" {
			out, err := fn.Reject(ctx, 400)
			if err != nil {
				return err
			}
			if !out.Success {
				return fmt.Errorf("function rejection failed: %s", out.ErrorCode)
			}
			return nil
		}
		if !fn.Deadline.IsZero() {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, fn.Deadline)
			defer cancel()
		}
		session, err := sm.OpenSession(ctx, sessionID(fn), fn.SubscriberID, nil)
		if err != nil {
			return err
		}
		if err := session.ProcessFunctionCall(ctx, fn); err != nil {
			return err
		}
		result, err := lookup(ctx, args.OrderID)
		if err != nil {
			return err
		}
		out, err := session.SendFunctionResult(ctx, fn, 200, result)
		if err != nil {
			return err
		}
		if !out.Success {
			return fmt.Errorf("function result refused: %s", out.ErrorCode)
		}
		return nil
	})
}
```

Use `(SubscriberID, Conversation)` to find an existing conversation session where available; retain a stable application mapping for events without one. Apply your own access policy to `UserUID`, the requested resource, and the conversation. For mutations, use `IdempotencyUID` as an application deduplication key before performing side effects.

`Remaining()` returns `(time.Duration, bool)`; the boolean says whether a deadline was supplied. The SDK does not automatically cancel business work when the function deadline expires. The example adds a deadline to the context; your business code must honor it.

| Situation | Behavior |
|---|---|
| Handler sends a result | The UI receives the supplied status and JSON-serializable result. |
| `Reject(ctx, status)` | Sends a 400–599 status without a result. |
| No handler | SDK attempts a 501 response. |
| Handler errors or returns without answering | SDK attempts a 500 response while the call remains answerable. |
| Claim is no longer valid | `ErrFunctionCallNotFound`; do not perform the operation. |
| Deadline expires | A late result is refused; the server can already have answered 504. |

Function delivery is tied to the delivering control connection. Do not assume reconnection replays it. Do not log `Args`, `Payload`, or the result. Check both `FunctionResultOutcome.Success` and the Go error.

At the connector session cap, the server can hold a function invocation for up to 30 seconds. If capacity does not free, it answers 503 without delivering the invocation. A delayed invocation carries only its remaining response time. Once claimed, its session is held until the invocation deadline. Reuse the conversation's session to avoid consuming one slot per gesture.

### Place a call

An agent-created call must be dialed. `MakeCall` creates the handle; `Dial` rings the destination and waits for the answer or refusal.

```go
func placeCall(ctx context.Context, sm *agentduet.SessionManager, subscriber string, dest agentduet.Address) (*agentduet.Call, error) {
	session, err := sm.OpenSession(ctx, agentduet.NewSessionID(), subscriber, nil)
	if err != nil {
		return nil, err
	}
	call, err := session.MakeCall(ctx, dest, agentduet.MakeCallOptions{})
	if err != nil {
		return nil, err
	}
	if _, err := call.Dial(ctx, 30*time.Second); err != nil {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = call.Close(cleanup)
		return nil, err
	}
	return call, nil // The caller owns the call and must close it.
}
```

Use `agentduet.Telco("+15551234567")`, `agentduet.Whatsapp("+15551234567")`, or `agentduet.Dduet("customer-account-uid")` as appropriate for your configured channel. Consume the dialed party's audio from `call.Callee().AudioStream()`.

For DDUET, pass an existing conversation in `MakeCallOptions{Conversation: conversation}`. If omitted, the server can create one; read `call.Conversation()` before sending related messages. An empty conversation on a send creates a separate chat. `ErrNotSubscribed` means the customer cannot currently be called by that BA; do not retry unchanged. The server writes the DDUET call-log entry; the application should not post a duplicate.

Creating and returning a conversation when none was supplied requires the server change identified as `wss-edge#210` in the reference documentation. Older servers may leave `call.Conversation()` empty; check it before sending related messages.

A DDUET call that needs a new conversation can spend up to 30 seconds creating it; Go's `MakeCall` allows 45 seconds for that request. An application context can shorten that wait. For related messages, use the conversation returned on the call:

```go
func notifyDduetCall(ctx context.Context, session *agentduet.Session, call *agentduet.Call, messageID string) error {
	conversation := call.Conversation()
	if conversation == "" {
		return fmt.Errorf("call has no conversation to message")
	}
	result, err := session.SendMessage(ctx,
		agentduet.DduetText("Calling you now.", call.Participant().Value, conversation),
		agentduet.SendMessageOptions{ClientMsgID: messageID, Conversation: &conversation})
	if err != nil {
		return err
	}
	if !result.Success {
		return fmt.Errorf("call notification refused: %s", result.ErrorCode)
	}
	return nil
}
```

### Run on a schedule

Declare handlers before starting delivery. Use a stable task name and subscriber across deployments. `OnScheduled` declares a cron task; `OnTimer` declares a task that the application arms.

#### Cron

A schedule fire already reserves a session slot under `fire.FromAddress`. Adopt it by passing that address to `OpenSession`.

```go
func registerDailyTask(
	sm *agentduet.SessionManager,
	subscriber string,
	work func(context.Context, *agentduet.Session, string) error,
) error {
	return sm.OnScheduled("daily-report", subscriber, "0 9 * * MON-FRI",
		agentduet.ScheduledOptions{Timezone: "Asia/Singapore", AtCap: agentduet.AtCapSkip},
		func(ctx context.Context, fire agentduet.ScheduleFire) error {
			if time.Since(fire.ScheduledAt) > time.Minute {
				return nil // Application policy: skip stale work.
			}
			id := fire.SessionID
			if id == "" {
				id = agentduet.NewSessionID()
			}
			session, err := sm.OpenSession(ctx, id, fire.SubscriberID, &fire.FromAddress)
			if err != nil {
				return err
			}
			stop := session.KeepAlive(ctx, 20*time.Second)
			defer stop()
			return work(ctx, session, fire.ID) // Use fire.ID to deduplicate side effects.
		})
}
```

Cron supports five fields, six fields with seconds first, and supported macros such as `@daily`. Server schedules must be at least 10 seconds apart. `AtCapSkip` skips work at the session cap; `AtCapWait` allows the server to wait for capacity.

Declarations are sent when delivery starts and after reconnection. Among connections declaring the same task, the newest declaration owns its fires; other connections stand by. This is not round-robin worker distribution. Runs may overlap. If you need distributed work, enqueue it durably from the handler.

#### Timers

Return a non-nil duration to arm the next run. Return nil to leave the timer idle. An error also leaves it idle.

```go
func registerTimer(
	sm *agentduet.SessionManager,
	subscriber string,
	work func(context.Context, agentduet.ScheduleFire) error,
) error {
	initial := time.Minute
	return sm.OnTimer("poll-orders", subscriber,
		agentduet.TimerOptions{InitialDelay: &initial},
		func(ctx context.Context, fire agentduet.ScheduleFire) (*time.Duration, error) {
			// work adopts the fire's session as in the cron example if it sends messages.
			if err := work(ctx, fire); err != nil {
				return nil, err
			}
			next := 5 * time.Minute
			return &next, nil
		})
}

func armTimer(ctx context.Context, sm *agentduet.SessionManager, subscriber string) error {
	delay := time.Minute
	_, err := sm.Schedule().Set(ctx, "poll-orders", subscriber,
		agentduet.ScheduleSetOptions{Delay: &delay})
	return err
}

func cancelTimer(ctx context.Context, sm *agentduet.SessionManager, subscriber string) (bool, error) {
	return sm.Schedule().Cancel(ctx, "poll-orders", subscriber)
}
```

`InitialDelay` arms an idle timer when this connection becomes its owner. `Set` takes exactly one of `Delay` or `At` (a `*time.Time`), up to 30 days ahead. A pointer to a zero duration means run now. `IfIdle` avoids replacing an armed timer; `FromFire` links a re-arm to one fire. A delay returned by a timer handler is automatically linked to that fire.

#### Missed fires and delivery

```go
func registerScheduleNotices(sm *agentduet.SessionManager) {
	sm.OnScheduleNotice(func(ctx context.Context, notice agentduet.ScheduleNotice) error {
		if notice.Kind != "timer" {
			return nil
		}
		delay := time.Minute
		_, err := sm.Schedule().Set(ctx, notice.Name, notice.SubscriberID,
			agentduet.ScheduleSetOptions{Delay: &delay, IfIdle: true})
		return err
	})
}
```

Notices describe missed delivery, capacity limits, or unavailable storage. Treat unknown reasons as missed work too. `ScheduledAt` can be zero; check `IsZero()` before calculating lateness.

The SDK acknowledges a fire on receipt, before your work finishes. It suppresses recently seen IDs in memory, but that memory is bounded and disappears on restart. Persist idempotency state keyed by `fire.ID` when needed. Acknowledgement is not proof that business work completed. Missed cron times are not automatically replayed; timer recovery depends on your initial-delay and notice policies.

#### Timing and recovery details

Scheduling requires server support identified as `wss-edge#241` in the reference documentation. That documentation describes fires within about 50 ms of the scheduled time, never early, or up to 10 seconds late if a server node fails. These figures describe server behavior, not an application latency guarantee. A cron time missed while no connection declares the task is skipped. `Seq` counts emitted fires, not every expected cron time; compare `ScheduledAt` with your expected schedule to detect omissions. At-cap waiting and disconnected owners can delay a fire by up to five minutes. A task with a live slot can reuse it for overlapping runs.

Cron defaults are UTC and `AtCapSkip`; timer `Set` defaults to `AtCapWait`. A timer not set again is removed after seven days. A returned timer delay is re-armed with `FromFire: fire.ID`, so duplicate delivery cannot independently re-arm the same fire. `InitialDelay` restarts an idle chain when ownership changes without replacing an active one.

A declaration timeout or `REMOTE_ERROR` is retried with backoff; loss of the control connection causes declaration on reconnection. A definite declaration refusal is terminal. Notice reasons include `skipped_at_cap`, `wait_expired`, `store_unavailable`, `undelivered`, and `no_declarer`; the last has a zero `ScheduledAt`.

## Authentication

Configure exactly one authentication mode.

```go
func apiKeyConfig() agentduet.SessionManagerConfig {
	return agentduet.SessionManagerConfig{
		APIKey:        os.Getenv("AGENTDUET_API_KEY"),
		ConnectorUUID: os.Getenv("AGENTDUET_CONNECTOR_UUID"),
		BaseURL:       os.Getenv("AGENTDUET_BASE_URL"),
	}
}

func certificateConfig() agentduet.SessionManagerConfig {
	return agentduet.SessionManagerConfig{
		CertPath: "/etc/agentduet/client.pem",
		KeyPath:  "/etc/agentduet/client.key",
	}
}

func tokenConfig(provider agentduet.TokenProvider) agentduet.SessionManagerConfig {
	return agentduet.SessionManagerConfig{TokenProvider: provider}
}
```

Pass the selected config to `NewSessionManager`. API key authentication requires both key and connector UUID. mTLS requires both paths and a `wss://` endpoint. A token provider does not take a connector UUID.

### Token providers

`TokenProvider` has signature `func(context.Context) (string, error)`. The SDK asks for a token before each connection attempt and each authenticated HTTP request. Your application owns token storage, expiry, refresh, and sign-in UI. It may return a cached valid token.

Providers can be called concurrently. Serialize refreshes when your identity provider rotates refresh tokens, and honor context cancellation while waiting. An empty token or provider error becomes `ErrTokenProvider`. A provider waiting for sign-in also delays connection setup.

| Where the provider fails | Where the error appears |
|---|---|
| `Connect` or `Start` | The method returns the error. |
| `Run`, including reconnect | The manager stops; `Run` returns the terminal error. |
| An HTTP operation | That operation returns an error; the control connection is not stopped by that HTTP failure. |

An application-owned cache can serialize refreshes while allowing canceled callers to stop waiting. Supply `refresh` from your authentication layer; it returns the token and its expiry. If it waits for sign-in, it must observe `ctx.Done()`. This example does not implement an OAuth flow or persist credentials.

```go
func cachedTokenProvider(refresh func(context.Context) (string, time.Time, error)) agentduet.TokenProvider {
	gate := make(chan struct{}, 1)
	var token string
	var expires time.Time
	return func(ctx context.Context) (string, error) {
		select {
		case gate <- struct{}{}:
		case <-ctx.Done():
			return "", ctx.Err()
		}
		defer func() { <-gate }()
		if token != "" && time.Until(expires) > time.Minute {
			return token, nil
		}
		value, expiry, err := refresh(ctx)
		if err != nil {
			return "", err
		}
		if strings.TrimSpace(value) == "" || !expiry.After(time.Now()) {
			return "", fmt.Errorf("refresh returned no usable token")
		}
		token, expires = value, expiry
		return token, nil
	}
}
```

### Connection lifecycle

| Method | Behavior |
|---|---|
| `NewSessionManager(config)` | Validates configuration and constructs the client. |
| `Connect(ctx)` | Waits for initial setup; buffers notifications until delivery starts. Returns the first setup failure. |
| `Start(ctx)` | Connects if needed, starts delivery, and returns. |
| `Run(ctx)` | Starts delivery, retries transient connection failures, and waits until stopped, canceled, or terminally failed. |
| `FatalError()` | Reports a terminal manager failure; use it when running with `Start`. |
| `Shutdown(ctx)` | Stops the manager and bounds waiting for tracked handlers by the supplied context. |
| `Close()` | Shutdown with a background context; has no caller-supplied deadline. |

The context passed to `Connect` or `Start` bounds that startup operation. Explicitly call `Shutdown` or `Close` when using `Start`. `Run` owns its wait and stops the run on cancellation, returning `ctx.Err()`.

### Refused connections

| Condition | Behavior |
|---|---|
| API-key handshake returns 401 repeatedly | Stops after 10 consecutive refusals. A completed setup resets the count. |
| Token handshake returns 401 | Retries and asks the provider for a token again. |
| Handshake returns 429 or 503 | Respects an available retry delay. |
| Live control connection closes with 1008 and a reason | Terminal `ErrAccessRevoked`; no automatic reconnect. |
| Token provider fails | Terminal for the connection run. |
| Schedule declaration is refused | Can terminate the manager; fix the declaration. |

`RetryRejectedAPIKey: true` opts into indefinite retries of API-key 401 refusals. It is valid only for API-key authentication. `ErrHandshakeRejected` carries HTTP details through `SDKError`. Authenticated HTTP calls can return `ErrFailedAuthLimited` with a retry delay.

### Endpoint and environment

For an application that owns its main loop, call `Start(ctx)` and inspect `FatalError()` to distinguish a terminal sign-out from a transient disconnect. Arrange an explicit `Shutdown` when the application exits. Go does not install OS signal handlers; the quick start owns its SIGINT context.

The default endpoint is `wss://wss-prod.agentduet.com`. Set `SessionManagerConfig.BaseURL` to override it. **The config struct does not read environment variables automatically.** The example above explicitly reads `AGENTDUET_BASE_URL`; `VoiceAgentFromEnv` reads it itself.

Use encrypted endpoints for credentials. Keep API keys, bearer tokens, private keys, and serialized call credentials out of source control and logs.

## Audio Configuration

Audio is mono signed 16-bit little-endian PCM. Match the configured rate to your model or resample in your application. Send raw PCM bytes, not a WAV header or encoded MP3/Opus data.

| `CallAudioConfig` field | Zero-value behavior | Constraints |
|---|---|---|
| `SampleRate` | 16000 Hz | 8000, 16000, or 24000 Hz |
| `BufferSize` | 1 MiB | At least 2 bytes; no power-of-two requirement in Go |
| `InboundQueueMaxsize` | 1000 chunks per track | Positive bounded size; zero selects the default, not an unlimited queue |

```go
func audioConfig() agentduet.CallAudioConfig {
	return agentduet.CallAudioConfig{
		SampleRate:          24000,
		BufferSize:          1 << 20,
		InboundQueueMaxsize: 1000,
	}
}
```

Set this on `SessionManagerConfig.CallAudio`. Each incoming track has its own bounded queue. If a consumer falls behind, the oldest queued chunk is dropped.

## Architecture

| Object | Responsibility |
|---|---|
| `SessionManager` | Connector authentication, control messages, notification delivery, reconnect, and HTTP operations. |
| `Session` | Operations for one subscriber and session ID: calls, messages, functions, media, and handover. |
| `Call` | One call's control commands, independent voice connection, parties, and audio buffers. |

A session is a server-managed, short-lived handle. `OpenSession` with a nil participant can prepare a handle before its first call or send attaches a party. Sessions have an idle lifetime controlled by the server; the usual default is 60 seconds. `KeepAlive` refreshes a session during long application work. There is no session-close method in this SDK.

## Participant Model

Every call has two parties and one agent. **Caller and callee are identities, not a list of people who have answered.** The subscriber is one party; the external participant is the other. Your application is the agent, with separate access to both audio tracks.

| Origin | Created by | Caller / callee | Initial action |
|---|---|---|---|
| `OriginParticipant` | `ProcessCall` on incoming notification | Participant / subscriber | `Answer` |
| `OriginSubscriber` | `ProcessCall` on outgoing notification | Subscriber / participant | `Answer` or `Connect` |
| `OriginAgent` | `MakeCall` | Subscriber / participant | `Dial` |

`Dial` is only for an agent-created call. Use `Origin()`, not caller identity, to choose the operation.

### Where does the agent sit? (the one rule)

After `Connect`, the parties can hear one another. `Spy` listens without injecting agent audio; `Whisper` sends agent audio only to the subscriber; `Barge` sends it to both parties. For an application that transforms every utterance between two people, coordinate separate calls and relay the audio yourself. Go v0.1.0 has no conference-room abstraction.

### Worked examples

| Pattern | Calls | Audio arrangement |
|---|---|---|
| Voice assistant | One | Agent answers on behalf of the subscriber and consumes the external caller's stream. |
| Live call monitor | One | Caller and subscriber talk directly after `Connect`; the agent uses `Spy`, `Whisper`, or `Barge`. |
| Live translator | Two | Agent controls separate calls, transforms audio, and relays it between them. |

These describe the shared participant model, not additional Go integration tutorials. A native conference `Room` is not available in Go v0.1.0.

### Per-party audio

`call.Caller().AudioStream()` contains only caller audio; `call.Callee().AudioStream()` contains only callee audio. The agent has no receive track of its own. A defined party is not proof that the party has answered. Use call state, command results, and events for liveness.

## Trigger Conditions

Routing controls which notifications reach the connector. It does not prohibit calls the agent places itself. If the connector already has the routing you need, leave it unchanged.

A sent configuration replaces the existing routing configuration. In Go, **boolean fields default to false**. Set `InboundMessage: true` explicitly when you want messages; Python builder defaults do not apply.

```go
func configureRouting(ctx context.Context, sm *agentduet.SessionManager) error {
	return sm.SetupTriggerConditions(ctx, agentduet.TriggerConditions{
		InboundCall:    agentduet.InboundCallAll,
		OutboundCall:   true,
		InboundMessage: true,
		CallFallback:   agentduet.FallbackConnectToDestination,
	})
}
```

Call this after `Connect` and before `Run` to configure routing before handling queued notifications. Server routing persists across reconnects. A fresh connector normally delivers incoming calls and messages; an existing connector may already have different settings. `InboundCallMissedOnly` delivers calls unanswered elsewhere. `InboundCallNo` disables incoming call notifications. An omitted optional fallback, drop message, or recording field resets that field when a replacement configuration is sent.

| Field | Meaning |
|---|---|
| `InboundCall` | `InboundCallAll`, `InboundCallMissedOnly`, or `InboundCallNo`; empty selects ALL. |
| `OutboundCall` | Receive calls placed by the subscriber outside this SDK. |
| `InboundMessage` | Receive incoming messages. |
| `OutboundMessage` | Reserved by the current protocol; has no effect. Leave false. |
| `CallFallback` | `FallbackConnectToDestination`, `FallbackDrop`, or empty for undeclared behavior. |
| `DropMessage` | Optional message spoken before an explicitly configured DROP fallback. |
| `FallbackRecording` | Optional toggle for recording calls connected by fallback. |

### Calls nobody claims: `call_fallback`

| Notification | Inbound mode | Undeclared fallback | Connect fallback | Drop fallback |
|---|---|---|---|---|
| Incoming | ALL | Connect | Connect | Drop |
| Incoming | MISSED_ONLY or NO | Drop | Drop | Drop |
| Outgoing | Any | Connect | Connect | Drop |

Fallback applies when a call cannot be delivered or claimed, including expiration of its claim window. Missed-only incoming calls do not ring the subscriber a second time.

### A message before the drop: `drop_message`

For a spoken message before dropping:

```go
func configureDrop(ctx context.Context, sm *agentduet.SessionManager) error {
	message := "Sorry, no one can take your call right now. Please try again later."
	return sm.SetupTriggerConditions(ctx, agentduet.TriggerConditions{
		InboundCall:    agentduet.InboundCallAll,
		InboundMessage: true,
		CallFallback:   agentduet.FallbackDrop,
		DropMessage:    &message,
	})
}
```

The server uses one fixed English voice for this fallback message. A later routing update that omits the message clears it. Incoming calls dropped only because the mode is not ALL do not play this message.

`DropMessage` is trimmed and must contain 1–500 characters. It requires an explicit DROP fallback. This server fallback message is not a general text-to-speech method on `Call`.

### Recording calls the fallback connects: `fallback_recording`

Set `FallbackRecording` when configuring a connect fallback to record calls connected without the agent. These recordings have no automatic consent announcement; arrange the consent flow appropriate to your application.

```go
func configureFallbackRecording(ctx context.Context, sm *agentduet.SessionManager) error {
	enabled := true
	return sm.SetupTriggerConditions(ctx, agentduet.TriggerConditions{
		InboundCall:       agentduet.InboundCallAll,
		InboundMessage:    true,
		CallFallback:      agentduet.FallbackConnectToDestination,
		FallbackRecording: &enabled,
	})
}
```

Register one handler. The `save` function below must return nil only after durable storage succeeds; make it idempotent on `RecordingID`.

```go
func registerRecordings(
	sm *agentduet.SessionManager,
	save func(context.Context, agentduet.CallRecording, []byte) error,
) error {
	return sm.OnCallRecording(func(ctx context.Context, rec agentduet.CallRecording) error {
		data, err := sm.DownloadRecording(ctx, rec.RecordingID)
		if err != nil {
			return err
		}
		return save(ctx, rec, data)
	}, agentduet.RecordingOptions{})
}
```

**A successful handler return automatically acknowledges and deletes the recording.** Returning nil without saving discards it. A failed handler leaves the recording available for a later sweep.

Use `RecordingOptions{ManualAck: true}` to control deletion yourself. Call `AckCallRecordings(ctx, ids)` only after durable storage. Manual-ack recordings successfully handed to the handler are not offered again by that process; plan recovery for failed downstream work.

The SDK sweeps recordings at delivery startup, reconnection, server notification, and periodically. Recordings are stereo Ogg Opus. Unacknowledged recordings expire after 30 days. Without a handler, the SDK does not automatically list or acknowledge them.

`DownloadRecording` buffers up to 64 MiB and returns `ErrRecordingDownload` if that limit is exceeded. For larger recordings, `DownloadRecordingTo(ctx, id, writer)` streams to an `io.Writer`. For polling, use `ListCallRecordings(ctx, limit, cursor)` and `page.NextCursor`. Start each new sweep with an empty cursor: a cursor is pagination state, not a permanent checkpoint. `CallRecording.AudioChannels` identifies which party is on each side of the stereo recording.

For explicit acknowledgement, save first and acknowledge second:

```go
func registerManualRecordings(sm *agentduet.SessionManager, save func(context.Context, agentduet.CallRecording, []byte) error) error {
	return sm.OnCallRecording(func(ctx context.Context, rec agentduet.CallRecording) error {
		data, err := sm.DownloadRecording(ctx, rec.RecordingID)
		if err != nil {
			return err
		}
		if err = save(ctx, rec, data); err != nil {
			return err
		}
		_, err = sm.AckCallRecordings(ctx, []string{rec.RecordingID})
		return err
	}, agentduet.RecordingOptions{ManualAck: true})
}

func archiveRecordingSweep(ctx context.Context, sm *agentduet.SessionManager, save func(context.Context, agentduet.CallRecording, []byte) error) error {
	cursor := ""
	for {
		page, err := sm.ListCallRecordings(ctx, 100, cursor)
		if err != nil {
			return err
		}
		for _, rec := range page.Recordings {
			data, err := sm.DownloadRecording(ctx, rec.RecordingID)
			if err != nil {
				return err
			}
			if err = save(ctx, rec, data); err != nil {
				return err
			}
			if _, err = sm.AckCallRecordings(ctx, []string{rec.RecordingID}); err != nil {
				return err
			}
		}
		if page.NextCursor == "" {
			return nil
		}
		cursor = page.NextCursor
	}
}
```

Use either handler-driven processing or your own polling loop. The save operation must tolerate repeated deliveries, including a retry after acknowledgement was lost.

## Common Call Flows

Call commands return `(CommandResult, error)`. Unlike Python's truthy result pattern, a refused Go voice command also returns an error. Check the error, and inspect the result code when the refusal needs a specific response.

### Answer and respond

Use this helper with a claimed incoming call. `respond` is your application's audio processor, taking raw PCM and returning raw PCM at the configured rate. For a streaming model with independent input and output, use `VoiceAgent` instead of serial request/response processing.

```go
func answerAndRespond(ctx context.Context, call *agentduet.Call, respond func(context.Context, []byte) ([]byte, error)) error {
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = call.Close(cleanup)
	}()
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
			response, err := respond(ctx, pcm)
			if err != nil {
				return err
			}
			if err = call.SendAudio(ctx, response); errors.Is(err, agentduet.ErrCallClosed) {
				return nil
			} else if err != nil {
				return err
			}
		}
	}
}
```

### Connect a third party, then whisper

For a claimed incoming call, `Answer` lets the agent speak first. `Connect` rings the subscriber and joins the parties; the agent then starts in spy mode.

```go
func connectAndWhisper(ctx context.Context, call *agentduet.Call) error {
	if _, err := call.Answer(ctx); err != nil {
		return err
	}
	result, err := call.Connect(ctx, 30*time.Second)
	if err != nil {
		if result.ErrorCode == "CALL_UNANSWERED" {
			return fmt.Errorf("subscriber did not answer: %w", err)
		}
		return err
	}
	_, err = call.Whisper(ctx)
	return err
}
```

The caller of this helper retains ownership of the call. After it succeeds, use `SendAudio` for private guidance, or switch to `Barge` or `Spy`. `Close` removes the agent and leaves an established human-to-human bridge connected. `Disconnect` ends the call for everyone. If `Connect` is unanswered, choose whether to continue assisting, try again, or disconnect.

### Handle a call your agent didn't place

Enable `OutboundCall` in trigger conditions, then register `OnOutgoingCall`. Claim the notification using `ProcessCall`. Use `Answer` to speak to the subscriber before `Connect` rings their destination; or use `Connect` directly. Consume caller audio for the subscriber and callee audio for the destination. Do not call `Dial`: the origin is `OriginSubscriber`.

The following callback connects the parties and releases the agent after the bridge is established. Add your own assistance before closing if the agent should remain on the call.

```go
func registerOutgoing(sm *agentduet.SessionManager) {
	sm.OnOutgoingCall(func(ctx context.Context, n agentduet.OutgoingCallNotification) error {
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
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = call.Close(cleanup)
		}()
		if _, err := call.Answer(ctx); err != nil {
			return err
		}
		_, err = call.Connect(ctx, 30*time.Second)
		return err
	})
}
```

### Go through a phone menu

Once a TELCO call over SIP has answered and your application has detected the prompt:

```go
func pressMenuKey(ctx context.Context, call *agentduet.Call) error {
	result, err := call.SendDTMF(ctx, "1")
	if err != nil && result.ErrorCode == "DTMF_QUEUE_FULL" {
		return fmt.Errorf("key queue is full; retry after playback: %w", err)
	}
	return err
}
```

Digits must be 1–32 characters from `0-9`, `*`, `#`, or `A-D` (either case). Success means queued, not already played. There is no pause character. Do not log digits: they may contain private account information.

### Hand the call to another node

Serialize only while `State()` is `CallStateNew`, before answering, dialing, or opening the media connection:

```go
func serializeCall(call *agentduet.Call) ([]byte, error) {
	return call.ToJSON()
}

func restoreCall(data []byte) (*agentduet.Call, error) {
	return agentduet.CallFromJSON(data, nil)
}
```

Send the bytes over your own confidential transport. They contain a voice bearer token. Nil audio settings retain the serialized configuration. Transfer ownership to one receiver; both processes must not try to answer or dial the same call. The receiving process chooses `Answer` or `Dial` according to the call's origin and owns cleanup.

## Event Handling

### Callbacks for discrete events

Register discrete call callbacks before starting the action whose events you need:

```go
func observeCall(call *agentduet.Call, logger *slog.Logger) {
	call.OnHangup(func(evt agentduet.CallEventData) {
		logger.Info("call ended", "call_id", call.ID())
	})
	call.OnCallEvent(agentduet.CallEventError, func(evt agentduet.CallEventData) {
		logger.Warn("call error", "call_id", call.ID(), "code", evt.Code)
	})
}
```

Callbacks run asynchronously. Protect any shared application state. `CallEventData` exposes `Reason`, `Code`, `Message`, and the raw object.

### Channels for continuous streams

This helper consumes a party's stream and forwards each chunk to an application consumer, stopping on cancellation or channel closure:

```go
func consumeAudio(ctx context.Context, party *agentduet.CallParty, consume func(context.Context, []byte) error) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case pcm, ok := <-party.AudioStream():
			if !ok {
				return nil
			}
			if err := consume(ctx, pcm); err != nil {
				return err
			}
		}
	}
}
```

`Caller().AudioStream()` and `Callee().AudioStream()` are receive-only channels. Use a `select` with `ctx.Done()` as in the quick start. A stream closes when the call terminates. Multiple readers of the same channel divide chunks; they do not each receive a copy. Fan out explicitly if several consumers need all the audio.

## Audio Buffering and Interruption

`SendAudio` queues bytes locally. The SDK sends them under server flow control. `SendAudioBufferLen()` reports the locally queued byte count, not the complete server playback backlog. `ErrBufferFull` means the new chunk was not queued; throttle the producer or intentionally drop it.

When your model reports an interruption:

```go
func interruptPlayback(ctx context.Context, call *agentduet.Call) error {
	_, err := call.ClearSendAudioBuffer(ctx)
	return err
}
```

Also stop producing the superseded response. Clearing the buffer cannot prevent your application from immediately enqueueing old audio again. Treat `ErrCallClosed` as the signal to stop work on a terminated call.

## AI Integration Examples

### VoiceAgent: the same bridge in Go

`VoiceAgent` manages the call-to-model bridge. The Go SDK provides the interfaces and event types; **your application supplies the model adapter**. There is no Go equivalent of installing Python's `agentduet[adapters]` extra.

Given an implementation of `agentduet.VoiceModel`:

```go
func serveModel(ctx context.Context, model agentduet.VoiceModel) error {
	agent, err := agentduet.VoiceAgentFromEnv(24000, &agentduet.VoiceAgentOptions{})
	if err != nil {
		return err
	}
	return agent.Serve(ctx, model)
}
```

The explicit empty options preserve existing connector routing. Passing nil options instead enables ALL inbound-call routing and resets other routing toggles to the runner's defaults. With explicit options, set `Inbound` to a mode pointer to request that update. A routing update failure is logged while serving continues.

`Serve` handles incoming calls; it ignores subscriber-originated outgoing announcements. Use `OnOutgoingCall` on a `SessionManager` for those.

For model-driven outbound calls, `agent.Dial(ctx, destination, model, subscriber, timeout)` handles one call on a dedicated manager and waits for it to finish. `PlaceCall` starts background work on the manager already serving inbound calls and requires `IsServing()` to be true. Its return does not mean the destination answered.

### Adapter contract

Implement these interfaces, using `agentduet.ModelSession` and `agentduet.ModelEvent` in your method signatures:

```go
type VoiceModel interface {
	Open(context.Context) (agentduet.ModelSession, error)
}

type ModelSession interface {
	PushAudio(context.Context, []byte) error
	Events() <-chan agentduet.ModelEvent
	SendToolResult(context.Context, string, any) error
	Close() error
}
```

`Open` creates one independent model session per call. `PushAudio` receives the remote participant's PCM: caller audio for incoming calls, callee audio for agent-originated outbound calls. Emit audio at the call's configured sample rate. All blocking operations must honor cancellation; `Close` must release resources and unblock outstanding operations.

| Model event | Fields | Runner behavior |
|---|---|---|
| `AudioOut` | `PCM []byte` | Queues audio; a full buffer drops that chunk. |
| `Interrupted` | None | Clears playback. |
| `ToolCall` | `ID`, `Name`, `Args json.RawMessage` | Calls a registered tool and sends its result to the model. |
| `TranscriptDelta` | `Text`, `Role` | Invokes `OnTranscript` if supplied. |
| `Usage` | `Total`, `Input`, `Output`, `Detail` | Invokes `OnUsage` if supplied. |

### Tools and callbacks

Tools here are model requests, separate from DDUET `IncomingFunctionCall`. Supply your application's tool handler and optional callbacks:

```go
func modelOptions(
	lookup agentduet.ToolHandler,
	transcript agentduet.TranscriptHandler,
	usage agentduet.UsageHandler,
) *agentduet.VoiceAgentOptions {
	return &agentduet.VoiceAgentOptions{
		Tools:        map[string]agentduet.ToolHandler{"lookup_order": lookup},
		OnTranscript: transcript,
		OnUsage:      usage,
	}
}
```

`ToolHandler` takes `(context.Context, agentduet.ToolCall)` and returns `(any, error)`. Transcript and usage handlers take a context and their corresponding event, with no return value. Validate tool arguments and authorize operations in your application. A missing or failed tool produces an error result for the model.

### Gemini Live

**Availability:** The Python README includes a Gemini Live bridge and a packaged Python adapter. Go v0.1.0 does not include a Gemini adapter or an equivalent verified Go tutorial. The supported Go entry point is the `VoiceModel`/`ModelSession` contract above. An application adapter must bridge PCM, interruption events, tool results, and cancellation. This section records the integration gap; it does not imply that Python adapter code runs in Go.

### Google ADK (Agent Development Kit)

**Availability:** The Python README demonstrates ADK's runner and live request queue. This Go SDK does not ship an ADK integration. Keep that tutorial in Python until a Go implementation has been built and tested. Go applications can supply their own model adapter through the documented interface.

## API Reference

The [versioned Go package reference](https://pkg.go.dev/github.com/AgentDuet/agentduet-sdk-go@v0.1.0) lists every exported symbol. The tables below are an index to the main application APIs; options and error handling are shown in the examples above.

### SessionManager

| Method | Purpose |
|---|---|
| `Connect(ctx) error` | Wait for setup; buffer events before delivery starts. |
| `Start(ctx) error` | Connect, enable delivery, and return. |
| `Run(ctx) error` | Enable delivery and wait through reconnects until canceled, stopped, or terminally failed. |
| `Shutdown(ctx) error` | Stop and wait for tracked work within the context deadline. |
| `Close() error` | Shutdown using a background context. |
| `FatalError() error` | Inspect terminal state when driving the application loop yourself. |
| `ID() string` | Server-assigned connection identifier; empty before setup. |
| `OnIncomingCall`, `OnOutgoingCall`, `OnIncomingMessage` | Register connector-level handlers. |
| `OpenSession(ctx, sessionID, subscriberID, participant)` | Open or refresh a subscriber session; participant is optional. |
| `ListSessions(ctx, subscriberID, offset, limit)` | List active sessions over HTTP; returns `[]SessionInfo`. |
| `SetupTriggerConditions(ctx, conditions)` | Replace notification routing. |
| `OnFunctionCall(name, handler)` | Register a DDUET function handler. |
| `OnScheduled`, `OnTimer`, `OnScheduleNotice`, `Schedule` | Declare schedules and control timers. |
| `OnCallRecording`, `ListCallRecordings` | Receive or list recordings. |
| `DownloadRecording`, `DownloadRecordingTo`, `AckCallRecordings` | Retrieve recording bytes and explicitly delete stored recordings. |

Register handlers before starting delivery. The pre-delivery gate holds 1000 frames and drops the oldest on overflow; do not leave a connected manager indefinitely without Start or Run. `ListSessions` uses offset pagination; an empty subscriber filter lists across the connector, and zero limit uses the server default. A token-provider failure on this HTTP call does not stop the control connection.

### Session

| Method | Purpose |
|---|---|
| `ID`, `SubscriberID` | Read session identity. |
| `ProcessCall(ctx, notification)` | Claim an incoming or subscriber-outgoing call. |
| `MakeCall(ctx, address, options)` | Create an agent-originated call. |
| `SendMessage(ctx, message, options)` | Send a channel message. |
| `KeepAlive(ctx, interval)` | Refresh until canceled; returns a stop function. Zero interval selects 20 seconds. |
| `ProcessFunctionCall`, `SendFunctionResult` | Claim and answer a DDUET invocation. |
| `HandOverConversation` | Transfer a DDUET conversation to staff. |
| `DownloadMedia`, `DownloadMediaAll`, `UploadMedia` | Transfer attachments. |

`OpenSession` on a new ID without a participant does not allocate server state until a first claim/send. A participant pointer adopts that party’s existing slot immediately. `SendMessageOptions.ClientMsgID` is generated when omitted; supply your own stable value for retries. `Conversation` must agree with a nonempty DDUET message SessionUID. `KeepAlive` returns a cancellation function; always call it when work ends.

### Address

An address is a Go value struct. Its string fields make it comparable and suitable as a map key. It is not immutable; treat shared values accordingly.

| Member | Description |
|---|---|
| `Telco(value)` | Construct a TELCO endpoint. |
| `Whatsapp(value)` | Construct a WhatsApp endpoint (wire network WA). |
| `Dduet(value)` | Construct a DDUET endpoint from an account UID. |
| `Network` | Network identifier; unknown received networks map to NetworkUnknown. |
| `Value` | Address string within that network. |

### IncomingCallNotification

Received by OnIncomingCall.

| Member | Description |
|---|---|
| `CallID` | Platform call ID; also Call.ID() after claiming. |
| `SubscriberID` | Principal the call belongs to; pass to OpenSession. |
| `FromAddress` | External caller. |
| `ToAddress` | Subscriber endpoint. |
| `CreatedAt` | Notification timestamp as time.Time, not a raw epoch number. |
| `SessionID` | Existing bound SDK session, or empty while anonymous. |
| `Conversation` | Opaque conversation ID, or empty when absent. Echo rather than invent it. |
| `Network()` | Network of FromAddress. |

### OutgoingCallNotification

Received by OnOutgoingCall when outbound-call routing is enabled. The type identifies direction; there is no separate direction field.

| Member | Description |
|---|---|
| `CallID` | Platform call ID; also Call.ID() after claiming. |
| `SubscriberID` | Principal the call belongs to; pass to OpenSession. |
| `FromAddress` | Subscriber who placed the call. |
| `ToAddress` | External destination. |
| `CreatedAt` | Notification timestamp as time.Time, not a raw epoch number. |
| `SessionID` | Existing bound SDK session, or empty while anonymous. |
| `Conversation` | Opaque conversation ID, or empty when absent. Echo rather than invent it. |
| `Network()` | Network of ToAddress. |

### IncomingMessage

| Member | Description |
|---|---|
| `ID` | Server delivery identifier; use to deduplicate. |
| `SubscriberID` | Business identity to use for the reply session. |
| `FromAddress` | Other party and reply target; on DDUET this remains the peer even for a human takeover message. |
| `ToAddress` | Subscriber endpoint. |
| `Network()` | FromAddress network, including NetworkUnknown for an unrecognized network. |
| `Payload` | Open channel-specific Object: WhatsApp webhook content or the DDUET relay body. |
| `Dduet()` | Typed DDUET view; nil for other networks. |
| `SessionID` | Reuse when nonempty; otherwise choose and retain a new session ID. |
| `Conversation` | Conversation to echo in SendMessageOptions; an absent value is an empty string. |

### DduetMessage

Missing fields have their Go zero values. Preserve Raw when your application needs newer provider fields.

| Member | Description |
|---|---|
| `SessionUID` | Conversation UID; reads convoId first, then sessionUid. |
| `ConvoID()` | Alias accessor for SessionUID. |
| `MsgUID` | Nexus message identifier. |
| `BAUID` | Business account the session acts for; equals incoming SubscriberID. |
| `UserUID` | Author identity. Equality with BAUID indicates a human on the business side. |
| `Content` | Proto3-JSON message content as an Object. |
| `Parts()` | Ordered text/media parts; absent parts yield an empty/nil slice. |
| `Attachments()` | Media across all parts, with the conversation routing already attached. |
| `UserMetadata` | Display hints such as name/email. Do not use for identity correlation. |
| `Sender` | Informational role string; not a reliable authorship test. |
| `Raw` | Whole inbound object, including fields not modeled by this version. |

### Call

| Member | Purpose |
|---|---|
| `Answer(ctx)` | Answer a claimed call. |
| `Dial(ctx, timeout)` | Dial an agent-created call. |
| `Connect(ctx, timeout)` | Ring/connect the other party on a notified call; starts agent in spy mode. |
| `Whisper`, `Barge`, `Spy` | Select who hears agent audio. |
| `SendDTMF(ctx, digits)` | Queue keypad tones on a supported answered TELCO call. |
| `Close(ctx)` | Release the agent. |
| `Disconnect(ctx)` | End the call for all parties. |
| `SendAudio(ctx, pcm)` | Queue PCM bytes. |
| `ClearSendAudioBuffer(ctx)` | Clear local audio and interrupt playback. |
| `SendAudioBufferLen()` | Inspect local queued bytes. |
| `OnHangup`, `OnCallEvent` | Register asynchronous event callbacks. |
| `ToJSON`, `CallFromJSON` | Transfer a NEW call between processes. |
| `ID`, `State`, `Origin`, `SubscriberID`, `Participant`, `Conversation`, `AudioConfig` | Inspect call metadata. |
| `Caller`, `Callee` | Get a `*CallParty`; use its `Value()` and `AudioStream()`. |

`Dial` and `Connect` take whole-second ring durations from 1 to 120 seconds; zero selects 30 seconds. A request context can impose a shorter overall deadline. Call states are `CallStateNew`, `CallStateOpening`, `CallStateRinging`, `CallStateLive`, and `CallStateTerminated`.

Call metadata is available through these accessors:

| Accessor | Meaning |
|---|---|
| `ID()` | Platform call identifier. |
| `Participant()` | External endpoint as an Address. |
| `SubscriberID()` | Principal the call acts for. |
| `Caller()`, `Callee()` | Party objects, independent of who has answered. |
| `Origin()` | Immutable agent/subscriber/participant origin. |
| `State()` | Snapshot of local call lifecycle state. |
| `AudioConfig()` | This call's PCM and buffer settings. |
| `Conversation()` | Returned or supplied conversation, or empty when absent. |

### CallParty

Returned by Caller() or Callee(); do not construct it yourself. Membership is independent of whether the party has answered. Compare Value() with an address string; a *CallParty is not a string.

| Member | Description |
|---|---|
| `Value()` | Party address string. |
| `AudioStream()` | Receive-only channel of isolated mono PCM chunks. Closes when the call terminates. |

### CommandResult

Voice command methods return this result and an error. Refusals return both a failed result and an SDK error.

| Member | Description |
|---|---|
| `Success` | True when the command succeeded. No implicit truthiness in Go. |
| `ErrorCode` | Server command code, or timeout-related code on a command timeout. |
| `ErrorMessage` | Human-readable command detail. |
| `Payload` | Additional response data; a buffer-clear result can report discarded bytes. |

### SendMessageResult

Go v0.1.0 does not expose the Python dduet_convo_id convenience alias on this result. Use DduetSessionUID(). A nil error does not imply Success.

| Member | Description |
|---|---|
| `Success` | True when the platform accepted the send. |
| `ResponseContent` | Channel response object. |
| `ErrorCode` | MessageErrorCode on refusal. |
| `ErrorContent` | Provider/server detail; may contain sensitive content. |
| `DduetSessionUID()` | Returned DDUET conversation UID, reading convoId then sessionUid. Check Success before using it. |

### SessionInfo

Returned by ListSessions for concurrency observability. Unlike the Python reference, timestamps are converted from epoch milliseconds.

| Member | Description |
|---|---|
| `SessionID` | SDK session identifier. |
| `SubscriberID` | Principal the session acts for. |
| `Participants` | Attached external addresses as []Address. |
| `CreatedAt` | Creation time as time.Time. |
| `LastActivityAt` | Last activity as time.Time. |

### VoiceAgent

VoiceAgentOptions contains Tools, OnTranscript, OnUsage, and Inbound. Applying inbound routing replaces the connector’s routing toggles; an update failure is logged and serving continues.

| Member | Description |
|---|---|
| `NewVoiceAgent(config, options)` | Construct the runner. Nil options configure default inbound routing; explicit options with nil Inbound preserve server routing. |
| `VoiceAgentFromEnv(sampleRate, options)` | Read API key, connector UUID, and optional base URL from environment. Supply the rate explicitly; zero selects the Go-wide 16000 Hz default, not Python VoiceAgent’s 24000 Hz default. |
| `Serve(ctx, model)` | Serve inbound calls until canceled or failed. Go has no separate blocking Run wrapper. |
| `Dial(ctx, dest, model, subscriber, timeout)` | Handle one outbound model call using a dedicated manager and wait for completion. |
| `PlaceCall(ctx, dest, model, subscriber, timeout)` | Schedule an outbound call on an active serving manager; returns before completion. |
| `IsServing()` | Whether PlaceCall can use the current serving manager. |

### The adapter seam: VoiceModel and ModelSession

See AI Integration Examples for the complete interfaces, event-field table, callback signatures, and cancellation requirements. Go has no Python Run/CallOut wrappers or bundled provider adapters.

| Member | Description |
|---|---|
| `VoiceModel.Open(ctx)` | Create a fresh ModelSession per call. |
| `ModelSession.PushAudio(ctx, pcm)` | Receive remote-party PCM in arrival order. |
| `ModelSession.Events()` | Receive-only channel of ModelEvent values. |
| `ModelSession.SendToolResult(ctx, callID, result)` | Deliver an application tool response to the provider. |
| `ModelSession.Close()` | Release provider resources and unblock reads/writes. |

Additional result types follow the same explicit-success pattern: `FunctionResultOutcome` has `Success`, `ErrorCode`, and `ErrorContent`; `ConversationHandoverResult` also has `Conversation`. `ScheduleSetResult` has `TaskID`, `NextFireAt`, `Armed`, and `Seq`. Missing times are zero `time.Time` values.

## Error Handling

`ErrAgentDuet` is the common SDK sentinel. More specific error families include `ErrTransport`, `ErrAuthentication`, `ErrCall`, and `ErrSession`. Use `errors.Is` through wrapped errors rather than comparing error strings. Unknown wire error codes map to `CodeUnknown`.

Use `errors.Is` to match SDK sentinels and `errors.As` for structured details:

```go
func reportSDKError(logger *slog.Logger, err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	if errors.Is(err, agentduet.ErrCallClosed) {
		logger.Info("call is closed")
		return
	}
	var sdkErr *agentduet.SDKError
	if errors.As(err, &sdkErr) {
		logger.Warn("SDK operation failed",
			"operation", sdkErr.Operation,
			"code", sdkErr.Code,
			"http_status", sdkErr.StatusCode)
		return
	}
	logger.Warn("application operation failed", "error_type", fmt.Sprintf("%T", err))
}
```

`SDKError` also exposes `Kind`, `Detail`, `RetryAfter` (`*time.Duration`), `CloseCode`, `Reason`, and `SessionID`. Inspect details when needed, but do not indiscriminately log provider payloads.

| Error family | Meaning / action |
|---|---|
| `ErrTransport` | Control connection unavailable or lost; allow reconnection where appropriate. |
| `ErrRequestTimeout` | No response within the request deadline; outcome can be unknown. |
| `ErrAuthentication`, `ErrTokenProvider`, `ErrAccessRevoked`, `ErrFailedAuthLimited` | Credential or access failure; inspect terminal state and retry information. |
| `ErrHandshakeRejected` | Initial/reconnect handshake refused; inspect HTTP status. |
| `ErrCallClosed` | Stop call work and release resources. |
| `ErrCallState`, `ErrCallCommand`, `ErrCallCommandTimeout` | Invalid state, refused command, or command timeout. |
| `ErrCallNotFound` | Pending call expired or was claimed elsewhere. |
| `ErrCallInProgress`, `ErrNotSubscribed` | Destination already has a live call, or a DDUET customer is not subscribed. |
| `ErrSessionNotFound`, `ErrSessionAlreadyExists`, `ErrSubscriberMismatch`, `ErrParticipantsFull` | Session identity or capacity problem. |
| `ErrQuotaExceeded`, `ErrOutboundOverflow` | Capacity or rate limit; retry only with an appropriate policy. |
| `ErrForbidden`, `ErrInvalidRequest`, `ErrMessage` | Access failure or invalid request; correct the request. |
| `ErrFunctionCallNotFound` | Invocation is no longer answerable. |
| `ErrMediaDownload`, `ErrMediaUpload`, `ErrMediaNotFound`, `ErrMediaTooLarge` | Attachment transfer, availability, or size failure. |
| `ErrBufferFull` | Audio chunk was not queued; throttle or drop it. |

The three result patterns are different:

1. **Voice commands:** A refusal returns both a failed `CommandResult` and an error.
2. **Messages, function results, handover:** Server refusals can return a failed result with nil error. Check both.
3. **Operations returning a handle or data:** Check the error before using the value.

### Unanswered calls with Connect

A `CALL_UNANSWERED` response from `Connect` leaves the call available for the application to continue or end. Go returns an error alongside that result. This helper chooses to disconnect everyone:

```go
func connectOrEnd(ctx context.Context, call *agentduet.Call) error {
	result, err := call.Connect(ctx, 30*time.Second)
	if err != nil && result.ErrorCode == "CALL_UNANSWERED" {
		_, closeErr := call.Disconnect(ctx)
		return closeErr
	}
	return err
}
```

### DTMF errors

| Code | Meaning |
|---|---|
| `DTMF_QUEUE_FULL` | Nothing was queued; retry once earlier keys have played. |
| `DTMF_NOT_SUPPORTED` | The call did not negotiate keypad support. |
| `INVALID_COMMAND` | Unsupported call state/transport, concurrent command, or unsupported server command. |
| `CALL_TERMINATED` | Stop sending. |

For a queue-full refusal, retry the same digits only after allowing earlier tones to play. This bounded example makes one retry; cancellation stops the wait:

```go
func pressWithRetry(ctx context.Context, call *agentduet.Call, digits string) error {
	result, err := call.SendDTMF(ctx, digits)
	if err == nil || result.ErrorCode != "DTMF_QUEUE_FULL" {
		return err
	}
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
	}
	_, err = call.SendDTMF(ctx, digits)
	return err
}
```

### Message errors

| Code | Application response |
|---|---|
| `SEND_IN_PROGRESS` | Retry later with the same message ID. |
| `OUTBOUND_MSG_OVERFLOW`, `SERVER_DRAINING` | Back off or reconnect, then retry using the same ID. |
| `QUOTA_EXCEEDED` | Reduce concurrent session demand or wait for capacity. |
| `SESSION_BUSY` | Another live connection owns the session; coordinate ownership. |
| `SESSION_NOT_FOUND`, `SESSION_CLOSED`, `SESSION_ALREADY_EXISTS` | Inspect session lifecycle and ownership. |
| `SUBSCRIBER_MISMATCH`, `PARTICIPANTS_FULL` | Correct session addressing or participant allocation. |
| `CALL_NOT_FOUND` | Pending call is no longer available; do not retry a stale claim. |
| `INVALID_REQUEST` | Fix the payload. |
| `REMOTE_ERROR` | Inspect the provider failure; retry only if appropriate. |
| `SESSION_EXPIRED` | DDUET conversation expired; mint a new one with a new message ID. |
| `FORBIDDEN` | Check BA membership, bindings, or human handover. |
| `AMBIGUOUS_BA` | Go sends the session subscriber as the BA; verify the request/server configuration if this appears. |
| `CHANNEL_NOT_CONFIGURED` | Check channel setup; retained for protocol compatibility. |
| `UNKNOWN` | Unrecognized server code; preserve diagnostics for investigation. |

## Failure Modes and Delivery Semantics

- **Messages:** Inbound delivery can be repeated. Deduplicate on `IncomingMessage.ID`. Handlers run in registration order, and messages are processed serially on one connection. Do not infer ordering across processes or reconnects. Move slow work to a durable queue when necessary.
- **Calls:** Call handlers run concurrently. Deduplicate application side effects using `CallID`; the server arbitrates competing claims. Protect shared maps and other mutable state.
- **Functions and schedules:** Handlers can run concurrently. Use application idempotency for side effects; function delivery and schedule acknowledgement have different guarantees described above.
- **Session eviction:** Call attachment and message operations can reopen an evicted session and retry once. This is distinct from automatically retrying an arbitrary failed outbound send.
- **Reconnect:** The control connection retries transient failures with full jitter (base one second, doubling to an eight-second cap). Heartbeats ping every 15 seconds and allow five seconds for a pong. Existing voice connections are independent. A lost voice connection ends that call; it is not resumed by control reconnection.
- **Audio:** Receive queues and playback buffers are bounded. Consume promptly. Do not treat accepted audio as proof it has finished playing.
- **Cancellation:** Pass contexts through your handlers and application I/O. Detached goroutines must have their own ownership and shutdown policy.
- **Shutdown:** `Shutdown` tracks function and scheduled work. It does not join your ordinary call-handler goroutines; track those if you need to wait for their cleanup, as in the quick start. Release each owned call with a fresh, bounded cleanup context.

From inside a function or scheduled handler, pass that handler's context to `Shutdown` (or derive a deadline from it). This lets the SDK recognize the initiating handler and avoid waiting for that handler to return from its own shutdown call. Avoid `Close()` from those handlers.

## Logging

The SDK uses `log/slog`. If no logger is supplied, it uses `slog.Default()`. Configure logging in the application:

```go
func sdkLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
}
```

Pass the result as `SessionManagerConfig.Logger`. Use `slog.LevelDebug` for more SDK diagnostics. Go uses the configured logger rather than Python’s hierarchical module loggers; use handler filtering or separate application loggers when needed. Log identifiers and error codes where possible. Message-handler errors can be included in delivery telemetry, so keep returned error messages free of customer content and secrets. Function diagnostics redact confidential arguments and results, but your own logging still needs the same care. Never log the bytes returned by `Call.ToJSON()`.

## Thread Safety and Concurrency

Go uses goroutines and channels instead of Python's asyncio tasks. Incoming call callbacks, function handlers, and scheduled runs may overlap. Message callbacks are ordered on a single manager connection. Call-event callbacks also run asynchronously.

The SDK coordinates its internal connection state. Your application must protect shared maps, model state, caches, and session-ID mappings with synchronization. Give each call an independent model session. Read each audio stream once and explicitly fan out if needed. Propagate contexts to all application I/O and arrange cancellation and joining for goroutines you create.

The quick start tracks accepted call-handler work before waiting at shutdown. `Shutdown` does not itself join ordinary call handlers. Do not start new work after shutdown begins. A handler that initiates manager shutdown must follow the context guidance in Failure Modes and Delivery Semantics.

## Support

- [Go package reference, v0.1.0](https://pkg.go.dev/github.com/AgentDuet/agentduet-sdk-go@v0.1.0)
- [Go SDK source](https://github.com/AgentDuet/agentduet-sdk-go)
- [AgentDuet documentation](https://docs.agentduet.com/)
- [Report an SDK issue](https://github.com/AgentDuet/agentduet-sdk-go/issues)
- [AgentDuet account and connector setup](https://agentduet.com)

When contributing to a checkout of the Go SDK, run `go test ./...`. Its protocol tests use local HTTP and WebSocket servers and do not need an AgentDuet account. Application examples that make real calls or send messages do require configured credentials and channels.

## License

The Go SDK is licensed under [Apache-2.0](LICENSE).
