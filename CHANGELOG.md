# Changelog

## Unreleased

- VoiceAgent sends the remote participant's audio to the model for incoming, subscriber-originated, and agent-dialed calls.
- Handler failures include local diagnostics and event IDs. Set `SessionManagerConfig.Logger` to route SDK logs. Function-call diagnostics redact arguments, results, and error messages.
- Media downloads enforce the configured limit on received bytes. `DownloadRecordingTo` streams long recordings. Recording delivery state is pruned after complete listings.
- The SDK requires Go 1.25 or later. The client version in request headers is independent of wire protocol 1.1.0b11.

### Migrating from the initial private preview

- Use `SessionManager.Run`, `Close`, and `Shutdown(ctx)` for delivery and shutdown. Use `VoiceAgent.Serve` or `Dial` for model calls.
- Pass explicit options to call, messaging, recording, and model operations. Ring timeouts use `time.Duration`, with zero selecting the default. Token providers receive a context.
- Timestamps use `time.Time`, function and recording durations use `time.Duration`, and function and tool arguments use `json.RawMessage`. Call callbacks receive `CallEventData`.
- Use typed constant names such as `NetworkTelco`, `OriginAgent` and `CallStateLive`. Construct `TriggerConditions` directly and use its `Validate` method to check it.
