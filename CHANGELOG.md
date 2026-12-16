# Changelog

## v0.1.0 — 2026-12-16

- Initial public Go module release, implementing AgentDuet protocol `1.2.0b2`.

- Ported wire protocol `1.2.0b2` (including `1.2.0b1`):
  - Handshake refusal, backoff, and access-revocation handling (`ErrHandshakeRejected`, `ErrAccessRevoked`, `ErrFailedAuthLimited`, `SessionManagerConfig.RetryRejectedAPIKey`, `Retry-After` waits on `429`/`503`, 10-rejection API-key cutoff, `1008` revocation cutoff, and voice-open error causes). Note: per spec §10.6, refused SM-WS HTTP upgrades (including `401`/`403`) now return `ErrHandshakeRejected` (wrapping `ErrTransport`) rather than `ErrAuthentication`.
  - Scheduled tasks (`schedule.declare`, `schedule.set`, `schedule.cancel`, `schedule.ack`, `schedule.fire`, `schedule.notice`, `NetworkSchedule`, `OnScheduled`, `OnTimer`, `OnScheduleNotice`, and `SessionManager.Schedule()`).
  - Outbound SIP DTMF via `Call.SendDTMF` (`call.send_dtmf`) with local validation, `CodeDTMFQueueFull` / `CodeDTMFNotSupported`, and strict no-logging of digits.
- VoiceAgent sends the remote participant's audio to the model for incoming and agent-dialed calls. `Serve` handles incoming announcements only, matching Python; use `Dial` or `PlaceCall` for explicit outbound calls and `SessionManager.OnOutgoingCall` for subscriber-originated calls.
- Handler failures include local diagnostics and event IDs. Set `SessionManagerConfig.Logger` to route SDK logs. Function-call diagnostics redact arguments, results, and error messages.
- Media downloads enforce the configured batch limit on received bytes and a per-attachment limit of declared size plus 64 KiB. Unknown sizes use the batch limit. Size violations return `ErrMediaTooLarge`, including declared totals above the budget; failed downloads release their partial-byte budget. `DownloadRecordingTo` streams long recordings. Recording delivery state is pruned after complete listings.
- Updated `golang.org/x/net` to v0.64.0 for security fixes, requiring Go 1.26 or later. Request headers (`x-sdk-client`, `x-sdk-version`) send `ProtocolVersion` (`1.2.0b2`) for server protocol-version gating.

### Migrating from the initial private preview

- Use `SessionManager.Run`, `Close`, and `Shutdown(ctx)` for delivery and shutdown. Use `VoiceAgent.Serve` or `Dial` for model calls.
- Pass explicit options to call, messaging, recording, and model operations. Ring timeouts use `time.Duration`, with zero selecting the default. Token providers receive a context.
- Timestamps use `time.Time`, function and recording durations use `time.Duration`, and function and tool arguments use `json.RawMessage`. Call callbacks receive `CallEventData`.
- Use typed constant names such as `NetworkTelco`, `OriginAgent` and `CallStateLive`. Construct `TriggerConditions` directly and use its `Validate` method to check it.
