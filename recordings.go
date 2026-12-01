package agentduet

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

type AudioChannels struct{ Left, Right string }
type CallRecording struct {
	RecordingID, CallID, Direction, Trigger, SubscriberID string
	Participant                                           Address
	Conversation                                          string
	StartedAt, EndedAt, DurationMs, SizeBytes             int64
	ContentType                                           string
	AudioChannels                                         AudioChannels
}

func CallRecordingFromWire(m Object) (CallRecording, error) {
	id := str(m, "recordingId")
	if optional(id) == "" {
		return CallRecording{}, fmt.Errorf("%w: missing recordingId", ErrInvalidRequest)
	}
	a := object(m["audioChannels"])
	return CallRecording{
		RecordingID: id, CallID: str(m, "txnUuid"), Direction: str(m, "direction"),
		Trigger: str(m, "trigger"), SubscriberID: str(m, "subscriber"),
		Participant:  Address{parseNetwork(str(m, "channel")), str(m, "participant")},
		Conversation: optional(str(m, "conversation")), StartedAt: integer(m["startedAt"]), EndedAt: integer(m["endedAt"]),
		DurationMs: integer(m["durationMs"]), SizeBytes: integer(m["sizeBytes"]), ContentType: str(m, "contentType"),
		AudioChannels: AudioChannels{Left: str(a, "left"), Right: str(a, "right")},
	}, nil
}

type CallRecordingPage struct {
	Recordings []CallRecording
	NextCursor string
}
type RecordingHandler func(context.Context, CallRecording) error
type recordingState struct {
	handler        RecordingHandler
	autoAck        bool
	running, again bool
	// A successfully delivered item whose ack was lost only needs another ack.
	handed, acked map[string]bool
}

func (sm *SessionManager) OnCallRecording(h RecordingHandler, autoAck ...bool) error {
	if h == nil || len(autoAck) > 1 {
		return ErrInvalidRequest
	}
	sm.mu.Lock()
	if sm.recordings.handler != nil {
		sm.mu.Unlock()
		return fmt.Errorf("%w: recording handler already registered", ErrInvalidRequest)
	}
	sm.recordings.handler = h
	sm.recordings.autoAck = len(autoAck) == 0 || autoAck[0]
	sm.recordings.handed = make(map[string]bool)
	sm.mu.Unlock()
	sm.triggerRecordings()
	return nil
}
func (sm *SessionManager) ListCallRecordings(ctx context.Context, limit int, cursor string) (CallRecordingPage, error) {
	var page CallRecordingPage
	d := Object{}
	if limit != 0 {
		d["limit"] = limit
	}
	if cursor != "" {
		d["cursor"] = cursor
	}
	r, err := sm.request(ctx, Object{"type": "call.recordings.list", "data": d}, requestTimeout)
	if err != nil {
		return page, err
	}
	for _, item := range objects(r["recordings"]) {
		rec, err := CallRecordingFromWire(item)
		if err != nil {
			return CallRecordingPage{}, err
		}
		page.Recordings = append(page.Recordings, rec)
	}
	page.NextCursor = str(r, "nextCursor")
	return page, nil
}

// AckCallRecordings deletes the listed recordings. On a partial failure it returns the
// acknowledged count for completed batches. Retrying with the same IDs is safe.
func (sm *SessionManager) AckCallRecordings(ctx context.Context, ids []string) (int, error) {
	if len(ids) == 0 {
		return 0, ErrInvalidRequest
	}
	for _, id := range ids {
		if optional(id) == "" {
			return 0, ErrInvalidRequest
		}
	}
	total := 0
	for len(ids) > 0 {
		n := min(100, len(ids))
		batch := ids[:n]
		r, err := sm.request(ctx, Object{"type": "call.recording.ack", "data": Object{"recordingIds": batch}}, requestTimeout)
		if err != nil {
			return total, err
		}
		total += int(integer(r["acked"]))
		sm.mu.Lock()
		if sm.recordings.acked == nil {
			sm.recordings.acked = make(map[string]bool)
		}
		for _, id := range batch {
			sm.recordings.acked[id] = true
			delete(sm.recordings.handed, id)
		}
		sm.mu.Unlock()
		ids = ids[n:]
	}
	return total, nil
}
func (sm *SessionManager) DownloadRecording(ctx context.Context, id string) ([]byte, error) {
	r, err := sm.request(ctx, Object{"type": "call.recording.url", "data": Object{"recordingId": id}}, requestTimeout)
	if err != nil {
		return nil, err
	}
	return fetchCredential(ctx, str(r, "url"), str(r, "token"), true)
}
func (sm *SessionManager) triggerRecordings() {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.scheduleRecordingsLocked()
}
func (sm *SessionManager) scheduleRecordingsLocked() {
	if !sm.started || sm.link == nil || sm.recordings.handler == nil {
		return
	}
	if sm.recordings.running {
		sm.recordings.again = true
		return
	}
	sm.recordings.running = true
	go sm.sweepRecordings()
}
func (sm *SessionManager) sweepRecordings() {
	for {
		sm.mu.Lock()
		r, h, auto := sm.run, sm.recordings.handler, sm.recordings.autoAck
		sm.mu.Unlock()
		if r != nil {
			if err := sm.listForHandler(r.ctx, h, auto); err != nil && r.ctx.Err() == nil {
				slog.Warn("AgentDuet recording listing failed", "errorType", fmt.Sprintf("%T", err))
			}
		}
		sm.mu.Lock()
		again := sm.recordings.again && sm.started && sm.link != nil
		sm.recordings.again = false
		if !again {
			sm.recordings.running = false
		}
		sm.mu.Unlock()
		if !again {
			return
		}
	}
}
func (sm *SessionManager) listForHandler(ctx context.Context, h RecordingHandler, auto bool) error {
	cursor := ""
	cursors := map[string]bool{}
	for {
		page, err := sm.ListCallRecordings(ctx, 100, cursor)
		if err != nil {
			return err
		}
		for _, rec := range page.Recordings {
			if err := ctx.Err(); err != nil {
				return err
			}
			id := rec.RecordingID
			sm.mu.Lock()
			acked, handed := sm.recordings.acked[id], sm.recordings.handed[id]
			sm.mu.Unlock()
			if acked {
				continue
			}
			if !handed {
				err = invokeHandler(func() error { return h(ctx, rec) })
				if errors.Is(err, ErrRecordingNotFound) {
					sm.mu.Lock()
					sm.recordings.handed[id] = true
					if sm.recordings.acked == nil {
						sm.recordings.acked = make(map[string]bool)
					}
					sm.recordings.acked[id] = true
					sm.mu.Unlock()
					continue
				}
				if err != nil {
					slog.Warn("recording handler failed", "recordingId", id)
					continue
				}
				sm.mu.Lock()
				sm.recordings.handed[id] = true
				acked = sm.recordings.acked[id]
				sm.mu.Unlock()
			}
			if auto && !acked {
				if _, e := sm.AckCallRecordings(ctx, []string{id}); e != nil {
					slog.Warn("recording acknowledgement failed", "recordingId", id)
				}
			}
		}
		cursor = page.NextCursor
		if cursor == "" {
			return nil
		}
		if cursors[cursor] {
			return fmt.Errorf("%w: repeated recording cursor", ErrInvalidRequest)
		}
		cursors[cursor] = true
	}
}
