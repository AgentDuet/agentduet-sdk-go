package agentduet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"time"
)

// AudioChannels identifies the parties recorded on the left and right channels.
type AudioChannels struct{ Left, Right string }

// CallRecording describes a server-side recording available for download.
type CallRecording struct {
	RecordingID, CallID, Direction, Trigger, SubscriberID string
	Participant                                           Address
	Conversation                                          string
	StartedAt, EndedAt                                    time.Time
	Duration                                              time.Duration
	SizeBytes                                             int64
	ContentType                                           string
	AudioChannels                                         AudioChannels
}

func recordingFromWire(m Object) (CallRecording, error) {
	id := str(m, "recordingId")
	if optional(id) == "" {
		return CallRecording{}, fmt.Errorf("%w: missing recordingId", ErrInvalidRequest)
	}
	a := object(m["audioChannels"])
	return CallRecording{
		RecordingID: id, CallID: str(m, "txnUuid"), Direction: str(m, "direction"),
		Trigger: str(m, "trigger"), SubscriberID: str(m, "subscriber"),
		Participant:  Address{parseNetwork(str(m, "channel")), str(m, "participant")},
		Conversation: optional(str(m, "conversation")), StartedAt: wireTime(m["startedAt"]), EndedAt: wireTime(m["endedAt"]),
		Duration: wireDuration(integer(m["durationMs"])), SizeBytes: integer(m["sizeBytes"]), ContentType: str(m, "contentType"),
		AudioChannels: AudioChannels{Left: str(a, "left"), Right: str(a, "right")},
	}, nil
}

// CallRecordingPage contains pending recordings and the cursor for the next page.
type CallRecordingPage struct {
	Recordings []CallRecording
	NextCursor string
}

// RecordingHandler processes a pending recording. Returning an error leaves it eligible for retry.
type RecordingHandler func(context.Context, CallRecording) error
type recordingState struct {
	handler        RecordingHandler
	options        RecordingOptions
	running, again bool
	// A successfully delivered item whose ack was lost only needs another ack.
	handed, acked map[string]bool
}

// RecordingOptions selects whether the application acknowledges recordings itself.
type RecordingOptions struct{ ManualAck bool }

// OnCallRecording registers one handler. By default successful delivery acknowledges and deletes the recording.
func (sm *SessionManager) OnCallRecording(h RecordingHandler, opts RecordingOptions) error {
	if h == nil {
		return ErrInvalidRequest
	}
	sm.mu.Lock()
	if sm.recordings.handler != nil {
		sm.mu.Unlock()
		return fmt.Errorf("%w: recording handler already registered", ErrInvalidRequest)
	}
	sm.recordings.handler = h
	sm.recordings.options = opts
	sm.recordings.handed = make(map[string]bool)
	sm.mu.Unlock()
	sm.triggerRecordings()
	return nil
}

// ListCallRecordings lists a page of pending recordings without acknowledging them.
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
		rec, err := recordingFromWire(item)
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
		if sm.recordings.running && sm.recordings.acked == nil {
			sm.recordings.acked = make(map[string]bool)
		}
		for _, id := range batch {
			if sm.recordings.running {
				sm.recordings.acked[id] = true
			}
			delete(sm.recordings.handed, id)
		}
		sm.mu.Unlock()
		ids = ids[n:]
	}
	return total, nil
}

// DownloadRecording buffers up to 64 MiB. Use DownloadRecordingTo for longer recordings.
func (sm *SessionManager) DownloadRecording(ctx context.Context, id string) ([]byte, error) {
	var buf bytes.Buffer
	if err := sm.downloadRecording(ctx, id, &buf, 64<<20); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DownloadRecordingTo streams the recording to dst. On error dst may contain a prefix.
func (sm *SessionManager) DownloadRecordingTo(ctx context.Context, id string, dst io.Writer) error {
	if absent(dst) {
		return ErrInvalidRequest
	}
	return sm.downloadRecording(ctx, id, dst, -1)
}

func (sm *SessionManager) downloadRecording(ctx context.Context, id string, dst io.Writer, limit int64) error {
	r, err := sm.request(ctx, Object{"type": "call.recording.url", "data": Object{"recordingId": id}}, requestTimeout)
	if err != nil {
		return err
	}
	body, err := openDownload(ctx, str(r, "url"), str(r, "token"), ErrRecordingDownload)
	if err != nil {
		return err
	}
	defer body.Close()
	if limit < 0 {
		_, err = io.Copy(dst, body)
		return err
	}
	n, err := io.Copy(dst, io.LimitReader(body, limit+1))
	if n > limit {
		return fmt.Errorf("%w: recording exceeds memory limit; use DownloadRecordingTo", ErrRecordingDownload)
	}
	return err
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
		r, h, opts := sm.run, sm.recordings.handler, sm.recordings.options
		sm.mu.Unlock()
		if r != nil {
			if err := sm.listForHandler(r.ctx, h, opts); err != nil && r.ctx.Err() == nil {
				sm.config.Logger.Warn("AgentDuet recording listing failed", "errorType", fmt.Sprintf("%T", err))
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
func (sm *SessionManager) listForHandler(ctx context.Context, h RecordingHandler, opts RecordingOptions) error {
	sm.mu.Lock()
	stale := maps.Clone(sm.recordings.handed)
	maps.Copy(stale, sm.recordings.acked)
	sm.mu.Unlock()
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
			delete(stale, id)
			sm.mu.Lock()
			acked, handed := sm.recordings.acked[id], sm.recordings.handed[id]
			sm.mu.Unlock()
			if acked {
				continue
			}
			if !handed {
				err = runHandler(sm.config.Logger, "recording", "recordingId", id, func() error { return h(ctx, rec) })
				if errors.Is(err, ErrRecordingNotFound) {
					sm.mu.Lock()
					sm.recordings.handed[id] = true
					if sm.recordings.running && sm.recordings.acked == nil {
						sm.recordings.acked = make(map[string]bool)
					}
					sm.recordings.acked[id] = true
					sm.mu.Unlock()
					continue
				}
				if err != nil {
					continue
				}
				sm.mu.Lock()
				sm.recordings.handed[id] = true
				acked = sm.recordings.acked[id]
				sm.mu.Unlock()
			}
			if !opts.ManualAck && !acked {
				if _, e := sm.AckCallRecordings(ctx, []string{id}); e != nil {
					sm.config.Logger.Warn("recording acknowledgement failed", "recordingId", id)
				}
			}
		}
		cursor = page.NextCursor
		if cursor == "" {
			sm.mu.Lock()
			for id := range stale {
				delete(sm.recordings.acked, id)
				delete(sm.recordings.handed, id)
			}
			sm.mu.Unlock()
			return nil
		}
		if cursors[cursor] {
			return fmt.Errorf("%w: repeated recording cursor", ErrInvalidRequest)
		}
		cursors[cursor] = true
	}
}
