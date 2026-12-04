package agentduet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMintWavesAndUpload(t *testing.T) {
	var gets atomic.Int32
	extra := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer media" || r.Header.Get("Accept") != "application/json" || r.Header.Get("x-api-key") != "" || r.Header.Get("x-connector-uuid") != "" {
			t.Error("media credential boundary")
		}
		switch r.URL.Path {
		case "/ok":
			gets.Add(1)
			fmt.Fprint(w, "bytes")
		case "/missing":
			gets.Add(1)
			http.NotFound(w, r)
		case "/quota":
			w.Header().Set("Retry-After", "4")
			w.WriteHeader(429)
		case "/upload":
			if r.Method != "POST" {
				t.Error("upload method")
			}
			file, h, err := r.FormFile("file")
			if err != nil {
				t.Error(err)
				return
			}
			defer file.Close()
			b, err := io.ReadAll(file)
			if err != nil || h.Filename != "pic.png" || h.Header.Get("Content-Type") != "image/png" || string(b) != "image" {
				t.Error(h, err)
			}
			fmt.Fprint(w, `{"media_uid":"uploaded"}`)
		default:
			http.NotFound(w, r)
		}
	})
	f := newFixture(t, extra, SessionManagerConfig{})
	p := f.connect(t)
	s := f.session(t, p)
	inputs := []MediaUID{
		DduetMediaAttachment{MediaUID: "a", SessionUID: "one", Size: 4},
		DduetMediaAttachment{MediaUID: "b", SessionUID: "two", Size: 3},
		DduetMediaAttachment{MediaUID: "c", SessionUID: "one", Size: 2},
		DduetMediaAttachment{MediaUID: "d", SessionUID: "one", Size: 1},
	}
	if _, err := s.DownloadMediaAll(f.ctx, inputs, DownloadMediaOptions{MaxTotalBytes: 9}); !errors.Is(err, ErrMediaTooLarge) {
		t.Fatal("missing preflight size check")
	}
	batch := async(func() ([]DownloadedMedia, error) {
		return s.DownloadMediaAll(f.ctx, inputs, DownloadMediaOptions{Concurrency: 2})
	})
	for i, ids := range [][]any{{"a", "c"}, {"d"}, {"b"}} {
		r := p.read(t, "dduet.media.urls")
		d := object(r["data"])
		if len(r) != 3 || d["baUid"] != "ba" || !reflect.DeepEqual(d["mediaUids"], ids) {
			t.Fatal(r)
		}
		if i == 1 && gets.Load() != 2 {
			t.Fatal("minted ahead of available fetch slots")
		}
		var entries []Object
		for _, id := range ids {
			path := "/ok"
			if id == "c" {
				path = "/missing"
			}
			entries = append(entries, Object{"mediaUid": id, "downloadUrl": f.server.URL + path, "token": "media"})
		}
		p.reply(t, r, Object{"media": entries}, "")
	}
	result := success(t, batch)
	for i, v := range result {
		if v.Attachment.UID() != inputs[i].UID() {
			t.Fatal("out-of-order result")
		}
		if i == 2 {
			if !errors.Is(v.Error, ErrMediaNotFound) {
				t.Fatal(v)
			}
		} else if !v.OK() || string(v.Data) != "bytes" {
			t.Fatal(v)
		}
	}
	quota := async(func() ([]byte, error) { return s.DownloadMedia(f.ctx, inputs[0]) })
	p.reply(t, p.read(t, "dduet.media.urls"), Object{"media": []Object{{"mediaUid": "a", "downloadUrl": f.server.URL + "/quota", "token": "media"}}}, "")
	e := receive(t, quota).err
	var de *SDKError
	if !errors.Is(e, ErrQuotaExceeded) || !errors.As(e, &de) || de.RetryAfter == nil || *de.RetryAfter != 4*time.Second {
		t.Fatal(e)
	}
	upload := async(func() (UploadedMedia, error) {
		return s.UploadMedia(f.ctx, UploadDduetMedia{MediaFile{[]byte("image"), "pic.png", "image/png"}})
	})
	r := p.read(t, "dduet.media.upload")
	if len(r) != 3 || !reflect.DeepEqual(r["data"], Object{"baUid": "ba"}) {
		t.Fatal(r)
	}
	p.reply(t, r, Object{"uploadUrl": f.server.URL + "/upload", "token": "media"}, "")
	m := success(t, upload)
	part := m.AsPart("", "caption")
	if m.MediaUID != "uploaded" || part["type"] != "image" || object(part["image"])["caption"] != "caption" {
		t.Fatal(m, part)
	}
}

func TestDownloadMediaSizeLimits(t *testing.T) {
	for _, tt := range []struct {
		name     string
		declared int64
		actual   int
		total    int64
		tooLarge bool
	}{
		{"declared", 1024, 1024, 1 << 20, false},
		{"allowance boundary", 1024, 1024 + 64<<10, 1 << 20, false},
		{"allowance exceeded", 1024, 1025 + 64<<10, 1 << 20, true},
		{"unknown size", 0, 64 << 10, 64 << 10, false},
		{"unknown exceeds budget", 0, 64<<10 + 1, 64 << 10, true},
		{"batch boundary", 1, 5, 5, false},
		{"batch exceeded", 1, 6, 5, true},
		{"large declared size does not overflow", math.MaxInt64 - 1, 6, math.MaxInt64, false},
	} {
		for _, chunked := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/chunked=%t", tt.name, chunked), func(t *testing.T) {
				payload := strings.Repeat("a", tt.actual)
				f := newFixture(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					if chunked {
						w.(http.Flusher).Flush()
					} else {
						w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
					}
					io.WriteString(w, payload)
				}), SessionManagerConfig{})
				p := f.connect(t)
				s := f.session(t, p)
				batch := async(func() ([]DownloadedMedia, error) {
					return s.DownloadMediaAll(f.ctx, []MediaUID{DduetMediaAttachment{MediaUID: "m", SessionUID: "s", Size: tt.declared}}, DownloadMediaOptions{MaxTotalBytes: tt.total})
				})
				p.reply(t, p.read(t, "dduet.media.urls"), Object{"media": []Object{{"mediaUid": "m", "token": "jwt", "downloadUrl": f.server.URL + "/media"}}}, "")
				r := success(t, batch)[0]
				if tt.tooLarge {
					if !errors.Is(r.Error, ErrMediaTooLarge) || r.Data != nil {
						t.Fatalf("expected size error without partial data, got %v (%d bytes)", r.Error, len(r.Data))
					}
				} else if r.Error != nil || string(r.Data) != payload {
					t.Fatalf("download: %v (%d bytes)", r.Error, len(r.Data))
				}
			})
		}
	}
}

func TestDownloadMediaOverrunStopsStream(t *testing.T) {
	closed := make(chan struct{}, 1)
	f := newFixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()
		io.WriteString(w, strings.Repeat("a", 64<<10+2))
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
			closed <- struct{}{}
		case <-time.After(5 * time.Second):
		}
	}), SessionManagerConfig{})
	p := f.connect(t)
	s := f.session(t, p)
	download := async(func() ([]byte, error) {
		return s.DownloadMedia(f.ctx, DduetMediaAttachment{MediaUID: "m", SessionUID: "s", Size: 1})
	})
	p.reply(t, p.read(t, "dduet.media.urls"), Object{"media": []Object{{"mediaUid": "m", "token": "jwt", "downloadUrl": f.server.URL + "/media"}}}, "")
	if r := receive(t, download); !errors.Is(r.err, ErrMediaTooLarge) || r.v != nil {
		t.Fatalf("expected immediate size error without partial data: %v", r.err)
	}
	receive(t, closed)
}

func TestDownloadMediaOverrunReleasesBatchBudget(t *testing.T) {
	const total = 96 << 10
	f := newFixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		size := total
		if r.URL.Path == "/oversized" {
			size = 64<<10 + 2
		}
		io.WriteString(w, strings.Repeat("a", size))
	}), SessionManagerConfig{})
	p := f.connect(t)
	s := f.session(t, p)
	batch := async(func() ([]DownloadedMedia, error) {
		return s.DownloadMediaAll(f.ctx, []MediaUID{
			DduetMediaAttachment{MediaUID: "oversized", SessionUID: "s", Size: 1},
			DduetMediaAttachment{MediaUID: "valid", SessionUID: "s", Size: total},
		}, DownloadMediaOptions{MaxTotalBytes: total + 1, Concurrency: 1})
	})
	for _, id := range []string{"oversized", "valid"} {
		p.reply(t, p.read(t, "dduet.media.urls"), Object{"media": []Object{{"mediaUid": id, "token": "jwt", "downloadUrl": f.server.URL + "/" + id}}}, "")
	}
	results := success(t, batch)
	if !errors.Is(results[0].Error, ErrMediaTooLarge) || results[0].Data != nil || results[1].Error != nil || len(results[1].Data) != total {
		t.Fatalf("budget was not released: first %v, second %v (%d bytes)", results[0].Error, results[1].Error, len(results[1].Data))
	}
}

type mediaReadFunc func([]byte) (int, error)

func (f mediaReadFunc) Read(p []byte) (int, error) { return f(p) }

type mediaRoundTripFunc func(*http.Request) (*http.Response, error)

func (f mediaRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type mediaRefundBody struct {
	io.Reader
	closed chan struct{}
}

func (b mediaRefundBody) Close() error { close(b.closed); return nil }

func TestDownloadMediaConcurrentRefund(t *testing.T) {
	const total = 96 << 10
	const prefix = 16 << 10
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	s := f.session(t, p)
	ctx, cancel := context.WithCancel(f.ctx)
	consumed := make(chan struct{}, 2)
	resumeOversized, resumeValid := make(chan struct{}), make(chan struct{})
	oversizedClosed, validClosed := make(chan struct{}), make(chan struct{})
	finished := make(chan struct{})
	original := transferClient
	// This test is deliberately nonparallel because it replaces the transfer client.
	// Control body reads, rather than HTTP writes, to observe bytes already charged
	// to the budget before releasing the next chunk.
	transferClient = &http.Client{Transport: mediaRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		size, resume, closed := total, resumeValid, validClosed
		if r.URL.Path == "/oversized" {
			size, resume, closed = 64<<10+2, resumeOversized, oversizedClosed
		}
		gate := mediaReadFunc(func([]byte) (int, error) {
			consumed <- struct{}{}
			select {
			case <-resume:
				return 0, io.EOF
			case <-r.Context().Done():
				return 0, r.Context().Err()
			}
		})
		body := mediaRefundBody{Reader: io.MultiReader(
			strings.NewReader(strings.Repeat("a", prefix)),
			gate,
			strings.NewReader(strings.Repeat("a", size-prefix)),
		), closed: closed}
		return &http.Response{StatusCode: http.StatusOK, Body: body, Header: make(http.Header)}, nil
	})}
	t.Cleanup(func() {
		cancel()
		<-finished
		transferClient = original
	})
	batch := async(func() ([]DownloadedMedia, error) {
		defer close(finished)
		return s.DownloadMediaAll(ctx, []MediaUID{
			DduetMediaAttachment{MediaUID: "oversized", SessionUID: "s", Size: 1},
			DduetMediaAttachment{MediaUID: "valid", SessionUID: "s", Size: total},
		}, DownloadMediaOptions{MaxTotalBytes: total + 1, Concurrency: 2})
	})
	var entries []Object
	for _, id := range []string{"oversized", "valid"} {
		entries = append(entries, Object{"mediaUid": id, "token": "jwt", "downloadUrl": f.server.URL + "/" + id})
	}
	p.reply(t, p.read(t, "dduet.media.urls"), Object{"media": entries}, "")
	receive(t, consumed)
	receive(t, consumed)
	close(resumeOversized)
	// download closes the failed body after refunding its partial-byte budget.
	select {
	case <-oversizedClosed:
	case <-ctx.Done():
		t.Fatal("oversized download did not close", ctx.Err())
	}
	select {
	case <-validClosed:
		t.Fatal("valid download ended before the concurrent refund")
	default:
	}
	close(resumeValid)
	results := success(t, batch)
	if !errors.Is(results[0].Error, ErrMediaTooLarge) || results[0].Data != nil {
		t.Fatalf("expected oversized attachment failure without partial data: %v", results[0].Error)
	}
	if results[1].Error != nil || string(results[1].Data) != strings.Repeat("a", total) {
		t.Fatalf("active download could not use refunded budget: %v (%d bytes)", results[1].Error, len(results[1].Data))
	}
}

func TestDownloadMediaSharedBatchLimit(t *testing.T) {
	for _, concurrency := range []int{1, 2} {
		t.Run(fmt.Sprint(concurrency), func(t *testing.T) {
			f := newFixture(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				io.WriteString(w, strings.Repeat("a", 16<<10))
			}), SessionManagerConfig{})
			p := f.connect(t)
			s := f.session(t, p)
			batch := async(func() ([]DownloadedMedia, error) {
				return s.DownloadMediaAll(f.ctx, []MediaUID{
					DduetMediaAttachment{MediaUID: "a", SessionUID: "s", Size: 1},
					DduetMediaAttachment{MediaUID: "b", SessionUID: "s", Size: 1},
				}, DownloadMediaOptions{MaxTotalBytes: 24 << 10, Concurrency: concurrency})
			})
			for i := 0; i < 2; i += concurrency {
				r := p.read(t, "dduet.media.urls")
				var entries []Object
				for _, id := range object(r["data"])["mediaUids"].([]any) {
					entries = append(entries, Object{"mediaUid": id, "token": "jwt", "downloadUrl": f.server.URL + "/media"})
				}
				p.reply(t, r, Object{"media": entries}, "")
			}
			total, failures := 0, 0
			for _, r := range success(t, batch) {
				total += len(r.Data)
				if r.Error != nil {
					failures++
					if !errors.Is(r.Error, ErrMediaTooLarge) || r.Data != nil {
						t.Fatal(r.Error)
					}
				}
			}
			if total > 24<<10 || failures == 0 {
				t.Fatalf("batch limit not enforced: %d bytes, %d failures", total, failures)
			}
		})
	}
}
func recording(id string) Object {
	return Object{"recordingId": id, "txnUuid": "call", "subscriber": "sub", "participant": "peer", "channel": "WA", "trigger": "new_condition", "audioChannels": Object{"left": "participant", "right": "subscriber"}}
}
func TestRecordingSweepRetriesOnlyAcknowledgement(t *testing.T) {
	f := newFixture(t, nil, SessionManagerConfig{})
	p := f.connect(t)
	if err := f.sm.Start(f.ctx); err != nil {
		t.Fatal(err)
	}
	p.send(t, Object{"type": "call.recordings.available", "data": Object{"pendingCount": 3}})
	noFrame(t, p)
	offered := make(chan CallRecording, 5)
	if err := f.sm.OnCallRecording(func(_ context.Context, r CallRecording) error {
		offered <- r
		if r.RecordingID == "failure" {
			return errors.New("storage offline")
		}
		return nil
	}, RecordingOptions{}); err != nil {
		t.Fatal(err)
	}
	list := p.read(t, "call.recordings.list")
	if integer(object(list["data"])["limit"]) != 100 {
		t.Fatal(list)
	}
	// This notification arrives while listing. One follow-up must run.
	p.send(t, Object{"type": "call.recordings.available", "data": Object{"pendingCount": 2}})
	p.reply(t, list, Object{"recordings": []Object{recording("done")}, "nextCursor": "page2"}, "")
	if r := receive(t, offered); r.RecordingID != "done" || r.AudioChannels.Left != "participant" || r.Trigger != "new_condition" {
		t.Fatal(r)
	}
	ack := p.read(t, "call.recording.ack")
	p.reply(t, ack, nil, "REMOTE_ERROR")
	list = p.read(t, "call.recordings.list")
	if object(list["data"])["cursor"] != "page2" {
		t.Fatal(list)
	}
	p.reply(t, list, Object{"recordings": []Object{recording("failure")}}, "")
	receive(t, offered)
	list = p.read(t, "call.recordings.list")
	p.reply(t, list, Object{"recordings": []Object{recording("done"), recording("failure")}}, "")
	ack = p.read(t, "call.recording.ack")
	if !reflect.DeepEqual(object(ack["data"])["recordingIds"], []any{"done"}) {
		t.Fatal(ack)
	}
	p.reply(t, ack, Object{"acked": 1}, "")
	if r := receive(t, offered); r.RecordingID != "failure" {
		t.Fatal(r)
	}
	noFrame(t, p)
}
func TestRecordingManualAckAndDownload(t *testing.T) {
	extra := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-api-key") != "" || r.Header.Get("Authorization") != "Bearer recording-token" {
			t.Error("recording leaked connector credentials")
		}
		if r.Header.Get("Accept") == "application/json" {
			http.Error(w, "only audio/ogg available", http.StatusNotAcceptable)
			return
		}
		w.Header().Set("Content-Type", "audio/ogg")
		w.WriteHeader(206)
		fmt.Fprint(w, "ogg")
	})
	f := newFixture(t, extra, SessionManagerConfig{})
	p := f.connect(t)
	handled := make(chan struct{}, 1)
	if err := f.sm.OnCallRecording(func(context.Context, CallRecording) error { handled <- struct{}{}; return nil }, RecordingOptions{ManualAck: true}); err != nil {
		t.Fatal(err)
	}
	if err := f.sm.Start(f.ctx); err != nil {
		t.Fatal(err)
	}
	p.reply(t, p.read(t, "call.recordings.list"), Object{"recordings": []Object{recording("r")}}, "")
	receive(t, handled)
	noFrame(t, p)
	download := async(func() ([]byte, error) { return f.sm.DownloadRecording(f.ctx, "r") })
	p.reply(t, p.read(t, "call.recording.url"), Object{"url": f.server.URL + "/record", "token": "recording-token"}, "")
	if string(success(t, download)) != "ogg" {
		t.Fatal("download")
	}
	ids := make([]string, 101)
	for i := range ids {
		ids[i] = fmt.Sprint(i)
	}
	ack := async(func() (int, error) { return f.sm.AckCallRecordings(f.ctx, ids) })
	for _, n := range []int{100, 1} {
		r := p.read(t, "call.recording.ack")
		if len(object(r["data"])["recordingIds"].([]any)) != n {
			t.Fatal(r)
		}
		p.reply(t, r, Object{"acked": n}, "")
	}
	if success(t, ack) != 101 {
		t.Fatal("wrong ack count")
	}
}
func TestAttachmentMetadata(t *testing.T) {
	var payload Object
	if err := decode([]byte(`{"baUid":"ba","sessionUid":"s","content":{"parts":[{"type":"image","image":{"attachments":[{"mediaUid":"m","size":"123","blurhash":"h"}]}}]}}`), &payload); err != nil {
		t.Fatal(err)
	}
	m := IncomingMessage{FromAddress: Dduet("u"), Payload: payload}
	a := m.Dduet().Attachments()[0].(DduetMediaAttachment)
	if a.MediaUID != "m" || a.Size != 123 || a.SessionUID != "s" || a.BAUID != "ba" || a.Blurhash != "h" {
		t.Fatal(a)
	}
	invalid := strings.Repeat("🙂", 501)
	if err := (TriggerConditions{CallFallback: FallbackDrop, DropMessage: &invalid}).Validate(); err == nil {
		t.Fatal("message too long")
	}
}
