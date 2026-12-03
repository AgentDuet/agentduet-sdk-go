package agentduet

import (
	"context"
	"errors"
	"fmt"
	"io"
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
	if _, err := s.DownloadMediaAll(f.ctx, inputs, DownloadMediaOptions{MaxTotalBytes: 9}); err == nil {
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
