package agentduet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"sync"
	"time"
)

// MaxMediaUIDs limits the number of attachments in a download batch.
const MaxMediaUIDs = 100

// Allow small metadata discrepancies without letting one attachment exhaust the batch.
const mediaSizeSlack int64 = 64 << 10

// MediaUID describes the channel routing used to mint a batch of download credentials.
// WireData contains the group's routing fields. The SDK adds mediaUids for the wave.
type MediaUID interface {
	UID() string
	WireType() string
	Validate() error
	WireData(subscriberID string) Object
	SizeBytes() int64
}

// DduetMediaAttachment contains metadata and routing information for a received attachment.
type DduetMediaAttachment struct {
	MediaUID, SessionUID, BAUID, Filename, MimeType string
	Size, Width, Height                             int64
	Duration                                        time.Duration
	ThumbnailMediaUID, Blurhash                     string
	Raw                                             Object
}

// UID identifies the attachment when minting download credentials.
func (a DduetMediaAttachment) UID() string { return a.MediaUID }

// WireType returns the protocol operation for minting transfer credentials.
func (DduetMediaAttachment) WireType() string { return "dduet.media.urls" }

// Validate checks the attachment's identifiers and declared size.
func (a DduetMediaAttachment) Validate() error {
	if optional(a.MediaUID) == "" || optional(a.SessionUID) == "" || a.Size < 0 {
		return fmt.Errorf("%w: invalid media attachment", ErrInvalidRequest)
	}
	return nil
}

// WireData supplies channel-specific fields for the request.
func (a DduetMediaAttachment) WireData(sub string) Object {
	return Object{"baUid": sub, "sessionUid": a.SessionUID}
}

// SizeBytes returns the declared file size in bytes, or zero when unknown.
func (a DduetMediaAttachment) SizeBytes() int64 { return a.Size }

// Attachments collects downloadable attachments from all message parts.
func (m DduetMessage) Attachments() []MediaUID {
	var out []MediaUID
	for _, p := range m.Parts() {
		node := object(p[str(p, "type")])
		for _, a := range objects(node["attachments"]) {
			out = append(out, DduetMediaAttachment{
				MediaUID: str(a, "mediaUid"), SessionUID: m.SessionUID, BAUID: m.BAUID,
				Filename: str(a, "filename"), MimeType: str(a, "mimeType"), Size: mediaInt(a["size"]),
				Width: integer(a["width"]), Height: integer(a["height"]), Duration: wireDuration(mediaInt(a["durationMs"])),
				ThumbnailMediaUID: str(a, "thumbnailMediaUid"), Blurhash: str(a, "blurhash"), Raw: a,
			})
		}
	}
	return out
}

// Protobuf JSON permits a decimal string for 64-bit integer fields.
func mediaInt(v any) int64 {
	if s, ok := v.(string); ok {
		n, _ := strconv.ParseInt(s, 10, 64)
		return n
	}
	return integer(v)
}

// DownloadedMedia holds the bytes or error for one requested attachment.
type DownloadedMedia struct {
	Attachment MediaUID
	Data       []byte
	Error      error
}

// OK reports whether this attachment downloaded successfully.
func (d DownloadedMedia) OK() bool { return d.Error == nil }

// DownloadMediaOptions bounds actual batch bytes and concurrent transfers. Zero selects 64 MiB and four workers.
// Each attachment with a positive declared size is also limited to that size plus
// 64 KiB, capped at MaxTotalBytes. A zero (unknown) size uses the batch limit.
type DownloadMediaOptions struct {
	MaxTotalBytes int64
	Concurrency   int
}
type mediaGroup struct {
	verb    string
	data    Object
	indices []int
}

// DownloadMedia downloads one attachment with a 64 MiB in-memory limit and,
// when its declared size is positive, a declared-size-plus-64-KiB limit.
func (s *Session) DownloadMedia(ctx context.Context, a MediaUID) ([]byte, error) {
	batch, err := s.DownloadMediaAll(ctx, []MediaUID{a}, DownloadMediaOptions{Concurrency: 1})
	if err != nil {
		return nil, err
	}
	return batch[0].Data, batch[0].Error
}

// DownloadMediaAll downloads in bounded waves, preserving input order and reporting per-item errors.
// Size limit violations return ErrMediaTooLarge. A failed download discards its
// partial bytes and releases their budget for other attachments.
func (s *Session) DownloadMediaAll(ctx context.Context, attachments []MediaUID, o DownloadMediaOptions) ([]DownloadedMedia, error) {
	if len(attachments) < 1 || len(attachments) > MaxMediaUIDs {
		return nil, ErrInvalidRequest
	}
	if o.Concurrency == 0 {
		o.Concurrency = 4
	}
	if o.MaxTotalBytes == 0 {
		o.MaxTotalBytes = 64 << 20
	}
	if o.Concurrency < 1 || o.MaxTotalBytes < 0 {
		return nil, ErrInvalidRequest
	}
	budget := mediaBudget{remaining: o.MaxTotalBytes}
	remaining := o.MaxTotalBytes
	out := make([]DownloadedMedia, len(attachments))
	limits := make([]int64, len(attachments))
	groups := make(map[string]*mediaGroup)
	var order []*mediaGroup
	for i, a := range attachments {
		if absent(a) || a.WireType() == "" || optional(a.UID()) == "" {
			return nil, ErrInvalidRequest
		}
		if err := a.Validate(); err != nil {
			return nil, err
		}
		declared := a.SizeBytes()
		if declared < 0 {
			return nil, fmt.Errorf("%w: negative declared media size", ErrInvalidRequest)
		}
		if declared > remaining {
			return nil, fmt.Errorf("%w: declared media exceeds batch limit", ErrMediaTooLarge)
		}
		remaining -= declared
		limits[i] = o.MaxTotalBytes
		if declared > 0 {
			// Bound the addition to avoid overflowing int64 for large custom budgets.
			limits[i] = declared + min(mediaSizeSlack, o.MaxTotalBytes-declared)
		}
		out[i].Attachment = a
		data := a.WireData(s.subscriberID)
		key, err := json.Marshal(data)
		if err != nil || data == nil {
			return nil, ErrInvalidRequest
		}
		k := a.WireType() + " " + string(key)
		g := groups[k]
		if g == nil {
			g = &mediaGroup{verb: a.WireType(), data: maps.Clone(data)}
			groups[k] = g
			order = append(order, g)
		}
		g.indices = append(g.indices, i)
	}
	for _, g := range order {
		for start := 0; start < len(g.indices); {
			end := start + min(o.Concurrency, len(g.indices)-start)
			wave := g.indices[start:end]
			start = end
			ids := make([]string, len(wave))
			for i, idx := range wave {
				ids[i] = attachments[idx].UID()
			}
			g.data["mediaUids"] = ids
			r, err := s.sm.request(ctx, Object{"type": g.verb, "data": g.data}, requestTimeout)
			if err != nil {
				return nil, err
			}
			minted := objects(r["media"])
			var wg sync.WaitGroup
			for j, idx := range wave {
				if j >= len(minted) || str(minted[j], "mediaUid") != ids[j] {
					out[idx].Error = fmt.Errorf("%w: missing media credential", ErrMediaDownload)
					continue
				}
				entry := minted[j]
				wg.Add(1)
				go func() {
					defer wg.Done()
					out[idx].Data, out[idx].Error = budget.download(ctx, entry, limits[idx])
				}()
			}
			wg.Wait()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			for _, idx := range wave {
				if errors.Is(out[idx].Error, ErrQuotaExceeded) {
					return nil, out[idx].Error
				}
			}
		}
	}
	return out, nil
}

// Minted capabilities use their own HTTP transport. The platform's client
// certificate, cookies and API credentials never participate in a media fetch.
var transferClient = &http.Client{Transport: &http.Transport{
	Proxy: http.ProxyFromEnvironment, ForceAttemptHTTP2: true,
	IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second,
}, CheckRedirect: func(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return fmt.Errorf("too many transfer redirects")
	}
	original := via[0].URL
	if req.URL.Scheme != original.Scheme || !strings.EqualFold(req.URL.Host, original.Host) {
		req.Header.Del("Authorization")
	}
	return nil
}}

func credentialRequest(ctx context.Context, method, endpoint, token string, body io.Reader) (*http.Request, error) {
	if optional(endpoint) == "" || optional(token) == "" {
		return nil, fmt.Errorf("%w: missing transfer credentials", ErrInvalidRequest)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil || (req.URL.Scheme != "http" && req.URL.Scheme != "https") || req.URL.User != nil {
		return nil, fmt.Errorf("%w: invalid transfer URL", ErrInvalidRequest)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	return req, nil
}
func transferError(resp *http.Response, kind error) *SDKError {
	detail, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	e := &SDKError{Kind: kind, StatusCode: resp.StatusCode, Detail: string(detail)}
	if n, err := strconv.ParseInt(resp.Header.Get("Retry-After"), 10, 32); err == nil && n >= 0 {
		d := time.Duration(n) * time.Second
		e.RetryAfter = &d
	}
	return e
}
func openDownload(ctx context.Context, endpoint, token string, kind error) (io.ReadCloser, error) {
	req, err := credentialRequest(ctx, "GET", endpoint, token, nil)
	if err != nil {
		return nil, err
	}
	if kind == ErrMediaDownload {
		req.Header.Set("Accept", "application/json")
	}
	resp, err := transferClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrTransport, err)
	}
	if resp.StatusCode/100 != 2 {
		defer resp.Body.Close()
		if kind == ErrRecordingDownload {
			if resp.StatusCode == 404 {
				kind = ErrRecordingNotFound
			}
		} else {
			switch resp.StatusCode {
			case 404:
				kind = ErrMediaNotFound
			case 429:
				kind = ErrQuotaExceeded
			}
		}
		return nil, transferError(resp, kind)
	}
	return resp.Body, nil
}

// Concurrent downloads reserve bytes before growing their individual buffers.
type mediaBudget struct {
	mu        sync.Mutex
	remaining int64
}
type mediaBuffer struct {
	buf       bytes.Buffer
	budget    *mediaBudget
	remaining int64
}

func (b *mediaBuffer) Write(p []byte) (int, error) {
	if int64(len(p)) > b.remaining {
		return 0, fmt.Errorf("%w: downloaded media exceeds attachment limit", ErrMediaTooLarge)
	}
	b.budget.mu.Lock()
	defer b.budget.mu.Unlock()
	if int64(len(p)) > b.budget.remaining {
		return 0, fmt.Errorf("%w: downloaded media exceeds batch limit", ErrMediaTooLarge)
	}
	n, err := b.buf.Write(p)
	b.budget.remaining -= int64(n)
	b.remaining -= int64(n)
	return n, err
}
func (b *mediaBudget) download(ctx context.Context, entry Object, limit int64) ([]byte, error) {
	body, err := openDownload(ctx, str(entry, "downloadUrl"), str(entry, "token"), ErrMediaDownload)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	dst := mediaBuffer{budget: b, remaining: limit}
	if _, err := io.Copy(&dst, body); err != nil {
		b.mu.Lock()
		b.remaining += int64(dst.buf.Len())
		b.mu.Unlock()
		return nil, err
	}
	return dst.buf.Bytes(), nil
}

// MediaFile holds the bytes, filename and MIME type for upload.
type MediaFile struct {
	Data               []byte
	Filename, MimeType string
}

// SizeBytes returns the file size in bytes.
func (m MediaFile) SizeBytes() int { return len(m.Data) }

// UploadDduetMedia requests a DDUET upload credential for the embedded file.
type UploadDduetMedia struct{ MediaFile }

// WireType returns the protocol operation for minting transfer credentials.
func (UploadDduetMedia) WireType() string { return "dduet.media.upload" }

// WireData supplies channel-specific fields for the request.
func (UploadDduetMedia) WireData(sub string) Object { return Object{"baUid": sub} }

// UploadedMedia identifies a completed upload that can be attached to a DDUET message.
type UploadedMedia struct {
	MediaUID, Filename, MimeType string
	Size                         int64
}

func mediaKind(contentType string) string {
	major, _, _ := strings.Cut(strings.ToLower(contentType), "/")
	switch major {
	case "image", "video", "audio":
		return major
	}
	return "document"
}

// DefaultKind maps the MIME type to a DDUET media kind.
func (m UploadedMedia) DefaultKind() string { return mediaKind(m.MimeType) }

// AsPart builds a DDUET attachment part with an optional caption.
func (m UploadedMedia) AsPart(kind, caption string) Object {
	if kind == "" {
		kind = m.DefaultKind()
	}
	node := Object{"attachments": []Object{{"mediaUid": m.MediaUID, "filename": m.Filename, "mimeType": m.MimeType, "size": m.Size}}}
	if caption != "" {
		node["caption"] = caption
	}
	return Object{"type": kind, kind: node}
}

// UploadMediaRequest describes a file and the mint operation for its channel.
type UploadMediaRequest interface {
	File() MediaFile
	WireType() string
	WireData(subscriberID string) Object
}

// File supplies the embedded file to the upload operation.
func (m MediaFile) File() MediaFile { return m }

// UploadMedia mints a scoped credential and uploads a multipart file.
func (s *Session) UploadMedia(ctx context.Context, media UploadMediaRequest) (UploadedMedia, error) {
	var out UploadedMedia
	if absent(media) || media.WireType() == "" {
		return out, ErrInvalidRequest
	}
	m := media.File()
	if optional(m.Filename) == "" || strings.ContainsAny(m.Filename+m.MimeType, "\r\n") {
		return out, ErrInvalidRequest
	}
	if _, _, err := mime.ParseMediaType(m.MimeType); err != nil {
		return out, fmt.Errorf("%w: invalid media content type", ErrInvalidRequest)
	}
	limit := 100 << 20
	switch mediaKind(m.MimeType) {
	case "image":
		limit = 5 << 20
	case "audio", "video":
		limit = 16 << 20
	}
	if len(m.Data) > limit {
		return out, &SDKError{Kind: ErrMediaTooLarge, StatusCode: 413, Detail: "declared MIME type size limit exceeded"}
	}
	r, err := s.sm.request(ctx, Object{"type": media.WireType(), "data": media.WireData(s.subscriberID)}, requestTimeout)
	if err != nil {
		return out, err
	}
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", mime.FormatMediaType("form-data", map[string]string{"name": "file", "filename": m.Filename}))
	h.Set("Content-Type", m.MimeType)
	part, err := w.CreatePart(h)
	if err != nil {
		return out, err
	}
	if _, err = part.Write(m.Data); err != nil {
		return out, err
	}
	if err = w.Close(); err != nil {
		return out, err
	}
	req, err := credentialRequest(ctx, "POST", str(r, "uploadUrl"), str(r, "token"), &buf)
	if err != nil {
		return out, err
	}
	req.Header.Set("Content-Type", w.FormDataContentType())
	req.Header.Set("Accept", "application/json")
	resp, err := transferClient.Do(req)
	if err != nil {
		return out, fmt.Errorf("%w: %w", ErrTransport, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		kind := ErrMediaUpload
		switch resp.StatusCode {
		case 413:
			kind = ErrMediaTooLarge
		case 429:
			kind = ErrQuotaExceeded
		}
		return out, transferError(resp, kind)
	}
	var body Object
	err = json.NewDecoder(resp.Body).Decode(&body)
	uid := str(body, "mediaUid")
	if uid == "" {
		uid = str(body, "media_uid")
	}
	if err != nil || optional(uid) == "" {
		return out, &SDKError{Kind: ErrMediaUpload, StatusCode: resp.StatusCode, Detail: "missing media UID"}
	}
	return UploadedMedia{uid, m.Filename, m.MimeType, int64(len(m.Data))}, nil
}
