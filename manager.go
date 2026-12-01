package agentduet

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type smLink struct {
	*socket
	id        string
	mu        sync.Mutex
	eventsMu  sync.Mutex
	events    []Object
	reporting bool
	pending   map[string]chan Object
}

func (l *smLink) request(ctx context.Context, f Object, timeout time.Duration) (Object, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	id := NewSessionID()
	f["reqId"] = id
	b, err := json.Marshal(f)
	if err != nil {
		return nil, fmt.Errorf("%w: frame is not JSON serializable", ErrInvalidRequest)
	}
	ch := make(chan Object, 1)
	l.mu.Lock()
	l.pending[id] = ch
	l.mu.Unlock()
	defer func() { l.mu.Lock(); delete(l.pending, id); l.mu.Unlock() }()
	if err = l.write(ctx, websocket.TextMessage, b); err != nil {
		return nil, err
	}
	// A server can send a response immediately before closing the socket.
	var r Object
	select {
	case r = <-ch:
	case <-l.done:
		select {
		case r = <-ch:
		default:
			return nil, ErrTransport
		}
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("%w: %w", ErrRequestTimeout, ctx.Err())
		}
		return nil, ctx.Err()
	}
	if ok, _ := r["ok"].(bool); !ok {
		e := serverError(str(r, "errorCode"), r["errorContent"])
		e.SessionID = str(f, "sessionId")
		return nil, e
	}
	return object(r["content"]), nil
}

type managerRun struct {
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	ready      chan struct{} // replaced on each link loss, under the manager lock
	messages   chan messageTask
	active     map[string]*IncomingFunctionCall
	errorAtEnd error
}

type SessionManager struct {
	config      SessionManagerConfig
	httpClient  *http.Client
	dialer      websocket.Dialer
	mu          sync.Mutex
	run         *managerRun
	link        *smLink
	fatal       error
	started     bool
	nextBackoff *time.Duration
	delivery    deliveryState
	recordings  recordingState
}

func NewSessionManager(config SessionManagerConfig) (*SessionManager, error) {
	c, err := config.Create()
	if err != nil {
		return nil, err
	}
	d := *websocket.DefaultDialer
	t := &http.Transport{Proxy: http.ProxyFromEnvironment, ForceAttemptHTTP2: true}
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		t = base.Clone()
	}
	if c.CertPath != "" {
		cert, e := tls.LoadX509KeyPair(c.CertPath, c.KeyPath)
		if e != nil {
			return nil, fmt.Errorf("%w: %v", ErrAuthentication, e)
		}
		tlsConfig := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
		t.TLSClientConfig = tlsConfig
		d.TLSClientConfig = tlsConfig.Clone()
	}
	client := &http.Client{
		Transport: t,
		// Connector credentials are scoped to the configured platform host.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &SessionManager{config: c, dialer: d, httpClient: client}, nil
}
func (sm *SessionManager) ID() string {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.link != nil {
		return sm.link.id
	}
	return ""
}
func (sm *SessionManager) FatalError() error { sm.mu.Lock(); defer sm.mu.Unlock(); return sm.fatal }
func (sm *SessionManager) openLink(ctx context.Context) (*smLink, error) {
	h, err := sm.config.headers(ctx)
	if err != nil {
		return nil, err
	}
	c, resp, err := sm.dialer.DialContext(ctx, sm.config.BaseURL+"/v1/agent/session-manager", h)
	if err != nil {
		return nil, connectionError(err, resp)
	}
	s := newSocket(c)
	stop := context.AfterFunc(ctx, s.close)
	defer stop()
	c.SetReadLimit(32 << 20)
	b, _ := json.Marshal(Object{"type": "setup", "data": Object{"sampleRate": sm.config.CallAudio.SampleRate, "mediaProtocolVersion": 2, "mediaCapabilities": []string{"credit_push", "framed_audio_v1"}}})
	if err = s.write(ctx, websocket.TextMessage, b); err != nil {
		s.close()
		return nil, err
	}
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	for {
		op, p, e := c.ReadMessage()
		if e != nil {
			s.close()
			return nil, fmt.Errorf("%w: setup failed: %v", ErrTransport, e)
		}
		var f Object
		if op != websocket.TextMessage || decode(p, &f) != nil {
			continue
		}
		if str(f, "type") == "setup.done" {
			c.SetReadDeadline(time.Time{})
			s.heartbeat(15*time.Second, 5*time.Second)
			return &smLink{socket: s, id: str(f, "smWsId"), pending: make(map[string]chan Object)}, nil
		}
		slog.Debug("ignored frame during setup", "type", str(f, "type"))
	}
}
func (sm *SessionManager) begin(retryFirst bool) (*managerRun, bool) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.run != nil {
		return sm.run, false
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &managerRun{
		ctx: ctx, cancel: cancel, done: make(chan struct{}), ready: make(chan struct{}),
		messages: make(chan messageTask, 1000), active: make(map[string]*IncomingFunctionCall),
	}
	sm.run = r
	sm.fatal = nil
	go r.handleMessages()
	go sm.supervise(r, retryFirst)
	return r, true
}
func (sm *SessionManager) supervise(r *managerRun, retryFirst bool) {
	first := true
	defer func() {
		r.cancel()
		sm.mu.Lock()
		sm.run = nil
		sm.started = false
		sm.delivery.gate = nil

		close(r.done)
		sm.mu.Unlock()
	}()
	delay := time.Second
	for r.ctx.Err() == nil {
		link, err := sm.openLink(r.ctx)
		if err != nil {
			if r.ctx.Err() != nil {
				return
			}
			if errors.Is(err, ErrTokenProvider) || (first && !retryFirst) {
				sm.mu.Lock()

				r.errorAtEnd = err
				if errors.Is(err, ErrTokenProvider) {
					sm.fatal = err
				}
				sm.mu.Unlock()
				return
			}
		} else {
			sm.mu.Lock()
			if r.ctx.Err() != nil {
				sm.mu.Unlock()
				link.close()
				return
			}
			sm.link = link
			close(r.ready)
			first = false
			sm.scheduleRecordingsLocked()
			sm.mu.Unlock()
			sm.receive(r, link)
			link.close()
			sm.mu.Lock()
			sm.link = nil
			r.ready = make(chan struct{})
			sm.mu.Unlock()
			delay = time.Second
		}
		sm.mu.Lock()
		window := delay
		if sm.nextBackoff != nil {
			window = *sm.nextBackoff
			sm.nextBackoff = nil
		}
		sm.mu.Unlock()
		timer := time.NewTimer(time.Duration(rand.Float64() * float64(window)))
		select {
		case <-r.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(2*delay, 8*time.Second)
	}
}
func (sm *SessionManager) receive(r *managerRun, l *smLink) {
	for {
		op, p, err := l.conn.ReadMessage()
		if err != nil {
			return
		}
		var f Object
		if op != websocket.TextMessage || decode(p, &f) != nil {
			continue
		}
		switch str(f, "type") {
		case "response":
			l.mu.Lock()
			if ch := l.pending[str(f, "reqId")]; ch != nil {
				select {
				case ch <- f:
				default:
				}
			}
			l.mu.Unlock()
		case "call.notify", "msg.in", "fn.in":
			sm.receiveEvent(r, l, f)
		case "call.recordings.available":
			sm.triggerRecordings()
		default:
			slog.Debug("ignored session manager frame", "type", str(f, "type"))
		}
	}
}
func (sm *SessionManager) connect(ctx context.Context) (*managerRun, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r, owner := sm.begin(false)
	for {
		sm.mu.Lock()
		if sm.run != r || r.ctx.Err() != nil {
			err := r.errorAtEnd
			if err == nil {
				err = ErrTransport
			}
			sm.mu.Unlock()
			return nil, err
		}
		if sm.link != nil {
			sm.mu.Unlock()
			return r, nil
		}
		ready := r.ready
		sm.mu.Unlock()
		select {
		case <-ready:
			continue
		case <-r.done:
			if r.errorAtEnd != nil {
				return nil, r.errorAtEnd
			}
			return nil, ErrTransport
		case <-ctx.Done():
			if owner {
				sm.stop(r)
			}
			return nil, ctx.Err()
		}
	}
}
func (sm *SessionManager) Connect(ctx context.Context) error {
	_, err := sm.connect(ctx)
	return err
}

// Start opens the delivery gate and connects if needed.
func (sm *SessionManager) Start(ctx context.Context) error {
	r, err := sm.connect(ctx)
	if err == nil {
		sm.startDelivery(r)
	}
	return err
}
func (sm *SessionManager) RunForever(ctx context.Context) error {
	if err := sm.FatalError(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r, _ := sm.begin(true)
	sm.startDelivery(r)
	select {
	case <-ctx.Done():
		sm.stop(r)
		return ctx.Err()
	case <-r.done:
		return r.errorAtEnd
	}
}
func (sm *SessionManager) stop(r *managerRun) {
	sm.mu.Lock()
	if sm.run != r {
		sm.mu.Unlock()
		return
	}
	r.cancel()
	l := sm.link
	sm.mu.Unlock()
	if l != nil {
		_ = l.conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
		l.close()
	}
}

// Disconnect closes the session manager and cancels its handler contexts. A function
// handler may pass its own context to finish its local work after disconnecting.
func (sm *SessionManager) Disconnect(caller ...context.Context) {
	sm.mu.Lock()
	r := sm.run
	if len(caller) > 0 && caller[0] != nil && r != nil {
		if fn, ok := caller[0].Value(functionContextKey{}).(*IncomingFunctionCall); ok && r.active[fn.ID] == fn {
			fn.finishAfterShutdown = true
		}
	}
	sm.mu.Unlock()
	if r != nil {
		sm.stop(r)
		<-r.done
	}
	sm.httpClient.CloseIdleConnections()
}

// SetNextReconnectWindow selects the upper bound for one full-jitter wait.
func (sm *SessionManager) SetNextReconnectWindow(window time.Duration) {
	window = max(time.Duration(0), min(window, 60*time.Second))
	sm.mu.Lock()
	sm.nextBackoff = &window
	sm.mu.Unlock()
}
func (sm *SessionManager) currentLink() (*smLink, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.link == nil || sm.run == nil || sm.run.ctx.Err() != nil {
		return nil, ErrTransport
	}
	return sm.link, nil
}
func (sm *SessionManager) request(ctx context.Context, f Object, t time.Duration) (Object, error) {
	l, err := sm.currentLink()
	if err != nil {
		return nil, err
	}
	return l.request(ctx, f, t)
}
func (sm *SessionManager) SetupTriggerConditions(ctx context.Context, c TriggerConditions) error {
	d, err := c.ToFrameData()
	if err != nil {
		return err
	}
	_, err = sm.request(ctx, Object{"type": "trigger_conditions.setup", "data": d}, requestTimeout)
	return err
}

// ListSessions returns a single offset-based page. A zero limit uses the server default.
func (sm *SessionManager) ListSessions(ctx context.Context, subscriberID string, offset, limit int) ([]SessionInfo, error) {
	h, err := sm.config.headers(ctx)
	if err != nil {
		return nil, err
	}
	q := url.Values{}
	if subscriberID != "" {
		q.Set("subscriber", subscriberID)
	}
	q.Set("offset", strconv.Itoa(offset))
	if limit != 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	endpoint := "http" + strings.TrimPrefix(sm.config.BaseURL, "ws") + "/public/v1/sessions?" + q.Encode()
	req, err := http.NewRequestWithContext(ctx, "GET", endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header = h
	resp, err := sm.httpClient.Do(req)
	if err != nil {
		return nil, connectionError(err, nil)
	}
	defer resp.Body.Close()
	dec := json.NewDecoder(resp.Body)
	dec.UseNumber()
	var body Object
	err = dec.Decode(&body)
	if resp.StatusCode/100 != 2 {
		e := serverError(str(body, "code"), str(body, "message"))
		e.StatusCode = resp.StatusCode
		return nil, e
	}
	if err != nil {
		return nil, err
	}
	items := objects(body["items"])
	out := make([]SessionInfo, 0, len(items))
	for _, item := range items {
		out = append(out, SessionInfoFromDict(item))
	}
	return out, nil
}
