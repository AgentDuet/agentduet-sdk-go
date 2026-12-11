package agentduet

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const (
	maxAPIKeyRejections = 10
	maxMinDelay         = 300 * time.Second
)

type smLink struct {
	*socket
	id        string
	mu        sync.Mutex
	eventsMu  sync.Mutex
	events    []Object
	reporting bool
	pending   map[string]chan Object
	frameNos  map[string]uint64
}

func (l *smLink) request(ctx context.Context, f Object, timeout time.Duration) (Object, error) {
	return l.requestWithFrame(ctx, f, timeout, nil)
}
func (l *smLink) requestWithFrame(ctx context.Context, f Object, timeout time.Duration, frameOut *uint64) (Object, error) {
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
	defer func() { l.mu.Lock(); delete(l.pending, id); delete(l.frameNos, id); l.mu.Unlock() }()
	if err = l.write(ctx, websocket.TextMessage, b); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, fmt.Errorf("%w: %w", ErrRequestTimeout, err)
		}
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
	if frameOut != nil {
		l.mu.Lock()
		*frameOut = l.frameNos[id]
		l.mu.Unlock()
	}
	if ok, _ := r["ok"].(bool); !ok {
		e := serverError(str(r, "errorCode"), r["errorContent"])
		e.Operation = str(f, "type")
		e.SessionID = str(f, "sessionId")
		return nil, e
	}
	return object(r["content"]), nil
}

type managerRun struct {
	ctx           context.Context
	cancel        context.CancelFunc
	done          chan struct{}
	ready         chan struct{} // replaced on each link loss, under the manager lock
	messages      chan messageTask
	active        map[string]*IncomingFunctionCall
	scheduleTasks map[*scheduleTaskHandle]struct{}
	errorAtEnd    error
}

// SessionManager owns connector authentication, reconnection and incoming event delivery.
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
	schedule    scheduleState
	framesIn    atomic.Uint64
}

// NewSessionManager validates config and prepares a manager. Connect, Start or Run opens the connection.
func NewSessionManager(config SessionManagerConfig) (*SessionManager, error) {
	c, err := config.normalized()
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

// ID returns the current manager connection ID, or an empty string while disconnected.
func (sm *SessionManager) ID() string {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.link != nil {
		return sm.link.id
	}
	return ""
}

// FatalError returns the error that stopped reconnection, if any.
func (sm *SessionManager) FatalError() error { sm.mu.Lock(); defer sm.mu.Unlock(); return sm.fatal }
func (sm *SessionManager) openLink(ctx context.Context) (*smLink, error) {
	h, err := sm.config.headers(ctx)
	if err != nil {
		return nil, err
	}
	c, resp, err := sm.dialer.DialContext(ctx, sm.config.BaseURL+"/v1/agent/session-manager", h)
	if err != nil {
		return nil, handshakeError(err, resp)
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
			return &smLink{socket: s, id: str(f, "smWsId"), pending: make(map[string]chan Object), frameNos: make(map[string]uint64)}, nil
		}
		sm.config.Logger.Debug("ignored frame during setup", "type", str(f, "type"))
	}
}

type initialFailureMode uint8

const (
	failOnFirstError initialFailureMode = iota
	retryOnFirstError
)

func (sm *SessionManager) begin(mode initialFailureMode) (*managerRun, bool) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.run != nil {
		return sm.run, false
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &managerRun{
		ctx: ctx, cancel: cancel, done: make(chan struct{}), ready: make(chan struct{}),
		messages: make(chan messageTask, 1000), active: make(map[string]*IncomingFunctionCall),
		scheduleTasks: make(map[*scheduleTaskHandle]struct{}),
	}
	sm.run = r
	sm.fatal = nil
	go sm.handleMessages(r)
	go sm.supervise(r, mode)
	return r, true
}
func (sm *SessionManager) supervise(r *managerRun, mode initialFailureMode) {
	first := true
	defer func() {
		r.cancel()
		sm.mu.Lock()
		sm.started = false
		sm.delivery.gate = nil
		if sm.schedule.declareCancel != nil {
			sm.schedule.declareCancel()
			sm.schedule.declareCancel = nil
		}
		sm.schedule.owner = nil
		sm.schedule.ownerFrame = nil

		close(r.done)
		sm.retireRunLocked(r)
		sm.mu.Unlock()
	}()
	delay := time.Second
	apiKeyRejections := 0
	var minDelay time.Duration
	for r.ctx.Err() == nil {
		link, err := sm.openLink(r.ctx)
		if err != nil {
			if r.ctx.Err() != nil {
				return
			}
			if errors.Is(err, ErrTokenProvider) || (first && mode == failOnFirstError) {
				sm.mu.Lock()
				r.errorAtEnd = err
				if errors.Is(err, ErrTokenProvider) {
					sm.fatal = err
				}
				sm.mu.Unlock()
				return
			}
			var e *SDKError
			if errors.As(err, &e) && errors.Is(err, ErrHandshakeRejected) {
				if e.StatusCode == http.StatusUnauthorized && sm.config.APIKey != "" && !sm.config.RetryRejectedAPIKey {
					apiKeyRejections++
					if apiKeyRejections >= maxAPIKeyRejections {
						sm.config.Logger.Error("API key rejected repeatedly; stopping reconnect", "attempts", apiKeyRejections)
						sm.mu.Lock()
						r.errorAtEnd = err
						sm.fatal = err
						sm.mu.Unlock()
						return
					}
				}
				if (e.StatusCode == http.StatusTooManyRequests || e.StatusCode == http.StatusServiceUnavailable) && e.RetryAfter != nil && *e.RetryAfter > 0 {
					minDelay = min(*e.RetryAfter, maxMinDelay)
				}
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
			delay = time.Second
			apiKeyRejections = 0
			minDelay = 0
			sm.scheduleRecordingsLocked()
			sm.scheduleDeclareLocked(r, link, true)
			sm.mu.Unlock()
			revoked := sm.receive(r, link)
			link.close()
			sm.mu.Lock()
			sm.link = nil
			r.ready = make(chan struct{})
			if revoked != nil {
				if r.errorAtEnd == nil {
					r.errorAtEnd = revoked
				}
				if sm.fatal == nil {
					sm.fatal = revoked
				}
				sm.mu.Unlock()
				sm.config.Logger.Error("access revoked; stopping reconnect", "reason", revoked.Reason)
				return
			}
			sm.mu.Unlock()
		}
		sm.mu.Lock()
		window := delay
		if sm.nextBackoff != nil {
			window = *sm.nextBackoff
			sm.nextBackoff = nil
		}
		sm.mu.Unlock()
		wait := minDelay + time.Duration(rand.Float64()*float64(window))
		minDelay = 0
		timer := time.NewTimer(wait)
		select {
		case <-r.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(2*delay, 8*time.Second)
	}
}
func (sm *SessionManager) receive(r *managerRun, l *smLink) *SDKError {
	for {
		op, p, err := l.conn.ReadMessage()
		if err != nil {
			var ce *websocket.CloseError
			if errors.As(err, &ce) && ce.Code == websocket.ClosePolicyViolation {
				if reason := strings.TrimSpace(ce.Text); reason != "" {
					return &SDKError{Kind: ErrAccessRevoked, CloseCode: ce.Code, Reason: reason}
				}
			}
			return nil
		}
		var f Object
		if op != websocket.TextMessage || decode(p, &f) != nil {
			continue
		}
		frameNo := sm.framesIn.Add(1)
		switch str(f, "type") {
		case "response":
			reqID := str(f, "reqId")
			l.mu.Lock()
			if ch := l.pending[reqID]; ch != nil {
				l.frameNos[reqID] = frameNo
				select {
				case ch <- f:
				default:
				}
			}
			l.mu.Unlock()
		case "call.notify", "msg.in", "fn.in":
			sm.receiveEvent(r, l, f, frameNo)
		case "schedule.fire":
			if r.ctx.Err() != nil {
				continue
			}
			fireID, participant := str(f, "id"), str(f, "participant")
			if fireID == "" || participant == "" {
				sm.config.Logger.Warn("dropping schedule.fire without id or participant")
				continue
			}
			l.sendSoon(Object{"type": "schedule.ack", "data": Object{"id": fireID}})
			sm.receiveEvent(r, l, f, frameNo)
		case "schedule.notice":
			if str(f, "notice") == "owner" {
				if _, ok := f["owner"].(bool); !ok || str(f, "subscriber") == "" || str(f, "name") == "" {
					sm.config.Logger.Warn("dropping invalid schedule owner notice")
					continue
				}
			} else if str(f, "id") == "" {
				sm.config.Logger.Warn("dropping schedule.notice without id")
				continue
			}
			sm.receiveEvent(r, l, f, frameNo)
		case "call.recordings.available":
			sm.triggerRecordings()
		default:
			sm.config.Logger.Debug("ignored session manager frame", "type", str(f, "type"))
		}
	}
}
func (sm *SessionManager) connect(ctx context.Context) (*managerRun, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r, owner := sm.begin(failOnFirstError)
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
				sm.stop(ctx, r)
			}
			return nil, ctx.Err()
		}
	}
}

// Connect waits for the initial handshake while buffering incoming notifications.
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

// Run starts delivery and reconnects until shutdown, a terminal error or context cancellation.
func (sm *SessionManager) Run(ctx context.Context) error {
	if err := sm.FatalError(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r, _ := sm.begin(retryOnFirstError)
	sm.startDelivery(r)
	select {
	case <-ctx.Done():
		sm.stop(ctx, r)
		return ctx.Err()
	case <-r.done:
		return r.errorAtEnd
	}
}
func (sm *SessionManager) failRun(r *managerRun, err error) {
	sm.mu.Lock()
	if sm.run != r || r.ctx.Err() != nil {
		sm.mu.Unlock()
		return
	}
	if r.errorAtEnd == nil {
		r.errorAtEnd = err
	}
	if sm.fatal == nil {
		sm.fatal = err
	}
	r.cancel()
	l := sm.link
	sm.mu.Unlock()
	if l != nil {
		l.close()
	}
}
func (sm *SessionManager) stop(ctx context.Context, r *managerRun) {
	sm.mu.Lock()
	if sm.run != r {
		sm.mu.Unlock()
		return
	}
	r.cancel()
	l := sm.link
	sm.mu.Unlock()
	if l != nil {
		deadline := time.Now().Add(time.Second)
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		if ctx.Err() == nil {
			_ = l.conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), deadline)
		}
		l.close()
	}
}

func (sm *SessionManager) retireRunLocked(r *managerRun) {
	if sm.run == r && len(r.active) == 0 && len(r.scheduleTasks) == 0 {
		select {
		case <-r.done:
			sm.run = nil
		default:
		}
	}
}

// Close stops the manager and waits for active function and scheduled-task handlers.
// From a function or scheduled-task handler use Shutdown with the handler context.
func (sm *SessionManager) Close() error { return sm.Shutdown(context.Background()) }

// Shutdown stops delivery and waits for active handlers up to ctx's deadline. Passing a
// function or scheduled-task handler context lets that handler complete its own shutdown work.
func (sm *SessionManager) Shutdown(ctx context.Context) error {
	sm.mu.Lock()
	r := sm.run
	if r == nil {
		sm.mu.Unlock()
		sm.httpClient.CloseIdleConnections()
		return nil
	}
	self, _ := ctx.Value(functionContextKey{}).(*IncomingFunctionCall)
	inside := self != nil && r.active[self.ID] == self
	if inside && !self.finishAfterShutdown {
		self.finishAfterShutdown = true
		close(self.disconnecting)
	}
	selfSchedule, _ := ctx.Value(scheduleContextKey{}).(*scheduleTaskHandle)
	_, insideSchedule := r.scheduleTasks[selfSchedule]
	if insideSchedule && !selfSchedule.finishAfterShutdown {
		selfSchedule.finishAfterShutdown = true
		close(selfSchedule.disconnecting)
	}
	r.cancel()
	handlers := make([]*IncomingFunctionCall, 0, len(r.active))
	for _, fn := range r.active {
		if fn != self {
			handlers = append(handlers, fn)
		}
	}
	schedTasks := make([]*scheduleTaskHandle, 0, len(r.scheduleTasks))
	for st := range r.scheduleTasks {
		if st != selfSchedule {
			schedTasks = append(schedTasks, st)
		}
	}
	sm.mu.Unlock()
	sm.stop(ctx, r)
	defer sm.httpClient.CloseIdleConnections()
	select {
	case <-r.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	inHandler := inside || insideSchedule
	for _, fn := range handlers {
		var nested <-chan struct{}
		if inHandler {
			nested = fn.disconnecting
		}
		select {
		case <-fn.done:
		case <-nested:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	for _, st := range schedTasks {
		var nested <-chan struct{}
		if inHandler {
			nested = st.disconnecting
		}
		select {
		case <-st.done:
		case <-nested:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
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

// SetupTriggerConditions replaces the connector's routing configuration.
func (sm *SessionManager) SetupTriggerConditions(ctx context.Context, c TriggerConditions) error {
	d, err := c.frameData()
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
		e.Operation = "list sessions"
		e.StatusCode = resp.StatusCode
		if e.Code == CodeFailedAuthLimited {
			e.RetryAfter = parseRetryAfter(resp.Header.Get("Retry-After"))
		}
		return nil, e
	}
	if err != nil {
		return nil, err
	}
	items := objects(body["items"])
	out := make([]SessionInfo, 0, len(items))
	for _, item := range items {
		out = append(out, sessionInfoFromWire(item))
	}
	return out, nil
}
