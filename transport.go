package agentduet

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// TokenProvider returns a bearer token for one connection or HTTP request and must honor cancellation.
type TokenProvider func(context.Context) (string, error)

// SessionManagerConfig selects authentication, destination, call audio settings and an optional logger.
type SessionManagerConfig struct {
	APIKey, ConnectorUUID, CertPath, KeyPath string
	Logger                                   *slog.Logger
	TokenProvider                            TokenProvider
	BaseURL                                  string
	CallAudio                                CallAudioConfig
	// RetryRejectedAPIKey keeps retrying HTTP 401 handshake refusals in API-key mode
	// instead of stopping after 10 consecutive rejections.
	RetryRejectedAPIKey bool
}

func (c SessionManagerConfig) normalized() (SessionManagerConfig, error) {
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.BaseURL == "" {
		c.BaseURL = DefaultBaseURL
	}
	u, err := url.Parse(c.BaseURL)
	if err != nil || u.Host == "" || (u.Scheme != "ws" && u.Scheme != "wss") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return c, fmt.Errorf("%w: invalid WebSocket base URL", ErrInvalidRequest)
	}
	c.BaseURL = strings.TrimRight(c.BaseURL, "/")
	modes := 0
	if c.APIKey != "" || c.ConnectorUUID != "" {
		if optional(c.APIKey) == "" || optional(c.ConnectorUUID) == "" {
			return c, fmt.Errorf("%w: API key and connector UUID are required together", ErrAuthentication)
		}
		modes++
	}
	if c.CertPath != "" || c.KeyPath != "" {
		if c.CertPath == "" || c.KeyPath == "" || u.Scheme != "wss" {
			return c, fmt.Errorf("%w: mTLS needs wss, certificate and key", ErrAuthentication)
		}
		modes++
	}
	if c.TokenProvider != nil {
		modes++
	}
	if modes != 1 {
		return c, fmt.Errorf("%w: configure exactly one authentication mode", ErrAuthentication)
	}
	if c.RetryRejectedAPIKey && c.APIKey == "" {
		return c, fmt.Errorf("%w: RetryRejectedAPIKey applies to API key authentication only", ErrInvalidRequest)
	}
	if u.Scheme == "ws" && u.Hostname() != "localhost" && !net.ParseIP(u.Hostname()).IsLoopback() {
		c.Logger.Warn("AgentDuet credentials will travel over an unencrypted connection")
	}
	c.CallAudio, err = c.CallAudio.defaults()
	return c, err
}
func sdkHeaders() http.Header {
	h := make(http.Header)
	h.Set("x-sdk-client", "go/"+ProtocolVersion)
	h.Set("x-sdk-version", ProtocolVersion)
	return h
}
func (c SessionManagerConfig) headers(ctx context.Context) (http.Header, error) {
	h := sdkHeaders()
	if c.TokenProvider != nil {
		token, err := providerToken(ctx, c.TokenProvider)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil {
			return nil, err
		}
		h.Set("Authorization", "Bearer "+token)
	} else if c.APIKey != "" {
		h.Set("x-api-key", c.APIKey)
		h.Set("x-connector-uuid", c.ConnectorUUID)
	}
	return h, nil
}
func providerToken(ctx context.Context, p TokenProvider) (s string, err error) {
	defer func() {
		if recover() != nil {
			s = ""
			err = ErrTokenProvider
		}
	}()
	s, err = p(ctx)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrTokenProvider, err)
	}
	if strings.TrimSpace(s) == "" {
		return "", ErrTokenProvider
	}
	return s, nil
}
func parseRetryAfter(raw string) *time.Duration {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > float64(math.MaxInt64/time.Second) {
		return nil
	}
	d := time.Duration(v * float64(time.Second))
	return &d
}
func handshakeError(err error, resp *http.Response) error {
	if resp == nil {
		return connectionError(err, nil)
	}
	var detail string
	if resp.Body != nil {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		resp.Body.Close()
		detail = strings.TrimSpace(string(b))
	}
	return &SDKError{
		Kind:       ErrHandshakeRejected,
		Operation:  "session manager handshake",
		StatusCode: resp.StatusCode,
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
		Detail:     detail,
	}
}
func connectionError(err error, resp *http.Response) error {
	var cert *tls.CertificateVerificationError
	var record tls.RecordHeaderError
	var unknown x509.UnknownAuthorityError
	var alert tls.AlertError
	if errors.As(err, &cert) || errors.As(err, &record) || errors.As(err, &unknown) || errors.As(err, &alert) || (resp != nil && (resp.StatusCode == 401 || resp.StatusCode == 403)) {
		return fmt.Errorf("%w: %v", ErrAuthentication, err)
	}
	return fmt.Errorf("%w: %v", ErrTransport, err)
}

// socket serializes data writes; control frames can proceed concurrently with them.
type socket struct {
	conn      *websocket.Conn
	writeGate chan struct{}
	done      chan struct{}
	once      sync.Once
}

func newSocket(c *websocket.Conn) *socket {
	return &socket{conn: c, writeGate: make(chan struct{}, 1), done: make(chan struct{})}
}
func (s *socket) close() { s.once.Do(func() { close(s.done); s.conn.Close() }) }
func (s *socket) write(ctx context.Context, op int, p []byte) error {
	select {
	case s.writeGate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return ErrTransport
	}
	defer func() { <-s.writeGate }()
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline := time.Now().Add(10 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	s.conn.SetWriteDeadline(deadline)
	if err := s.conn.WriteMessage(op, p); err != nil {
		s.close()
		return fmt.Errorf("%w: socket write failed", ErrTransport)
	}
	return nil
}
func (s *socket) heartbeat(interval, timeout time.Duration) {
	// Register before starting the reader. Match the ping payload to ignore stale pongs.
	pongs := make(chan string, 1)
	s.conn.SetPongHandler(func(p string) error {
		// Keep only the newest pong. RFC 6455 allows unsolicited pongs, and one sitting in the
		// slot made the reply to the next ping get dropped, closing a healthy connection.
		select {
		case <-pongs:
		default:
		}
		select {
		case pongs <- p:
		default:
		}
		return nil
	})
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-s.done:
				return
			case <-ticker.C:
			}
			nonce := NewSessionID()
			until := time.Now().Add(timeout)
			if err := s.conn.WriteControl(websocket.PingMessage, []byte(nonce), until); err != nil {
				s.close()
				return
			}
			timer := time.NewTimer(time.Until(until))
		wait:
			for {
				select {
				case p := <-pongs:
					if p == nonce {
						break wait
					}
				case <-s.done:
					timer.Stop()
					return
				case <-timer.C:
					s.close()
					return
				}
			}
			timer.Stop()
		}
	}()
}
