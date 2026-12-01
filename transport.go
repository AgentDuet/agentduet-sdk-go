package agentduet

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type TokenProvider func() (string, error)
type SessionManagerConfig struct {
	APIKey, ConnectorUUID, CertPath, KeyPath string
	TokenProvider                            TokenProvider
	BaseURL                                  string
	CallAudio                                CallAudioConfig
}

func (c SessionManagerConfig) Create() (SessionManagerConfig, error) {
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
	if u.Scheme == "ws" && u.Hostname() != "localhost" && !net.ParseIP(u.Hostname()).IsLoopback() {
		slog.Warn("AgentDuet credentials will travel over an unencrypted connection")
	}
	c.CallAudio, err = c.CallAudio.defaults()
	return c, err
}
func sdkHeaders() http.Header {
	h := make(http.Header)
	h.Set("x-sdk-client", "go/"+Version)
	h.Set("x-sdk-version", Version)
	return h
}
func (c SessionManagerConfig) headers(ctx context.Context) (http.Header, error) {
	h := sdkHeaders()
	if c.TokenProvider != nil {
		// The application owns the provider's lifetime. It may wait for an interactive
		// login indefinitely, while the request or manager can still be canceled.
		type tokenResult struct {
			token string
			err   error
		}
		ready := make(chan tokenResult, 1)
		go func() { t, err := providerToken(c.TokenProvider); ready <- tokenResult{t, err} }()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case r := <-ready:
			if r.err != nil {
				return nil, r.err
			}
			h.Set("Authorization", "Bearer "+r.token)
		}
	} else if c.APIKey != "" {
		h.Set("x-api-key", c.APIKey)
		h.Set("x-connector-uuid", c.ConnectorUUID)
	}
	return h, nil
}
func providerToken(p TokenProvider) (s string, err error) {
	defer func() {
		if recover() != nil {
			s = ""
			err = ErrTokenProvider
		}
	}()
	s, err = p()
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrTokenProvider, err)
	}
	if strings.TrimSpace(s) == "" {
		return "", ErrTokenProvider
	}
	return s, nil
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
