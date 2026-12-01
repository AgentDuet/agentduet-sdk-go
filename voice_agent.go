package agentduet

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"sync"
	"time"
)

// VoiceModel opens a separate model session for each call. Adapters belong to the application.
type VoiceModel interface {
	Open(context.Context) (ModelSession, error)
}

// ModelSession implementations must honor context cancellation. Close releases the
// model connection and unblocks any outstanding reads or writes.
type ModelSession interface {
	PushAudio(context.Context, []byte) error
	Events() <-chan ModelEvent
	SendToolResult(context.Context, string, any) error
	Close() error
}

// ModelEvent can be an AudioOut, Interrupted, ToolCall, TranscriptDelta, or Usage value or pointer.
type ModelEvent interface{ modelEvent() ModelEvent }
type AudioOut struct{ PCM []byte }
type Interrupted struct{}
type ToolCall struct {
	ID, Name string
	Args     Object
}
type TranscriptDelta struct{ Text, Role string }
type Usage struct {
	Total, Input, Output int64
	Detail               Object
}

func (e AudioOut) modelEvent() ModelEvent        { return e }
func (e Interrupted) modelEvent() ModelEvent     { return e }
func (e ToolCall) modelEvent() ModelEvent        { return e }
func (e TranscriptDelta) modelEvent() ModelEvent { return e }
func (e Usage) modelEvent() ModelEvent           { return e }

type ToolHandler func(context.Context, ToolCall) (any, error)
type TranscriptHandler func(context.Context, TranscriptDelta)
type UsageHandler func(context.Context, Usage)
type VoiceAgentOptions struct {
	Tools        map[string]ToolHandler
	OnTranscript TranscriptHandler
	OnUsage      UsageHandler
	// With explicit options, nil leaves the connector's trigger conditions untouched.
	Inbound *InboundCallMode
}

type VoiceAgent struct {
	config   SessionManagerConfig
	options  VoiceAgentOptions
	mu       sync.Mutex
	serving  *SessionManager
	serveCtx context.Context
	starting bool
}

func NewVoiceAgent(config SessionManagerConfig, options ...VoiceAgentOptions) (*VoiceAgent, error) {
	config, err := config.Create()
	if err != nil {
		return nil, err
	}
	mode := All
	o := VoiceAgentOptions{Inbound: &mode}
	if len(options) > 1 {
		return nil, ErrInvalidRequest
	}
	if len(options) == 1 {
		o = options[0]
		o.Tools = maps.Clone(o.Tools)
		if o.Inbound != nil {
			mode = *o.Inbound
			o.Inbound = &mode
		}
	}
	return &VoiceAgent{config: config, options: o}, nil
}
func VoiceAgentFromEnv(sampleRate SampleRate, options ...VoiceAgentOptions) (*VoiceAgent, error) {
	return NewVoiceAgent(SessionManagerConfig{
		APIKey: os.Getenv("AGENTDUET_API_KEY"), ConnectorUUID: os.Getenv("AGENTDUET_CONNECTOR_UUID"),
		BaseURL: os.Getenv("AGENTDUET_BASE_URL"), CallAudio: CallAudioConfig{SampleRate: sampleRate},
	}, options...)
}
func (a *VoiceAgent) IsServing() bool                             { a.mu.Lock(); defer a.mu.Unlock(); return a.serving != nil }
func (a *VoiceAgent) Run(ctx context.Context, m VoiceModel) error { return a.Serve(ctx, m) }
func (a *VoiceAgent) Serve(ctx context.Context, m VoiceModel) error {
	if absent(m) {
		return ErrInvalidRequest
	}
	a.mu.Lock()
	if a.starting || a.serving != nil {
		a.mu.Unlock()
		return fmt.Errorf("%w: already serving", ErrCallState)
	}
	a.starting = true
	a.mu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		a.mu.Lock()
		a.serving = nil
		a.serveCtx = nil
		a.starting = false
		a.mu.Unlock()
	}()
	sm, err := NewSessionManager(a.config)
	if err != nil {
		return err
	}
	defer sm.Disconnect()
	sm.OnIncomingCall(func(ctx context.Context, n IncomingCallNotification) error {
		id := n.SessionID
		if id == "" {
			id = NewSessionID()
		}
		s, err := sm.OpenSession(ctx, id, n.SubscriberID)
		if err != nil {
			return err
		}
		c, err := s.ProcessCall(ctx, n)
		if err != nil {
			return err
		}
		defer releaseCall(c)
		ms, err := openModel(ctx, m)
		if err != nil {
			return err
		}
		if _, err = c.Answer(ctx); err != nil {
			ms.Close()
			return err
		}
		return a.bridge(ctx, c, ms)
	})
	if err = sm.Connect(ctx); err != nil {
		return err
	}
	if a.options.Inbound != nil {
		if err = sm.SetupTriggerConditions(ctx, TriggerConditions{InboundCall: *a.options.Inbound, InboundMessage: true}); err != nil {
			slog.Warn("voice agent could not configure call routing")
		}
	}
	a.mu.Lock()
	a.serving = sm
	a.serveCtx = ctx
	a.mu.Unlock()
	return sm.RunForever(ctx)
}
func releaseCall(c *Call) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Close(ctx); err != nil {
		c.terminate(Object{"reason": "transport_closed"})
	}
}
func (a *VoiceAgent) CallOut(ctx context.Context, dest Address, m VoiceModel, subscriberID string, ringTimeSeconds ...int) error {
	return a.Dial(ctx, dest, m, subscriberID, ringTimeSeconds...)
}
func (a *VoiceAgent) Dial(ctx context.Context, dest Address, m VoiceModel, subscriberID string, ringTimeSeconds ...int) error {
	if absent(m) {
		return ErrInvalidRequest
	}
	sm, err := NewSessionManager(a.config)
	if err != nil {
		return err
	}
	defer sm.Disconnect()
	if err = sm.Connect(ctx); err != nil {
		return err
	}
	return a.outbound(ctx, sm, dest, m, subscriberID, ringTimeSeconds)
}

// PlaceCall schedules the entire dial and bridge on the active Serve connection.
func (a *VoiceAgent) PlaceCall(ctx context.Context, dest Address, m VoiceModel, subscriberID string, ringTimeSeconds ...int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := dest.validate(); err != nil {
		return err
	}
	if absent(m) || optional(subscriberID) == "" {
		return ErrInvalidRequest
	}
	if _, err := ringSeconds(ringTimeSeconds); err != nil {
		return err
	}
	a.mu.Lock()
	sm, serveCtx := a.serving, a.serveCtx
	a.mu.Unlock()
	if sm == nil {
		return fmt.Errorf("%w: PlaceCall requires Serve", ErrCallState)
	}
	go func() {
		if err := a.outbound(serveCtx, sm, dest, m, subscriberID, ringTimeSeconds); err != nil && serveCtx.Err() == nil {
			slog.Warn("voice agent outbound call failed", "errorType", fmt.Sprintf("%T", err))
		}
	}()
	return nil
}
func (a *VoiceAgent) outbound(ctx context.Context, sm *SessionManager, dest Address, m VoiceModel, sub string, ring []int) error {
	if _, err := ringSeconds(ring); err != nil {
		return err
	}
	s, err := sm.OpenSession(ctx, NewSessionID(), sub)
	if err != nil {
		return err
	}
	c, err := s.MakeCall(ctx, dest)
	if err != nil {
		return err
	}
	defer releaseCall(c)
	if _, err = c.Dial(ctx, ring...); err != nil {
		return err
	}
	ms, err := openModel(ctx, m)
	if err != nil {
		return err
	}
	return a.bridge(ctx, c, ms)
}
func openModel(ctx context.Context, m VoiceModel) (ModelSession, error) {
	ms, err := m.Open(ctx)
	if err == nil && absent(ms) {
		return nil, fmt.Errorf("%w: model returned an empty session", ErrInvalidRequest)
	}
	return ms, err
}

func (a *VoiceAgent) bridge(parent context.Context, c *Call, ms ModelSession) error {
	ctx, cancel := context.WithCancel(parent)
	ended := make(chan struct{})
	go func() {
		select {
		case <-c.done:
			cancel()
		case <-ctx.Done():
		}
		close(ended)
	}()
	audioDone := make(chan struct{})
	var audioErr error
	go func() {
		defer close(audioDone)
		for {
			select {
			case <-ctx.Done():
				return
			case pcm, ok := <-c.Caller().AudioStream():
				if !ok {
					return
				}
				if err := ms.PushAudio(ctx, pcm); err != nil {
					audioErr = err
					cancel()
					return
				}
			}
		}
	}()
	eventErr := invokeHandler(func() error {
		events := ms.Events()
		for {
			select {
			case <-ctx.Done():
				return nil
			case e, ok := <-events:
				if !ok {
					return nil
				}
				if err := a.modelEvent(ctx, c, ms, e); err != nil {
					return err
				}
			}
		}
	})
	cancel()
	closeErr := ms.Close()
	<-ended
	<-audioDone
	if parent.Err() != nil {
		return parent.Err()
	}
	if c.State() == Terminated {
		return nil
	}
	return errors.Join(eventErr, audioErr, closeErr)
}
func (a *VoiceAgent) modelEvent(ctx context.Context, c *Call, ms ModelSession, event ModelEvent) error {
	if absent(event) {
		return nil
	}
	switch e := event.modelEvent().(type) {
	case AudioOut:
		err := c.SendAudio(ctx, e.PCM)
		if !errors.Is(err, ErrBufferFull) {
			return err
		}
	case Interrupted:
		_, err := c.ClearSendAudioBuffer(ctx)
		return err
	case ToolCall:
		var result any
		h := a.options.Tools[e.Name]
		if h == nil {
			result = Object{"error": "no handler registered for tool"}
		} else {
			err := invokeHandler(func() error { var err error; result, err = h(ctx, e); return err })
			if err != nil {
				result = Object{"error": err.Error()}
			}
		}
		return ms.SendToolResult(ctx, e.ID, result)
	case TranscriptDelta:
		if a.options.OnTranscript != nil {
			a.options.OnTranscript(ctx, e)
		}
	case Usage:
		if a.options.OnUsage != nil {
			a.options.OnUsage(ctx, e)
		}
	}
	return nil
}
