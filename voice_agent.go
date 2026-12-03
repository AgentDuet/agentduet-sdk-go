package agentduet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// AudioOut contains signed little-endian PCM for playback on a call.
type AudioOut struct{ PCM []byte }

// Interrupted instructs the bridge to discard queued playback.
type Interrupted struct{}

// ToolCall requests a named application tool with JSON arguments.
type ToolCall struct {
	ID, Name string
	Args     json.RawMessage
}

// TranscriptDelta carries a partial transcript and speaker role.
type TranscriptDelta struct{ Text, Role string }

// Usage reports model token counts and provider-specific usage details.
type Usage struct {
	Total, Input, Output int64
	Detail               Object
}

func (e AudioOut) modelEvent() ModelEvent        { return e }
func (e Interrupted) modelEvent() ModelEvent     { return e }
func (e ToolCall) modelEvent() ModelEvent        { return e }
func (e TranscriptDelta) modelEvent() ModelEvent { return e }
func (e Usage) modelEvent() ModelEvent           { return e }

// ToolHandler executes a tool requested by the voice model.
type ToolHandler func(context.Context, ToolCall) (any, error)

// TranscriptHandler receives incremental model transcripts.
type TranscriptHandler func(context.Context, TranscriptDelta)

// UsageHandler receives usage updates from the model session.
type UsageHandler func(context.Context, Usage)

// VoiceAgentOptions supplies model callbacks, tool handlers and optional inbound routing.
type VoiceAgentOptions struct {
	Tools        map[string]ToolHandler
	OnTranscript TranscriptHandler
	OnUsage      UsageHandler
	// With explicit options, nil leaves the connector's trigger conditions untouched.
	Inbound *InboundCallMode
}

// VoiceAgent bridges the remote participant's PCM to a model session.
type VoiceAgent struct {
	config   SessionManagerConfig
	options  VoiceAgentOptions
	mu       sync.Mutex
	serving  *SessionManager
	serveCtx context.Context
	starting bool
}

// NewVoiceAgent configures a model bridge. Nil options enable routing for all inbound calls.
func NewVoiceAgent(config SessionManagerConfig, options *VoiceAgentOptions) (*VoiceAgent, error) {
	config, err := config.normalized()
	if err != nil {
		return nil, err
	}
	mode := InboundCallAll
	o := VoiceAgentOptions{Inbound: &mode}
	if options != nil {
		o = *options
		o.Tools = maps.Clone(o.Tools)
		if o.Inbound != nil {
			mode = *o.Inbound
			o.Inbound = &mode
		}
	}
	return &VoiceAgent{config: config, options: o}, nil
}

// VoiceAgentFromEnv reads AGENTDUET_API_KEY, AGENTDUET_CONNECTOR_UUID and AGENTDUET_BASE_URL.
func VoiceAgentFromEnv(sampleRate SampleRate, options *VoiceAgentOptions) (*VoiceAgent, error) {
	return NewVoiceAgent(SessionManagerConfig{
		APIKey: os.Getenv("AGENTDUET_API_KEY"), ConnectorUUID: os.Getenv("AGENTDUET_CONNECTOR_UUID"),
		BaseURL: os.Getenv("AGENTDUET_BASE_URL"), CallAudio: CallAudioConfig{SampleRate: sampleRate},
	}, options)
}

// IsServing reports whether Serve can currently accept PlaceCall requests.
func (a *VoiceAgent) IsServing() bool { a.mu.Lock(); defer a.mu.Unlock(); return a.serving != nil }

// Serve bridges routed call announcements to a new model session for each call.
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
	defer sm.Close()
	handle := func(ctx context.Context, notification CallNotification) error {
		n, _ := notification.notification()
		id := n.SessionID
		if id == "" {
			id = NewSessionID()
		}
		s, err := sm.OpenSession(ctx, id, n.SubscriberID, nil)
		if err != nil {
			return err
		}
		c, err := s.ProcessCall(ctx, notification)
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
	}
	sm.OnIncomingCall(func(ctx context.Context, n IncomingCallNotification) error { return handle(ctx, n) })
	sm.OnOutgoingCall(func(ctx context.Context, n OutgoingCallNotification) error { return handle(ctx, n) })
	if err = sm.Connect(ctx); err != nil {
		return err
	}
	if a.options.Inbound != nil {
		if err = sm.SetupTriggerConditions(ctx, TriggerConditions{InboundCall: *a.options.Inbound, InboundMessage: true}); err != nil {
			a.config.Logger.Warn("voice agent could not configure call routing", "error", err)
		}
	}
	a.mu.Lock()
	a.serving = sm
	a.serveCtx = ctx
	a.mu.Unlock()
	return sm.Run(ctx)
}
func releaseCall(c *Call) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Close(ctx); err != nil {
		c.terminate(Object{"reason": "transport_closed"})
	}
}

// Dial runs one outbound call on a dedicated manager until the call ends.
func (a *VoiceAgent) Dial(ctx context.Context, dest Address, m VoiceModel, subscriberID string, timeout time.Duration) error {
	if absent(m) {
		return ErrInvalidRequest
	}
	sm, err := NewSessionManager(a.config)
	if err != nil {
		return err
	}
	defer sm.Close()
	if err = sm.Connect(ctx); err != nil {
		return err
	}
	return a.outbound(ctx, sm, dest, m, subscriberID, timeout)
}

// PlaceCall schedules the entire dial and bridge on the active Serve connection.
func (a *VoiceAgent) PlaceCall(ctx context.Context, dest Address, m VoiceModel, subscriberID string, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := dest.validate(); err != nil {
		return err
	}
	if absent(m) || optional(subscriberID) == "" {
		return ErrInvalidRequest
	}
	if _, err := ringSeconds(timeout); err != nil {
		return err
	}
	a.mu.Lock()
	sm, serveCtx := a.serving, a.serveCtx
	a.mu.Unlock()
	if sm == nil {
		return fmt.Errorf("%w: PlaceCall requires Serve", ErrCallState)
	}
	go runHandler(a.config.Logger, "outbound voice call", "subscriberId", subscriberID, func() error {
		return a.outbound(serveCtx, sm, dest, m, subscriberID, timeout)
	})
	return nil
}
func (a *VoiceAgent) outbound(ctx context.Context, sm *SessionManager, dest Address, m VoiceModel, sub string, timeout time.Duration) (err error) {
	if _, err := ringSeconds(timeout); err != nil {
		return err
	}
	s, err := sm.OpenSession(ctx, NewSessionID(), sub, nil)
	if err != nil {
		return err
	}
	c, err := s.MakeCall(ctx, dest, MakeCallOptions{})
	if err != nil {
		return err
	}
	defer releaseCall(c)
	defer func() {
		if err != nil {
			err = fmt.Errorf("call %s: %w", c.ID(), err)
		}
	}()
	if _, err = c.Dial(ctx, timeout); err != nil {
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

func remoteParty(c *Call) *CallParty {
	if c.Origin() == OriginParticipant {
		return c.Caller()
	}
	return c.Callee()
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
	var lastDrop time.Time
	go func() {
		defer close(audioDone)
		audio := remoteParty(c).AudioStream()
		for {
			select {
			case <-ctx.Done():
				return
			case pcm, ok := <-audio:
				if !ok {
					return
				}
				if err := invokeHandler(func() error { return ms.PushAudio(ctx, pcm) }); err != nil {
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
				if err := a.modelEvent(ctx, c, ms, e, &lastDrop); err != nil {
					return err
				}
			}
		}
	})
	cancel()
	closeErr := invokeHandler(ms.Close)
	<-ended
	<-audioDone
	if parent.Err() != nil {
		return parent.Err()
	}
	if c.State() == CallStateTerminated {
		return nil
	}
	return errors.Join(eventErr, audioErr, closeErr)
}
func (a *VoiceAgent) modelEvent(ctx context.Context, c *Call, ms ModelSession, event ModelEvent, lastDrop *time.Time) error {
	if absent(event) {
		return nil
	}
	switch e := event.modelEvent().(type) {
	case AudioOut:
		err := c.SendAudio(ctx, e.PCM)
		if !errors.Is(err, ErrBufferFull) {
			return err
		}
		if time.Since(*lastDrop) >= time.Second {
			a.config.Logger.Warn("voice playback buffer full; dropped audio", "callId", c.ID())
			*lastDrop = time.Now()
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
