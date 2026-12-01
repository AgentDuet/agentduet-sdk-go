package agentduet

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"time"
)

type Session struct {
	sm               *SessionManager
	id, subscriberID string
}

func (s *Session) ID() string           { return s.id }
func (s *Session) SubscriberID() string { return s.subscriberID }
func (sm *SessionManager) OpenSession(ctx context.Context, sessionID, subscriberID string, participant ...Address) (*Session, error) {
	if optional(sessionID) == "" || optional(subscriberID) == "" || len(participant) > 1 {
		return nil, fmt.Errorf("%w: session ID, subscriber ID and at most one participant required", ErrInvalidRequest)
	}
	f := Object{"type": "session.open", "sessionId": sessionID, "subscriber": subscriberID}
	if len(participant) == 1 {
		p := participant[0]
		if err := p.validate(); err != nil {
			return nil, err
		}
		f["participant"] = p.Value
		f["channel"] = p.Network
	}
	if _, err := sm.request(ctx, f, requestTimeout); err != nil {
		return nil, err
	}
	return &Session{sm, sessionID, subscriberID}, nil
}
func (s *Session) reopen(ctx context.Context, l *smLink) error {
	_, err := l.request(ctx, Object{"type": "session.open", "sessionId": s.id, "subscriber": s.subscriberID}, requestTimeout)
	return err
}

// KeepAlive refreshes the session until ctx is canceled or the returned stop function is called.
func (s *Session) KeepAlive(ctx context.Context, interval ...time.Duration) context.CancelFunc {
	d := 20 * time.Second
	if len(interval) > 0 && interval[0] > 0 {
		d = interval[0]
	}
	ctx, stop := context.WithCancel(ctx)
	go func() {
		ticker := time.NewTicker(d)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_, err := s.sm.OpenSession(ctx, s.id, s.subscriberID)
				if err != nil && ctx.Err() == nil {
					slog.Warn("AgentDuet session keep-alive failed", "sessionId", s.id)
				}
			}
		}
	}()
	return stop
}

// attach retries an evicted session exactly once, on the original connection.
func (s *Session) attach(ctx context.Context, l *smLink, f Object, t time.Duration) (Object, error) {
	f["sessionId"] = s.id
	r, err := l.request(ctx, f, t)
	if !errors.Is(err, ErrSessionNotFound) {
		return r, err
	}
	if err = s.reopen(ctx, l); err != nil {
		return nil, err
	}
	return l.request(ctx, f, t)
}

type CallNotification interface {
	notification() (IncomingCallNotification, CallOrigin)
}

func (n IncomingCallNotification) notification() (IncomingCallNotification, CallOrigin) {
	return n, Participant
}
func (n OutgoingCallNotification) notification() (IncomingCallNotification, CallOrigin) {
	return IncomingCallNotification(n), Subscriber
}
func (s *Session) ProcessCall(ctx context.Context, n CallNotification) (*Call, error) {
	if absent(n) {
		return nil, ErrInvalidRequest
	}
	info, origin := n.notification()
	if info.SubscriberID != s.subscriberID {
		return nil, ErrSubscriberMismatch
	}
	l, err := s.sm.currentLink()
	if err != nil {
		return nil, err
	}
	r, err := s.attach(ctx, l, Object{"type": "session.claim", "txnUuid": info.CallID}, requestTimeout)
	if err != nil {
		return nil, err
	}
	p := info.FromAddress
	if origin == Subscriber {
		p = info.ToAddress
	}
	return newCall(callBlob{
		ID: info.CallID, Origin: origin, Participant: p, Subscriber: s.subscriberID,
		Caller: info.FromAddress.Value, Callee: info.ToAddress.Value, Conversation: info.Conversation,
		URL: str(r, "url"), Token: str(r, "token"), Audio: s.sm.config.CallAudio,
	})
}

// MakeCall creates an outbound call shell. Dial starts ringing the destination.
func (s *Session) MakeCall(ctx context.Context, dest Address, conversation ...string) (*Call, error) {
	if err := dest.validate(); err != nil {
		return nil, err
	}
	f := Object{"type": "session.create_call", "subscriber": s.subscriberID, "dest": dest}
	if len(conversation) > 1 || (len(conversation) == 1 && optional(conversation[0]) == "") {
		return nil, fmt.Errorf("%w: invalid conversation", ErrInvalidRequest)
	}
	if len(conversation) == 1 {
		f["conversation"] = conversation[0]
	}
	t := requestTimeout
	if dest.Network == DDUET && len(conversation) == 0 {
		t = 45 * time.Second
	}
	l, err := s.sm.currentLink()
	if err != nil {
		return nil, err
	}
	r, err := s.attach(ctx, l, f, t)
	if err != nil {
		return nil, err
	}
	conv := optional(str(r, "conversation"))
	if conv == "" {
		conv = str(f, "conversation")
	}
	return newCall(callBlob{
		ID: str(r, "callId"), Origin: Agent, Participant: dest, Subscriber: s.subscriberID,
		Caller: s.subscriberID, Callee: dest.Value, Conversation: conv,
		URL: str(r, "url"), Token: str(r, "token"), Audio: s.sm.config.CallAudio,
	})
}

type BaseSendMessage interface {
	Channel() Network
	WireParticipant() string
	WireData() Object
	WireSubscriberField() string
	WireConversation() string
}
type SendWAMessage struct {
	APIVersion string
	Data       Object
}

func (SendWAMessage) Channel() Network            { return WA }
func (SendWAMessage) WireParticipant() string     { return "" }
func (m SendWAMessage) WireData() Object          { return Object{"apiVersion": m.APIVersion, "data": m.Data} }
func (SendWAMessage) WireSubscriberField() string { return "" }
func (SendWAMessage) WireConversation() string    { return "" }

type SendDduetMessage struct {
	Parts                   []Object
	Participant, SessionUID string
}

func (SendDduetMessage) Channel() Network          { return DDUET }
func (m SendDduetMessage) WireParticipant() string { return m.Participant }
func (m SendDduetMessage) WireData() Object {
	d := Object{"content": Object{"parts": m.Parts}}
	if m.SessionUID != "" {
		d["sessionUid"] = m.SessionUID
	}
	return d
}
func (SendDduetMessage) WireSubscriberField() string { return "baUid" }
func (m SendDduetMessage) WireConversation() string  { return m.SessionUID }
func textPart(s string) Object                       { return Object{"type": "text", "text": Object{"body": s}} }
func DduetText(body, participant, sessionUID string) SendDduetMessage {
	return SendDduetMessage{[]Object{textPart(body)}, participant, sessionUID}
}
func DduetCompose(text string, media []UploadedMedia, participant, sessionUID string) (SendDduetMessage, error) {
	var parts []Object
	if text != "" {
		parts = append(parts, textPart(text))
	}
	for _, m := range media {
		parts = append(parts, m.AsPart("", ""))
	}
	if len(parts) == 0 {
		return SendDduetMessage{}, fmt.Errorf("%w: text or media required", ErrMessage)
	}
	return SendDduetMessage{parts, participant, sessionUID}, nil
}

type SendMessageOptions struct {
	ClientMsgID  string
	Conversation *string
}
type SendMessageResult struct {
	Success         bool
	ResponseContent Object
	ErrorCode       MessageErrorCode
	ErrorContent    any
}

func (r SendMessageResult) DduetSessionUID() string { return convo(r.ResponseContent) }
func (r SendMessageResult) DduetConvoID() string    { return r.DduetSessionUID() }

// SendMessage returns protocol refusals in the result and local or transport failures as errors.
func (s *Session) SendMessage(ctx context.Context, msg BaseSendMessage, options ...SendMessageOptions) (SendMessageResult, error) {
	var out SendMessageResult
	var o SendMessageOptions
	if absent(msg) || len(options) > 1 || msg.Channel() == UnknownNetwork || msg.Channel() == "" {
		return out, ErrInvalidRequest
	}
	if len(options) == 1 {
		o = options[0]
	}
	if o.ClientMsgID == "" {
		o.ClientMsgID = NewSessionID()
	}
	data := msg.WireData()
	if data == nil {
		return out, ErrInvalidRequest
	}
	if k := msg.WireSubscriberField(); k != "" {
		data = maps.Clone(data)
		data[k] = s.subscriberID
	}
	f := Object{"type": "msg.out", "channel": msg.Channel(), "subscriber": s.subscriberID, "clientMsgId": o.ClientMsgID, "data": data}
	if p := msg.WireParticipant(); p != "" {
		f["participant"] = p
	} else if msg.Channel() == DDUET {
		return out, fmt.Errorf("%w: missing participant", ErrMessage)
	}
	if o.Conversation != nil {
		c := *o.Conversation
		if optional(c) == "" || (msg.WireConversation() != "" && msg.WireConversation() != c) {
			return out, fmt.Errorf("%w: invalid or conflicting conversation", ErrMessage)
		}
		f["conversation"] = c
	}
	l, err := s.sm.currentLink()
	if err != nil {
		return out, err
	}
	r, err := s.attach(ctx, l, f, requestTimeout)
	var e *SDKError
	if errors.As(err, &e) {
		out.ErrorCode = messageCode(e)
		out.ErrorContent = e.Detail
		return out, nil
	}
	if err == nil {
		out.Success = true
		out.ResponseContent = r
	}
	return out, err
}

type ConversationHandoverResult struct {
	Success      bool
	Conversation string
	ErrorCode    MessageErrorCode
	ErrorContent any
}

func (s *Session) HandOverConversation(ctx context.Context, p Address, conversation string, summary ...any) (ConversationHandoverResult, error) {
	var out ConversationHandoverResult
	if p.Network != DDUET || p.validate() != nil || optional(conversation) == "" || len(summary) > 1 {
		return out, ErrInvalidRequest
	}
	f := Object{"type": "conversation.handover", "channel": DDUET, "subscriber": s.subscriberID, "sessionId": s.id, "participant": p.Value, "conversation": conversation}
	if len(summary) == 1 && summary[0] != nil {
		var parts []Object
		switch v := summary[0].(type) {
		case string:
			if strings.TrimSpace(v) != "" {
				parts = []Object{textPart(v)}
			}
		case []Object:
			parts = v
		default:
			return out, ErrInvalidRequest
		}
		if len(parts) == 0 {
			return out, fmt.Errorf("%w: empty handover summary", ErrInvalidRequest)
		}
		f["data"] = Object{"summary": Object{"parts": parts}}
	}
	r, err := s.sm.request(ctx, f, requestTimeout)
	var e *SDKError
	if errors.As(err, &e) {
		out.ErrorCode = messageCode(e)
		out.ErrorContent = e.Detail
		return out, nil
	}
	if err == nil {
		out.Success = true
		out.Conversation = optional(str(r, "conversation"))
		if out.Conversation == "" {
			out.Conversation = conversation
		}
	}
	return out, err
}
