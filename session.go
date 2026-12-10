package agentduet

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"
)

// Session scopes call and messaging operations to one subscriber.
type Session struct {
	sm               *SessionManager
	id, subscriberID string
}

// ID returns the session identifier used in manager requests.
func (s *Session) ID() string { return s.id }

// SubscriberID returns the subscriber associated with this operation.
func (s *Session) SubscriberID() string { return s.subscriberID }

// OpenSession opens or refreshes a subscriber session. Pass nil to omit the participant.
func (sm *SessionManager) OpenSession(ctx context.Context, sessionID, subscriberID string, participant *Address) (*Session, error) {
	if optional(sessionID) == "" || optional(subscriberID) == "" {
		return nil, fmt.Errorf("%w: session ID, subscriber ID and at most one participant required", ErrInvalidRequest)
	}
	f := Object{"type": "session.open", "sessionId": sessionID, "subscriber": subscriberID}
	if participant != nil {
		p := participant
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
func (s *Session) KeepAlive(ctx context.Context, interval time.Duration) context.CancelFunc {
	d := 20 * time.Second
	if interval > 0 {
		d = interval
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
				_, err := s.sm.OpenSession(ctx, s.id, s.subscriberID, nil)
				if err != nil && ctx.Err() == nil {
					s.sm.config.Logger.Warn("AgentDuet session keep-alive failed", "sessionId", s.id)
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

// CallNotification is an inbound or outbound announcement that a subscriber session can claim.
type CallNotification interface {
	notification() (IncomingCallNotification, CallOrigin)
}

func (n IncomingCallNotification) notification() (IncomingCallNotification, CallOrigin) {
	return n, OriginParticipant
}
func (n OutgoingCallNotification) notification() (IncomingCallNotification, CallOrigin) {
	return IncomingCallNotification(n), OriginSubscriber
}

// ProcessCall claims the notification and constructs its voice connection.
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
	if origin == OriginSubscriber {
		p = info.ToAddress
	}
	return newCall(callBlob{
		ID: info.CallID, Origin: origin, Participant: p, Subscriber: s.subscriberID,
		Caller: info.FromAddress.Value, Callee: info.ToAddress.Value, Conversation: info.Conversation,
		URL: str(r, "url"), Token: str(r, "token"), Audio: s.sm.config.CallAudio,
	}, s.sm.config.Logger)
}

// MakeCallOptions optionally attaches an outbound call to an existing conversation.
type MakeCallOptions struct{ Conversation string }

// MakeCall creates an outbound call shell. Dial starts ringing the destination.
func (s *Session) MakeCall(ctx context.Context, dest Address, options MakeCallOptions) (*Call, error) {
	if err := dest.validate(); err != nil || dest.Network == NetworkSchedule {
		return nil, fmt.Errorf("%w: invalid call destination", ErrInvalidRequest)
	}
	f := Object{"type": "session.create_call", "subscriber": s.subscriberID, "dest": dest}
	if options.Conversation != "" && optional(options.Conversation) == "" {
		return nil, fmt.Errorf("%w: invalid conversation", ErrInvalidRequest)
	}
	if options.Conversation != "" {
		f["conversation"] = options.Conversation
	}
	t := requestTimeout
	if dest.Network == NetworkDDUET && options.Conversation == "" {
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
		ID: str(r, "callId"), Origin: OriginAgent, Participant: dest, Subscriber: s.subscriberID,
		Caller: s.subscriberID, Callee: dest.Value, Conversation: conv,
		URL: str(r, "url"), Token: str(r, "token"), Audio: s.sm.config.CallAudio,
	}, s.sm.config.Logger)
}

// OutboundMessage is a channel extension point. Its Wire methods supply routing fields and the outbound payload.
type OutboundMessage interface {
	Channel() Network
	WireParticipant() string
	WireData() Object
	WireSubscriberField() string
	WireConversation() string
}

// SendWAMessage carries a WhatsApp API version and its channel payload.
type SendWAMessage struct {
	APIVersion string
	Data       Object
}

// Channel identifies the delivery network for this message.
func (SendWAMessage) Channel() Network { return NetworkWhatsApp }

// WireParticipant supplies the channel-specific destination when applicable.
func (SendWAMessage) WireParticipant() string { return "" }

// WireData supplies channel-specific fields for the request.
func (m SendWAMessage) WireData() Object { return Object{"apiVersion": m.APIVersion, "data": m.Data} }

// WireSubscriberField names the data field populated with the session subscriber, or returns an empty string.
func (SendWAMessage) WireSubscriberField() string { return "" }

// WireConversation supplies the message's conversation identifier when applicable.
func (SendWAMessage) WireConversation() string { return "" }

// SendDduetMessage carries ordered content parts for a DDUET participant.
type SendDduetMessage struct {
	Parts                   []Object
	Participant, SessionUID string
}

// Channel identifies the delivery network for this message.
func (SendDduetMessage) Channel() Network { return NetworkDDUET }

// WireParticipant supplies the channel-specific destination when applicable.
func (m SendDduetMessage) WireParticipant() string { return m.Participant }

// WireData supplies channel-specific fields for the request.
func (m SendDduetMessage) WireData() Object {
	d := Object{"content": Object{"parts": m.Parts}}
	if m.SessionUID != "" {
		d["sessionUid"] = m.SessionUID
	}
	return d
}

// WireSubscriberField names the data field populated with the session subscriber, or returns an empty string.
func (SendDduetMessage) WireSubscriberField() string { return "baUid" }

// WireConversation supplies the message's conversation identifier when applicable.
func (m SendDduetMessage) WireConversation() string { return m.SessionUID }
func textPart(s string) Object                      { return Object{"type": "text", "text": Object{"body": s}} }

// DduetText builds a single text part addressed to a DDUET participant.
func DduetText(body, participant, sessionUID string) SendDduetMessage {
	return SendDduetMessage{[]Object{textPart(body)}, participant, sessionUID}
}

// DduetCompose combines text and uploaded attachments into one DDUET message.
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

// SendMessageOptions controls the idempotency key and optional conversation of a send.
type SendMessageOptions struct {
	ClientMsgID  string
	Conversation *string
}

// SendMessageResult reports the platform decision and channel-specific response data.
type SendMessageResult struct {
	Success         bool
	ResponseContent Object
	ErrorCode       MessageErrorCode
	ErrorContent    any
}

// DduetSessionUID returns the conversation identifier in a successful send response.
func (r SendMessageResult) DduetSessionUID() string { return convo(r.ResponseContent) }

// SendMessage returns protocol refusals in the result and local or transport failures as errors.
func (s *Session) SendMessage(ctx context.Context, msg OutboundMessage, o SendMessageOptions) (SendMessageResult, error) {
	var out SendMessageResult

	if absent(msg) || msg.Channel() == NetworkUnknown || msg.Channel() == "" {
		return out, ErrInvalidRequest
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
	} else if msg.Channel() == NetworkDDUET {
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

// ConversationHandoverResult reports the server's handover decision.
type ConversationHandoverResult struct {
	Success      bool
	Conversation string
	ErrorCode    MessageErrorCode
	ErrorContent any
}

// HandOverConversation hands a DDUET conversation to the subscriber with an optional text or multipart summary.
func (s *Session) HandOverConversation(ctx context.Context, p Address, conversation string, summary any) (ConversationHandoverResult, error) {
	var out ConversationHandoverResult
	if p.Network != NetworkDDUET || p.validate() != nil || optional(conversation) == "" {
		return out, ErrInvalidRequest
	}
	f := Object{"type": "conversation.handover", "channel": NetworkDDUET, "subscriber": s.subscriberID, "sessionId": s.id, "participant": p.Value, "conversation": conversation}
	if summary != nil {
		var parts []Object
		switch v := summary.(type) {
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
