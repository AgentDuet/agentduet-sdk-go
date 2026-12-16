// Package agentduet implements the AgentDuet v1.2.0b2 session, voice and HTTP protocols.
package agentduet

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"time"
)

// ProtocolVersion identifies the implemented AgentDuet wire protocol sent in x-sdk-client and x-sdk-version headers.
const ProtocolVersion = "1.2.0b2"

// SDKVersion identifies the Go module release version, independently of ProtocolVersion.
const SDKVersion = "0.1.0"

// DefaultBaseURL is the production session-manager WebSocket base URL.
const DefaultBaseURL = "wss://wss-prod.agentduet.com"

// Object represents an open JSON object for channel-specific data and unknown wire fields.
type Object = map[string]any

// NewSessionID generates a random UUID for a new session.
func NewSessionID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// Interface arguments can hold a typed nil pointer even when the interface itself is non-nil.
func absent(v any) bool {
	if v == nil {
		return true
	}
	r := reflect.ValueOf(v)
	return r.Kind() == reflect.Pointer && r.IsNil()
}

func decode(data []byte, dest any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	return dec.Decode(dest)
}
func object(v any) Object           { m, _ := v.(map[string]any); return m }
func str(m Object, k string) string { v, _ := m[k].(string); return v }
func optional(s string) string {
	if strings.TrimSpace(s) == "" {
		return ""
	}
	return s
}
func convo(m Object) string {
	if s := optional(str(m, "convoId")); s != "" {
		return s
	}
	return optional(str(m, "sessionUid"))
}
func wireTime(v any) time.Time {
	if v == nil {
		return time.Time{}
	}
	return time.UnixMilli(integer(v)).UTC()
}
func wireDuration(ms int64) time.Duration {
	return time.Duration(max(int64(0), min(ms, int64(math.MaxInt64/time.Millisecond)))) * time.Millisecond
}
func integer(v any) int64 {
	switch n := v.(type) {
	case json.Number:
		i, _ := n.Int64()
		return i
	case int:
		return int64(n)
	case int64:
		return n
	case float64:
		if n == float64(int64(n)) {
			return int64(n)
		}
	}
	return 0
}
func objects(v any) []Object {
	if a, ok := v.([]Object); ok {
		return a
	}
	a, _ := v.([]any)
	out := make([]Object, 0, len(a))
	for _, v := range a {
		if m := object(v); m != nil {
			out = append(out, m)
		}
	}
	return out
}

// Network identifies a supported communication channel.
type Network string

// Networks recognized by this version of the protocol.
const (
	NetworkTelco    Network = "TELCO"
	NetworkWhatsApp Network = "WA"
	NetworkDDUET    Network = "DDUET"
	NetworkSchedule Network = "SCHEDULE"
	NetworkUnknown  Network = "UNKNOWN"
)

func parseNetwork(v string) Network {
	switch Network(v) {
	case NetworkTelco, NetworkWhatsApp, NetworkDDUET, NetworkSchedule:
		return Network(v)
	}
	return NetworkUnknown
}

// Address pairs a network with its channel-specific identifier.
type Address struct {
	Network Network `json:"network"`
	Value   string  `json:"value"`
}

// Telco constructs a telephone-network address.
func Telco(v string) Address { return Address{NetworkTelco, v} }

// Whatsapp constructs a WhatsApp address.
func Whatsapp(v string) Address { return Address{NetworkWhatsApp, v} }

// Dduet constructs an address from a DDUET participant ID.
func Dduet(v string) Address { return Address{NetworkDDUET, v} }
func (a Address) validate() error {
	if parseNetwork(string(a.Network)) == NetworkUnknown || optional(a.Value) == "" {
		return fmt.Errorf("%w: address requires a known network and value", ErrInvalidRequest)
	}
	return nil
}
func addressFromWire(m Object) Address {
	return Address{parseNetwork(str(m, "network")), str(m, "value")}
}

// SampleRate is the mono PCM sampling frequency in hertz.
type SampleRate = int

// CallAudioConfig sets the PCM rate, playback buffer bytes and receive queue capacity per track.
type CallAudioConfig struct {
	SampleRate          SampleRate `json:"sample_rate"`
	BufferSize          int        `json:"buffer_size"`
	InboundQueueMaxsize int        `json:"inbound_queue_maxsize"`
}

func (a CallAudioConfig) defaults() (CallAudioConfig, error) {
	if a.SampleRate == 0 {
		a.SampleRate = 16000
	}
	if a.BufferSize == 0 {
		a.BufferSize = 1 << 20
	}
	if a.InboundQueueMaxsize == 0 {
		a.InboundQueueMaxsize = 1000
	}
	if (a.SampleRate != 8000 && a.SampleRate != 16000 && a.SampleRate != 24000) || a.BufferSize < 2 || a.InboundQueueMaxsize < 1 {
		return a, fmt.Errorf("%w: invalid call audio configuration", ErrInvalidRequest)
	}
	return a, nil
}

// InboundCallMode selects which incoming calls the connector receives.
type InboundCallMode string

// Supported inbound call routing modes.
const (
	InboundCallAll        InboundCallMode = "ALL"
	InboundCallMissedOnly InboundCallMode = "MISSED_ONLY"
	InboundCallNo         InboundCallMode = "NO"
)

// CallFallback selects the server action when no agent answers.
type CallFallback string

// Supported fallback actions for unanswered calls.
const (
	FallbackDrop                 CallFallback = "DROP"
	FallbackConnectToDestination CallFallback = "CONNECT_TO_DESTINATION"
)

// TriggerConditions sets call and message routing for a connector.
type TriggerConditions struct {
	InboundCall                                   InboundCallMode
	OutboundCall, InboundMessage, OutboundMessage bool
	CallFallback                                  CallFallback
	FallbackRecording                             *bool
	DropMessage                                   *string
}

func (c TriggerConditions) frameData() (Object, error) {
	mode := c.InboundCall
	if mode == "" {
		mode = InboundCallAll
	}
	if mode != InboundCallAll && mode != InboundCallMissedOnly && mode != InboundCallNo {
		return nil, fmt.Errorf("%w: invalid inboundCall", ErrInvalidRequest)
	}
	d := Object{"inboundCall": mode, "outboundCall": c.OutboundCall, "inboundMessage": c.InboundMessage, "outboundMessage": c.OutboundMessage}
	if c.CallFallback != "" {
		if c.CallFallback != FallbackDrop && c.CallFallback != FallbackConnectToDestination {
			return nil, fmt.Errorf("%w: invalid callFallback", ErrInvalidRequest)
		}
		d["callFallback"] = c.CallFallback
	}
	if c.FallbackRecording != nil {
		d["fallbackRecording"] = *c.FallbackRecording
	}
	if c.DropMessage != nil {
		s := strings.TrimSpace(*c.DropMessage)
		if c.CallFallback != FallbackDrop || s == "" || len([]rune(s)) > 500 {
			return nil, fmt.Errorf("%w: dropMessage requires DROP and 1 to 500 characters", ErrInvalidRequest)
		}
		d["dropMessage"] = s
	}
	return d, nil
}

// Validate checks the routing fields and their combinations.
func (c TriggerConditions) Validate() error { _, err := c.frameData(); return err }

// SessionInfo summarizes a session returned by the HTTP listing endpoint.
type SessionInfo struct {
	SessionID, SubscriberID   string
	Participants              []Address
	CreatedAt, LastActivityAt time.Time
}

func sessionInfoFromWire(m Object) SessionInfo {
	s := SessionInfo{SessionID: str(m, "sessionId"), SubscriberID: str(m, "subscriber"), CreatedAt: wireTime(m["createdAt"]), LastActivityAt: wireTime(m["lastActivityAt"])}
	for _, p := range objects(m["participants"]) {
		s.Participants = append(s.Participants, addressFromWire(p))
	}
	return s
}

// IncomingCallNotification describes a call from the participant to the subscriber.
type IncomingCallNotification struct {
	CallID, SubscriberID    string
	FromAddress, ToAddress  Address
	CreatedAt               time.Time
	SessionID, Conversation string
}

// OutgoingCallNotification describes a call from the subscriber to the participant.
type OutgoingCallNotification IncomingCallNotification

// Network identifies a supported communication channel.
func (n IncomingCallNotification) Network() Network { return n.FromAddress.Network }

// Network identifies a supported communication channel.
func (n OutgoingCallNotification) Network() Network { return n.ToAddress.Network }

// IncomingMessage retains the channel-specific payload as an open JSON object.
type IncomingMessage struct {
	ID, SubscriberID        string
	FromAddress, ToAddress  Address
	Payload                 Object
	SessionID, Conversation string
}

// Network identifies a supported communication channel.
func (m IncomingMessage) Network() Network { return m.FromAddress.Network }

// DduetMessage exposes the DDUET envelope of an incoming message.
type DduetMessage struct {
	SessionUID, MsgUID, BAUID, UserUID, Sender string
	Content, UserMetadata, Raw                 Object
}

// Dduet decodes the DDUET envelope or returns nil for other channels.
func (m IncomingMessage) Dduet() *DduetMessage {
	if m.Network() != NetworkDDUET {
		return nil
	}
	p := m.Payload
	return &DduetMessage{convo(p), str(p, "msgUid"), str(p, "baUid"), str(p, "userUid"), str(p, "sender"), object(p["content"]), object(p["userMetadata"]), p}
}

// ConvoID returns the DDUET conversation identifier.
func (m DduetMessage) ConvoID() string { return m.SessionUID }

// Parts returns the ordered content parts in the incoming message.
func (m DduetMessage) Parts() []Object { return objects(m.Content["parts"]) }

// CallOrigin identifies the party that initiated a call.
type CallOrigin string

// Possible initiators of a call.
const (
	OriginAgent       CallOrigin = "AGENT"
	OriginSubscriber  CallOrigin = "SUBSCRIBER"
	OriginParticipant CallOrigin = "PARTICIPANT"
)

// CallState describes the current lifecycle stage of a voice socket.
type CallState string

// Voice connection lifecycle states.
const (
	CallStateNew        CallState = "NEW"
	CallStateOpening    CallState = "OPENING"
	CallStateRinging    CallState = "RINGING"
	CallStateLive       CallState = "LIVE"
	CallStateTerminated CallState = "TERMINATED"
)

// CallEvent identifies an asynchronous voice event.
type CallEvent string

// Voice callback event names.
const (
	CallEventHangup CallEvent = "call.terminated"
	CallEventError  CallEvent = "call.error"
)

// CallEventData describes a hangup or call error and retains vendor-specific fields.
type CallEventData struct {
	Reason, Code, Message string
	Raw                   Object
}

// CommandResult retains the wire response. A refused voice command returns both
// this result and an SDKError so callers can inspect the raw result payload.
type CommandResult struct {
	Success                 bool
	ErrorCode, ErrorMessage string
	Payload                 any
}

const requestTimeout = 30 * time.Second
