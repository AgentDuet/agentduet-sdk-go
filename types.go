// Package agentduet implements the AgentDuet v1.1.0b11 session, voice and HTTP protocols.
package agentduet

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"
)

const Version = "1.1.0b11"
const DefaultBaseURL = "wss://wss-prod.agentduet.com"

type Object = map[string]any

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

type Network string

const (
	TELCO          Network = "TELCO"
	WA             Network = "WA"
	DDUET          Network = "DDUET"
	UnknownNetwork Network = "UNKNOWN"
)

func parseNetwork(v string) Network {
	switch Network(v) {
	case TELCO, WA, DDUET:
		return Network(v)
	}
	return UnknownNetwork
}

type Address struct {
	Network Network `json:"network"`
	Value   string  `json:"value"`
}

func Telco(v string) Address    { return Address{TELCO, v} }
func Whatsapp(v string) Address { return Address{WA, v} }
func Dduet(v string) Address    { return Address{DDUET, v} }
func (a Address) validate() error {
	if parseNetwork(string(a.Network)) == UnknownNetwork || optional(a.Value) == "" {
		return fmt.Errorf("%w: address requires a known network and value", ErrInvalidRequest)
	}
	return nil
}
func (a Address) ToDict() Object { return Object{"network": string(a.Network), "value": a.Value} }
func AddressFromDict(m Object) Address {
	return Address{parseNetwork(str(m, "network")), str(m, "value")}
}

type SampleRate = int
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
func (a CallAudioConfig) ToDict() Object {
	return Object{"sample_rate": a.SampleRate, "buffer_size": a.BufferSize, "inbound_queue_maxsize": a.InboundQueueMaxsize}
}
func CallAudioConfigFromDict(m Object) (CallAudioConfig, error) {
	return (CallAudioConfig{int(integer(m["sample_rate"])), int(integer(m["buffer_size"])), int(integer(m["inbound_queue_maxsize"]))}).defaults()
}

type InboundCallMode string

const (
	All        InboundCallMode = "ALL"
	MissedOnly InboundCallMode = "MISSED_ONLY"
	No         InboundCallMode = "NO"
)

type CallFallback string

const (
	Drop                 CallFallback = "DROP"
	ConnectToDestination CallFallback = "CONNECT_TO_DESTINATION"
)

type TriggerConditions struct {
	InboundCall                                   InboundCallMode
	OutboundCall, InboundMessage, OutboundMessage bool
	CallFallback                                  CallFallback
	FallbackRecording                             *bool
	DropMessage                                   *string
}

func (c TriggerConditions) ToFrameData() (Object, error) {
	if c.InboundCall == "" {
		c.InboundCall = All
	}
	if c.InboundCall != All && c.InboundCall != MissedOnly && c.InboundCall != No {
		return nil, fmt.Errorf("%w: invalid inboundCall", ErrInvalidRequest)
	}
	d := Object{"inboundCall": c.InboundCall, "outboundCall": c.OutboundCall, "inboundMessage": c.InboundMessage, "outboundMessage": c.OutboundMessage}
	if c.CallFallback != "" {
		if c.CallFallback != Drop && c.CallFallback != ConnectToDestination {
			return nil, fmt.Errorf("%w: invalid callFallback", ErrInvalidRequest)
		}
		d["callFallback"] = c.CallFallback
	}
	if c.FallbackRecording != nil {
		d["fallbackRecording"] = *c.FallbackRecording
	}
	if c.DropMessage != nil {
		s := strings.TrimSpace(*c.DropMessage)
		if c.CallFallback != Drop || s == "" || len([]rune(s)) > 500 {
			return nil, fmt.Errorf("%w: dropMessage requires DROP and 1 to 500 characters", ErrInvalidRequest)
		}
		d["dropMessage"] = s
	}
	return d, nil
}

type TriggerConditionsBuilder struct{ config TriggerConditions }

func NewTriggerConditionsBuilder() *TriggerConditionsBuilder {
	return &TriggerConditionsBuilder{TriggerConditions{InboundCall: All, InboundMessage: true}}
}
func (b *TriggerConditionsBuilder) InboundCall(v InboundCallMode) *TriggerConditionsBuilder {
	b.config.InboundCall = v
	return b
}
func (b *TriggerConditionsBuilder) OutboundCall(v bool) *TriggerConditionsBuilder {
	b.config.OutboundCall = v
	return b
}
func (b *TriggerConditionsBuilder) InboundMessage(v bool) *TriggerConditionsBuilder {
	b.config.InboundMessage = v
	return b
}
func (b *TriggerConditionsBuilder) OutboundMessage(v bool) *TriggerConditionsBuilder {
	b.config.OutboundMessage = v
	return b
}
func (b *TriggerConditionsBuilder) CallFallback(v CallFallback) *TriggerConditionsBuilder {
	b.config.CallFallback = v
	return b
}
func (b *TriggerConditionsBuilder) FallbackRecording(v bool) *TriggerConditionsBuilder {
	b.config.FallbackRecording = &v
	return b
}
func (b *TriggerConditionsBuilder) DropMessage(v string) *TriggerConditionsBuilder {
	b.config.DropMessage = &v
	return b
}
func (b *TriggerConditionsBuilder) Build() (TriggerConditions, error) {
	_, err := b.config.ToFrameData()
	return b.config, err
}

type SessionInfo struct {
	SessionID, SubscriberID   string
	Participants              []Address
	CreatedAt, LastActivityAt int64
}

func SessionInfoFromDict(m Object) SessionInfo {
	s := SessionInfo{SessionID: str(m, "sessionId"), SubscriberID: str(m, "subscriber"), CreatedAt: integer(m["createdAt"]), LastActivityAt: integer(m["lastActivityAt"])}
	for _, p := range objects(m["participants"]) {
		s.Participants = append(s.Participants, AddressFromDict(p))
	}
	return s
}

type IncomingCallNotification struct {
	CallID, SubscriberID    string
	FromAddress, ToAddress  Address
	CreatedAt               int64
	SessionID, Conversation string
}
type OutgoingCallNotification IncomingCallNotification

func (n IncomingCallNotification) Network() Network { return n.FromAddress.Network }
func (n OutgoingCallNotification) Network() Network { return n.ToAddress.Network }

type IncomingMessage struct {
	ID, SubscriberID        string
	FromAddress, ToAddress  Address
	Payload                 Object
	SessionID, Conversation string
}

func (m IncomingMessage) Network() Network { return m.FromAddress.Network }

type DduetMessage struct {
	SessionUID, MsgUID, BAUID, UserUID, Sender string
	Content, UserMetadata, Raw                 Object
}

func (m IncomingMessage) Dduet() *DduetMessage {
	if m.Network() != DDUET {
		return nil
	}
	p := m.Payload
	return &DduetMessage{convo(p), str(p, "msgUid"), str(p, "baUid"), str(p, "userUid"), str(p, "sender"), object(p["content"]), object(p["userMetadata"]), p}
}
func (m DduetMessage) ConvoID() string { return m.SessionUID }
func (m DduetMessage) Parts() []Object { return objects(m.Content["parts"]) }

type CallOrigin string

const (
	Agent       CallOrigin = "AGENT"
	Subscriber  CallOrigin = "SUBSCRIBER"
	Participant CallOrigin = "PARTICIPANT"
)

type CallState string

const (
	New        CallState = "NEW"
	Opening    CallState = "OPENING"
	Ringing    CallState = "RINGING"
	Live       CallState = "LIVE"
	Terminated CallState = "TERMINATED"
)

type CallEvent string

const (
	Hangup         CallEvent = "call.terminated"
	CallEventError CallEvent = "call.error"
)

type CommandResult struct {
	Success                 bool
	ErrorCode, ErrorMessage string
	Payload                 any
}

const requestTimeout = 30 * time.Second
