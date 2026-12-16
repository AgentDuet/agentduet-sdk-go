package agentduet

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"
)

// MessageErrorCode is the platform's machine-readable refusal code.
type MessageErrorCode string

// Platform response codes used by structured SDK errors.
const (
	CodeUnknown                MessageErrorCode = "UNKNOWN"
	CodeQuotaExceeded          MessageErrorCode = "QUOTA_EXCEEDED"
	CodeChannelNotConfigured   MessageErrorCode = "CHANNEL_NOT_CONFIGURED"
	CodeSessionBusy            MessageErrorCode = "SESSION_BUSY"
	CodeSessionNotFound        MessageErrorCode = "SESSION_NOT_FOUND"
	CodeSessionClosed          MessageErrorCode = "SESSION_CLOSED"
	CodeSessionAlreadyExists   MessageErrorCode = "SESSION_ALREADY_EXISTS"
	CodeSubscriberMismatch     MessageErrorCode = "SUBSCRIBER_MISMATCH"
	CodeParticipantsFull       MessageErrorCode = "PARTICIPANTS_FULL"
	CodeCallNotFound           MessageErrorCode = "CALL_NOT_FOUND"
	CodeInvalidRequest         MessageErrorCode = "INVALID_REQUEST"
	CodeRemote                 MessageErrorCode = "REMOTE_ERROR"
	CodeSendInProgress         MessageErrorCode = "SEND_IN_PROGRESS"
	CodeOutboundMsgOverflow    MessageErrorCode = "OUTBOUND_MSG_OVERFLOW"
	CodeServerDraining         MessageErrorCode = "SERVER_DRAINING"
	CodeSessionExpired         MessageErrorCode = "SESSION_EXPIRED"
	CodeAmbiguousBA            MessageErrorCode = "AMBIGUOUS_BA"
	CodeForbidden              MessageErrorCode = "FORBIDDEN"
	CodeFunctionCallNotFound   MessageErrorCode = "FN_CALL_NOT_FOUND"
	CodeFunctionCallNotClaimed MessageErrorCode = "FN_CALL_NOT_CLAIMED"
	CodeCallInProgress         MessageErrorCode = "CALL_IN_PROGRESS"
	CodeNotSubscribed          MessageErrorCode = "NOT_SUBSCRIBED"
	CodeRecordingNotFound      MessageErrorCode = "RECORDING_NOT_FOUND"
	CodeUnauthorized           MessageErrorCode = "UNAUTHORIZED"
	CodeFailedAuthLimited      MessageErrorCode = "FAILED_AUTH_LIMITED"
	CodeOutboundOverflow       MessageErrorCode = "OUTBOUND_OVERFLOW"
	CodeDTMFQueueFull          MessageErrorCode = "DTMF_QUEUE_FULL"
	CodeDTMFNotSupported       MessageErrorCode = "DTMF_NOT_SUPPORTED"
)

// Errors support errors.Is across the SDK hierarchy and errors.As for response details.
var (
	ErrAgentDuet            = errors.New("agentduet")
	ErrTransport            = fmt.Errorf("%w: transport", ErrAgentDuet)
	ErrRequestTimeout       = fmt.Errorf("%w: request timeout", ErrAgentDuet)
	ErrAuthentication       = fmt.Errorf("%w: authentication", ErrAgentDuet)
	ErrCall                 = fmt.Errorf("%w: call", ErrAgentDuet)
	ErrMessage              = fmt.Errorf("%w: message", ErrAgentDuet)
	ErrSession              = fmt.Errorf("%w: session", ErrAgentDuet)
	ErrMediaDownload        = fmt.Errorf("%w: media download", ErrAgentDuet)
	ErrMediaUpload          = fmt.Errorf("%w: media upload", ErrAgentDuet)
	ErrMediaTooLarge        = fmt.Errorf("%w: media too large", ErrAgentDuet)
	ErrRecordingDownload    = fmt.Errorf("%w: recording download", ErrAgentDuet)
	ErrBufferFull           = fmt.Errorf("%w: buffer full", ErrAgentDuet)
	ErrCallNotFound         = fmt.Errorf("%w: call not found", ErrAgentDuet)
	ErrChannelNotConfigured = fmt.Errorf("%w: channel not configured", ErrAgentDuet)
	ErrQuotaExceeded        = fmt.Errorf("%w: quota exceeded", ErrAgentDuet)
	ErrOutboundOverflow     = fmt.Errorf("%w: outbound overflow", ErrAgentDuet)
	ErrForbidden            = fmt.Errorf("%w: forbidden", ErrAgentDuet)
	ErrInvalidRequest       = fmt.Errorf("%w: invalid request", ErrAgentDuet)
	ErrAmbiguousBA          = fmt.Errorf("%w: ambiguous ba", ErrAgentDuet)
	ErrRemote               = fmt.Errorf("%w: remote", ErrAgentDuet)
	ErrRecordingNotFound    = fmt.Errorf("%w: recording not found", ErrAgentDuet)
	ErrFunctionCallNotFound = fmt.Errorf("%w: function call not found", ErrAgentDuet)
	ErrTokenProvider        = fmt.Errorf("%w: token provider", ErrAuthentication)
	ErrHandshakeRejected    = fmt.Errorf("%w: handshake rejected", ErrTransport)
	ErrAccessRevoked        = fmt.Errorf("%w: access revoked", ErrAuthentication)
	ErrFailedAuthLimited    = fmt.Errorf("%w: failed auth limited", ErrAuthentication)
	ErrCallClosed           = fmt.Errorf("%w: call closed", ErrCall)
	ErrCallState            = fmt.Errorf("%w: call state", ErrCall)
	ErrCallCommand          = fmt.Errorf("%w: call command", ErrCall)
	ErrCallCommandTimeout   = fmt.Errorf("%w: call command timeout", ErrCall)
	ErrCallInProgress       = fmt.Errorf("%w: call in progress", ErrCall)
	ErrNotSubscribed        = fmt.Errorf("%w: not subscribed", ErrCall)
	ErrSessionNotFound      = fmt.Errorf("%w: session not found", ErrSession)
	ErrSessionAlreadyExists = fmt.Errorf("%w: session already exists", ErrSession)
	ErrSubscriberMismatch   = fmt.Errorf("%w: subscriber mismatch", ErrSession)
	ErrParticipantsFull     = fmt.Errorf("%w: participants full", ErrSession)
	ErrMediaNotFound        = fmt.Errorf("%w: media not found", ErrMediaDownload)
)
var wireKinds = map[MessageErrorCode]error{
	CodeQuotaExceeded:          ErrQuotaExceeded,
	CodeChannelNotConfigured:   ErrChannelNotConfigured,
	CodeSessionBusy:            ErrAgentDuet,
	CodeSessionNotFound:        ErrSessionNotFound,
	CodeSessionClosed:          ErrAgentDuet,
	CodeSessionAlreadyExists:   ErrSessionAlreadyExists,
	CodeSubscriberMismatch:     ErrSubscriberMismatch,
	CodeParticipantsFull:       ErrParticipantsFull,
	CodeCallNotFound:           ErrCallNotFound,
	CodeInvalidRequest:         ErrInvalidRequest,
	CodeRemote:                 ErrRemote,
	CodeSendInProgress:         ErrAgentDuet,
	CodeOutboundMsgOverflow:    ErrAgentDuet,
	CodeServerDraining:         ErrAgentDuet,
	CodeSessionExpired:         ErrAgentDuet,
	CodeAmbiguousBA:            ErrAmbiguousBA,
	CodeForbidden:              ErrForbidden,
	CodeFunctionCallNotFound:   ErrFunctionCallNotFound,
	CodeFunctionCallNotClaimed: ErrAgentDuet,
	CodeCallInProgress:         ErrCallInProgress,
	CodeNotSubscribed:          ErrNotSubscribed,
	CodeRecordingNotFound:      ErrRecordingNotFound,
	CodeUnauthorized:           ErrAuthentication,
	CodeFailedAuthLimited:      ErrFailedAuthLimited,
	CodeOutboundOverflow:       ErrOutboundOverflow,
}

// SDKError retains a server code, structured detail and HTTP or WebSocket metadata when available.
type SDKError struct {
	Operation  string
	Kind       error
	Code       MessageErrorCode
	Detail     any
	StatusCode int
	RetryAfter *time.Duration
	CloseCode  int
	Reason     string
	SessionID  string
}

// Error returns a description including available operation, status, and server details.
func (e *SDKError) Error() string {
	parts := []string{"agentduet"}
	if e.Operation != "" {
		parts = append(parts, e.Operation)
	}
	if e.StatusCode != 0 {
		parts = append(parts, fmt.Sprintf("HTTP %d", e.StatusCode))
	}
	if e.CloseCode != 0 {
		parts = append(parts, fmt.Sprintf("close %d", e.CloseCode))
	}
	if e.Code != "" {
		parts = append(parts, "["+string(e.Code)+"]")
	} else if len(parts) == 1 && e.Kind != nil {
		parts[0] = e.Kind.Error()
	}
	if !absent(e.Detail) {
		v := reflect.ValueOf(e.Detail)
		switch v.Kind() {
		case reflect.Map, reflect.Slice, reflect.String:
			if v.Len() == 0 {
				if e.Reason != "" {
					parts = append(parts, e.Reason)
				}
				return strings.Join(parts, ": ")
			}
		}
		parts = append(parts, fmt.Sprint(e.Detail))
	} else if e.Reason != "" {
		parts = append(parts, e.Reason)
	}
	return strings.Join(parts, ": ")
}

// Unwrap returns the error kind so callers can inspect it with errors.Is and errors.As.
func (e *SDKError) Unwrap() error { return e.Kind }
func serverError(code string, detail any) *SDKError {
	c := MessageErrorCode(code)
	k := wireKinds[c]
	if k == nil {
		k = ErrAgentDuet
	}
	return &SDKError{Kind: k, Code: c, Detail: detail}
}
func messageCode(e *SDKError) MessageErrorCode {
	if _, ok := wireKinds[e.Code]; ok {
		return e.Code
	}
	return CodeUnknown
}
