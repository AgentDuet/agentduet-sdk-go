package agentduet

import (
	"errors"
	"fmt"
	"time"
)

type MessageErrorCode string

const (
	Unknown                    MessageErrorCode = "UNKNOWN"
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
	CodeOutboundOverflow       MessageErrorCode = "OUTBOUND_OVERFLOW"
)

// Errors support errors.Is across the SDK hierarchy and errors.As for response details.
var (
	ErrAgentDuet            = errors.New("agentduet")
	ErrTransport            = fmt.Errorf("%w: Transport", ErrAgentDuet)
	ErrRequestTimeout       = fmt.Errorf("%w: RequestTimeout", ErrAgentDuet)
	ErrAuthentication       = fmt.Errorf("%w: Authentication", ErrAgentDuet)
	ErrCall                 = fmt.Errorf("%w: Call", ErrAgentDuet)
	ErrMessage              = fmt.Errorf("%w: Message", ErrAgentDuet)
	ErrSession              = fmt.Errorf("%w: Session", ErrAgentDuet)
	ErrMediaDownload        = fmt.Errorf("%w: MediaDownload", ErrAgentDuet)
	ErrMediaUpload          = fmt.Errorf("%w: MediaUpload", ErrAgentDuet)
	ErrMediaTooLarge        = fmt.Errorf("%w: MediaTooLarge", ErrAgentDuet)
	ErrRecordingDownload    = fmt.Errorf("%w: RecordingDownload", ErrAgentDuet)
	ErrBufferFull           = fmt.Errorf("%w: BufferFull", ErrAgentDuet)
	ErrCallNotFound         = fmt.Errorf("%w: CallNotFound", ErrAgentDuet)
	ErrChannelNotConfigured = fmt.Errorf("%w: ChannelNotConfigured", ErrAgentDuet)
	ErrQuotaExceeded        = fmt.Errorf("%w: QuotaExceeded", ErrAgentDuet)
	ErrOutboundOverflow     = fmt.Errorf("%w: OutboundOverflow", ErrAgentDuet)
	ErrForbidden            = fmt.Errorf("%w: Forbidden", ErrAgentDuet)
	ErrInvalidRequest       = fmt.Errorf("%w: InvalidRequest", ErrAgentDuet)
	ErrAmbiguousBA          = fmt.Errorf("%w: AmbiguousBA", ErrAgentDuet)
	ErrRemote               = fmt.Errorf("%w: Remote", ErrAgentDuet)
	ErrRecordingNotFound    = fmt.Errorf("%w: RecordingNotFound", ErrAgentDuet)
	ErrFunctionCallNotFound = fmt.Errorf("%w: FunctionCallNotFound", ErrAgentDuet)
	ErrTokenProvider        = fmt.Errorf("%w: TokenProvider", ErrAuthentication)
	ErrCallClosed           = fmt.Errorf("%w: CallClosed", ErrCall)
	ErrCallState            = fmt.Errorf("%w: CallState", ErrCall)
	ErrCallCommand          = fmt.Errorf("%w: CallCommand", ErrCall)
	ErrCallCommandTimeout   = fmt.Errorf("%w: CallCommandTimeout", ErrCall)
	ErrCallInProgress       = fmt.Errorf("%w: CallInProgress", ErrCall)
	ErrNotSubscribed        = fmt.Errorf("%w: NotSubscribed", ErrCall)
	ErrSessionNotFound      = fmt.Errorf("%w: SessionNotFound", ErrSession)
	ErrSessionAlreadyExists = fmt.Errorf("%w: SessionAlreadyExists", ErrSession)
	ErrSubscriberMismatch   = fmt.Errorf("%w: SubscriberMismatch", ErrSession)
	ErrParticipantsFull     = fmt.Errorf("%w: ParticipantsFull", ErrSession)
	ErrMediaNotFound        = fmt.Errorf("%w: MediaNotFound", ErrMediaDownload)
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
	CodeOutboundOverflow:       ErrOutboundOverflow,
}

// SDKError retains a server code, structured detail and HTTP metadata when available.
type SDKError struct {
	Kind       error
	Code       MessageErrorCode
	Detail     any
	StatusCode int
	RetryAfter *time.Duration
	SessionID  string
}

func (e *SDKError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("[%s] %v", e.Code, e.Detail)
	}
	return fmt.Sprintf("%v: %v", e.Kind, e.Detail)
}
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
	return Unknown
}
