package errutil

import (
	"errors"
	"fmt"

	"connectrpc.com/connect"
)

// Common domain errors
var (
	ErrNotFound                         = errors.New("not found")
	ErrAlreadyExists                    = errors.New("already exists")
	ErrInvalidInput                     = errors.New("invalid input")
	ErrUnauthorized                     = errors.New("unauthorized")
	ErrForbidden                        = errors.New("forbidden")
	ErrInternal                         = errors.New("internal error")
	ErrUnavailable                      = errors.New("service unavailable")
	ErrQuotaExhausted                   = errors.New("daily quote quota exhausted")
	ErrGigPostLimit                     = errors.New("daily gig posting limit exhausted")
	ErrInvalidReservation               = errors.New("invalid or expired gig post reservation")
	ErrReservationRequired              = errors.New("gig post reservation is required")
	ErrGigClosed                        = errors.New("gig is not open for quotes")
	ErrQuoteNotPending                  = errors.New("quote is not in pending state")
	ErrQuoteNotAccepted                 = errors.New("quote is not in accepted state")
	ErrGigNotHired                      = errors.New("gig is not in hired state")
	ErrSelfQuote                        = errors.New("cannot quote on your own gig")
	ErrAlreadyQuote                     = errors.New("already placed a quote on this gig")
	ErrNotGigPoster                     = errors.New("only the gig client can perform this action")
	ErrNotQuoter                        = errors.New("only the quoter can perform this action")
	ErrAlreadyRated                     = errors.New("already submitted a rating for this gig")
	ErrGigNotCompleted                  = errors.New("gig must be completed before rating")
	ErrInvalidScore                     = errors.New("score must be between 1 and 5")
	ErrNotParticipant                   = errors.New("only the gig client or hired pro can perform this action")
	ErrNotHiredWorker                   = errors.New("only the hired pro can perform this action")
	ErrWorkflowVersionConflict          = errors.New("workflow state changed, refresh and try again")
	ErrInvalidWorkflowTransition        = errors.New("invalid workflow transition for current state")
	ErrCompletionCodeInvalid            = errors.New("completion code is incorrect")
	ErrCompletionCodeLocked             = errors.New("completion code locked after too many attempts")
	ErrCompletionCodeCooldown           = errors.New("too many wrong completion-code attempts, try again shortly")
	ErrUnpaidGigsBlockPosting           = errors.New("resolve gigs with reported missing payment before posting a new gig")
	ErrSelfieVerificationRequired       = errors.New("selfie verification required")
	ErrGovernmentIDVerificationRequired = errors.New("government ID verification required")
)

type VerificationRequiredError struct {
	VerificationType string
	ReasonCode       string
	Message          string
}

func (e *VerificationRequiredError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	return e.ReasonCode
}

func (e *VerificationRequiredError) Is(target error) bool {
	return target == ErrSelfieVerificationRequired && e.VerificationType == "selfie_liveness" ||
		target == ErrGovernmentIDVerificationRequired && e.VerificationType == "government_id"
}

func NewVerificationRequiredError(verificationType, reasonCode, message string) error {
	return &VerificationRequiredError{
		VerificationType: verificationType,
		ReasonCode:       reasonCode,
		Message:          message,
	}
}

// ToConnectError converts a domain error to a Connect error
func ToConnectError(err error) *connect.Error {
	if err == nil {
		return nil
	}

	switch {
	case AsVerificationRequired(err) != nil:
		verificationErr := AsVerificationRequired(err)
		connectErr := connect.NewError(connect.CodeFailedPrecondition, verificationErr)
		connectErr.Meta().Set("x-vihi-error-code", verificationErr.ReasonCode)
		connectErr.Meta().Set("x-vihi-required-verification", verificationErr.VerificationType)
		return connectErr
	case errors.Is(err, ErrNotFound):
		return connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, ErrAlreadyExists), errors.Is(err, ErrAlreadyQuote), errors.Is(err, ErrAlreadyRated):
		return connect.NewError(connect.CodeAlreadyExists, err)
	case errors.Is(err, ErrInvalidInput):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, ErrUnauthorized):
		return connect.NewError(connect.CodeUnauthenticated, err)
	case errors.Is(err, ErrForbidden), errors.Is(err, ErrNotGigPoster), errors.Is(err, ErrNotQuoter), errors.Is(err, ErrNotParticipant), errors.Is(err, ErrNotHiredWorker):
		return connect.NewError(connect.CodePermissionDenied, err)
	case errors.Is(err, ErrUnavailable):
		return connect.NewError(connect.CodeUnavailable, err)
	case errors.Is(err, ErrQuotaExhausted):
		return connect.NewError(connect.CodeResourceExhausted, err)
	case errors.Is(err, ErrGigPostLimit):
		return connect.NewError(connect.CodeResourceExhausted, err)
	case errors.Is(err, ErrInvalidReservation):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, ErrReservationRequired):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, ErrGigClosed), errors.Is(err, ErrQuoteNotPending), errors.Is(err, ErrQuoteNotAccepted),
		errors.Is(err, ErrGigNotHired), errors.Is(err, ErrSelfQuote), errors.Is(err, ErrGigNotCompleted),
		errors.Is(err, ErrInvalidScore),
		errors.Is(err, ErrWorkflowVersionConflict), errors.Is(err, ErrInvalidWorkflowTransition),
		errors.Is(err, ErrCompletionCodeInvalid), errors.Is(err, ErrCompletionCodeLocked),
		errors.Is(err, ErrCompletionCodeCooldown),
		errors.Is(err, ErrUnpaidGigsBlockPosting):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	default:
		return connect.NewError(connect.CodeInternal, ErrInternal)
	}
}

func AsVerificationRequired(err error) *VerificationRequiredError {
	var verificationErr *VerificationRequiredError
	if errors.As(err, &verificationErr) {
		return verificationErr
	}
	return nil
}

// WrapError wraps an error with additional context
func WrapError(err error, message string) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", message, err)
}
