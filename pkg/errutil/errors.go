package errutil

import (
	"errors"
	"fmt"

	"connectrpc.com/connect"
)

// Common domain errors
var (
	ErrNotFound                  = errors.New("not found")
	ErrAlreadyExists             = errors.New("already exists")
	ErrInvalidInput              = errors.New("invalid input")
	ErrUnauthorized              = errors.New("unauthorized")
	ErrForbidden                 = errors.New("forbidden")
	ErrInternal                  = errors.New("internal error")
	ErrUnavailable               = errors.New("service unavailable")
	ErrQuotaExhausted            = errors.New("daily quote quota exhausted")
	ErrGigPostLimit              = errors.New("daily gig posting limit exhausted")
	ErrInvalidReservation        = errors.New("invalid or expired gig post reservation")
	ErrReservationRequired       = errors.New("gig post reservation is required")
	ErrGigClosed                 = errors.New("gig is not open for quotes")
	ErrQuoteNotPending             = errors.New("quote is not in pending state")
	ErrQuoteNotAccepted            = errors.New("quote is not in accepted state")
	ErrGigNotHired               = errors.New("gig is not in hired state")
	ErrSelfQuote                   = errors.New("cannot quote on your own gig")
	ErrAlreadyQuote                = errors.New("already placed a quote on this gig")
	ErrNotGigPoster              = errors.New("only the gig poster can perform this action")
	ErrNotQuoter                 = errors.New("only the quoter can perform this action")
	ErrAlreadyRated              = errors.New("already submitted a rating for this gig")
	ErrGigNotCompleted           = errors.New("gig must be completed before rating")
	ErrInvalidScore              = errors.New("score must be between 1 and 5")
	ErrNotParticipant            = errors.New("only gig poster or hired worker can perform this action")
	ErrNotHiredWorker            = errors.New("only the hired worker can perform this action")
	ErrHappyCodeRequired         = errors.New("happy code is required to complete this gig")
	ErrInvalidHappyCode          = errors.New("invalid happy code")
	ErrHappyCodeNotIssued        = errors.New("happy code has not been issued yet")
	ErrHappyCodeAttemptsExceeded = errors.New("too many invalid happy code attempts, try again later")
	ErrHireNotAcknowledged       = errors.New("worker must acknowledge the hire before happy code can be issued")
	ErrWorkflowVersionConflict   = errors.New("workflow state changed, refresh and try again")
	ErrInvalidWorkflowTransition = errors.New("invalid workflow transition for current state")
)

// ToConnectError converts a domain error to a Connect error
func ToConnectError(err error) *connect.Error {
	if err == nil {
		return nil
	}

	switch {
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
		errors.Is(err, ErrHappyCodeRequired), errors.Is(err, ErrInvalidHappyCode),
		errors.Is(err, ErrHappyCodeNotIssued), errors.Is(err, ErrHappyCodeAttemptsExceeded), errors.Is(err, ErrHireNotAcknowledged),
		errors.Is(err, ErrWorkflowVersionConflict), errors.Is(err, ErrInvalidWorkflowTransition):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	default:
		return connect.NewError(connect.CodeInternal, ErrInternal)
	}
}

// WrapError wraps an error with additional context
func WrapError(err error, message string) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", message, err)
}
