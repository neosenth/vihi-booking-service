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
	ErrQuotaExhausted            = errors.New("daily bid quota exhausted")
	ErrJobPostLimit              = errors.New("daily job posting limit exhausted")
	ErrInvalidReservation        = errors.New("invalid or expired job post reservation")
	ErrReservationRequired       = errors.New("job post reservation is required")
	ErrJobClosed                 = errors.New("job is not open for bids")
	ErrBidNotPending             = errors.New("bid is not in pending state")
	ErrBidNotAccepted            = errors.New("bid is not in accepted state")
	ErrJobNotHired               = errors.New("job is not in hired state")
	ErrSelfBid                   = errors.New("cannot bid on your own job")
	ErrAlreadyBid                = errors.New("already placed a bid on this job")
	ErrNotJobPoster              = errors.New("only the job poster can perform this action")
	ErrNotBidder                 = errors.New("only the bidder can perform this action")
	ErrAlreadyRated              = errors.New("already submitted a rating for this job")
	ErrJobNotCompleted           = errors.New("job must be completed before rating")
	ErrInvalidScore              = errors.New("score must be between 1 and 5")
	ErrNotParticipant            = errors.New("only job poster or hired worker can perform this action")
	ErrNotHiredWorker            = errors.New("only the hired worker can perform this action")
	ErrHappyCodeRequired         = errors.New("happy code is required to complete this job")
	ErrInvalidHappyCode          = errors.New("invalid happy code")
	ErrHappyCodeNotIssued        = errors.New("happy code has not been issued yet")
	ErrHappyCodeAttemptsExceeded = errors.New("too many invalid happy code attempts, try again later")
	ErrHireNotAcknowledged       = errors.New("worker must acknowledge the hire before happy code can be issued")
	// Phase 5: actionable smart messages
	ErrSmartMessageNotActionable    = errors.New("this smart message type does not require or accept a response")
	ErrNotRecipient                 = errors.New("only the recipient of the smart message can respond")
	ErrSmartMessageAlreadyResponded = errors.New("smart message was already accepted or declined")
	ErrInvalidResponse              = errors.New("response must be accepted, declined, or expired")
	ErrWorkflowVersionConflict      = errors.New("workflow state changed, refresh and try again")
	ErrInvalidWorkflowTransition    = errors.New("invalid workflow transition for current state")
)

// ToConnectError converts a domain error to a Connect error
func ToConnectError(err error) *connect.Error {
	if err == nil {
		return nil
	}

	switch {
	case errors.Is(err, ErrNotFound):
		return connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, ErrAlreadyExists), errors.Is(err, ErrAlreadyBid), errors.Is(err, ErrAlreadyRated):
		return connect.NewError(connect.CodeAlreadyExists, err)
	case errors.Is(err, ErrInvalidInput):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, ErrUnauthorized):
		return connect.NewError(connect.CodeUnauthenticated, err)
	case errors.Is(err, ErrForbidden), errors.Is(err, ErrNotJobPoster), errors.Is(err, ErrNotBidder), errors.Is(err, ErrNotParticipant), errors.Is(err, ErrNotRecipient), errors.Is(err, ErrNotHiredWorker):
		return connect.NewError(connect.CodePermissionDenied, err)
	case errors.Is(err, ErrUnavailable):
		return connect.NewError(connect.CodeUnavailable, err)
	case errors.Is(err, ErrQuotaExhausted):
		return connect.NewError(connect.CodeResourceExhausted, err)
	case errors.Is(err, ErrJobPostLimit):
		return connect.NewError(connect.CodeResourceExhausted, err)
	case errors.Is(err, ErrInvalidReservation):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, ErrReservationRequired):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, ErrJobClosed), errors.Is(err, ErrBidNotPending), errors.Is(err, ErrBidNotAccepted),
		errors.Is(err, ErrJobNotHired), errors.Is(err, ErrSelfBid), errors.Is(err, ErrJobNotCompleted),
		errors.Is(err, ErrInvalidScore), errors.Is(err, ErrSmartMessageNotActionable),
		errors.Is(err, ErrSmartMessageAlreadyResponded), errors.Is(err, ErrInvalidResponse),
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
