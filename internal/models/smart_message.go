package models

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// SmartMessage type constants
const (
	SmartMessageTypeJobCard                   = "job_card"
	SmartMessageTypeBidAccepted               = "bid_accepted"
	SmartMessageTypeHireConfirmation          = "hire_confirmation"
	SmartMessageTypeScheduleVisit             = "schedule_visit"
	SmartMessageTypeRemoteWork                = "remote_work"
	SmartMessageTypeDeadline                  = "deadline"
	SmartMessageTypeMilestone                 = "milestone"
	SmartMessageTypeRateReview                = "rate_review"
	SmartMessageTypeJobCompleted              = "job_completed"
	SmartMessageTypeJobCancelled              = "job_cancelled"
	SmartMessageTypeCustom                    = "custom"
	SmartMessageTypeJobCardV1                 = "job_card_v1"
	SmartMessageTypeBidAcceptedV1             = "bid_accepted_v1"
	SmartMessageTypeHireConfirmationV1        = "hire_confirmation_v1"
	SmartMessageTypeJobRatingRequestV1        = "job_rating_request_v1"
	SmartMessageTypeJobRatingReceivedNoticeV1 = "job_rating_received_notice_v1"
	SmartMessageTypeHappyCodePosterSessionV1  = "happy_code_poster_session_v1"
	SmartMessageTypeHappyCodeWorkerPromptV1   = "happy_code_worker_prompt_v1"
	SmartMessageTypeJobCompletedV1            = "job_completed_v1"
	SmartMessageTypeJobCancelledV1            = "job_cancelled_v1"
)

// Actionable smart message types (recipient can accept/decline or mark complete)
var actionableSmartMessageTypes = map[string]bool{
	SmartMessageTypeScheduleVisit: true,
	SmartMessageTypeRemoteWork:    true,
	SmartMessageTypeDeadline:      true,
	SmartMessageTypeMilestone:     true,
	SmartMessageTypeJobCompleted:  true,
}

// IsActionableSmartMessageType returns true if the type requires a response (accept/decline/expired or mark complete).
func IsActionableSmartMessageType(msgType string) bool {
	return actionableSmartMessageTypes[msgType]
}

// ValidSmartMessageResponse values for actionable messages
var validSmartMessageResponses = map[string]bool{
	SmartMessageStatusAccepted: true,
	SmartMessageStatusDeclined: true,
	SmartMessageStatusExpired:  true,
}

// IsValidSmartMessageResponse returns true if response is accepted, declined, or expired.
func IsValidSmartMessageResponse(response string) bool {
	return validSmartMessageResponses[response]
}

// SmartMessage status constants
const (
	SmartMessageStatusPending  = "pending"
	SmartMessageStatusAccepted = "accepted"
	SmartMessageStatusDeclined = "declined"
	SmartMessageStatusExpired  = "expired"
)

const (
	SmartInteractionStatePending    = "pending"
	SmartInteractionStateCompleted  = "completed"
	SmartInteractionStateDenied     = "denied"
	SmartInteractionStateExpired    = "expired"
	SmartInteractionStateSuperseded = "superseded"
	SmartInteractionStateInfo       = "info"
)

// SmartMessage represents a structured message in a job conversation
type SmartMessage struct {
	ID               uuid.UUID      `db:"id"`
	JobID            uuid.UUID      `db:"job_id"`
	ConversationID   uuid.UUID      `db:"conversation_id"`
	ChatMessageID    uuid.NullUUID  `db:"chat_message_id"`
	WorkflowInstanceID uuid.NullUUID `db:"workflow_instance_id"`
	Type             string         `db:"type"`
	SenderID         uuid.UUID      `db:"sender_id"`
	Payload          JSONB          `db:"payload"`
	Status           sql.NullString `db:"status"`
	LifecycleKey     sql.NullString `db:"lifecycle_key"`
	ProjectionKey    sql.NullString `db:"projection_key"`
	Version          int64          `db:"version"`
	CardKind         sql.NullString `db:"card_kind"`
	VisibleToUserID  uuid.NullUUID  `db:"visible_to_user_id"`
	InteractionState sql.NullString `db:"interaction_state"`

	CreatedAt time.Time `db:"created_at"`
	UpdatedAt time.Time `db:"updated_at"`
}

// CancellationRecord tracks job cancellations for penalty system
type CancellationRecord struct {
	ID        uuid.UUID      `db:"id"`
	JobID     uuid.UUID      `db:"job_id"`
	UserID    uuid.UUID      `db:"user_id"`
	Role      string         `db:"role"` // "poster" or "worker"
	Reason    sql.NullString `db:"reason"`
	CreatedAt time.Time      `db:"created_at"`
}

// JSONB is a custom type for PostgreSQL JSONB columns
type JSONB json.RawMessage

// Value implements the driver.Valuer interface (writing to DB)
func (j JSONB) Value() (driver.Value, error) {
	if j == nil {
		return []byte("{}"), nil
	}
	return []byte(j), nil
}

// Scan implements the sql.Scanner interface (reading from DB)
func (j *JSONB) Scan(value interface{}) error {
	if value == nil {
		*j = JSONB("{}")
		return nil
	}
	switch v := value.(type) {
	case []byte:
		*j = JSONB(v)
	case string:
		*j = JSONB(v)
	}
	return nil
}

// MarshalJSON returns the raw JSON
func (j JSONB) MarshalJSON() ([]byte, error) {
	if j == nil {
		return []byte("{}"), nil
	}
	return []byte(j), nil
}

// UnmarshalJSON sets the raw JSON
func (j *JSONB) UnmarshalJSON(data []byte) error {
	*j = JSONB(data)
	return nil
}

// StringArray is a custom type for PostgreSQL TEXT[] columns
type StringArray []string

// Value implements the driver.Valuer interface
func (s StringArray) Value() (driver.Value, error) {
	if s == nil {
		return "{}", nil
	}
	// Format as PostgreSQL array literal: {val1,val2,...}
	result := "{"
	for i, v := range s {
		if i > 0 {
			result += ","
		}
		result += `"` + v + `"`
	}
	result += "}"
	return result, nil
}

// Scan implements the sql.Scanner interface
func (s *StringArray) Scan(value interface{}) error {
	if value == nil {
		*s = StringArray{}
		return nil
	}
	switch v := value.(type) {
	case []byte:
		return s.parse(string(v))
	case string:
		return s.parse(v)
	}
	return nil
}

func (s *StringArray) parse(src string) error {
	// PostgreSQL array format: {val1,val2,val3}
	if src == "{}" || src == "" {
		*s = StringArray{}
		return nil
	}
	// Remove surrounding braces
	src = src[1 : len(src)-1]
	var result []string
	var current string
	inQuote := false
	for i := 0; i < len(src); i++ {
		switch {
		case src[i] == '"':
			inQuote = !inQuote
		case src[i] == ',' && !inQuote:
			result = append(result, current)
			current = ""
		default:
			current += string(src[i])
		}
	}
	if current != "" {
		result = append(result, current)
	}
	*s = result
	return nil
}
