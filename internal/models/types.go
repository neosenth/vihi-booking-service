package models

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// CancellationRecord tracks gig cancellations for the quota and penalty system.
type CancellationRecord struct {
	ID        uuid.UUID      `db:"id"`
	GigID     uuid.UUID      `db:"gig_id"`
	UserID    uuid.UUID      `db:"user_id"`
	Role      string         `db:"role"`
	Reason    sql.NullString `db:"reason"`
	CreatedAt time.Time      `db:"created_at"`
}

// JSONB is a shared PostgreSQL JSONB model type used across workflow and gig rows.
type JSONB json.RawMessage

func (j JSONB) Value() (driver.Value, error) {
	if j == nil {
		return []byte("{}"), nil
	}
	return []byte(j), nil
}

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

func (j JSONB) MarshalJSON() ([]byte, error) {
	if j == nil {
		return []byte("{}"), nil
	}
	return []byte(j), nil
}

func (j *JSONB) UnmarshalJSON(data []byte) error {
	*j = JSONB(data)
	return nil
}

// StringArray is a shared PostgreSQL TEXT[] model type used for review media and similar lists.
type StringArray []string

func (s StringArray) Value() (driver.Value, error) {
	if s == nil {
		return "{}", nil
	}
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
	if src == "{}" || src == "" {
		*s = StringArray{}
		return nil
	}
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
