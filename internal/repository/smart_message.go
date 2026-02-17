package repository

import (
	"context"
	"database/sql"
	"fmt"

	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// SmartMessageRepository handles smart message database operations
type SmartMessageRepository struct {
	db *sqlx.DB
}

// NewSmartMessageRepository creates a new smart message repository
func NewSmartMessageRepository(db *sqlx.DB) *SmartMessageRepository {
	return &SmartMessageRepository{db: db}
}

// Create inserts a new smart message.
func (r *SmartMessageRepository) Create(ctx context.Context, msg *models.SmartMessage) (*models.SmartMessage, error) {
	query := `
		INSERT INTO smart_messages (job_id, conversation_id, chat_message_id, type, sender_id, payload, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING id, job_id, conversation_id, chat_message_id, type, sender_id, payload, status, created_at, updated_at`

	created := &models.SmartMessage{}
	err := r.db.QueryRowxContext(ctx, query,
		msg.JobID, msg.ConversationID, msg.ChatMessageID, msg.Type,
		msg.SenderID, msg.Payload, msg.Status,
	).StructScan(created)
	if err != nil {
		return nil, fmt.Errorf("create smart message: %w", err)
	}
	return created, nil
}

// GetByID retrieves a smart message by ID.
func (r *SmartMessageRepository) GetByID(ctx context.Context, id uuid.UUID) (*models.SmartMessage, error) {
	query := `
		SELECT id, job_id, conversation_id, chat_message_id, type, sender_id, payload, status, created_at, updated_at
		FROM smart_messages WHERE id = $1`

	msg := &models.SmartMessage{}
	if err := r.db.GetContext(ctx, msg, query, id); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get smart message by id: %w", err)
	}
	return msg, nil
}

// ListByConversation returns all smart messages for a conversation, ordered chronologically.
func (r *SmartMessageRepository) ListByConversation(ctx context.Context, conversationID uuid.UUID) ([]*models.SmartMessage, error) {
	query := `
		SELECT id, job_id, conversation_id, chat_message_id, type, sender_id, payload, status, created_at, updated_at
		FROM smart_messages
		WHERE conversation_id = $1
		ORDER BY created_at ASC`

	var msgs []*models.SmartMessage
	if err := r.db.SelectContext(ctx, &msgs, query, conversationID); err != nil {
		return nil, fmt.Errorf("list smart messages by conversation: %w", err)
	}
	return msgs, nil
}

// UpdateStatus updates a smart message's status.
func (r *SmartMessageRepository) UpdateStatus(ctx context.Context, id uuid.UUID, status string) error {
	result, err := r.db.ExecContext(ctx,
		`UPDATE smart_messages SET status = $2, updated_at = NOW() WHERE id = $1`, id, status)
	if err != nil {
		return fmt.Errorf("update smart message status: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// ListByJobID returns all smart messages for a job, ordered chronologically.
func (r *SmartMessageRepository) ListByJobID(ctx context.Context, jobID uuid.UUID) ([]*models.SmartMessage, error) {
	query := `
		SELECT id, job_id, conversation_id, chat_message_id, type, sender_id, payload, status, created_at, updated_at
		FROM smart_messages
		WHERE job_id = $1
		ORDER BY created_at ASC
		LIMIT 500`

	var msgs []*models.SmartMessage
	if err := r.db.SelectContext(ctx, &msgs, query, jobID); err != nil {
		return nil, fmt.Errorf("list smart messages by job: %w", err)
	}
	return msgs, nil
}

// ListByJobIDPaginated returns paginated smart messages for a job, ordered chronologically.
func (r *SmartMessageRepository) ListByJobIDPaginated(ctx context.Context, jobID uuid.UUID, page, pageSize int) ([]*models.SmartMessage, int64, error) {
	var total int64
	if err := r.db.GetContext(ctx, &total, `SELECT COUNT(*) FROM smart_messages WHERE job_id = $1`, jobID); err != nil {
		return nil, 0, fmt.Errorf("count smart messages by job: %w", err)
	}

	query := `
		SELECT id, job_id, conversation_id, chat_message_id, type, sender_id, payload, status, created_at, updated_at
		FROM smart_messages
		WHERE job_id = $1
		ORDER BY created_at ASC
		LIMIT $2 OFFSET $3`

	var msgs []*models.SmartMessage
	if err := r.db.SelectContext(ctx, &msgs, query, jobID, pageSize, (page-1)*pageSize); err != nil {
		return nil, 0, fmt.Errorf("list smart messages by job paginated: %w", err)
	}
	return msgs, total, nil
}
