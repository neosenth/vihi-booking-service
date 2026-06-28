package repository

import (
	"context"
	"errors"
	"fmt"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
)

// ErrCartSlotConflict is returned when moving a line to a slot the caller
// already holds for the same provider + package (the unique key collides).
var ErrCartSlotConflict = errors.New("a cart line already exists for that slot")

// ErrCartLineNotFound is returned when a mutation targets a cart_line_id that
// the caller does not own.
var ErrCartLineNotFound = errors.New("cart line not found")

const cartColumns = `cart_line_id, user_id, provider_id, provider_name, provider_avatar_url,
	package_id, subcategory_id, title, price_minor, duration_minutes,
	scheduled_start, slot_label, created_at, updated_at`

type CartRepository struct {
	db *sqlx.DB
}

func NewCartRepository(db *sqlx.DB) *CartRepository {
	return &CartRepository{db: db}
}

// List returns the caller's cart lines, oldest first (stable ordering).
func (r *CartRepository) List(ctx context.Context, userID uuid.UUID) ([]*models.CartItem, error) {
	rows := []*models.CartItem{}
	q := `SELECT ` + cartColumns + ` FROM cart_items WHERE user_id = $1 ORDER BY created_at ASC, cart_line_id ASC`
	if err := r.db.SelectContext(ctx, &rows, q, userID); err != nil {
		return nil, fmt.Errorf("list cart: %w", err)
	}
	return rows, nil
}

// Add inserts a line, or — when the same (user, provider, package, slot) already
// exists — refreshes its snapshot and keeps the EXISTING line (idempotent), so a
// repeat add never duplicates and the original cart_line_id is preserved. The
// caller re-reads the full cart afterwards to adopt the authoritative id.
func (r *CartRepository) Add(ctx context.Context, it *models.CartItem) error {
	if it == nil {
		return fmt.Errorf("cart item is required")
	}
	if it.CartLineID == uuid.Nil {
		it.CartLineID = uuid.New()
	}
	const q = `
		INSERT INTO cart_items (
			cart_line_id, user_id, provider_id, provider_name, provider_avatar_url,
			package_id, subcategory_id, title, price_minor, duration_minutes,
			scheduled_start, slot_label
		) VALUES (
			:cart_line_id, :user_id, :provider_id, :provider_name, :provider_avatar_url,
			:package_id, :subcategory_id, :title, :price_minor, :duration_minutes,
			:scheduled_start, :slot_label
		)
		ON CONFLICT (user_id, provider_id, package_id, scheduled_start) DO UPDATE SET
			provider_name       = EXCLUDED.provider_name,
			provider_avatar_url = EXCLUDED.provider_avatar_url,
			subcategory_id      = EXCLUDED.subcategory_id,
			title               = EXCLUDED.title,
			price_minor         = EXCLUDED.price_minor,
			duration_minutes    = EXCLUDED.duration_minutes,
			slot_label          = EXCLUDED.slot_label,
			updated_at          = NOW()`
	if _, err := r.db.NamedExecContext(ctx, q, it); err != nil {
		return fmt.Errorf("add cart item: %w", err)
	}
	return nil
}

// Remove deletes one line owned by the caller (no error if it does not exist).
func (r *CartRepository) Remove(ctx context.Context, userID, cartLineID uuid.UUID) error {
	if _, err := r.db.ExecContext(ctx,
		`DELETE FROM cart_items WHERE user_id = $1 AND cart_line_id = $2`,
		userID, cartLineID,
	); err != nil {
		return fmt.Errorf("remove cart item: %w", err)
	}
	return nil
}

// UpdateSlot moves a line to a new slot in place, preserving cart_line_id.
// Returns ErrCartSlotConflict if the caller already holds the target slot, and
// ErrCartLineNotFound if the line is not the caller's.
func (r *CartRepository) UpdateSlot(ctx context.Context, userID, cartLineID uuid.UUID, scheduledStart int64, slotLabel string) error {
	res, err := r.db.ExecContext(ctx,
		`UPDATE cart_items SET scheduled_start = $3, slot_label = $4, updated_at = NOW()
		 WHERE user_id = $1 AND cart_line_id = $2`,
		userID, cartLineID, scheduledStart, slotLabel,
	)
	if err != nil {
		var pqErr *pq.Error
		if errors.As(err, &pqErr) && pqErr.Code == "23505" {
			return ErrCartSlotConflict
		}
		return fmt.Errorf("update cart slot: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrCartLineNotFound
	}
	return nil
}

// Clear deletes the caller's whole cart, or only one provider's lines when
// providerID is non-empty.
func (r *CartRepository) Clear(ctx context.Context, userID uuid.UUID, providerID string) error {
	if providerID == "" {
		if _, err := r.db.ExecContext(ctx, `DELETE FROM cart_items WHERE user_id = $1`, userID); err != nil {
			return fmt.Errorf("clear cart: %w", err)
		}
		return nil
	}
	if _, err := r.db.ExecContext(ctx,
		`DELETE FROM cart_items WHERE user_id = $1 AND provider_id = $2`,
		userID, providerID,
	); err != nil {
		return fmt.Errorf("clear cart provider: %w", err)
	}
	return nil
}
