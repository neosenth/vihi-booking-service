package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/models"
	"github.com/jmoiron/sqlx"
)

// ---- Catalog (service_categories) -----------------------------------------

// CatalogRepository reads the service-category taxonomy. UUID columns are cast
// to text so they scan into string fields regardless of driver UUID handling.
type CatalogRepository struct {
	db *sqlx.DB
}

func NewCatalogRepository(db *sqlx.DB) *CatalogRepository {
	return &CatalogRepository{db: db}
}

const catalogColumns = `id::text AS id, parent_id::text AS parent_id, name, slug, icon, image_url, tagline, sort_order, booking_style, active`

// ListAll returns every category (top-level + subcategories), ordered with
// top-level rows first, then by sort_order.
func (r *CatalogRepository) ListAll(ctx context.Context) ([]models.ServiceCategory, error) {
	var cats []models.ServiceCategory
	q := `SELECT ` + catalogColumns + ` FROM service_categories ORDER BY parent_id NULLS FIRST, sort_order ASC`
	if err := r.db.SelectContext(ctx, &cats, q); err != nil {
		return nil, fmt.Errorf("list categories: %w", err)
	}
	return cats, nil
}

// GetByID returns a single category, or (nil, nil) when not found.
func (r *CatalogRepository) GetByID(ctx context.Context, id string) (*models.ServiceCategory, error) {
	var c models.ServiceCategory
	q := `SELECT ` + catalogColumns + ` FROM service_categories WHERE id = $1`
	if err := r.db.GetContext(ctx, &c, q, id); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get category: %w", err)
	}
	return &c, nil
}

// ListByParent returns the active+inactive subcategories of a parent category.
func (r *CatalogRepository) ListByParent(ctx context.Context, parentID string) ([]models.ServiceCategory, error) {
	var cats []models.ServiceCategory
	q := `SELECT ` + catalogColumns + ` FROM service_categories WHERE parent_id = $1 ORDER BY sort_order ASC`
	if err := r.db.SelectContext(ctx, &cats, q, parentID); err != nil {
		return nil, fmt.Errorf("list subcategories: %w", err)
	}
	return cats, nil
}

// ---- Provider working hours -----------------------------------------------

type WorkingHoursRepository struct {
	db *sqlx.DB
}

func NewWorkingHoursRepository(db *sqlx.DB) *WorkingHoursRepository {
	return &WorkingHoursRepository{db: db}
}

// GetForProvider returns the stored weekday rows for a provider (may be empty;
// callers fill defaults for missing weekdays).
func (r *WorkingHoursRepository) GetForProvider(ctx context.Context, providerID string) ([]models.ProviderWorkingHours, error) {
	var rows []models.ProviderWorkingHours
	q := `SELECT provider_id::text AS provider_id, weekday, is_open, open_minute, close_minute
	      FROM provider_working_hours WHERE provider_id = $1 ORDER BY weekday ASC`
	if err := r.db.SelectContext(ctx, &rows, q, providerID); err != nil {
		return nil, fmt.Errorf("get working hours: %w", err)
	}
	return rows, nil
}

// Upsert replaces a provider's working-hours rows (one per supplied weekday).
func (r *WorkingHoursRepository) Upsert(ctx context.Context, providerID string, days []models.ProviderWorkingHours) error {
	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin working-hours tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	for _, d := range days {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO provider_working_hours (provider_id, weekday, is_open, open_minute, close_minute, updated_at)
			VALUES ($1, $2, $3, $4, $5, NOW())
			ON CONFLICT (provider_id, weekday) DO UPDATE
			SET is_open = EXCLUDED.is_open,
			    open_minute = EXCLUDED.open_minute,
			    close_minute = EXCLUDED.close_minute,
			    updated_at = NOW()`,
			providerID, d.Weekday, d.IsOpen, d.OpenMinute, d.CloseMinute)
		if err != nil {
			return fmt.Errorf("upsert working hours weekday %d: %w", d.Weekday, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit working hours: %w", err)
	}
	return nil
}
