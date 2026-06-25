package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// ---- Home banners (home_banners) ------------------------------------------

// HomeBannerRepository reads/writes the home-screen merchandising banners. UUID
// columns are cast to text so they scan into string fields regardless of driver.
type HomeBannerRepository struct {
	db *sqlx.DB
}

func NewHomeBannerRepository(db *sqlx.DB) *HomeBannerRepository {
	return &HomeBannerRepository{db: db}
}

const homeBannerColumns = `id::text AS id, placement, title, subtitle, badge, image_url, cta_label, cta_deeplink, price_hint, sort_order, active, starts_at, ends_at`

// ListActive returns the banners eligible to show right now: active, and within
// any configured [starts_at, ends_at] window. Ordered by (placement, sort_order)
// so the caller can pick the first banner per slot.
func (r *HomeBannerRepository) ListActive(ctx context.Context) ([]models.HomeBanner, error) {
	var rows []models.HomeBanner
	q := `SELECT ` + homeBannerColumns + ` FROM home_banners
	      WHERE active = TRUE
	        AND (starts_at IS NULL OR starts_at <= NOW())
	        AND (ends_at IS NULL OR ends_at >= NOW())
	      ORDER BY placement ASC, sort_order ASC`
	if err := r.db.SelectContext(ctx, &rows, q); err != nil {
		return nil, fmt.Errorf("list active banners: %w", err)
	}
	return rows, nil
}

// ListAll returns every banner (active + inactive), for staff management.
func (r *HomeBannerRepository) ListAll(ctx context.Context) ([]models.HomeBanner, error) {
	var rows []models.HomeBanner
	q := `SELECT ` + homeBannerColumns + ` FROM home_banners ORDER BY placement ASC, sort_order ASC`
	if err := r.db.SelectContext(ctx, &rows, q); err != nil {
		return nil, fmt.Errorf("list banners: %w", err)
	}
	return rows, nil
}

// Upsert creates (empty id) or updates (set id) a banner and returns the row.
func (r *HomeBannerRepository) Upsert(ctx context.Context, b models.HomeBanner) (*models.HomeBanner, error) {
	var out models.HomeBanner
	if b.ID == "" {
		id := uuid.NewString()
		q := `INSERT INTO home_banners
		      (id, placement, title, subtitle, badge, image_url, cta_label, cta_deeplink, price_hint, sort_order, active, starts_at, ends_at)
		      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
		      RETURNING ` + homeBannerColumns
		if err := r.db.GetContext(ctx, &out, q,
			id, b.Placement, b.Title, b.Subtitle, b.Badge, b.ImageURL, b.CTALabel, b.CTADeeplink, b.PriceHint, b.SortOrder, b.Active, b.StartsAt, b.EndsAt); err != nil {
			return nil, fmt.Errorf("insert banner: %w", err)
		}
		return &out, nil
	}

	q := `UPDATE home_banners SET
	          placement = $2, title = $3, subtitle = $4, badge = $5,
	          image_url = $6, cta_label = $7, cta_deeplink = $8, price_hint = $9,
	          sort_order = $10, active = $11, starts_at = $12, ends_at = $13,
	          updated_at = NOW()
	      WHERE id = $1
	      RETURNING ` + homeBannerColumns
	if err := r.db.GetContext(ctx, &out, q,
		b.ID, b.Placement, b.Title, b.Subtitle, b.Badge, b.ImageURL, b.CTALabel, b.CTADeeplink, b.PriceHint, b.SortOrder, b.Active, b.StartsAt, b.EndsAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("update banner %s: %w", b.ID, sql.ErrNoRows)
		}
		return nil, fmt.Errorf("update banner %s: %w", b.ID, err)
	}
	return &out, nil
}

// Deactivate sets active=false on a banner and returns the updated row.
func (r *HomeBannerRepository) Deactivate(ctx context.Context, id string) (*models.HomeBanner, error) {
	var out models.HomeBanner
	q := `UPDATE home_banners SET active = FALSE, updated_at = NOW() WHERE id = $1 RETURNING ` + homeBannerColumns
	if err := r.db.GetContext(ctx, &out, q, id); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("deactivate banner %s: %w", id, sql.ErrNoRows)
		}
		return nil, fmt.Errorf("deactivate banner %s: %w", id, err)
	}
	return &out, nil
}
