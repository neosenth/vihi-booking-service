package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
)

// ---- Standardized catalog items (catalog_items + catalog_combo_members) -----

// CatalogItemRepository reads/writes the admin-curated standardized catalog
// (package-types + combos). UUID columns are cast to text so they scan into
// string fields regardless of driver.
type CatalogItemRepository struct {
	db *sqlx.DB
}

func NewCatalogItemRepository(db *sqlx.DB) *CatalogItemRepository {
	return &CatalogItemRepository{db: db}
}

const catalogItemColumns = `id::text AS id, subcategory_id::text AS subcategory_id, kind, name, description, default_duration_minutes, suggested_price_minor, min_price_minor, max_price_minor, compare_at_minor, perks, image_url, sort_order, active`

// ListActiveBySubcategory returns the active items under a subcategory, ordered
// by sort_order, with combo members hydrated.
func (r *CatalogItemRepository) ListActiveBySubcategory(ctx context.Context, subcategoryID string) ([]models.CatalogItem, error) {
	var rows []models.CatalogItem
	q := `SELECT ` + catalogItemColumns + ` FROM catalog_items
	      WHERE subcategory_id = $1 AND active = TRUE
	      ORDER BY sort_order ASC, name ASC`
	if err := r.db.SelectContext(ctx, &rows, q, subcategoryID); err != nil {
		return nil, fmt.Errorf("list active catalog items: %w", err)
	}
	if err := r.hydrateMembers(ctx, rows); err != nil {
		return nil, err
	}
	return rows, nil
}

// ListAll returns every item (active + inactive), optionally scoped to a
// subcategory (empty = all), with combo members hydrated. For staff management.
func (r *CatalogItemRepository) ListAll(ctx context.Context, subcategoryID string) ([]models.CatalogItem, error) {
	var rows []models.CatalogItem
	var err error
	if subcategoryID == "" {
		q := `SELECT ` + catalogItemColumns + ` FROM catalog_items ORDER BY subcategory_id, sort_order ASC, name ASC`
		err = r.db.SelectContext(ctx, &rows, q)
	} else {
		q := `SELECT ` + catalogItemColumns + ` FROM catalog_items WHERE subcategory_id = $1 ORDER BY sort_order ASC, name ASC`
		err = r.db.SelectContext(ctx, &rows, q, subcategoryID)
	}
	if err != nil {
		return nil, fmt.Errorf("list catalog items: %w", err)
	}
	if err := r.hydrateMembers(ctx, rows); err != nil {
		return nil, err
	}
	return rows, nil
}

// GetByIDs resolves items by id (active + inactive), with members hydrated. Used
// for cross-service price-cap validation.
func (r *CatalogItemRepository) GetByIDs(ctx context.Context, ids []string) ([]models.CatalogItem, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var rows []models.CatalogItem
	q := `SELECT ` + catalogItemColumns + ` FROM catalog_items WHERE id = ANY($1)`
	if err := r.db.SelectContext(ctx, &rows, q, pq.Array(ids)); err != nil {
		return nil, fmt.Errorf("get catalog items: %w", err)
	}
	if err := r.hydrateMembers(ctx, rows); err != nil {
		return nil, err
	}
	return rows, nil
}

// hydrateMembers loads combo members for the combo items in rows and attaches
// them in place (a single query keyed by the combo item ids).
func (r *CatalogItemRepository) hydrateMembers(ctx context.Context, rows []models.CatalogItem) error {
	comboIDs := make([]string, 0)
	for _, it := range rows {
		if it.Kind == "combo" {
			comboIDs = append(comboIDs, it.ID)
		}
	}
	if len(comboIDs) == 0 {
		return nil
	}
	var members []models.CatalogComboMember
	q := `SELECT combo_item_id::text AS combo_item_id, member_subcategory_id::text AS member_subcategory_id, sort_order
	      FROM catalog_combo_members WHERE combo_item_id = ANY($1) ORDER BY combo_item_id, sort_order ASC`
	if err := r.db.SelectContext(ctx, &members, q, pq.Array(comboIDs)); err != nil {
		return fmt.Errorf("list combo members: %w", err)
	}
	byCombo := make(map[string][]models.CatalogComboMember, len(comboIDs))
	for _, m := range members {
		byCombo[m.ComboItemID] = append(byCombo[m.ComboItemID], m)
	}
	for i := range rows {
		if rows[i].Kind == "combo" {
			rows[i].Members = byCombo[rows[i].ID]
		}
	}
	return nil
}

// Upsert creates (empty id) or updates (set id) an item and replaces its combo
// members atomically. Returns the saved item with members hydrated.
func (r *CatalogItemRepository) Upsert(ctx context.Context, item models.CatalogItem) (*models.CatalogItem, error) {
	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin catalog item tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var out models.CatalogItem
	if item.ID == "" {
		id := uuid.NewString()
		q := `INSERT INTO catalog_items
		      (id, subcategory_id, kind, name, description, default_duration_minutes,
		       suggested_price_minor, min_price_minor, max_price_minor, compare_at_minor,
		       perks, image_url, sort_order, active)
		      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
		      RETURNING ` + catalogItemColumns
		if err := tx.GetContext(ctx, &out, q,
			id, item.SubcategoryID, item.Kind, item.Name, item.Description, item.DefaultDurationMinutes,
			item.SuggestedPriceMinor, item.MinPriceMinor, item.MaxPriceMinor, item.CompareAtMinor,
			pq.StringArray(item.Perks), item.ImageURL, item.SortOrder, item.Active); err != nil {
			return nil, fmt.Errorf("insert catalog item: %w", err)
		}
	} else {
		q := `UPDATE catalog_items SET
		          subcategory_id = $2, kind = $3, name = $4, description = $5,
		          default_duration_minutes = $6, suggested_price_minor = $7,
		          min_price_minor = $8, max_price_minor = $9, compare_at_minor = $10,
		          perks = $11, image_url = $12, sort_order = $13, active = $14,
		          updated_at = NOW()
		      WHERE id = $1
		      RETURNING ` + catalogItemColumns
		if err := tx.GetContext(ctx, &out, q,
			item.ID, item.SubcategoryID, item.Kind, item.Name, item.Description, item.DefaultDurationMinutes,
			item.SuggestedPriceMinor, item.MinPriceMinor, item.MaxPriceMinor, item.CompareAtMinor,
			pq.StringArray(item.Perks), item.ImageURL, item.SortOrder, item.Active); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil, fmt.Errorf("update catalog item %s: %w", item.ID, sql.ErrNoRows)
			}
			return nil, fmt.Errorf("update catalog item %s: %w", item.ID, err)
		}
	}

	// Replace combo members (combos only; a non-combo simply clears any).
	if _, err := tx.ExecContext(ctx, `DELETE FROM catalog_combo_members WHERE combo_item_id = $1`, out.ID); err != nil {
		return nil, fmt.Errorf("clear combo members: %w", err)
	}
	if out.Kind == "combo" {
		for _, m := range item.Members {
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO catalog_combo_members (combo_item_id, member_subcategory_id, sort_order)
				 VALUES ($1,$2,$3) ON CONFLICT (combo_item_id, member_subcategory_id) DO UPDATE SET sort_order = EXCLUDED.sort_order`,
				out.ID, m.MemberSubcategoryID, m.SortOrder); err != nil {
				return nil, fmt.Errorf("insert combo member: %w", err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit catalog item: %w", err)
	}
	// Re-load so combo members are hydrated on the returned item.
	got, err := r.GetByIDs(ctx, []string{out.ID})
	if err != nil || len(got) == 0 {
		return &out, nil
	}
	return &got[0], nil
}

// Deactivate sets active=false on an item and returns the updated row.
func (r *CatalogItemRepository) Deactivate(ctx context.Context, id string) (*models.CatalogItem, error) {
	var out models.CatalogItem
	q := `UPDATE catalog_items SET active = FALSE, updated_at = NOW() WHERE id = $1 RETURNING ` + catalogItemColumns
	if err := r.db.GetContext(ctx, &out, q, id); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("deactivate catalog item %s: %w", id, sql.ErrNoRows)
		}
		return nil, fmt.Errorf("deactivate catalog item %s: %w", id, err)
	}
	return &out, nil
}
