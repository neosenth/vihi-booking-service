package models

import "github.com/lib/pq"

// CatalogItem is an admin-curated standardized offering under a subcategory — a
// named package-type (kind="service") or a combo bundle (kind="combo"). Providers
// attach their own service_packages to it and price within [MinPriceMinor,
// MaxPriceMinor] (0 = no bound). For combos, Members lists the bundled
// subcategories.
type CatalogItem struct {
	ID                     string         `db:"id"`
	SubcategoryID          string         `db:"subcategory_id"`
	Kind                   string         `db:"kind"`
	Name                   string         `db:"name"`
	Description            string         `db:"description"`
	DefaultDurationMinutes int32          `db:"default_duration_minutes"`
	SuggestedPriceMinor    int64          `db:"suggested_price_minor"`
	MinPriceMinor          int64          `db:"min_price_minor"`
	MaxPriceMinor          int64          `db:"max_price_minor"`
	CompareAtMinor         int64          `db:"compare_at_minor"`
	Perks                  pq.StringArray `db:"perks"`
	ImageURL               string         `db:"image_url"`
	SortOrder              int32          `db:"sort_order"`
	Active                 bool           `db:"active"`
	// Members is hydrated separately from catalog_combo_members (combos only).
	Members []CatalogComboMember `db:"-"`
}

// CatalogComboMember is a subcategory bundled inside a combo CatalogItem.
type CatalogComboMember struct {
	ComboItemID         string `db:"combo_item_id"`
	MemberSubcategoryID string `db:"member_subcategory_id"`
	SortOrder           int32  `db:"sort_order"`
}
