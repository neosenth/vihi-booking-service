package models

import "database/sql"

// ServiceCategory is a node in the (vertical-neutral) service taxonomy.
// parent_id NULL = top-level category; otherwise a bookable subcategory.
type ServiceCategory struct {
	ID           string         `db:"id"`
	ParentID     sql.NullString `db:"parent_id"`
	Name         string         `db:"name"`
	Slug         string         `db:"slug"`
	Icon         string         `db:"icon"`
	ImageURL     string         `db:"image_url"`
	Tagline      string         `db:"tagline"`
	SortOrder    int32          `db:"sort_order"`
	BookingStyle string         `db:"booking_style"`
	Active       bool           `db:"active"`
}

// ProviderWorkingHours is one weekday's open window for a provider.
type ProviderWorkingHours struct {
	ProviderID  string `db:"provider_id"`
	Weekday     int16  `db:"weekday"`
	IsOpen      bool   `db:"is_open"`
	OpenMinute  int32  `db:"open_minute"`
	CloseMinute int32  `db:"close_minute"`
}
