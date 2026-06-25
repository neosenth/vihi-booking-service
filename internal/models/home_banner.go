package models

import "time"

// HomeBanner is a backend-controlled merchandising card on the app home screen.
// `Placement` is a free-form slot key ("HERO", "PROMO", ...). `Active` + the
// optional schedule window are curation-only (the public read filters on them).
type HomeBanner struct {
	ID          string     `db:"id"`
	Placement   string     `db:"placement"`
	Title       string     `db:"title"`
	Subtitle    string     `db:"subtitle"`
	Badge       string     `db:"badge"`
	ImageURL    string     `db:"image_url"`
	CTALabel    string     `db:"cta_label"`
	CTADeeplink string     `db:"cta_deeplink"`
	PriceHint   string     `db:"price_hint"`
	SortOrder   int32      `db:"sort_order"`
	Active      bool       `db:"active"`
	StartsAt    *time.Time `db:"starts_at"`
	EndsAt      *time.Time `db:"ends_at"`
}
