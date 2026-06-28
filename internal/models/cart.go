package models

import (
	"time"

	"github.com/google/uuid"
)

// CartItem is one server-authoritative cart line (table cart_items). The display
// fields are a denormalized snapshot the client already holds; they are
// display-only — checkout re-resolves price/title/duration from the live
// storefront. cart_line_id is a stable identity independent of the slot.
type CartItem struct {
	CartLineID        uuid.UUID `db:"cart_line_id"`
	UserID            uuid.UUID `db:"user_id"`
	ProviderID        string    `db:"provider_id"`
	ProviderName      string    `db:"provider_name"`
	ProviderAvatarURL string    `db:"provider_avatar_url"`
	PackageID         string    `db:"package_id"`
	SubcategoryID     string    `db:"subcategory_id"`
	Title             string    `db:"title"`
	PriceMinor        int64     `db:"price_minor"`
	DurationMinutes   int32     `db:"duration_minutes"`
	ScheduledStart    int64     `db:"scheduled_start"` // epoch millis
	SlotLabel         string    `db:"slot_label"`
	CreatedAt         time.Time `db:"created_at"`
	UpdatedAt         time.Time `db:"updated_at"`
}
