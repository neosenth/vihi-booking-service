package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/models"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
)

// ErrBookingConcurrentUpdate is returned when an optimistic-version update
// loses the race (the row changed since it was read).
var ErrBookingConcurrentUpdate = errors.New("booking changed concurrently; retry")

// ErrSlotTaken is returned by CreateWithSlotGuard when the requested slot
// overlaps an active booking or a live hold — the slot is no longer available.
var ErrSlotTaken = errors.New("slot is no longer available")

const bookingColumns = `id, client_id, provider_id, category_id, subcategory_id, package_id,
	service_title, status, booking_style, scheduled_start, duration_minutes,
	address_id, address_label, address_line, address_lat, address_lng,
	currency, service_price_minor, addons, addons_total_minor, visit_fee_minor,
	discount_minor, coupon_code, total_minor,
	payment_state, payment_intent_id, payout_id, escrow_status,
	completion_code, completion_code_attempts, completion_code_cooldown_until,
	hold_expires_at, completed_at, version, created_at, updated_at`

type BookingRepository struct {
	db *sqlx.DB
}

func NewBookingRepository(db *sqlx.DB) *BookingRepository {
	return &BookingRepository{db: db}
}

func (r *BookingRepository) Create(ctx context.Context, b *models.Booking) (*models.Booking, error) {
	if b == nil {
		return nil, fmt.Errorf("booking is required")
	}
	if b.ID == uuid.Nil {
		b.ID = uuid.New()
	}
	if b.Version == 0 {
		b.Version = 1
	}
	if len(b.Addons) == 0 {
		b.Addons = models.JSONB("[]")
	}
	const q = `
		INSERT INTO bookings (
			id, client_id, provider_id, category_id, subcategory_id, package_id,
			service_title, status, booking_style, scheduled_start, duration_minutes,
			address_id, address_label, address_line, address_lat, address_lng,
			currency, service_price_minor, addons, addons_total_minor, visit_fee_minor,
			discount_minor, coupon_code, total_minor,
			payment_state, payment_intent_id, payout_id, escrow_status,
			completion_code, completion_code_attempts, completion_code_cooldown_until, version
		) VALUES (
			:id, :client_id, :provider_id, :category_id, :subcategory_id, :package_id,
			:service_title, :status, :booking_style, :scheduled_start, :duration_minutes,
			:address_id, :address_label, :address_line, :address_lat, :address_lng,
			:currency, :service_price_minor, :addons, :addons_total_minor, :visit_fee_minor,
			:discount_minor, :coupon_code, :total_minor,
			:payment_state, :payment_intent_id, :payout_id, :escrow_status,
			:completion_code, :completion_code_attempts, :completion_code_cooldown_until, :version
		)`
	if _, err := r.db.NamedExecContext(ctx, q, b); err != nil {
		return nil, fmt.Errorf("create booking: %w", err)
	}
	return r.GetByID(ctx, b.ID)
}

// CreateWithSlotGuard inserts a booking only if its [start, end) slot does not
// overlap an active booking or a live hold for the same provider. It serializes
// concurrent checkouts per-provider with a transaction-scoped advisory lock so
// two clients cannot both grab the same slot between the check and the insert.
// Returns ErrSlotTaken on collision.
func (r *BookingRepository) CreateWithSlotGuard(ctx context.Context, b *models.Booking) (*models.Booking, error) {
	if b == nil {
		return nil, fmt.Errorf("booking is required")
	}
	if b.ID == uuid.Nil {
		b.ID = uuid.New()
	}
	if b.Version == 0 {
		b.Version = 1
	}
	if len(b.Addons) == 0 {
		b.Addons = models.JSONB("[]")
	}
	endMs := b.ScheduledStart + int64(b.DurationMinutes)*60000

	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin slot-guard tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Serialize concurrent checkouts for this provider so the overlap check and
	// the insert are atomic with respect to each other.
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1)::int8)`, b.ProviderID.String()); err != nil {
		return nil, fmt.Errorf("acquire provider slot lock: %w", err)
	}

	// A slot is taken if an overlapping booking is hard-active (confirmed /
	// en-route / in-progress) or a still-live pending_payment hold.
	var overlaps int
	if err := tx.GetContext(ctx, &overlaps, `
		SELECT COUNT(*) FROM bookings
		WHERE provider_id = $1
		  AND scheduled_start < $2
		  AND scheduled_start + duration_minutes::bigint * 60000 > $3
		  AND status = ANY($4)
		  AND (status <> '`+models.BookingStatusPendingPayment+`' OR hold_expires_at IS NULL OR hold_expires_at > NOW())`,
		b.ProviderID, endMs, b.ScheduledStart, pq.Array(models.ActiveBookingStatuses),
	); err != nil {
		return nil, fmt.Errorf("check slot overlap: %w", err)
	}
	if overlaps > 0 {
		return nil, ErrSlotTaken
	}

	const q = `
		INSERT INTO bookings (
			id, client_id, provider_id, category_id, subcategory_id, package_id,
			service_title, status, booking_style, scheduled_start, duration_minutes,
			address_id, address_label, address_line, address_lat, address_lng,
			currency, service_price_minor, addons, addons_total_minor, visit_fee_minor,
			discount_minor, coupon_code, total_minor,
			payment_state, payment_intent_id, payout_id, escrow_status,
			completion_code, completion_code_attempts, completion_code_cooldown_until,
			hold_expires_at, version
		) VALUES (
			:id, :client_id, :provider_id, :category_id, :subcategory_id, :package_id,
			:service_title, :status, :booking_style, :scheduled_start, :duration_minutes,
			:address_id, :address_label, :address_line, :address_lat, :address_lng,
			:currency, :service_price_minor, :addons, :addons_total_minor, :visit_fee_minor,
			:discount_minor, :coupon_code, :total_minor,
			:payment_state, :payment_intent_id, :payout_id, :escrow_status,
			:completion_code, :completion_code_attempts, :completion_code_cooldown_until,
			:hold_expires_at, :version
		)`
	if _, err := tx.NamedExecContext(ctx, q, b); err != nil {
		return nil, fmt.Errorf("insert guarded booking: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit slot-guard tx: %w", err)
	}
	return r.GetByID(ctx, b.ID)
}

// SweepExpiredHolds hard-deletes pending_payment bookings whose hold expired
// (abandoned checkouts). Nothing is captured in escrow for an unconfirmed
// intent, so deleting the row is safe today; a real PSP would void the intent
// first. Returns the number of holds released.
func (r *BookingRepository) SweepExpiredHolds(ctx context.Context) (int64, error) {
	res, err := r.db.ExecContext(ctx, `
		DELETE FROM bookings
		WHERE status = $1 AND hold_expires_at IS NOT NULL AND hold_expires_at < NOW()`,
		models.BookingStatusPendingPayment,
	)
	if err != nil {
		return 0, fmt.Errorf("sweep expired holds: %w", err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

func (r *BookingRepository) GetByID(ctx context.Context, id uuid.UUID) (*models.Booking, error) {
	var b models.Booking
	err := r.db.GetContext(ctx, &b, `SELECT `+bookingColumns+` FROM bookings WHERE id = $1`, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get booking: %w", err)
	}
	return &b, nil
}

// Update writes all mutable columns guarded by an optimistic version CAS: it
// updates WHERE id AND version = b.Version, then bumps b.Version on success.
func (r *BookingRepository) Update(ctx context.Context, b *models.Booking) error {
	if b == nil {
		return fmt.Errorf("booking is required")
	}
	res, err := r.db.ExecContext(ctx, `
		UPDATE bookings SET
			status = $1, scheduled_start = $2, duration_minutes = $3,
			payment_state = $4, payment_intent_id = $5, payout_id = $6, escrow_status = $7,
			completion_code = $8, completion_code_attempts = $9, completion_code_cooldown_until = $10,
			total_minor = $11, hold_expires_at = $12, completed_at = $13, version = version + 1, updated_at = NOW()
		WHERE id = $14 AND version = $15`,
		b.Status, b.ScheduledStart, b.DurationMinutes,
		b.PaymentState, b.PaymentIntentID, b.PayoutID, b.EscrowStatus,
		b.CompletionCode, b.CompletionCodeAttempts, b.CompletionCodeCooldownUntil,
		b.TotalMinor, b.HoldExpiresAt, b.CompletedAt, b.ID, b.Version,
	)
	if err != nil {
		return fmt.Errorf("update booking: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrBookingConcurrentUpdate
	}
	b.Version++
	return nil
}

// CountCompletedByProviders returns the number of served bookings
// (status IN completed/released) per provider id — the admin console's
// authoritative completed-booking count. Providers with none are absent.
func (r *BookingRepository) CountCompletedByProviders(ctx context.Context, providerIDs []string) (map[string]int64, error) {
	out := make(map[string]int64, len(providerIDs))
	if len(providerIDs) == 0 {
		return out, nil
	}
	type countRow struct {
		ProviderID string `db:"provider_id"`
		N          int64  `db:"n"`
	}
	var rows []countRow
	q := `SELECT provider_id::text AS provider_id, COUNT(*) AS n
	      FROM bookings
	      WHERE provider_id = ANY($1) AND status IN ('` + models.BookingStatusCompleted + `','` + models.BookingStatusReleased + `')
	      GROUP BY provider_id`
	if err := r.db.SelectContext(ctx, &rows, q, pq.Array(providerIDs)); err != nil {
		return nil, fmt.Errorf("count completed by providers: %w", err)
	}
	for _, rr := range rows {
		out[rr.ProviderID] = rr.N
	}
	return out, nil
}

// EarningsDayRow is one provider-local day's served-booking earnings.
type EarningsDayRow struct {
	Day        string `db:"day"` // "YYYY-MM-DD" in the requested timezone
	TotalMinor int64  `db:"total_minor"`
	Jobs       int32  `db:"jobs"`
}

// EarningsDaily groups a provider's served bookings (completed/released) by
// provider-local calendar day since `since` — one query serves the today /
// week / month aggregates and the 7-day chart series.
func (r *BookingRepository) EarningsDaily(ctx context.Context, providerID uuid.UUID, tz string, since time.Time) ([]EarningsDayRow, error) {
	var rows []EarningsDayRow
	q := `SELECT to_char(completed_at AT TIME ZONE $2, 'YYYY-MM-DD') AS day,
	             COALESCE(SUM(service_price_minor), 0) AS total_minor,
	             COUNT(*) AS jobs
	      FROM bookings
	      WHERE provider_id = $1 AND completed_at >= $3
	        AND status IN ('` + models.BookingStatusCompleted + `','` + models.BookingStatusReleased + `')
	      GROUP BY day`
	if err := r.db.SelectContext(ctx, &rows, q, providerID, tz, since); err != nil {
		return nil, fmt.Errorf("earnings daily: %w", err)
	}
	return rows, nil
}

// EarningsTransactionRow is one served booking for the earnings transactions
// list (client display fields are hydrated by the handler).
type EarningsTransactionRow struct {
	ID                uuid.UUID    `db:"id"`
	ServiceTitle      string       `db:"service_title"`
	ClientID          uuid.UUID    `db:"client_id"`
	ServicePriceMinor int64        `db:"service_price_minor"`
	Currency          string       `db:"currency"`
	CompletedAt       sql.NullTime `db:"completed_at"`
}

// ListEarningsTransactions pages a provider's served bookings newest-first,
// returning the page plus the total count.
func (r *BookingRepository) ListEarningsTransactions(ctx context.Context, providerID uuid.UUID, limit, offset int) ([]EarningsTransactionRow, int, error) {
	const served = `provider_id = $1 AND status IN ('` + models.BookingStatusCompleted + `','` + models.BookingStatusReleased + `')`
	var total int
	if err := r.db.GetContext(ctx, &total, `SELECT COUNT(*) FROM bookings WHERE `+served, providerID); err != nil {
		return nil, 0, fmt.Errorf("count earnings transactions: %w", err)
	}
	var rows []EarningsTransactionRow
	q := `SELECT id, service_title, client_id, service_price_minor, currency, completed_at
	      FROM bookings WHERE ` + served + `
	      ORDER BY completed_at DESC NULLS LAST, created_at DESC
	      LIMIT $2 OFFSET $3`
	if err := r.db.SelectContext(ctx, &rows, q, providerID, limit, offset); err != nil {
		return nil, 0, fmt.Errorf("list earnings transactions: %w", err)
	}
	return rows, total, nil
}

// ListBusyIntervals returns the active bookings overlapping [fromMs, toMs) for
// a provider as half-open [start, end) windows (epoch millis). End is derived
// from duration_minutes. Used to subtract booked time from availability.
func (r *BookingRepository) ListBusyIntervals(ctx context.Context, providerID uuid.UUID, fromMs, toMs int64) ([]models.BusyInterval, error) {
	var rows []models.BusyInterval
	q := `SELECT scheduled_start AS start_ms,
	             scheduled_start + duration_minutes::bigint * 60000 AS end_ms
	      FROM bookings
	      WHERE provider_id = $1
	        AND status = ANY($2)
	        AND (status <> '` + models.BookingStatusPendingPayment + `' OR hold_expires_at IS NULL OR hold_expires_at > NOW())
	        AND scheduled_start < $3
	        AND scheduled_start + duration_minutes::bigint * 60000 > $4`
	if err := r.db.SelectContext(ctx, &rows, q, providerID, pq.Array(models.ActiveBookingStatuses), toMs, fromMs); err != nil {
		return nil, fmt.Errorf("list busy intervals: %w", err)
	}
	return rows, nil
}

func (r *BookingRepository) listBy(ctx context.Context, column string, ownerID uuid.UUID, statuses []string, limit, offset int) ([]*models.Booking, int, error) {
	where := column + " = $1"
	args := []interface{}{ownerID}
	if len(statuses) > 0 {
		where += fmt.Sprintf(" AND status = ANY($%d)", len(args)+1)
		args = append(args, pq.Array(statuses))
	}

	var total int
	if err := r.db.GetContext(ctx, &total, `SELECT COUNT(*) FROM bookings WHERE `+where, args...); err != nil {
		return nil, 0, fmt.Errorf("count bookings: %w", err)
	}
	if limit <= 0 {
		limit = 20
	}
	q := `SELECT ` + bookingColumns + ` FROM bookings WHERE ` + where +
		fmt.Sprintf(" ORDER BY scheduled_start DESC LIMIT $%d OFFSET $%d", len(args)+1, len(args)+2)
	args = append(args, limit, offset)
	var out []*models.Booking
	if err := r.db.SelectContext(ctx, &out, q, args...); err != nil {
		return nil, 0, fmt.Errorf("list bookings: %w", err)
	}
	return out, total, nil
}

func (r *BookingRepository) ListByClient(ctx context.Context, clientID uuid.UUID, statuses []string, limit, offset int) ([]*models.Booking, int, error) {
	return r.listBy(ctx, "client_id", clientID, statuses, limit, offset)
}

func (r *BookingRepository) ListByProvider(ctx context.Context, providerID uuid.UUID, statuses []string, limit, offset int) ([]*models.Booking, int, error) {
	return r.listBy(ctx, "provider_id", providerID, statuses, limit, offset)
}

// inFlightBookingStatuses are the non-terminal statuses a staff bulk-cancel
// targets (mirrors service.isTerminalBookingStatus's complement).
var inFlightBookingStatuses = []string{
	models.BookingStatusPendingPayment,
	models.BookingStatusConfirmed,
	models.BookingStatusProEnroute,
	models.BookingStatusInProgress,
}

// ListInFlight returns every non-terminal booking, optionally filtered by
// provider and/or client. It backs the staff bulk-cancel path; callers iterate
// and cancel each under the normal version-CAS discipline.
func (r *BookingRepository) ListInFlight(ctx context.Context, providerID, clientID uuid.NullUUID) ([]*models.Booking, error) {
	where := "status = ANY($1)"
	args := []interface{}{pq.Array(inFlightBookingStatuses)}
	if providerID.Valid {
		where += fmt.Sprintf(" AND provider_id = $%d", len(args)+1)
		args = append(args, providerID.UUID)
	}
	if clientID.Valid {
		where += fmt.Sprintf(" AND client_id = $%d", len(args)+1)
		args = append(args, clientID.UUID)
	}
	q := `SELECT ` + bookingColumns + ` FROM bookings WHERE ` + where + ` ORDER BY created_at ASC`
	var out []*models.Booking
	if err := r.db.SelectContext(ctx, &out, q, args...); err != nil {
		return nil, fmt.Errorf("list in-flight bookings: %w", err)
	}
	return out, nil
}
