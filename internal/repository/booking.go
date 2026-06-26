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

// ErrBookingConcurrentUpdate is returned when an optimistic-version update
// loses the race (the row changed since it was read).
var ErrBookingConcurrentUpdate = errors.New("booking changed concurrently; retry")

const bookingColumns = `id, client_id, provider_id, category_id, subcategory_id, package_id,
	service_title, status, booking_style, scheduled_start, duration_minutes,
	address_id, address_label, address_line, address_lat, address_lng,
	currency, service_price_minor, addons, addons_total_minor, visit_fee_minor,
	discount_minor, coupon_code, total_minor,
	payment_state, payment_intent_id, payout_id, escrow_status,
	completion_code, completion_code_attempts, completion_code_cooldown_until,
	version, created_at, updated_at`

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
			total_minor = $11, version = version + 1, updated_at = NOW()
		WHERE id = $12 AND version = $13`,
		b.Status, b.ScheduledStart, b.DurationMinutes,
		b.PaymentState, b.PaymentIntentID, b.PayoutID, b.EscrowStatus,
		b.CompletionCode, b.CompletionCodeAttempts, b.CompletionCodeCooldownUntil,
		b.TotalMinor, b.ID, b.Version,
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
