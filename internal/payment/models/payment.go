// Package models holds the DB row structs for vihi-payment-service. Money is in
// minor units (int64); provider refs are nullable; internal_status is the
// INTERNAL enum (see internal/payment.InternalStatus). Mirrors the sqlx + db-tag
// conventions of vihi-booking-service/internal/models.
package models

import (
	"database/sql"
	"time"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

// Ledger account names (PIVOT_IMPLEMENTATION_PLAN.md §2.7).
const (
	AccountPayerClearing   = "payer_clearing"
	AccountEscrow          = "escrow"
	AccountProPayable      = "pro_payable"
	AccountPlatformRevenue = "platform_revenue"

	DirectionDebit  = "debit"
	DirectionCredit = "credit"

	EntryTypeEscrowHeld     = "escrow_held"
	EntryTypeEscrowReleased = "escrow_released"
	EntryTypeRefund         = "refund_reversal"
)

// Escrow-hold statuses.
const (
	EscrowStatusHeld     = "held"
	EscrowStatusReleased = "released"
	EscrowStatusRefunded = "refunded"
)

// Payout statuses.
const (
	PayoutStatusReleased = "released"
	PayoutStatusPaidOut  = "paid_out"
	PayoutStatusFailed   = "failed"
)

// Refund statuses.
const (
	RefundStatusRefunded = "refunded"
	RefundStatusFailed   = "failed"
)

// Payout-account statuses.
const (
	PayoutAccountStatusNone       = "none"
	PayoutAccountStatusOnboarding = "onboarding"
	PayoutAccountStatusActive     = "active"
	PayoutAccountStatusSuspended  = "suspended"
)

// Dispute statuses.
const (
	DisputeStatusOpen            = "open"
	DisputeStatusResolvedRefund  = "resolved_refund"
	DisputeStatusResolvedRelease = "resolved_release"
	DisputeStatusClosed          = "closed"
)

// PaymentIntent is a row of payment_intents.
type PaymentIntent struct {
	ID                 uuid.UUID      `db:"id"`
	BookingID          uuid.UUID      `db:"booking_id"`
	ServiceID          uuid.NullUUID  `db:"service_id"`
	WorkflowInstanceID uuid.NullUUID  `db:"workflow_instance_id"`
	PayerID            uuid.UUID      `db:"payer_id"`
	PayeeID            uuid.UUID      `db:"payee_id"`
	AmountMinor        int64          `db:"amount_minor"`
	PlatformFeeMinor   int64          `db:"platform_fee_minor"`
	Currency           string         `db:"currency"`
	InternalStatus     string         `db:"internal_status"`
	PaymentType        string         `db:"payment_type"`
	Provider           string         `db:"provider"`
	ProviderOrderID    sql.NullString `db:"provider_order_id"`
	ProviderPaymentID  sql.NullString `db:"provider_payment_id"`
	ProviderMetadata   []byte         `db:"provider_metadata"`
	IdempotencyKey     string         `db:"idempotency_key"`
	LastError          sql.NullString `db:"last_error"`
	CreatedAt          time.Time      `db:"created_at"`
	UpdatedAt          time.Time      `db:"updated_at"`
}

// EscrowHold is a row of escrow_holds.
type EscrowHold struct {
	ID               uuid.UUID      `db:"id"`
	PaymentIntentID  uuid.UUID      `db:"payment_intent_id"`
	AmountMinor      int64          `db:"amount_minor"`
	Currency         string         `db:"currency"`
	InternalStatus   string         `db:"internal_status"`
	ProviderEscrowID sql.NullString `db:"provider_escrow_id"`
	HeldAt           time.Time      `db:"held_at"`
	ReleasedAt       sql.NullTime   `db:"released_at"`
}

// Payout is a row of payouts.
type Payout struct {
	ID                 uuid.UUID      `db:"id"`
	PaymentIntentID    uuid.UUID      `db:"payment_intent_id"`
	PayeeID            uuid.UUID      `db:"payee_id"`
	GrossMinor         int64          `db:"gross_minor"`
	PlatformFeeMinor   int64          `db:"platform_fee_minor"`
	NetMinor           int64          `db:"net_minor"`
	Currency           string         `db:"currency"`
	InternalStatus     string         `db:"internal_status"`
	ProviderTransferID sql.NullString `db:"provider_transfer_id"`
	ProviderMetadata   []byte         `db:"provider_metadata"`
	IdempotencyKey     string         `db:"idempotency_key"`
	LastError          sql.NullString `db:"last_error"`
	CreatedAt          time.Time      `db:"created_at"`
	UpdatedAt          time.Time      `db:"updated_at"`
	PaidOutAt          sql.NullTime   `db:"paid_out_at"`
}

// Refund is a row of refunds.
type Refund struct {
	ID               uuid.UUID      `db:"id"`
	PaymentIntentID  uuid.UUID      `db:"payment_intent_id"`
	AmountMinor      int64          `db:"amount_minor"`
	Currency         string         `db:"currency"`
	InternalStatus   string         `db:"internal_status"`
	ProviderRefundID sql.NullString `db:"provider_refund_id"`
	Reason           sql.NullString `db:"reason"`
	IdempotencyKey   string         `db:"idempotency_key"`
	LastError        sql.NullString `db:"last_error"`
	CreatedAt        time.Time      `db:"created_at"`
}

// LedgerEntry is a row of ledger_entries (append-only double-entry).
type LedgerEntry struct {
	ID              uuid.UUID `db:"id"`
	TxnGroup        uuid.UUID `db:"txn_group"`
	PaymentIntentID uuid.UUID `db:"payment_intent_id"`
	Account         string    `db:"account"`
	Direction       string    `db:"direction"`
	AmountMinor     int64     `db:"amount_minor"`
	Currency        string    `db:"currency"`
	EntryType       string    `db:"entry_type"`
	CreatedAt       time.Time `db:"created_at"`
}

// ProviderPayoutAccount is a row of provider_payout_accounts.
type ProviderPayoutAccount struct {
	ID                 uuid.UUID      `db:"id"`
	UserID             uuid.UUID      `db:"user_id"`
	InternalStatus     string         `db:"internal_status"`
	Provider           string         `db:"provider"`
	ProviderAccountRef sql.NullString `db:"provider_account_ref"`
	CreatedAt          time.Time      `db:"created_at"`
	UpdatedAt          time.Time      `db:"updated_at"`
}

// Dispute is a row of disputes.
type Dispute struct {
	ID              uuid.UUID      `db:"id"`
	PaymentIntentID uuid.UUID      `db:"payment_intent_id"`
	ServiceID       uuid.NullUUID  `db:"service_id"`
	BookingID       uuid.UUID      `db:"booking_id"`
	RaisedBy        uuid.UUID      `db:"raised_by"`
	Status          string         `db:"status"`
	Reason          sql.NullString `db:"reason"`
	EvidenceURLs    pq.StringArray `db:"evidence_urls"`
	ResolvedBy      uuid.NullUUID  `db:"resolved_by"`
	ResolvedAt      sql.NullTime   `db:"resolved_at"`
	CreatedAt       time.Time      `db:"created_at"`
	UpdatedAt       time.Time      `db:"updated_at"`
}
