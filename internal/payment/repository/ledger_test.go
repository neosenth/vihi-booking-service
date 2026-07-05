package repository

import (
	"context"
	"regexp"
	"strings"
	"testing"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/payment/models"
	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

func newMockRepo(t *testing.T) (*Repository, sqlmock.Sqlmock, func()) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	repo := NewRepository(sqlx.NewDb(db, "sqlmock"))
	return repo, mock, func() { _ = db.Close() }
}

// withTx wraps the body the way the service does, so the test exercises the real
// transaction lifecycle (BEGIN ... COMMIT or ROLLBACK).
func runInTx(t *testing.T, repo *Repository, fn func(tx *sqlx.Tx) error) error {
	t.Helper()
	return repo.WithTx(context.Background(), fn)
}

// A BALANCED group is persisted: every entry is inserted under one txn_group and
// the tx commits. This is the escrow-held shape (payer_clearing debit / escrow
// credit), the same rows service.buildEscrowHeldEntries produces.
func TestWriteLedgerTx_BalancedGroupIsPersisted(t *testing.T) {
	repo, mock, closeDB := newMockRepo(t)
	defer closeDB()

	txn := uuid.New()
	intent := uuid.New()
	const held int64 = 11000
	entries := []*models.LedgerEntry{
		{TxnGroup: txn, PaymentIntentID: intent, Account: models.AccountPayerClearing, Direction: models.DirectionDebit, AmountMinor: held, Currency: "INR", EntryType: models.EntryTypeEscrowHeld},
		{TxnGroup: txn, PaymentIntentID: intent, Account: models.AccountEscrow, Direction: models.DirectionCredit, AmountMinor: held, Currency: "INR", EntryType: models.EntryTypeEscrowHeld},
	}

	mock.ExpectBegin()
	for _, e := range entries {
		mock.ExpectExec(regexp.QuoteMeta("INSERT INTO ledger_entries")).
			WithArgs(e.TxnGroup, e.PaymentIntentID, e.Account, e.Direction, e.AmountMinor, e.Currency, e.EntryType).
			WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectCommit()

	if err := runInTx(t, repo, func(tx *sqlx.Tx) error {
		return repo.WriteLedgerTx(context.Background(), tx, entries)
	}); err != nil {
		t.Fatalf("WriteLedgerTx(balanced) error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// The 3-row escrow-released split (escrow debit held; pro_payable credit service;
// platform_revenue credit fee) balances and is persisted in order.
func TestWriteLedgerTx_ReleasedSplitIsPersisted(t *testing.T) {
	repo, mock, closeDB := newMockRepo(t)
	defer closeDB()

	txn := uuid.New()
	intent := uuid.New()
	const service int64 = 10000
	const fee int64 = 1000
	const held = service + fee
	entries := []*models.LedgerEntry{
		{TxnGroup: txn, PaymentIntentID: intent, Account: models.AccountEscrow, Direction: models.DirectionDebit, AmountMinor: held, Currency: "INR", EntryType: models.EntryTypeEscrowReleased},
		{TxnGroup: txn, PaymentIntentID: intent, Account: models.AccountProPayable, Direction: models.DirectionCredit, AmountMinor: service, Currency: "INR", EntryType: models.EntryTypeEscrowReleased},
		{TxnGroup: txn, PaymentIntentID: intent, Account: models.AccountPlatformRevenue, Direction: models.DirectionCredit, AmountMinor: fee, Currency: "INR", EntryType: models.EntryTypeEscrowReleased},
	}

	mock.ExpectBegin()
	for _, e := range entries {
		mock.ExpectExec(regexp.QuoteMeta("INSERT INTO ledger_entries")).
			WithArgs(e.TxnGroup, e.PaymentIntentID, e.Account, e.Direction, e.AmountMinor, e.Currency, e.EntryType).
			WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectCommit()

	if err := runInTx(t, repo, func(tx *sqlx.Tx) error {
		return repo.WriteLedgerTx(context.Background(), tx, entries)
	}); err != nil {
		t.Fatalf("WriteLedgerTx(released split) error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// INVARIANT (§2.7 / §2.9): an UNBALANCED group is REJECTED before any INSERT runs
// so a money-invariant violation can never be persisted. The error fires inside
// the tx body, which the WithTx wrapper then rolls back — NO INSERT is expected.
func TestWriteLedgerTx_UnbalancedGroupRejected(t *testing.T) {
	repo, mock, closeDB := newMockRepo(t)
	defer closeDB()

	txn := uuid.New()
	intent := uuid.New()
	entries := []*models.LedgerEntry{
		{TxnGroup: txn, PaymentIntentID: intent, Account: models.AccountPayerClearing, Direction: models.DirectionDebit, AmountMinor: 11000, Currency: "INR", EntryType: models.EntryTypeEscrowHeld},
		{TxnGroup: txn, PaymentIntentID: intent, Account: models.AccountEscrow, Direction: models.DirectionCredit, AmountMinor: 9999, Currency: "INR", EntryType: models.EntryTypeEscrowHeld}, // credit != debit
	}

	mock.ExpectBegin()
	// No ExpectExec: the balance check must fail BEFORE any INSERT.
	mock.ExpectRollback()

	err := runInTx(t, repo, func(tx *sqlx.Tx) error {
		return repo.WriteLedgerTx(context.Background(), tx, entries)
	})
	if err == nil {
		t.Fatal("WriteLedgerTx(unbalanced) returned nil error; an unbalanced group must be rejected")
	}
	if !strings.Contains(err.Error(), "unbalanced") {
		t.Fatalf("error = %v, want 'unbalanced'", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations (no INSERT should have run): %v", err)
	}
}

// An invalid direction is rejected before any INSERT runs.
func TestWriteLedgerTx_InvalidDirectionRejected(t *testing.T) {
	repo, mock, closeDB := newMockRepo(t)
	defer closeDB()

	entries := []*models.LedgerEntry{
		{TxnGroup: uuid.New(), PaymentIntentID: uuid.New(), Account: models.AccountEscrow, Direction: "sideways", AmountMinor: 100, Currency: "INR", EntryType: models.EntryTypeEscrowHeld},
	}

	mock.ExpectBegin()
	mock.ExpectRollback()

	err := runInTx(t, repo, func(tx *sqlx.Tx) error {
		return repo.WriteLedgerTx(context.Background(), tx, entries)
	})
	if err == nil {
		t.Fatal("WriteLedgerTx(invalid direction) returned nil error")
	}
	if !strings.Contains(err.Error(), "invalid direction") {
		t.Fatalf("error = %v, want 'invalid direction'", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// Empty entries is a no-op (no INSERT, returns nil) so callers can pass an empty
// slice harmlessly (e.g. the refund path that skips the ledger when not held).
func TestWriteLedgerTx_EmptyIsNoOp(t *testing.T) {
	repo, mock, closeDB := newMockRepo(t)
	defer closeDB()

	mock.ExpectBegin()
	mock.ExpectCommit()

	if err := runInTx(t, repo, func(tx *sqlx.Tx) error {
		return repo.WriteLedgerTx(context.Background(), tx, nil)
	}); err != nil {
		t.Fatalf("WriteLedgerTx(empty) error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// PlatformRevenueMinor sums platform_revenue credits across all intents — this is
// the platform's booked revenue, which must equal the total of all release fees.
func TestPlatformRevenueMinor(t *testing.T) {
	repo, mock, closeDB := newMockRepo(t)
	defer closeDB()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT COALESCE(SUM(amount_minor), 0) FROM ledger_entries")).
		WithArgs(models.AccountPlatformRevenue, models.DirectionCredit).
		WillReturnRows(sqlmock.NewRows([]string{"sum"}).AddRow(int64(2500)))

	got, err := repo.PlatformRevenueMinor(context.Background())
	if err != nil {
		t.Fatalf("PlatformRevenueMinor() error = %v", err)
	}
	if got != 2500 {
		t.Fatalf("PlatformRevenueMinor() = %d, want 2500", got)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}
