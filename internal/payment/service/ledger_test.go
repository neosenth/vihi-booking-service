package service

import (
	"testing"

	"git.xsenth.com/neosenth/vihi-booking-service/internal/payment/models"
	"github.com/google/uuid"
)

// signedSum returns the net of all signed amounts in a txn group: debits are
// negative, credits positive. A balanced double-entry group sums to zero.
func signedSum(entries []*models.LedgerEntry) int64 {
	var sum int64
	for _, e := range entries {
		switch e.Direction {
		case models.DirectionDebit:
			sum -= e.AmountMinor
		case models.DirectionCredit:
			sum += e.AmountMinor
		}
	}
	return sum
}

func sumByAccountDir(entries []*models.LedgerEntry, account, dir string) int64 {
	var sum int64
	for _, e := range entries {
		if e.Account == account && e.Direction == dir {
			sum += e.AmountMinor
		}
	}
	return sum
}

func assertAllInGroup(t *testing.T, entries []*models.LedgerEntry, txn, intent uuid.UUID, entryType, currency string) {
	t.Helper()
	for _, e := range entries {
		if e.TxnGroup != txn {
			t.Fatalf("entry %s/%s has txn_group %s, want %s", e.Account, e.Direction, e.TxnGroup, txn)
		}
		if e.PaymentIntentID != intent {
			t.Fatalf("entry %s/%s has payment_intent_id %s, want %s", e.Account, e.Direction, e.PaymentIntentID, intent)
		}
		if e.EntryType != entryType {
			t.Fatalf("entry %s/%s has entry_type %q, want %q", e.Account, e.Direction, e.EntryType, entryType)
		}
		if e.Currency != currency {
			t.Fatalf("entry %s/%s has currency %q, want %q", e.Account, e.Direction, e.Currency, currency)
		}
	}
}

func TestBuildEscrowHeldEntries_Balanced(t *testing.T) {
	txn := uuid.New()
	intent := uuid.New()
	const held int64 = 11000 // service 10000 + fee 1000

	entries := buildEscrowHeldEntries(txn, intent, held, "INR")

	if len(entries) != 2 {
		t.Fatalf("got %d entries, want 2", len(entries))
	}
	if s := signedSum(entries); s != 0 {
		t.Fatalf("escrow-held group does not balance: signed sum = %d", s)
	}
	// payer_clearing debit held; escrow credit held.
	if got := sumByAccountDir(entries, models.AccountPayerClearing, models.DirectionDebit); got != held {
		t.Fatalf("payer_clearing debit = %d, want %d", got, held)
	}
	if got := sumByAccountDir(entries, models.AccountEscrow, models.DirectionCredit); got != held {
		t.Fatalf("escrow credit = %d, want %d", got, held)
	}
	assertAllInGroup(t, entries, txn, intent, models.EntryTypeEscrowHeld, "INR")
}

func TestBuildEscrowReleasedEntries_BalancedAndSplit(t *testing.T) {
	txn := uuid.New()
	intent := uuid.New()
	const service int64 = 10000
	const fee int64 = 1000
	const held = service + fee

	entries := buildEscrowReleasedEntries(txn, intent, service, fee, "INR")

	if len(entries) != 3 {
		t.Fatalf("got %d entries, want 3", len(entries))
	}
	if s := signedSum(entries); s != 0 {
		t.Fatalf("escrow-released group does not balance: signed sum = %d", s)
	}
	// escrow debit held; pro_payable credit service; platform_revenue credit fee.
	if got := sumByAccountDir(entries, models.AccountEscrow, models.DirectionDebit); got != held {
		t.Fatalf("escrow debit = %d, want %d (service+fee)", got, held)
	}
	// net pro_payable credit == the service price.
	if got := sumByAccountDir(entries, models.AccountProPayable, models.DirectionCredit); got != service {
		t.Fatalf("pro_payable credit = %d, want service price %d", got, service)
	}
	// platform_revenue credit == the fee.
	if got := sumByAccountDir(entries, models.AccountPlatformRevenue, models.DirectionCredit); got != fee {
		t.Fatalf("platform_revenue credit = %d, want fee %d", got, fee)
	}
	assertAllInGroup(t, entries, txn, intent, models.EntryTypeEscrowReleased, "INR")
}

func TestBuildRefundEntries_ReversesHold(t *testing.T) {
	txn := uuid.New()
	intent := uuid.New()
	const held int64 = 11000

	entries := buildRefundEntries(txn, intent, held, "INR")

	if len(entries) != 2 {
		t.Fatalf("got %d entries, want 2", len(entries))
	}
	if s := signedSum(entries); s != 0 {
		t.Fatalf("refund group does not balance: signed sum = %d", s)
	}
	// escrow debit held; payer_clearing credit held (money returns to payer).
	if got := sumByAccountDir(entries, models.AccountEscrow, models.DirectionDebit); got != held {
		t.Fatalf("escrow debit = %d, want %d", got, held)
	}
	if got := sumByAccountDir(entries, models.AccountPayerClearing, models.DirectionCredit); got != held {
		t.Fatalf("payer_clearing credit = %d, want %d", got, held)
	}
	assertAllInGroup(t, entries, txn, intent, models.EntryTypeRefund, "INR")
}

// A refund txn_group exactly reverses the escrow-held txn_group: per account,
// the net of (held + refund) entries is zero on the books for the payer side and
// the escrow account.
func TestRefundReversesEscrowHold(t *testing.T) {
	intent := uuid.New()
	const held int64 = 11000

	holdGroup := buildEscrowHeldEntries(uuid.New(), intent, held, "INR")
	refundGroup := buildRefundEntries(uuid.New(), intent, held, "INR")

	combined := append(append([]*models.LedgerEntry{}, holdGroup...), refundGroup...)

	// escrow: +held (credit on hold) then -held (debit on refund) == 0.
	escrowNet := sumByAccountDir(combined, models.AccountEscrow, models.DirectionCredit) -
		sumByAccountDir(combined, models.AccountEscrow, models.DirectionDebit)
	if escrowNet != 0 {
		t.Fatalf("escrow net across hold+refund = %d, want 0", escrowNet)
	}
	// payer_clearing: -held (debit on hold) then +held (credit on refund) == 0.
	payerNet := sumByAccountDir(combined, models.AccountPayerClearing, models.DirectionCredit) -
		sumByAccountDir(combined, models.AccountPayerClearing, models.DirectionDebit)
	if payerNet != 0 {
		t.Fatalf("payer_clearing net across hold+refund = %d, want 0", payerNet)
	}
	// The combined book still balances overall.
	if s := signedSum(combined); s != 0 {
		t.Fatalf("combined hold+refund does not balance: signed sum = %d", s)
	}
}
