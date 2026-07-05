package service

import (
	"git.xsenth.com/neosenth/vihi-booking-service/internal/payment/models"
	"github.com/google/uuid"
)

// buildEscrowHeldEntries returns the balanced double-entry rows for holding
// `held` (service + fee) in escrow:
//
//	payer_clearing  debit  held
//	escrow          credit held
func buildEscrowHeldEntries(txnGroup, intentID uuid.UUID, held int64, currency string) []*models.LedgerEntry {
	return []*models.LedgerEntry{
		{TxnGroup: txnGroup, PaymentIntentID: intentID, Account: models.AccountPayerClearing, Direction: models.DirectionDebit, AmountMinor: held, Currency: currency, EntryType: models.EntryTypeEscrowHeld},
		{TxnGroup: txnGroup, PaymentIntentID: intentID, Account: models.AccountEscrow, Direction: models.DirectionCredit, AmountMinor: held, Currency: currency, EntryType: models.EntryTypeEscrowHeld},
	}
}

// buildEscrowReleasedEntries returns the balanced double-entry rows for releasing
// escrow at completion. `held` = service + fee; `service` -> pro; `fee` ->
// platform_revenue:
//
//	escrow            debit  held
//	pro_payable       credit service
//	platform_revenue  credit fee
func buildEscrowReleasedEntries(txnGroup, intentID uuid.UUID, service, fee int64, currency string) []*models.LedgerEntry {
	held := service + fee
	return []*models.LedgerEntry{
		{TxnGroup: txnGroup, PaymentIntentID: intentID, Account: models.AccountEscrow, Direction: models.DirectionDebit, AmountMinor: held, Currency: currency, EntryType: models.EntryTypeEscrowReleased},
		{TxnGroup: txnGroup, PaymentIntentID: intentID, Account: models.AccountProPayable, Direction: models.DirectionCredit, AmountMinor: service, Currency: currency, EntryType: models.EntryTypeEscrowReleased},
		{TxnGroup: txnGroup, PaymentIntentID: intentID, Account: models.AccountPlatformRevenue, Direction: models.DirectionCredit, AmountMinor: fee, Currency: currency, EntryType: models.EntryTypeEscrowReleased},
	}
}

// buildRefundEntries returns the balanced double-entry rows reversing a held
// escrow on refund (`held` returns to the payer; escrow nets to zero):
//
//	escrow          debit  held
//	payer_clearing  credit held
func buildRefundEntries(txnGroup, intentID uuid.UUID, held int64, currency string) []*models.LedgerEntry {
	return []*models.LedgerEntry{
		{TxnGroup: txnGroup, PaymentIntentID: intentID, Account: models.AccountEscrow, Direction: models.DirectionDebit, AmountMinor: held, Currency: currency, EntryType: models.EntryTypeRefund},
		{TxnGroup: txnGroup, PaymentIntentID: intentID, Account: models.AccountPayerClearing, Direction: models.DirectionCredit, AmountMinor: held, Currency: currency, EntryType: models.EntryTypeRefund},
	}
}
