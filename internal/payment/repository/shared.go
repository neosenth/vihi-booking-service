// Package repository holds the PostgreSQL data access for vihi-payment-service.
// Every money-mutating method has a *Tx variant so a CreateAdvanceIntent /
// ReleaseEscrow / RefundPayment can persist the intent + escrow/payout/refund +
// balanced ledger rows in a single transaction. Mirrors the sqlx conventions of
// vihi-booking-service/internal/repository.
package repository

import (
	"context"
	"database/sql"

	"github.com/jmoiron/sqlx"
)

// dbExecutor unifies *sqlx.DB and *sqlx.Tx so a query body can be shared between
// the plain and the *Tx method variants.
type dbExecutor interface {
	sqlx.ExtContext
	QueryRowxContext(ctx context.Context, query string, args ...interface{}) *sqlx.Row
	GetContext(ctx context.Context, dest interface{}, query string, args ...interface{}) error
	SelectContext(ctx context.Context, dest interface{}, query string, args ...interface{}) error
}

func rowsAffected(result sql.Result) int64 {
	if result == nil {
		return 0
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return 0
	}
	return rows
}
