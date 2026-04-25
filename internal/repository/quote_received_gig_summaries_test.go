package repository

import (
	"context"
	"regexp"
	"testing"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

func TestListReceivedQuoteGigSummariesReturnsFilteredAndOverallCounts(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := NewQuoteRepository(sqlx.NewDb(db, "sqlmock"))
	clientID := uuid.New()
	gigID := uuid.New()
	contentID := uuid.New()
	now := time.Unix(1712732400, 0).UTC()

	mock.ExpectQuery(regexp.QuoteMeta("WITH active_quote_rollups")).
		WithArgs(clientID, "accepted").
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
	mock.ExpectQuery(regexp.QuoteMeta("WITH active_quote_rollups")).
		WithArgs(clientID).
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(3))
	mock.ExpectQuery(regexp.QuoteMeta("WITH active_quote_rollups")).
		WithArgs(clientID).
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(2))
	mock.ExpectQuery(regexp.QuoteMeta("WITH active_quote_rollups")).
		WithArgs(clientID, "accepted", 20, 0).
		WillReturnRows(
			sqlmock.NewRows(
				[]string{
					"gig_id",
					"content_id",
					"gig_title",
					"received_state",
					"active_quote_count",
					"best_quote_amount",
					"currency",
					"latest_quote_at",
				},
			).AddRow(
				gigID,
				contentID,
				"Switchboard Repair",
				"accepted",
				4,
				900,
				"INR",
				now,
			),
		)

	summaries, filteredTotal, totalGigCount, pendingGigCount, err :=
		repo.ListReceivedQuoteGigSummaries(
			context.Background(),
			clientID,
			"accepted",
			1,
			20,
		)
	if err != nil {
		t.Fatalf("ListReceivedQuoteGigSummaries() error = %v", err)
	}
	if filteredTotal != 1 {
		t.Fatalf("filteredTotal = %d, want 1", filteredTotal)
	}
	if totalGigCount != 3 {
		t.Fatalf("totalGigCount = %d, want 3", totalGigCount)
	}
	if pendingGigCount != 2 {
		t.Fatalf("pendingGigCount = %d, want 2", pendingGigCount)
	}
	if len(summaries) != 1 {
		t.Fatalf("len(summaries) = %d, want 1", len(summaries))
	}
	if summaries[0].GigID != gigID {
		t.Fatalf("gigID = %s, want %s", summaries[0].GigID, gigID)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

func TestListReceivedQuoteGigSummariesSupportsRejectedFilter(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	repo := NewQuoteRepository(sqlx.NewDb(db, "sqlmock"))
	clientID := uuid.New()
	gigID := uuid.New()
	contentID := uuid.New()
	now := time.Unix(1712732400, 0).UTC()

	mock.ExpectQuery(regexp.QuoteMeta("WITH active_quote_rollups")).
		WithArgs(clientID, "rejected").
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
	mock.ExpectQuery(regexp.QuoteMeta("WITH active_quote_rollups")).
		WithArgs(clientID).
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(4))
	mock.ExpectQuery(regexp.QuoteMeta("WITH active_quote_rollups")).
		WithArgs(clientID).
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(2))
	mock.ExpectQuery(regexp.QuoteMeta("WITH active_quote_rollups")).
		WithArgs(clientID, "rejected", 20, 0).
		WillReturnRows(
			sqlmock.NewRows(
				[]string{
					"gig_id",
					"content_id",
					"gig_title",
					"received_state",
					"active_quote_count",
					"best_quote_amount",
					"currency",
					"latest_quote_at",
				},
			).AddRow(
				gigID,
				contentID,
				"Fan Check",
				"rejected",
				3,
				750,
				"INR",
				now,
			),
		)

	summaries, filteredTotal, totalGigCount, pendingGigCount, err :=
		repo.ListReceivedQuoteGigSummaries(
			context.Background(),
			clientID,
			"rejected",
			1,
			20,
		)
	if err != nil {
		t.Fatalf("ListReceivedQuoteGigSummaries() error = %v", err)
	}
	if filteredTotal != 1 {
		t.Fatalf("filteredTotal = %d, want 1", filteredTotal)
	}
	if totalGigCount != 4 {
		t.Fatalf("totalGigCount = %d, want 4", totalGigCount)
	}
	if pendingGigCount != 2 {
		t.Fatalf("pendingGigCount = %d, want 2", pendingGigCount)
	}
	if len(summaries) != 1 {
		t.Fatalf("len(summaries) = %d, want 1", len(summaries))
	}
	if summaries[0].ReceivedState != "rejected" {
		t.Fatalf("receivedState = %q, want rejected", summaries[0].ReceivedState)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}
