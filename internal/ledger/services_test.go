package ledger

import (
	"context"
	"errors"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"os"
	"sync"
	"testing"
)

func setupTestDB(t *testing.T) (*pgxpool.Pool, uuid.UUID) {
	t.Helper()

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://ministripe:ministripe_dev_password@localhost:5433/ministripe?sslmode=disable"
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect db: %v", err)
	}

	t.Cleanup(pool.Close)
	var merchantID uuid.UUID

	err = pool.QueryRow(ctx, `
		INSERT INTO merchants (name, api_key_hash)
		VALUES ($1, $2)
		RETURNING id
	`, "test-merchant", "hash-"+uuid.NewString()).Scan(&merchantID)
	if err != nil {
		t.Fatalf("insert test merchant: %v", err)
	}
	return pool, merchantID
}

func TestExecuteTransfer_DoubleEntryAndOutbox(t *testing.T) {

	ctx := context.Background()
	pool, merchantID := setupTestDB(t)
	svc := NewService(pool)

	funding, err := svc.CreateAccount(ctx, CreateAccountRequest{
		MerchantID:    merchantID,
		Name:          "system-funding",
		Currency:      "USD",
		AllowNegative: true,
	})
	if err != nil {
		t.Fatalf("create funding account: %v", err)
	}

	alice, err := svc.CreateAccount(ctx, CreateAccountRequest{
		MerchantID: merchantID,
		Name:       "alice",
		Currency:   "USD",
	})
	if err != nil {
		t.Fatalf("create alice account: %v", err)
	}

	transfer, err := svc.ExecuteTransfer(ctx, TransferRequest{
		MerchantID:           merchantID,
		SourceAccountID:      funding.ID,
		DestinationAccountID: alice.ID,
		Amount:               10000,
		Currency:             "USD",
		Description:          "initial deposit",
	})

	if err != nil {
		t.Fatalf("execute transfer: %v", err)
	}

	// Verify Balance
	updatedalice, err := svc.GetAccount(ctx, merchantID, alice.ID)
	if err != nil {
		t.Fatalf("get alice: %v", err)
	}
	if updatedalice.Balance != 10000 {
		t.Fatalf("expected alice balance 10000, got %d", updatedalice.Balance)
	}

	// 2. Verify double-entry invariant: SUM(amount) == 0
	var sum int64
	if err := pool.QueryRow(ctx, `SELECT SUM(amount) FROM ledger_entries WHERE transfer_id = $1`, transfer.ID).Scan(&sum); err != nil {
		t.Fatalf("sum ledger entries: %v", err)
	}
	if sum != 0 {
		t.Fatalf("double-entry invariant violated: sum=%d", sum)
	}
	// 3. Verify outbox event was written atomically
	var outboxCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE merchant_id = $1 AND event_type = 'transfer.completed'`, merchantID).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if outboxCount != 1 {
		t.Fatalf("expected 1 outbox event, got %d", outboxCount)
	}
}

func TestExecuteTransfer_InsufficientFunds(t *testing.T) {
	ctx := context.Background()
	pool, merchantID := setupTestDB(t)
	svc := NewService(pool)
	alice, _ := svc.CreateAccount(ctx, CreateAccountRequest{MerchantID: merchantID, Name: "alice", Currency: "USD"})
	bob, _ := svc.CreateAccount(ctx, CreateAccountRequest{MerchantID: merchantID, Name: "bob", Currency: "USD"})
	_, err := svc.ExecuteTransfer(ctx, TransferRequest{
		MerchantID:           merchantID,
		SourceAccountID:      alice.ID,
		DestinationAccountID: bob.ID,
		Amount:               500,
		Currency:             "USD",
	})
	if !errors.Is(err, ErrInsufficientFunds) {
		t.Fatalf("expected ErrInsufficientFunds, got %v", err)
	}
}

func TestExecuteTransfer_ConcurrentBidirectionalNoDeadlock(t *testing.T) {
	ctx := context.Background()
	pool, merchantID := setupTestDB(t)
	svc := NewService(pool)

	funding, _ := svc.CreateAccount(ctx, CreateAccountRequest{MerchantID: merchantID, Name: "funding", Currency: "USD", AllowNegative: true})
	accA, _ := svc.CreateAccount(ctx, CreateAccountRequest{MerchantID: merchantID, Name: "A", Currency: "USD"})
	accB, _ := svc.CreateAccount(ctx, CreateAccountRequest{MerchantID: merchantID, Name: "B", Currency: "USD"})

	// Fund both A and B with $100.00 (10000 cents) each
	if _, err := svc.ExecuteTransfer(ctx, TransferRequest{MerchantID: merchantID, SourceAccountID: funding.ID, DestinationAccountID: accA.ID, Amount: 10000, Currency: "USD"}); err != nil {
		t.Fatalf("fund A: %v", err)
	}
	if _, err := svc.ExecuteTransfer(ctx, TransferRequest{MerchantID: merchantID, SourceAccountID: funding.ID, DestinationAccountID: accB.ID, Amount: 10000, Currency: "USD"}); err != nil {
		t.Fatalf("fund B: %v", err)
	}

	// Launch 20 goroutines A -> B ($1 each) and 20 goroutines B -> A ($1 each) simultaneously.

	const n = 20

	var wg sync.WaitGroup
	errCh := make(chan error, n*2)

	for i := 0; i < n; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, err := svc.ExecuteTransfer(ctx, TransferRequest{
				MerchantID:           merchantID,
				SourceAccountID:      accA.ID,
				DestinationAccountID: accB.ID,
				Amount:               100,
				Currency:             "USD",
			})
			if err != nil {
				errCh <- err
			}
		}()
		go func() {
			defer wg.Done()
			_, err := svc.ExecuteTransfer(ctx, TransferRequest{
				MerchantID:           merchantID,
				SourceAccountID:      accB.ID,
				DestinationAccountID: accA.ID,
				Amount:               100,
				Currency:             "USD",
			})
			if err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent transfer failed (possible deadlock): %v", err)
	}
	gotA, _ := svc.GetAccount(ctx, merchantID, accA.ID)
	gotB, _ := svc.GetAccount(ctx, merchantID, accB.ID)
	if gotA.Balance != 10000 || gotB.Balance != 10000 {
		t.Fatalf("expected A=10000 and B=10000, got A=%d B=%d", gotA.Balance, gotB.Balance)
	}
}
