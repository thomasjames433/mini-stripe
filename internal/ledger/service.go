package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"strings"
)

type Service struct {
	pool *pgxpool.Pool
}

func NewService(pool *pgxpool.Pool) *Service {
	return &Service{pool: pool}
}

func (s *Service) CreateAccount(ctx context.Context, req CreateAccountRequest) (*Account, error) {
	currency := strings.ToUpper(strings.TrimSpace(req.Currency))
	if len(currency) != 3 {
		return nil, ErrInvalidCurrency
	}

	var acc Account

	err := s.pool.QueryRow(ctx,
		`
		insert into accounts (merchant_id, name, currency, allow_negative )
		values ($1,$2,$3,$4)
		returning id, merchant_id, name, currency, balance, allow_negative,created_at
		`,
		req.merchantID, req.Name, currency, req.AllowNegative,
	).Scan(
		&acc.ID, &acc.MerchantID, &acc.Name, &acc.Currency,
		&acc.Balance, &acc.AllowNegative, &acc.CreatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("Create account: %w", err)
	}
	return &acc, nil
}

func (s *Service) GetAccount(ctx context.Context, merchantID, accountID uuid.UUID) (*Account, error) {
	var acc Account
	err := s.pool.QueryRow(ctx, `
		SELECT id, merchant_id, name, currency, balance, allow_negative, created_at
		FROM accounts
		WHERE id = $1 AND merchant_id = $2
	`, accountID, merchantID).Scan(
		&acc.ID, &acc.MerchantID, &acc.Name, &acc.Currency,
		&acc.Balance, &acc.AllowNegative, &acc.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrAccountNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get account: %w", err)
	}
	return &acc, nil
}

func (s *Service) ExecuteTransfer(ctx context.Context, req TransferRequest) (*Transfer, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	// Rollback is a safe no-op if tx.Commit() succeeds.
	defer tx.Rollback(ctx)

	transfer, err := s.ExecuteTransferTx(ctx, tx, req)

	if err != nil {
		return nil, err
	}

	err = tx.Commit(ctx)
	if err != nil {
		return nil, fmt.Errorf("commit tx: %w", err)
	}
	return transfer, nil

}

func (s *Service) ExecuteTransferTx(ctx context.Context, tx pgx.Tx, req TransferRequest) (*Transfer, error) {

	currency := strings.ToUpper(strings.TrimSpace(req.Currency))
	if req.Amount <= 0 {
		return nil, ErrInvalidAmount
	}
	if req.SourceAccountID == req.DestinationAccountID {
		return nil, ErrSameAccount
	}
	if len(currency) != 3 {
		return nil, ErrInvalidCurrency
	}

	// 1. Lock both accounts in deterministic sorted UUID order to prevent deadlocks.
	// FOR UPDATE: Tells PostgreSQL to put an exclusive write lock on those two rows
	rows, err := tx.Query(ctx, `
		SELECT id, merchant_id, name, currency, balance, allow_negative, created_at
		FROM accounts
		WHERE id IN ($1, $2) AND merchant_id = $3
		ORDER BY id ASC
		FOR UPDATE
	`, req.SourceAccountID, req.DestinationAccountID, req.MerchantID)
	if err != nil {
		return nil, fmt.Errorf("lock accounts: %w", err)
	}

	locked := make(map[uuid.UUID]Account, 2)

	for rows.Next() {
		var a Account
		err := rows.Scan(&a.ID, &a.MerchantID, &a.Name, &a.Currency, &a.Balance, &a.AllowNegative, &a.CreatedAt)
		if err != nil {
			rows.Close()
			return nil, fmt.Errorf("Scan acc : %w", err)
		}
		locked[a.ID] = a
	}
	rows.Close()

	err = rows.Err()
	if err != nil {
		return nil, fmt.Errorf("iterate accounts: %w", err)
	}

	src, okSrc := locked[req.SourceAccountID]
	dst, okDst := locked[req.DestinationAccountID]
	if !okDst || !okSrc {
		return nil, ErrAccountNotFound
	}

	if src.Currency != currency || dst.Currency != currency {
		return nil, ErrCurrencyMismatch
	}

	if !src.AllowNegative && src.Balance < req.Amount {
		return nil, ErrInsufficientFunds
	}

	newSrcBalance := src.Balance - req.Amount
	newDstBalance := dst.Balance + req.Amount

	var transfer Transfer

	err = tx.QueryRow(ctx,
		`
		insert into transfers(merchant_id, source_account_id, destination_account_id, amount, currency, status, description)
		VALUES ($1, $2, $3, $4, $5, 'completed', $6)
		RETURNING id, merchant_id, source_account_id, destination_account_id, amount, currency, status, description, created_at
	`, req.MerchantID, req.SourceAccountID, req.DestinationAccountID, req.Amount, currency, req.Description).Scan(
		&transfer.ID, &transfer.MerchantID, &transfer.SourceAccountID, &transfer.DestinationAccountID,
		&transfer.Amount, &transfer.Currency, &transfer.Status, &transfer.Description, &transfer.CreatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("insert transfer: %w", err)
	}

	// 4. Insert immutable double-entry rows (debit = -amount, credit = +amount).
	_, err = tx.Exec(ctx, `
		INSERT INTO ledger_entries (transfer_id, account_id, amount, currency, balance_after)
		VALUES
			($1, $2, $3, $4, $5),
			($1, $6, $7, $4, $8)
	`, transfer.ID, src.ID, -req.Amount, currency, newSrcBalance, dst.ID, req.Amount, newDstBalance)
	if err != nil {
		return nil, fmt.Errorf("insert ledger entries: %w", err)
	}

	_, err = tx.Exec(ctx, `UPDATE accounts SET balance = $1 WHERE id = $2`, newSrcBalance, src.ID)
	if err != nil {
		return nil, fmt.Errorf("update source balance: %w", err)
	}

	_, err = tx.Exec(ctx, `UPDATE accounts SET balance = $1 WHERE id = $2`, newDstBalance, dst.ID)
	if err != nil {
		return nil, fmt.Errorf("update dest balance: %w", err)
	}

	payload, err := json.Marshal(transfer)
	if err != nil {
		return nil, fmt.Errorf("marshal outbox payload: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO outbox_events (merchant_id, event_type, payload)
		VALUES ($1, 'transfer.completed', $2)
	`, req.MerchantID, payload)

	if err != nil {
		return nil, fmt.Errorf("insert outbox event: %w", err)
	}

	return &transfer, nil

}
