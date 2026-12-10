package ledger

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

var (
	ErrAccountNotFound   = errors.New("Account not found")
	ErrInsufficientFunds = errors.New("insufficient funds")
	ErrCurrencyMismatch  = errors.New("currency mismatch")
	ErrSameAccount       = errors.New("source and destination accounts must be different")
	ErrInvalidAmount     = errors.New("amount must be greater than zero")
	ErrInvalidCurrency   = errors.New("currency must be a 3-letter ISO code")
)

type Account struct {
	ID            uuid.UUID `json:"id"`
	MerchantID    uuid.UUID `json:"merchant_id"`
	Name          string    `json:"name"`
	Currency      string    `json:"currency"`
	Balance       int64     `json:"balance"`
	AllowNegative bool      `json:"allow_negative"`
	CreatedAt     time.Time `json:"created_at"`
}

type Transfer struct {
	ID                   uuid.UUID `json:"id"`
	MerchantID           uuid.UUID `json:"merchant_id"`
	SourceAccountID      uuid.UUID `json:"source_account_id"`
	DestinationAccountID uuid.UUID `json:"destination_account_id"`
	Amount               int64     `json:"amount"`
	Currency             string    `json:"currency"`
	Status               string    `json:"status"`
	Description          string    `json:"description"`
	CreatedAt            time.Time `json:"created_at"`
}

type LedgerEntry struct {
	ID           uuid.UUID `json:"id"`
	TransferID   uuid.UUID `json:"transfer_id"`
	AccountID    uuid.UUID `json:"account_id"`
	Amount       int64     `json:"amount"`
	Currency     string    `json:"currency"`
	BalanceAfter int64     `json:"balance_after"`
	CreatedAt    time.Time `json:"created_at"`
}

type CreateAccountRequest struct {
	MerchantID    uuid.UUID
	Name          string
	Currency      string
	AllowNegative bool
}

type TransferRequest struct {
	MerchantID           uuid.UUID `json:"-"`
	SourceAccountID      uuid.UUID `json:"source_account_id"`
	DestinationAccountID uuid.UUID `json:"destination_account_id"`
	Amount               int64     `json:"amount"`
	Currency             string    `json:"currency"`
	Description          string    `json:"description"`
}
