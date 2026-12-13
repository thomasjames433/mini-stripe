package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrEmptyKey        = errors.New("idempotency key is required")
	ErrPayloadMismatch = errors.New("idempotency key reused with different request payload")
	ErrInProgress      = errors.New("request with this idempotency key is already in progress")
)

type Result struct{
	StatusCode int
	Body json.RawMessage
	Replayed bool
}


type HandlerFunc func(ctx context.Context, tx pgx.Tx) (Result ,error)

type Store struct{
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store{
	return &Store{pool:pool}
}


func HashStruct(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("marshal for hash: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

func (s *Store) Execute(ctx context.Context, merchantID uuid.UUID, key, requestHash string, fn HandlerFunc) (*Result, error) {
	key = strings.TrimSpace(key)

	if key == "" {
		return nil, ErrEmptyKey
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin idempotency tx: %w", err)
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx,
		`
	INSERT INTO idempotency_keys (merchant_id,key,request_hash,status)
	VALUES ($1,$2,$3,'in_progress')
	ON CONFLICT (merchant_id,key) DO NOTHING
	`,
		merchantID, key, requestHash)
	if err != nil {
		return nil, fmt.Errorf("claim idempotency key: %w", err)
	}

	if tag.RowsAffected() == 1 {
		res, err := fn(ctx, tx)
		if err != nil {
			return nil, err
		}

		_, err = tx.Exec(ctx,
			`
		UPDATE idempotency_keys
		SET status = 'completed',
			response_status=$1,
			response_body=$2,
			updated_at=NOW()
		WHERE merchant_id = $3 AND key = $4
		`, res.StatusCode, res.Body, merchantID, key)

		if err != nil {
			return nil, fmt.Errorf("finalize idempotency key: %w", err)
		}

		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("commit idempotency tx: %w", err)
		}
		res.Replayed = false
		return &res, nil
	}
	
	_=tx.Rollback(ctx)
	var(
		storedHash string
		status string
		respStatus *int
		respBody json.RawMessage
	)

	err = s.pool.QueryRow(ctx,
		`
		SELECT request_hash, status, response_status, response_body
		FROM idempotency_keys
		WHERE merchant_id = $1 AND key = $2
		`,
		merchantID, key).Scan(
		&storedHash, &status, &respStatus, &respBody)
	if err != nil {
		return nil, fmt.Errorf("fetch existing idempotency key: %w", err)
	}

	if storedHash != requestHash {
		return nil, ErrPayloadMismatch
	}
	if status != "completed" || respStatus == nil {
		return nil, ErrInProgress
	}

	return &Result{
		StatusCode: *respStatus,
		Body:       respBody,
		Replayed:   true,
	}, nil
}