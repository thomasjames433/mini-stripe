package idempotency

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"sync"
	"testing"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/thomasjames433/mini-stripe/internal/ledger"
)

func setupTestDB(t *testing.T) (*pgxpool.Pool, uuid.UUID){
	t.Helper()
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://ministripe:ministripe_dev_password@localhost:5433/ministripe?sslmode=disable"
	}

	ctx:=context.Background()
	pool,err:=pgxpool.New(ctx,dbURL)
	if err != nil {
		t.Fatalf("connect db: %v", err)
	}
	t.Cleanup(pool.Close)
	
	var merchantID uuid.UUID
	err = pool.QueryRow(ctx, `
		INSERT INTO merchants (name, api_key_hash)
		VALUES ($1, $2)
		RETURNING id
	`, "idem-test-merchant", "hash-"+uuid.NewString()).Scan(&merchantID)
	if err != nil {
		t.Fatalf("insert merchant: %v", err)
	}
	return pool, merchantID

}


func TestExecute_50ConcurrentIdenticalRequests(t* testing.T){
	ctx:=context.Background()
	pool, merchantID:=setupTestDB(t)
	ledgerSvc:=ledger.NewService(pool)
	idemStore:=NewStore(pool)

	funding, _ := ledgerSvc.CreateAccount(ctx, ledger.CreateAccountRequest{MerchantID: merchantID, Name: "funding", Currency: "USD", AllowNegative: true})
	alice, _ := ledgerSvc.CreateAccount(ctx, ledger.CreateAccountRequest{MerchantID: merchantID, Name: "alice", Currency: "USD"})
	bob, _ := ledgerSvc.CreateAccount(ctx, ledger.CreateAccountRequest{MerchantID: merchantID, Name: "bob", Currency: "USD"})

	if _, err := ledgerSvc.ExecuteTransfer(ctx, ledger.TransferRequest{
		MerchantID:           merchantID,
		SourceAccountID:      funding.ID,
		DestinationAccountID: alice.ID,
		Amount:               10000,
		Currency:             "USD",
	}); err != nil {
		t.Fatalf("fund alice: %v", err)
	}
	

	req:= ledger.TransferRequest{
		MerchantID:           merchantID,
		SourceAccountID:      alice.ID,
		DestinationAccountID: bob.ID,
		Amount:               2500, // $25.00
		Currency:             "USD",
		Description:          "order-42",
	}

	reqHash,err := HashStruct(req)
	if err != nil {
		t.Fatalf("hash req: %v", err)
	}

	const concurrency=50
	idemKey:="pay_"+uuid.NewString()
	startCh := make (chan struct{})
	results := make([]*Result, concurrency)
	errs := make ([]error,concurrency)

	var wg sync.WaitGroup

	for i:=0;i<concurrency;i++{
		wg.Add(1)
		go func (idx int){
			defer wg.Done()
			<-startCh
			

			doTransfer:= func(ctx context.Context, tx pgx.Tx)(Result, error){
				tr,err:=ledgerSvc.ExecuteTransferTx(ctx,tx,req)
				if err != nil {
					return Result{}, err
				}
				body,_ := json.Marshal(tr)
				return Result{StatusCode: http.StatusCreated, Body: body},nil
			}
			res,err:=idemStore.Execute(ctx,merchantID,idemKey,reqHash,doTransfer)
			results[idx]=res
			errs[idx]=err
		}(i)
	}
	close (startCh) // release all 50 go routines at teh same time
	wg.Wait()

	var (
		freshCount int
		replayCount int
		transferID uuid.UUID
	)

	for i:=0;i<concurrency;i++{
		if errs[i] !=nil{
			t.Fatalf("goroutine %d failed: %v", i, errs[i])
		}
		if results[i].StatusCode != http.StatusCreated{
			t.Fatalf("goroutine %d expected status 201, got %d", i, results[i].StatusCode)
		}

		var tr ledger.Transfer
		
		if err:= json.Unmarshal(results[i].Body, &tr);err != nil {
			t.Fatalf("unmarshal transfer: %v", err)
		}
		if transferID ==uuid.Nil{
			transferID= tr.ID
		} else if  tr.ID != transferID{
			t.Fatalf("mismatch transfer ID: expected %s, got %s", transferID, tr.ID)
		}

		if results[i].Replayed{
			replayCount++
		}else{
			freshCount++
		}
	}
	if freshCount!=1 || replayCount!=concurrency-1{
		t.Fatalf("expected 1 fresh and %d replays, got %d fresh and %d replays", concurrency-1, freshCount, replayCount)
	}
	gotAlice, _ := ledgerSvc.GetAccount(ctx, merchantID, alice.ID)
	gotBob, _ := ledgerSvc.GetAccount(ctx, merchantID, bob.ID)
	if gotAlice.Balance != 7500 || gotBob.Balance != 2500 {
		t.Fatalf("expected Alice=7500 Bob=2500, got Alice=%d Bob=%d", gotAlice.Balance, gotBob.Balance)
	}

}

func TestExecute_PayloadMismatchReturnsConflict(t *testing.T) {
	ctx := context.Background()
	pool, merchantID := setupTestDB(t)
	store := NewStore(pool)
	key := "mismatch-" + uuid.NewString()
	hash1, _ := HashStruct(map[string]int{"amount": 100})
	hash2, _ := HashStruct(map[string]int{"amount": 999})

	_,err:=store.Execute(ctx,merchantID,key,hash1,func(ctx context.Context, tx pgx.Tx)(Result,error){
		return Result{StatusCode: http.StatusCreated,Body:json.RawMessage(`{"ok":true}`)}, nil
	})
	if err !=nil{
		t.Fatalf("first call failed: %v",err)
	}
	_,err =store.Execute(ctx, merchantID, key, hash2, func(ctx context.Context, tx pgx.Tx) (Result, error) {
		t.Fatal("handler must not execute on payload mismatch")
		return Result{}, nil
	 })
	if !errors.Is(err, ErrPayloadMismatch) {
		t.Fatalf("expected ErrPayloadMismatch, got %v", err)
	}
}

// same key across diff tenants are fine 
func TestExecute_TenantIsolation(t *testing.T) {
	ctx := context.Background()
	pool, merchant1 := setupTestDB(t)
	_, merchant2 := setupTestDB(t)
	store := NewStore(pool)
	sharedKey := "order-1-" + uuid.NewString()
	hash, _ := HashStruct(map[string]int{"amount": 500})
	res1, err := store.Execute(ctx, merchant1, sharedKey, hash, func(ctx context.Context, tx pgx.Tx) (Result, error) {
		return Result{StatusCode: http.StatusCreated, Body: json.RawMessage(`{"merchant":1}`)}, nil
	})
	if err != nil || res1.Replayed {
		t.Fatalf("merchant1 expected fresh execution, got err=%v replayed=%v", err, res1.Replayed)
	}
	res2, err := store.Execute(ctx, merchant2, sharedKey, hash, func(ctx context.Context, tx pgx.Tx) (Result, error) {
		return Result{StatusCode: http.StatusCreated, Body: json.RawMessage(`{"merchant":2}`)}, nil
	})
	if err != nil || res2.Replayed {
		t.Fatalf("merchant2 expected fresh execution, got err=%v replayed=%v", err, res2.Replayed)
	}
}