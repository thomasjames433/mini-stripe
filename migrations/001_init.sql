-- Enable pgcrypto for gen_random_uuid() if needed (built-in on PG 13+, safe to include)
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- 1. Tenants (Merchants)
CREATE TABLE IF NOT EXISTS merchants (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name            TEXT NOT NULL,
    api_key_hash    TEXT NOT NULL UNIQUE,
    rate_limit_rpm  INT NOT NULL DEFAULT 60 CHECK (rate_limit_rpm > 0),
    webhook_url     TEXT,
    webhook_secret  TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Ledger Accounts (per merchant, integer minor units, no floats)
CREATE TABLE IF NOT EXISTS accounts (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_id     UUID NOT NULL REFERENCES merchants(id),
    name            TEXT NOT NULL,
    currency        CHAR(3) NOT NULL,
    balance         BIGINT NOT NULL DEFAULT 0,
    allow_negative  BOOLEAN NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT accounts_balance_non_negative CHECK (allow_negative OR balance >= 0)
);
CREATE INDEX IF NOT EXISTS idx_accounts_merchant ON accounts (merchant_id);

-- 3. Transfers (high-level money movement between two accounts)
CREATE TABLE IF NOT EXISTS transfers (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_id             UUID NOT NULL REFERENCES merchants(id),
    source_account_id       UUID NOT NULL REFERENCES accounts(id),
    destination_account_id  UUID NOT NULL REFERENCES accounts(id),
    amount                  BIGINT NOT NULL CHECK (amount > 0),
    currency                CHAR(3) NOT NULL,
    status                  TEXT NOT NULL CHECK (status IN ('completed', 'failed')),
    description             TEXT NOT NULL DEFAULT '',
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT transfers_distinct_accounts CHECK (source_account_id <> destination_account_id)
);
CREATE INDEX IF NOT EXISTS idx_transfers_merchant ON transfers (merchant_id, created_at DESC);

-- 4. Double-Entry Ledger Entries (append-only, immutable)
-- Negative amount = debit, Positive amount = credit.
-- For any transfer_id, SUM(amount) must equal 0.
CREATE TABLE IF NOT EXISTS ledger_entries (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    transfer_id     UUID NOT NULL REFERENCES transfers(id),
    account_id      UUID NOT NULL REFERENCES accounts(id),
    amount          BIGINT NOT NULL CHECK (amount <> 0),
    currency        CHAR(3) NOT NULL,
    balance_after   BIGINT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_ledger_entries_account ON ledger_entries (account_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_ledger_entries_transfer ON ledger_entries (transfer_id);

-- Enforce ledger immutability at the database layer

CREATE OR REPLACE FUNCTION  prevent_ledger_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'ledger entries are append only: % is NOT allowed', TG_OP;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER trg_ledger_entries_immutable 
BEFORE UPDATE OR DELETE ON ledger_entries
FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation();

-- 5. Idempotency Keys (scoped per merchant)
CREATE TABLE IF NOT EXISTS idempotency_keys (
    merchant_id     UUID NOT NULL REFERENCES merchants(id),
    key             TEXT NOT NULL,
    request_hash    TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('in_progress', 'completed')),
    response_status INT,
    response_body   JSONB,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (merchant_id, key)
);

-- 6. Transactional Outbox (written in the same TX as transfers + ledger_entries)
CREATE TABLE IF NOT EXISTS outbox_events (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_id     UUID NOT NULL REFERENCES merchants(id),
    event_type      TEXT NOT NULL,
    payload         JSONB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'dead_letter')),
    attempts        INT NOT NULL DEFAULT 0,
    max_attempts    INT NOT NULL DEFAULT 5,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
-- Partial index so webhook workers only scan pending events, even with millions of delivered rows
CREATE INDEX IF NOT EXISTS idx_outbox_pending
    ON outbox_events (next_attempt_at)  -- sorting on next_attempt at
    WHERE status = 'pending';