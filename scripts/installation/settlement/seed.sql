-- Only for the disposable local demo. Reset all fixture data together.
BEGIN;
DO $$
BEGIN
    IF current_database() <> 'settlement' OR current_user <> 'settlement' THEN
        RAISE EXCEPTION 'expected the settlement demo database and owner';
    END IF;
END $$;
SET LOCAL search_path = public;

CREATE TABLE IF NOT EXISTS demo_run (
    run_id text NOT NULL CHECK (run_id <> ''),
    spec_hash text NOT NULL CHECK (spec_hash ~ '^[0-9a-f]{64}$')
);
CREATE UNIQUE INDEX IF NOT EXISTS demo_run_singleton ON demo_run ((true));

CREATE TABLE IF NOT EXISTS settlement_demo_lines (
    evaluation_id text NOT NULL,
    batch_id text NOT NULL,
    line_id text NOT NULL,
    provider_event_id text NOT NULL,
    event_type text NOT NULL,
    order_id text NOT NULL,
    currency text NOT NULL,
    reported_gross bigint NOT NULL,
    reported_fee bigint NOT NULL,
    reported_net bigint NOT NULL,
    PRIMARY KEY (evaluation_id, line_id)
);

CREATE TABLE IF NOT EXISTS settlement_demo_ledger (
    provider_event_id text NOT NULL,
    event_type text NOT NULL,
    order_id text NOT NULL,
    currency text NOT NULL,
    ledger_gross bigint NOT NULL,
    PRIMARY KEY (provider_event_id, event_type, currency)
);

CREATE TABLE IF NOT EXISTS settlement_comparisons (
    LIKE settlement_demo_lines INCLUDING INDEXES,
    ledger_order_id text,
    ledger_gross bigint,
    difference bigint,
    unmatched bigint NOT NULL,
    run_id text NOT NULL
);

CREATE TABLE IF NOT EXISTS settlement_totals (
    evaluation_id text NOT NULL,
    batch_id text NOT NULL,
    currency text NOT NULL,
    line_count bigint NOT NULL,
    matched_count bigint NOT NULL,
    unmatched_count bigint NOT NULL,
    reported_gross bigint NOT NULL,
    reported_fee bigint NOT NULL,
    reported_net bigint NOT NULL,
    matched_ledger_gross bigint,
    matched_difference bigint,
    run_id text NOT NULL,
    PRIMARY KEY (evaluation_id, batch_id, currency)
);

TRUNCATE demo_run, settlement_demo_lines, settlement_demo_ledger,
         settlement_comparisons, settlement_totals;

INSERT INTO settlement_demo_lines VALUES
    ('settlement-demo-001', 'batch-001', 'line-001', 'capture-001', 'capture', 'order-001', 'EUR', 10000, 300, 9700),
    ('settlement-demo-001', 'batch-001', 'line-002', 'refund-001', 'refund', 'order-001', 'EUR', -1500, 50, -1550),
    ('settlement-demo-001', 'batch-001', 'line-003', 'unknown-001', 'capture', 'order-002', 'EUR', 2500, 0, 2500);

INSERT INTO settlement_demo_ledger VALUES
    ('capture-001', 'capture', 'order-001', 'EUR', 10000),
    ('refund-001', 'refund', 'order-001', 'EUR', -2000);
COMMIT;
