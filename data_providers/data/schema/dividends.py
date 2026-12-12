"""Independent native dividend revisions; never rewrite legacy Yahoo actions."""

DDL = '''CREATE TABLE IF NOT EXISTS dividend_observations (
    source VARCHAR NOT NULL,
    observation_id VARCHAR NOT NULL,
    native_id VARCHAR,
    symbol VARCHAR NOT NULL,
    native_symbol VARCHAR NOT NULL,
    ex_dividend_date DATE NOT NULL,
    declaration_date DATE, record_date DATE, pay_date DATE,
    cash_amount DOUBLE, split_adjusted_cash_amount DOUBLE,
    currency VARCHAR, frequency INTEGER, distribution_type VARCHAR,
    historical_adjustment_factor DOUBLE,
    source_event_time TIMESTAMPTZ, available_at TIMESTAMPTZ,
    retrieved_at TIMESTAMPTZ NOT NULL,
    receipt_reference VARCHAR NOT NULL, raw_sha256 VARCHAR NOT NULL,
    cash_amount_basis VARCHAR NOT NULL,
    split_adjusted_amount_basis VARCHAR NOT NULL,
    native_details JSON NOT NULL,
    PRIMARY KEY(source,observation_id,receipt_reference),
    CHECK(cash_amount IS NULL OR isfinite(cash_amount)),
    CHECK(split_adjusted_cash_amount IS NULL OR isfinite(split_adjusted_cash_amount)),
    CHECK(historical_adjustment_factor IS NULL OR isfinite(historical_adjustment_factor)))'''


def ensure(con):
    """Explicit ingestion only; importing this module never creates a store."""
    con.execute(DDL)
