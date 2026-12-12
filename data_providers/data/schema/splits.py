"""Source-specific split evidence with native quantities and optional clocks."""

DDL = """CREATE TABLE IF NOT EXISTS split_observations (
    source VARCHAR NOT NULL,
    native_id VARCHAR NOT NULL,
    symbol VARCHAR NOT NULL,
    native_symbol VARCHAR NOT NULL,
    effective_date DATE NOT NULL,
    action_type VARCHAR NOT NULL,
    old_shares DOUBLE NOT NULL CHECK(isfinite(old_shares) AND old_shares>0),
    new_shares DOUBLE NOT NULL CHECK(isfinite(new_shares) AND new_shares>0),
    declaration_date DATE,
    record_date DATE,
    pay_date DATE,
    process_date DATE,
    source_event_time TIMESTAMPTZ,
    available_at TIMESTAMPTZ,
    retrieved_at TIMESTAMPTZ NOT NULL,
    receipt_reference VARCHAR NOT NULL,
    native_details JSON NOT NULL,
    PRIMARY KEY(source,native_id,receipt_reference)
)"""
