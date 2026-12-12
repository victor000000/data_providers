"""Native reference rates with separate effective dates and availability clocks."""

DDL = '''CREATE TABLE IF NOT EXISTS reference_rate_observations (
    source VARCHAR NOT NULL, rate_id VARCHAR NOT NULL, currency VARCHAR NOT NULL,
    effective_date DATE NOT NULL,
    rate_percent DOUBLE NOT NULL CHECK(isfinite(rate_percent)),
    unit VARCHAR NOT NULL CHECK(unit='percent_per_annum'),
    source_event_time TIMESTAMPTZ, available_at TIMESTAMPTZ,
    retrieved_at TIMESTAMPTZ NOT NULL, receipt_reference VARCHAR NOT NULL,
    provenance_status VARCHAR NOT NULL, native_details JSON NOT NULL,
    PRIMARY KEY(source,rate_id,effective_date,receipt_reference))'''


def ensure(con):
    """Create only on explicit ingestion; preserve independent retrieved revisions."""
    con.execute(DDL)
