import duckdb

from data_providers.jobs.data_ops.build_reference import refresh_observed_calendar


def test_calendar_refresh_preserves_source_dates_and_drops_weekend_inference():
    with duckdb.connect() as con:
        con.execute("ATTACH ':memory:' AS ref")
        con.execute("ATTACH ':memory:' AS mh")
        con.execute("""
            CREATE TABLE ref.calendar (
                venue VARCHAR, day DATE, is_open BOOLEAN, session VARCHAR,
                observed BOOLEAN, note VARCHAR, PRIMARY KEY (venue, day, session)
            );
            CREATE TABLE ref.venue_calendar_observations (
                venue VARCHAR, day DATE, is_open BOOLEAN, session VARCHAR,
                source VARCHAR, receipt_id VARCHAR
            );
            CREATE TABLE ref.source_receipts (
                receipt_id VARCHAR, datasource_tag VARCHAR, provenance_status VARCHAR
            );
            CREATE TABLE mh.option_bars (day DATE);
            CREATE TABLE mh.underlying_daily (day DATE, source VARCHAR);
            INSERT INTO ref.calendar VALUES
                ('US', '2024-06-01', TRUE, 'RTH', TRUE, 'observed in option_bars'),
                ('US', '2024-06-04', FALSE, 'closed', FALSE, 'manual closed session'),
                ('SHFE', '2024-06-03', TRUE, 'RTH', FALSE, 'exchange notice'),
                ('US', '2024-07-03', TRUE, 'half', TRUE, 'exchange early close');
            INSERT INTO ref.source_receipts VALUES
                ('exact', 'alpaca_us_core_equity_calendar', 'raw_checksum_verified'),
                ('pending', 'alpaca_us_core_equity_calendar', 'unverified'),
                ('wrong_source', 'other', 'raw_checksum_verified');
            INSERT INTO ref.venue_calendar_observations VALUES
                ('US', '2024-06-01', TRUE, 'RTH', 'alpaca_us_core_equity_calendar', 'exact'),
                ('US', '2024-06-03', TRUE, 'RTH', 'alpaca_us_core_equity_calendar', 'exact'),
                ('US', '2024-06-04', TRUE, 'RTH', 'alpaca_us_core_equity_calendar', 'exact'),
                ('US', '2024-06-05', TRUE, 'RTH', 'alpaca_us_core_equity_calendar', 'pending'),
                ('US', '2024-06-06', TRUE, 'RTH', 'alpaca_us_core_equity_calendar', 'wrong_source'),
                ('US', '2024-06-12', TRUE, 'half', 'alpaca_us_core_equity_calendar', 'exact'),
                ('US', '2024-06-07', FALSE, 'RTH', 'alpaca_us_core_equity_calendar', 'exact');
            INSERT INTO mh.option_bars VALUES ('2024-06-01'), ('2024-06-04'), ('2024-06-10'), ('2024-06-12');
            INSERT INTO mh.underlying_daily VALUES ('2024-06-11', 'sina_contract');
        """)
        expected = [
            ("CN", "2024-06-11", True, "day", True, "observed in underlying_daily"),
            ("SHFE", "2024-06-03", True, "RTH", False, "exchange notice"),
            ("US", "2024-06-03", True, "RTH", False, "alpaca_us_core_equity_calendar"),
            ("US", "2024-06-04", False, "closed", False, "manual closed session"),
            ("US", "2024-06-10", True, "RTH", True, "observed in option_bars"),
            ("US", "2024-06-12", True, "half", False, "alpaca_us_core_equity_calendar"),
            ("US", "2024-07-03", True, "half", True, "exchange early close"),
        ]
        for _ in range(2):
            refresh_observed_calendar(con)
            actual = con.execute(
                "SELECT venue, day::VARCHAR, is_open, session, observed, note FROM ref.calendar ORDER BY ALL"
            ).fetchall()
            assert actual == expected
