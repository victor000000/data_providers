"""Typed read projections over retained option trade reports."""

TRADE_VIEWS = {
    "theta_option_trade_bars_5m": """
        WITH native AS (
            SELECT source, contract_id, underlying, expiry, strike, call_put, multiplier, currency,
                   session_date, interval_start, interval_end, open, high, low, close, volume,
                   available_at, captured_at, receipt_sha256,
                   json_extract_string(raw_json, [
                       '$.vendor.count', '$.vendor.volume', '$.vendor.vwap', '$.activity_state'
                   ]) AS fields
            FROM option_reference_bars
            WHERE source = 'thetadata_v3' AND price_basis = 'raw' AND nominal_seconds = 300
              AND interval_end = interval_start + INTERVAL '5 minutes'
        ), parsed AS (
            SELECT * EXCLUDE (fields),
                   CASE WHEN regexp_full_match(fields[1], '[0-9]+')
                        THEN try_cast(fields[1] AS BIGINT) END AS trade_count,
                   CASE WHEN regexp_full_match(fields[2], '[0-9]+')
                        THEN try_cast(fields[2] AS BIGINT) END AS reported_volume,
                   try_cast(fields[3] AS DOUBLE) AS vwap_reported,
                   fields[4] AS source_activity_state
            FROM native
        )
        SELECT * EXCLUDE (reported_volume, vwap_reported, source_activity_state),
               CASE WHEN isfinite(vwap_reported) THEN vwap_reported END AS vendor_session_vwap,
               CASE WHEN trade_count = 0 AND volume = 0 AND reported_volume = 0
                          AND source_activity_state = 'source_zero_count_and_volume'
                          AND regexp_full_match(receipt_sha256, '[0-9a-f]{64}')
                        THEN 'source_zero_count_and_volume'
                    WHEN trade_count > 0 AND volume > 0 AND volume = reported_volume
                        THEN 'source_reported_activity'
                    ELSE 'unqualified' END AS activity_state
        FROM parsed
    """,
}
