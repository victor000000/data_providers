"""Regular-session projections over source-qualified five-minute bars."""


def _rollup(minutes):
    children = minutes // 5
    return f"""
        WITH child AS (
            SELECT *, time_bucket(INTERVAL '{minutes} minutes', interval_start) AS bucket
            FROM underlying_bars_5m
        ), groups AS (
            SELECT source,symbol,session_date,bucket,price_basis,
                   bool_and(is_index) AS is_index,
                   count(*) AS observed_5m_bars,
                   count(*)={children} AND count(DISTINCT is_index)=1
                       AND bool_and(is_complete)
                       AND bool_and(time_bucket(INTERVAL '5 minutes', interval_start)=interval_start)
                       AND min(interval_start)=bucket
                       AND max(interval_end)=bucket+INTERVAL '{minutes} minutes' AS complete,
                   first(open ORDER BY interval_start) AS opening,
                   max(high) AS highest,min(low) AS lowest,
                   last(close ORDER BY interval_start) AS closing,
                   CASE WHEN count(volume)={children} THEN sum(volume)::BIGINT END AS shares,
                   CASE WHEN count(trade_count)={children} THEN sum(trade_count)::BIGINT END AS trades,
                   CASE WHEN count(notional)={children} THEN sum(notional) END AS traded_notional,
                   CASE WHEN count(available_at)={children} THEN max(available_at) END AS observed_availability,
                   max(received_at) AS received_at,
                   list_sort(list(DISTINCT receipt_id)) AS child_receipt_ids
            FROM child
            GROUP BY source,symbol,session_date,bucket,price_basis
        )
        SELECT source,symbol,session_date,bucket AS interval_start,
               bucket+INTERVAL '{minutes} minutes' AS interval_end,
               CASE WHEN complete THEN observed_availability END AS available_at,
               received_at,
               CASE WHEN complete THEN opening END AS open,
               CASE WHEN complete THEN highest END AS high,
               CASE WHEN complete THEN lowest END AS low,
               CASE WHEN complete THEN closing END AS close,
               CASE WHEN complete THEN shares END AS volume,
               CASE WHEN complete THEN trades END AS trade_count,
               CASE WHEN complete THEN traded_notional END AS notional,
               CASE WHEN complete THEN traded_notional/nullif(shares,0) END AS vwap,
               is_index,complete AS is_complete,price_basis,
               {children} AS expected_5m_bars,observed_5m_bars,child_receipt_ids,
               1 AS schema_version
        FROM groups
    """


UNDERLYING_ROLLUP_VIEWS = {
    "underlying_bars_15m": _rollup(15),
    "underlying_bars_30m": _rollup(30),
}
