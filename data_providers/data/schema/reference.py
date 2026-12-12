import pathlib
import sys

from data_providers import runtime as bootstrap  # noqa: F401

"""db_init_reference.py — the structural layer: what things ARE (reference.duckdb).

Three kinds of data live in this project, and they need different homes:

  RECORD (trades.duckdb)      what WE DID          small · irreplaceable · written all session
  SERIES (market_history)     what the market DID  huge · append-only · re-fetchable
  STRUCTURE (reference, here) what things ARE      small · slow-changing · read by EVERYTHING

Structure is small but it is a key, not a note: a screener cannot pick a strike without the
contract's multiplier and expiry; a margin line cannot be computed without tick and margin
rate; a window cannot be cut without session times. It is therefore read by every script,
including during live sessions — so it must never sit in a file a bulk job can lock. Its
own tiny file, written only by small updater scripts, guarantees that.

Populated by scripts/build_reference.py; specs come from TWS reqContractDetails (US),
akshare contract info + 结算单 margins (CN), and what our own data already proves (expiries,
calendars observed from bars). Idempotent: safe to re-run.
"""
import pathlib

import duckdb
from data_providers.provenance import DDL

ROOT = bootstrap.ROOT
DB = ROOT / "reference.duckdb"

VENUE_CALENDAR_DDL = """
CREATE TABLE IF NOT EXISTS venue_calendar_observations (
  venue VARCHAR NOT NULL,
  day DATE NOT NULL,
  session VARCHAR NOT NULL,
  is_open BOOLEAN NOT NULL,
  close_local TIME,
  timezone VARCHAR NOT NULL,
  native_label VARCHAR NOT NULL,
  source VARCHAR NOT NULL,
  receipt_id VARCHAR NOT NULL,
  provenance_status VARCHAR NOT NULL,
  PRIMARY KEY (venue, day, source, receipt_id),
  CHECK ((is_open AND close_local IS NOT NULL) OR (NOT is_open AND close_local IS NULL))
)
"""

CN_OPTION_NIGHT_SESSION_RULES_DDL = """
CREATE TABLE IF NOT EXISTS cn_option_night_session_rules (
  venue VARCHAR NOT NULL CHECK (venue IN ('SHFE', 'INE', 'CZCE', 'DCE', 'GFEX', 'CFFEX')),
  product VARCHAR NOT NULL,
  rule_day DATE NOT NULL,
  evidence_kind VARCHAR NOT NULL CHECK (evidence_kind IN (
    'schedule_snapshot', 'listing_notice', 'historical_handbook', 'resumption_notice'
  )),
  night_open_local TIME NOT NULL,
  night_close_local TIME NOT NULL,
  night_close_civil_day_offset SMALLINT NOT NULL,
  trading_day_assignment VARCHAR NOT NULL CHECK (trading_day_assignment = 'next_trading_workday'),
  timezone VARCHAR NOT NULL CHECK (timezone = 'Asia/Shanghai'),
  listing_open_local TIMESTAMP,
  native_label VARCHAR NOT NULL,
  known_by TIMESTAMPTZ,
  source VARCHAR NOT NULL,
  receipt_id VARCHAR NOT NULL,
  provenance_status VARCHAR NOT NULL,
  PRIMARY KEY (venue, product, rule_day, evidence_kind, source, receipt_id),
  CHECK (night_close_local <> night_open_local),
  CHECK (night_close_civil_day_offset = CASE WHEN night_close_local < night_open_local THEN 1 ELSE 0 END),
  CHECK ((evidence_kind = 'listing_notice') = (listing_open_local IS NOT NULL)),
  CHECK (CAST(listing_open_local AS DATE) >= rule_day)
)
"""

US_EARNINGS_DISCLOSURES_DDL = """
CREATE TABLE IF NOT EXISTS us_earnings_disclosures (
  source VARCHAR NOT NULL,
  underlying VARCHAR NOT NULL,
  event_day DATE NOT NULL,
  event_kind VARCHAR NOT NULL,
  issuer_publication_day DATE NOT NULL,
  known_by TIMESTAMPTZ,
  scheduled_call_at TIMESTAMPTZ,
  scheduled_results_at TIMESTAMPTZ,
  scheduled_results_timing VARCHAR,
  edgar_accepted_at TIMESTAMPTZ,
  edgar_report_day DATE,
  accession VARCHAR,
  received_at TIMESTAMPTZ NOT NULL,
  receipt_id VARCHAR NOT NULL,
  corroborating_receipt_id VARCHAR,
  schema_version INTEGER NOT NULL,
  PRIMARY KEY (source, underlying, event_day, event_kind, receipt_id),
  CHECK (event_kind IN ('quarterly_results_reported','quarterly_results_notice','earnings_call_notice')),
  CHECK (known_by IS NULL OR known_by > CAST(issuer_publication_day AS TIMESTAMPTZ))
)
"""

US_EARNINGS_SCHEDULE_DDL = """
CREATE TABLE IF NOT EXISTS us_earnings_schedule (
  source VARCHAR NOT NULL,
  underlying VARCHAR NOT NULL,
  event_day DATE NOT NULL,
  evidence_type VARCHAR NOT NULL CHECK (evidence_type IN ('issuer_notice', 'publisher_report')),
  known_by TIMESTAMPTZ NOT NULL,
  scheduled_call_at TIMESTAMPTZ,
  scheduled_results_at TIMESTAMPTZ,
  scheduled_results_timing VARCHAR,
  receipt_id VARCHAR NOT NULL,
  received_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (source, underlying, event_day, receipt_id)
)
"""


US_OPTION_ADJUSTMENTS_DDL = """
CREATE TABLE IF NOT EXISTS us_option_adjustments (
  source VARCHAR NOT NULL,
  underlying VARCHAR NOT NULL,
  effective_day DATE NOT NULL,
  old_root VARCHAR NOT NULL,
  new_root VARCHAR NOT NULL,
  memo_number INTEGER NOT NULL,
  memo_day DATE NOT NULL,
  record_day DATE,
  payable_day DATE,
  adjustment_type VARCHAR NOT NULL CHECK (adjustment_type IN ('split', 'cash_distribution')),
  position_contract_multiplier INTEGER NOT NULL CHECK (position_contract_multiplier > 0),
  price_multiplier INTEGER NOT NULL CHECK (price_multiplier > 0),
  strike_divisor INTEGER NOT NULL CHECK (strike_divisor > 0),
  strike_reduction DECIMAL(18,8) NOT NULL CHECK (strike_reduction >= 0),
  strike_rounding_increment DECIMAL(18,8) CHECK (strike_rounding_increment > 0),
  cash_distribution_per_share DECIMAL(18,8) CHECK (cash_distribution_per_share > 0),
  deliverables JSON NOT NULL,
  available_at TIMESTAMPTZ,
  receipt_id VARCHAR NOT NULL,
  provenance_status VARCHAR NOT NULL,
  PRIMARY KEY (source, underlying, effective_day, old_root, memo_number),
  CHECK (memo_day <= effective_day)
)
"""


CN_EQUITY_TRADABILITY_DDL = """
CREATE TABLE IF NOT EXISTS cn_equity_tradability (
  instrument_id VARCHAR NOT NULL,
  venue VARCHAR NOT NULL CHECK (venue IN ('SSE', 'SZSE')),
  day DATE NOT NULL,
  status VARCHAR NOT NULL CHECK (status IN ('prelisting', 'suspension')),
  source VARCHAR NOT NULL,
  method_id VARCHAR NOT NULL,
  available_at TIMESTAMPTZ,
  verified_at TIMESTAMPTZ NOT NULL,
  receipt_id VARCHAR NOT NULL,
  provenance_status VARCHAR NOT NULL,
  lineage JSON NOT NULL,
  PRIMARY KEY (instrument_id, day, source, method_id)
)
"""

CN_INDEX_CONSTITUENT_DDL = """
CREATE TABLE IF NOT EXISTS cn_index_constituent_observations (
  index_code VARCHAR NOT NULL,
  index_name VARCHAR NOT NULL,
  instrument_id VARCHAR NOT NULL,
  venue VARCHAR NOT NULL CHECK (venue IN ('SSE', 'SZSE')),
  day DATE NOT NULL,
  constituent_name VARCHAR NOT NULL,
  source VARCHAR NOT NULL,
  available_at TIMESTAMPTZ,
  receipt_id VARCHAR NOT NULL,
  provenance_status VARCHAR NOT NULL,
  PRIMARY KEY (index_code, instrument_id, day, source)
)
"""

CN_EQUITY_DISTRIBUTION_DDL = """
CREATE TABLE IF NOT EXISTS cn_equity_distribution_observations (
  instrument_id VARCHAR NOT NULL,
  venue VARCHAR NOT NULL CHECK (venue IN ('SSE', 'SZSE')),
  ex_date DATE NOT NULL,
  report_date DATE NOT NULL,
  record_date DATE,
  plan_notice_date DATE,
  vendor_notice_date DATE,
  source VARCHAR NOT NULL,
  native_symbol VARCHAR NOT NULL,
  native_security_id VARCHAR NOT NULL,
  native_organization_id VARCHAR NOT NULL,
  native_status VARCHAR NOT NULL,
  native_plan VARCHAR,
  gross_cash_cny_per_10 DECIMAL(24,10),
  bonus_shares_per_10 DECIMAL(24,10),
  capitalization_shares_per_10 DECIMAL(24,10),
  available_at TIMESTAMPTZ,
  verified_at TIMESTAMPTZ NOT NULL,
  receipt_id VARCHAR NOT NULL,
  provenance_status VARCHAR NOT NULL,
  PRIMARY KEY (source, instrument_id, ex_date, report_date),
  CHECK (gross_cash_cny_per_10 >= 0),
  CHECK (bonus_shares_per_10 >= 0),
  CHECK (capitalization_shares_per_10 >= 0),
  CHECK (coalesce(gross_cash_cny_per_10, 0) > 0
      OR coalesce(bonus_shares_per_10, 0) > 0
      OR coalesce(capitalization_shares_per_10, 0) > 0)
)
"""

CN_ETF_CASH_DISTRIBUTION_DDL = """
CREATE TABLE IF NOT EXISTS cn_etf_cash_distributions (
  instrument_id VARCHAR NOT NULL,
  venue VARCHAR NOT NULL CHECK (venue IN ('SSE', 'SZSE')),
  ex_date DATE NOT NULL,
  record_date DATE NOT NULL,
  payable_date DATE NOT NULL,
  notice_date DATE NOT NULL,
  gross_cash_cny_per_10 DECIMAL(24,12) NOT NULL CHECK (gross_cash_cny_per_10 > 0),
  share_basis VARCHAR NOT NULL CHECK (share_basis IN ('as_held', 'post_conversion')),
  source VARCHAR NOT NULL,
  receipt_id VARCHAR NOT NULL,
  available_at TIMESTAMPTZ,
  verified_at TIMESTAMPTZ NOT NULL,
  provenance_status VARCHAR NOT NULL,
  lineage JSON NOT NULL,
  PRIMARY KEY (source, instrument_id, ex_date)
)
"""

CN_ETF_SHARE_ACTION_DDL = """
CREATE TABLE IF NOT EXISTS cn_etf_share_actions (
  instrument_id VARCHAR NOT NULL,
  venue VARCHAR NOT NULL CHECK (venue IN ('SSE', 'SZSE')),
  action_date DATE NOT NULL,
  record_date DATE,
  ex_date DATE,
  first_trading_date DATE,
  action_type VARCHAR NOT NULL CHECK (action_type IN ('split', 'consolidation', 'initial_conversion')),
  new_shares_per_old_share DECIMAL(24,12) NOT NULL CHECK (new_shares_per_old_share > 0),
  source VARCHAR NOT NULL,
  receipt_id VARCHAR NOT NULL,
  available_at TIMESTAMPTZ,
  verified_at TIMESTAMPTZ NOT NULL,
  provenance_status VARCHAR NOT NULL,
  lineage JSON NOT NULL,
  PRIMARY KEY (source, instrument_id, action_date)
)
"""


def main(path=None):
    con = duckdb.connect(str(path or DB))
    con.execute(DDL["source_receipts"])
    con.execute(VENUE_CALENDAR_DDL)
    con.execute(CN_OPTION_NIGHT_SESSION_RULES_DDL)
    con.execute(US_EARNINGS_DISCLOSURES_DDL)
    con.execute(US_EARNINGS_SCHEDULE_DDL)
    con.execute(US_OPTION_ADJUSTMENTS_DDL)
    con.execute(CN_EQUITY_TRADABILITY_DDL)
    con.execute(CN_INDEX_CONSTITUENT_DDL)
    con.execute(CN_EQUITY_DISTRIBUTION_DDL)
    con.execute(CN_ETF_SHARE_ACTION_DDL)
    con.execute(CN_ETF_CASH_DISTRIBUTION_DDL)

    con.execute("""
CREATE TABLE IF NOT EXISTS instruments (
  underlying TEXT PRIMARY KEY,          -- canonical key every other table joins to
  name TEXT, asset_class TEXT,          -- equity | etf | index | future | fx
  exchange TEXT, currency TEXT, sector TEXT,
  first_seen DATE, last_seen DATE, active BOOLEAN,
  source TEXT, notes TEXT
);""")

    con.execute("""
CREATE TABLE IF NOT EXISTS option_contracts (
  symbol TEXT PRIMARY KEY,              -- OCC local symbol, spaces stripped
  underlying TEXT, expiry DATE, strike DOUBLE, call_put TEXT,
  multiplier INTEGER,                   -- 100 US equity/ETF; 10000 CN index (IO); per-product CN
  exercise_style TEXT,                  -- A american | E european
  settlement TEXT,                      -- physical | cash
  first_seen DATE, last_seen DATE, source TEXT
);""")

    con.execute("""
CREATE TABLE IF NOT EXISTS expiries (
  underlying TEXT, expiry DATE,
  kind TEXT,                            -- monthly | weekly | quarterly
  last_trade DATE, source TEXT,
  PRIMARY KEY (underlying, expiry)
);""")

    con.execute("""
CREATE TABLE IF NOT EXISTS futures_products (   -- CN 品种: SC 原油, MA 甲醇, ...
  product TEXT PRIMARY KEY, exchange TEXT, name TEXT,
  multiplier DOUBLE,                    -- units per lot (SC 1000 桶, MA 10 吨, ...)
  tick DOUBLE,                          -- minimum price move
  margin_rate DOUBLE,                   -- exchange rate; broker adds its own
  currency TEXT, session_note TEXT,     -- day + night session windows
  source TEXT, updated DATE
);""")

    con.execute("""
CREATE TABLE IF NOT EXISTS futures_contracts (  -- individual delivery months actually traded
  symbol TEXT PRIMARY KEY,              -- e.g. SC2612, MA701
  product TEXT, exchange TEXT, delivery TEXT,
  expiry DATE, multiplier DOUBLE, tick DOUBLE, margin_rate DOUBLE,
  observed_margin DOUBLE,               -- margin the broker actually took (from 结算单/fills)
  source TEXT, updated DATE
);""")

    con.execute("""
CREATE TABLE IF NOT EXISTS calendar (   -- trading days / sessions per venue
  venue TEXT, day DATE, is_open BOOLEAN, session TEXT,
  observed BOOLEAN,                     -- TRUE when proven by bars we hold, FALSE when from a calendar feed
  note TEXT,
  PRIMARY KEY (venue, day, session)
);""")

    # Dividends and splits are NOT copied here: the warehouse already owns them for the US
    # universe (yh.dividends 306k rows, yh.splits 7k) and a second copy would violate the
    # no-duplicate rule. Read them as yh.dividends / yh.splits.

    con.execute("""
CREATE TABLE IF NOT EXISTS earnings (   -- per underlying: when it reports
  underlying TEXT, day DATE,
  timing TEXT,                          -- BMO | AMC | NULL when the vendor does not say
  eps_estimate DOUBLE, eps_actual DOUBLE,
  source TEXT, fetched DATE,
  PRIMARY KEY (underlying, day)
);""")

    con.execute("""
CREATE TABLE IF NOT EXISTS equity_events (   -- one row per thing that happened TO a name
  underlying TEXT, day DATE,
  kind TEXT,                             -- earnings | dividend | split | index_add | index_drop
  detail TEXT, source TEXT,
  PRIMARY KEY (underlying, day, kind, detail)
);""")

    con.execute("""
CREATE TABLE IF NOT EXISTS events (     -- the calendar that is not price data
  day DATE,
  kind TEXT,                            -- fomc | macro | election | holiday | expiry | opex
  name TEXT, scope TEXT,                -- US | CN | global
  importance TEXT,                      -- high | medium | low
  detail TEXT, source TEXT, fetched DATE,
  PRIMARY KEY (day, kind, name)
);""")

    con.close()
    print("reference schema ready:", DB)


# Guard added by the data/application split: unguarded, importing this module ran it.
if __name__ == "__main__":
    main()
