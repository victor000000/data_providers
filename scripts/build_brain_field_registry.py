"""Consolidate release-pinned BRAIN audits into a scoped field and method registry."""
import argparse
import json
from pathlib import Path
import tempfile

import duckdb

from data_providers.jobs.audit.brain_inventory import verify_catalog
from data_providers.lake import digest, exact_mismatch, literal


# These methods pass through source values.
NATIVE_METHODS = {
    "source_native_daily_v1",
    "source_native_option_daily_v1",
    "alpaca_sip_native_daily_vwap_v1",
    "massive_grouped_unadjusted_daily_vwap_v1",
}


EXACT_LOCAL_METHODS = {
    "baostock_daily_turnover_per_share_v1",
    "baostock_exchange_reference_close_simple_return_v1",
    "cn_implemented_cash_dividend_per_share_v1",
    "exchange_reported_etf_option_right_totals_v1",
    "futu_cn_etf_daily_turnover_per_share_v1",
    "put_call_open_interest_ratio_complete_listed_chain_v1",
    "sec_primary_filing_depositary_shares_at_reported_date_v1",
    "sec_primary_filing_listed_class_shares_at_context_date_v1",
    "sina_daily_turnover_per_share_v1",
    "ssga_published_fund_shares_outstanding_on_reported_date_v1",
    "stockanalysis_dated_equity_cap_usd_millions_v1",
    "theta_oi_total_complete_dated_massive_listed_chain_v1",
    "trailing_20_cn_etf_futu_share_volume_v1",
    "trailing_20_cn_sessions_inclusive_v1",
    "trailing_20_cn_sessions_sina_share_volume_v1",
    "trailing_20_etf_option_sessions_inclusive_v1",
    "trailing_20_us_sessions_inclusive_v1",
}


def read_audit(folder, catalog, release):
    report_path = folder / "report.json"
    report = json.loads(report_path.read_text())
    if (report["status"] != "verified_bounded_sample"
            or report["source_release"] != release
            or report["catalog_manifest_sha256"] != digest(catalog / "manifest.json")):
        raise ValueError(f"Audit does not match the catalog and release: {folder}")
    for name, expected in report["sha256"].items():
        path = (folder / name).resolve()
        if not path.is_relative_to(folder) or digest(path) != expected:
            raise ValueError(f"Audit artifact checksum mismatch: {path}")
    return report


def add_audit(con, folder, report):
    fields = f"SELECT * FROM read_parquet({literal(folder / 'fields.parquet')})"
    if exact_mismatch(con, "SELECT * FROM fields", fields):
        raise ValueError(f"Audit field inventory differs: {folder}")
    mapping = f"read_parquet({literal(folder / 'mapping.parquet')})"
    if con.execute(f"SELECT count(*), count(DISTINCT field_key) FROM {mapping}").fetchone() != (15225, 15225):
        raise ValueError(f"Audit mapping is incomplete: {folder}")
    if con.execute(f"SELECT count(*) FROM {mapping} ANTI JOIN fields USING (field_key)").fetchone()[0]:
        raise ValueError(f"Unexpected field keys: {folder}")
    con.execute(f"INSERT INTO decisions SELECT ?, * FROM {mapping}", [str(folder)])
    for table in ("sample_values", "option_sample_values"):
        if f"{table}.parquet" not in report["sha256"]:
            continue
        samples = f"read_parquet({literal(folder / (table + '.parquet'))})"
        con.execute(f"""
            INSERT INTO variants
            SELECT s.field_key, ?, ?, s.source, s.dataset, s.method_version, s.units,
                   s.price_convention,
                   CASE WHEN s.method_version IN (SELECT unnest(?::VARCHAR[]))
                        OR (s.method_version = 'exchange_reported_etf_option_right_totals_v1'
                            AND s.field_key IN ('option:option6:opt6_cvolu','option:option6:opt6_pvolu',
                                                'option:option6:opt6_ioc','option:option6:opt6_poi'))
                        THEN 'observed'
                        WHEN s.method_version IN (SELECT unnest(?::VARCHAR[]))
                        THEN 'derived_exact' ELSE 'unclassified_sample' END,
                   count(*), min(session_date), max(session_date), list(DISTINCT symbol ORDER BY symbol),
                   count(available_at), min(available_at), ?, ?, m.source_column, m.dependencies_json
            FROM {samples} s
            JOIN {mapping} m USING (field_key)
            WHERE s.value IS NOT NULL
            GROUP BY ALL
        """ if table == "sample_values" else f"""
            INSERT INTO variants
            SELECT s.field_key, ?, ?, s.source, 'us_option_bars', s.method_version, s.units,
                   m.price_convention,
                   CASE WHEN s.method_version IN (SELECT unnest(?::VARCHAR[]))
                        THEN 'observed'
                        WHEN s.method_version IN (SELECT unnest(?::VARCHAR[]))
                        THEN 'derived_exact' ELSE 'unclassified_sample' END,
                   count(*), min(session_date), max(session_date), list(DISTINCT underlying ORDER BY underlying),
                   count(available_at), min(available_at), ?, ?, m.source_column, m.dependencies_json
            FROM {samples} s JOIN {mapping} m USING (field_key)
            WHERE s.value IS NOT NULL
            GROUP BY ALL
        """, [report["market"], report["source_release"], sorted(NATIVE_METHODS), sorted(EXACT_LOCAL_METHODS),
                 str(folder), table])
        expected = con.execute(f"SELECT count(value) FROM {samples}").fetchone()[0]
        actual = con.execute(
            "SELECT coalesce(sum(sample_rows),0) FROM variants WHERE audit_folder=? AND sample_table=?",
            [str(folder), table]).fetchone()[0]
        if actual != expected:
            raise ValueError(f"Sample coverage differs for {folder}/{table}: {actual} vs {expected}")


def build(catalog, release, audits, destination):
    catalog, manifest = verify_catalog(catalog)
    if manifest["scope"] != ["USA", "CHN"] or manifest["field_keys"] != 15225:
        raise ValueError("Expected the US/CN requirements dictionary")
    if len(set(audits)) != len(audits) or destination.exists():
        raise ValueError("Audit folders must be distinct and the output must be new")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as temp, duckdb.connect() as con:
        con.execute("SET TimeZone='UTC'")
        output = Path(temp) / "registry"
        output.mkdir()
        con.execute("CREATE TABLE fields AS SELECT * FROM read_parquet(?)", [str(catalog / "fields.parquet")])
        con.execute("""CREATE TABLE decisions(
            audit_folder VARCHAR, field_key VARCHAR, status VARCHAR, dataset VARCHAR,
            source_column VARCHAR, units VARCHAR, price_convention VARCHAR, method_version VARCHAR,
            dependencies_json JSON, equivalence VARCHAR, next_action VARCHAR)""")
        con.execute("""CREATE TABLE variants(
            field_key VARCHAR, market VARCHAR, source_release VARCHAR, source VARCHAR, dataset VARCHAR,
            method_version VARCHAR, units VARCHAR, price_convention VARCHAR, implementation_status VARCHAR,
            sample_rows BIGINT, first_session DATE, last_session DATE, sample_symbols VARCHAR[],
            known_availability_rows BIGINT, earliest_known_availability TIMESTAMPTZ,
            audit_folder VARCHAR, sample_table VARCHAR, source_column VARCHAR, dependencies_json JSON)""")
        for folder in audits:
            add_audit(con, folder, read_audit(folder, catalog, release))
        con.execute("""
            CREATE TABLE registry AS
            WITH sample_status AS (
                SELECT field_key, list(DISTINCT implementation_status ORDER BY implementation_status) statuses
                FROM variants GROUP BY field_key
            ), decision AS (
                SELECT field_key, bool_or(status='ambiguous_definition') ambiguous,
                       list(DISTINCT next_action ORDER BY next_action) actions
                FROM decisions GROUP BY field_key
            )
            SELECT f.*, coalesce(s.statuses,
                CASE WHEN d.ambiguous THEN ['ambiguous_definition'] ELSE ['metadata_only'] END
            ) AS implementation_statuses,
            'unverified' AS brain_equivalence, 'data_providers' AS gap_owner, d.actions AS next_actions
            FROM fields f JOIN decision d USING (field_key) LEFT JOIN sample_status s USING (field_key)
        """)
        if exact_mismatch(con, "SELECT field_key FROM fields", "SELECT field_key FROM registry"):
            raise ValueError("Incomplete registry field keyset")
        for table in ("registry", "variants", "decisions"):
            path = output / (table + ".parquet")
            con.execute(f"COPY (SELECT * FROM {table} ORDER BY ALL) TO {literal(path)} (FORMAT PARQUET)")
            if exact_mismatch(con, f"SELECT * FROM {table}", f"SELECT * FROM read_parquet({literal(path)})"):
                raise ValueError(f"Parquet readback differs: {table}")
        fields_with_values, variant_rows, sample_rows = con.execute(
            "SELECT count(DISTINCT field_key),count(*),sum(sample_rows) FROM variants").fetchone()
        report = {
            "source_release": release, "field_keys": 15225, "fields_with_sample_values": fields_with_values,
            "variant_rows": variant_rows, "sample_rows_across_audits": sample_rows,
            "catalog_manifest_sha256": digest(catalog / "manifest.json"),
            "audits": {str(folder): digest(folder / "report.json") for folder in audits},
            "sha256": {file.name: digest(file) for file in output.iterdir()},
            "scope": "Bounded sample coverage. Derived exact refers to the local method only.",
            "registry_builder_sha256": digest(Path(__file__)),
            "audit_engine_sha256": digest(Path(__file__).resolve().parents[1] /
                                          "data_providers/jobs/audit/brain_inventory.py"),
            "brain_equivalence_verified": False, "exact_readback_differences": [0, 0],
        }
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        output.rename(destination)
        return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=Path, required=True)
    parser.add_argument("--release", required=True)
    parser.add_argument("--audit", type=Path, action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(build(args.catalog, args.release, [p.resolve() for p in args.audit], args.output), indent=2))
