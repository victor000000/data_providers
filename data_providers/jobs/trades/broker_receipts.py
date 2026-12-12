"""Keep broker combo summaries as raw receipts, separate from their economic legs."""
import dataclasses
import hashlib
import json
from datetime import UTC

from data_providers.data.schema import broker_snapshots
from data_providers.runtime import ROOT


def save_ibkr(fills, positions, stamp):
    root = ROOT / "var" / "raw" / "broker_receipts"
    root.mkdir(parents=True, exist_ok=True)
    payload = {
        "captured_utc": stamp,
        "executions": [{"execution": dataclasses.asdict(f.execution),
                        "contract": dataclasses.asdict(f.contract),
                        "commission_report": dataclasses.asdict(f.commissionReport)
                        if f.commissionReport is not None else None} for f in fills],
        "positions": [{"account": p.account, "contract": dataclasses.asdict(p.contract),
                       "qty": float(p.position), "avg_cost": float(p.avgCost)}
                      for p in positions],
    }
    path = root / f"ibkr_{stamp:%Y%m%dT%H%M%S%f}.json"
    path.write_text(json.dumps(payload, default=str, indent=2))
    return path


def store_ibkr_snapshot(con, path, stamp, account, positions):
    raw = path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    broker_snapshots.ensure(con)
    con.execute("""INSERT INTO broker_snapshot_receipts
        (receipt_sha256, account, broker, source, filename, ingested_at,
         omitted_means_flat, position_scope, raw_content)
        VALUES (?, ?, 'IBKR', 'ibkr_tws_positions', ?, ?, false, ?, ?)
        ON CONFLICT DO NOTHING""",
        [digest, account, path.name, stamp.replace(tzinfo=UTC),
         'all returned contracts in raw receipt, nonzero options in keyed positions', raw])
    options = [r for r in positions if r[3] in ('OPT', 'FOP', 'FUT_OPT')
               and r[4] and r[5] is not None and r[6] is not None and r[7] in ('C', 'P')]
    if options:
        con.executemany("""INSERT INTO broker_snapshot_positions VALUES (?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT DO NOTHING""", [[digest, r[1], 'IBKR', *r[2:]] for r in options])
    return options
