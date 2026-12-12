"""Merge and atomically publish validated daily-price CSV rows."""
import math
import os
import tempfile
import pandas as pd


def rewrite_validated(path, df, factor, min_price):
    """Validate a complete replacement before atomically publishing it."""
    scalar = not hasattr(factor, "get")
    factors = [float(factor) if scalar else float(factor.get(idx,1.0)) for idx in df.index]
    if not all(math.isfinite(k) and k>0 for k in factors):
        raise ValueError("Incomplete adjusted history; existing CSV retained")
    lines = []
    for (idx, r), k in zip(df.iterrows(), factors):
        o, h, l, c = r["Open"], r["High"], r["Low"], r["Close"]
        if not all(math.isfinite(v) for v in (o,h,l,c)):
            continue
        v = 0 if pd.isna(r["Volume"]) else int(r["Volume"])
        if min(o*k, h*k, l*k, c*k) < min_price:
            continue
        lines.append(f"{idx.strftime('%d%m%Y')},{o*k:.4f},{h*k:.4f},"
                     f"{l*k:.4f},{c*k:.4f},{v}\n")
    if not lines:
        raise ValueError("No usable replacement bars; existing CSV retained")
    if os.path.exists(path):
        with open(path, encoding="ascii") as saved:
            old_dates = {line.split(",")[0] for line in saved
                         if len(line.split(",")[0])==8 and line.split(",")[0].isdigit()}
        if old_dates - {line.split(",")[0] for line in lines}:
            raise ValueError("Replacement loses stored dates; existing CSV retained")
    _replace(path, lines)


def merge_missing_rows(path, rows):
    """Insert validated bars by date, preserving the bytes of existing rows."""
    pending = {}
    for day, opening, high, low, close, volume in rows:
        pending[day] = f"{day},{opening:.4f},{high:.4f},{low:.4f},{close:.4f},{volume}\n"
    if not pending:
        return 0
    try:
        with open(path, encoding="ascii", newline="") as saved:
            lines = saved.readlines()
    except FileNotFoundError:
        lines = []
    dates = [line.split(",", 1)[0] for line in lines]
    for day in dates:
        pending.pop(day, None)
    if not pending:
        return 0
    if any(len(day) != 8 or not day.isascii() or not day.isdigit() for day in dates):
        raise ValueError("Invalid existing bar date; existing CSV retained")
    pairs = zip(dates, lines)
    combined = sorted([*pairs, *pending.items()], key=lambda pair: pair[0][4:] + pair[0][2:4] + pair[0][:2])
    replacement = [line if line.endswith(("\n", "\r")) else line + "\n" for _, line in combined]
    _replace(path, replacement)
    return len(pending)


def _replace(path, lines):
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(os.path.abspath(path)), prefix=".refresh-")
    try:
        with os.fdopen(fd, "w", encoding="ascii", newline="") as fh:
            os.fchmod(fh.fileno(), os.stat(path).st_mode & 0o777 if os.path.exists(path) else 0o644)
            fh.writelines(lines)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp): os.unlink(tmp)

