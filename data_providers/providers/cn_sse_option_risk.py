"""Parse the Shanghai Stock Exchange's dated option risk reports."""

import csv
from datetime import date
from decimal import Decimal
from io import StringIO
import json
import re

SOURCE = "sse_official_option_risk_export"
JSON_SOURCE = "sse_official_option_risk_json"
JSON_QUERY = "SSE_ZQPZ_YSP_GGQQZSXT_YSHQ_QQFXZB_DATE_L"
_HEADER = ("日期", "合约编码", "交易代码", "合约简称", "Delta", "Theta", "Gamma", "Vega", "Rho")
_TRADING_CODE = re.compile(r"(?P<underlying>[0-9]{6})[CP][0-9]{4}[A-Z][0-9]{5}")
_CONTRACT = re.compile(r"[0-9]{8}")
_NUMBER = re.compile(r"[+-]?[0-9]{1,12}(?:\.[0-9]{1,8})?")
_JSON_GREEKS = ("DELTA_VALUE", "THETA_VALUE", "GAMMA_VALUE", "VEGA_VALUE", "RHO_VALUE")


def _risk_row(fields, day, source, receipt_id, contracts, *, native_iv=None):
    native_day, contract, trading_code, name, *greeks = [value.strip() for value in fields]
    match = _TRADING_CODE.fullmatch(trading_code)
    if (native_day != day.isoformat() or not _CONTRACT.fullmatch(contract)
            or not match or not name or contract in contracts):
        raise ValueError(f"Invalid SSE option risk identity: {contract} on {native_day}")
    if any(not _NUMBER.fullmatch(value) for value in greeks):
        raise ValueError(f"Invalid SSE option risk Greek: {contract}")
    contracts.add(contract)
    return ("SSE", match["underlying"], contract, trading_code, name, day, source,
            *map(Decimal, greeks), receipt_id, None, native_iv)


def parse_export(raw: bytes, day: date, receipt_id: str) -> list[tuple]:
    """Preserve exchange values and identifiers in the canonical insert order."""
    if not receipt_id:
        raise ValueError("A source receipt is required")
    rows = csv.reader(StringIO(raw.decode("utf-8-sig"), newline=""), strict=True)
    if tuple(next(rows, ())) != _HEADER:
        raise ValueError("Unexpected SSE option risk export header")
    staged = []
    contracts = set()
    for fields in rows:
        if len(fields) == len(_HEADER) + 1 and not fields[-1].strip():
            fields = fields[:-1]
        if len(fields) != len(_HEADER):
            raise ValueError("Unexpected SSE option risk export row")
        staged.append(_risk_row(fields, day, SOURCE, receipt_id, contracts))
    if not staged:
        raise ValueError("Empty SSE option risk export")
    return staged


def parse_json_report(raw: bytes, day: date, receipt_id: str) -> list[tuple]:
    """Retain native IV, including zero, without applying a selection model."""
    payload = json.loads(raw)
    if not receipt_id or not isinstance(payload, dict) or payload.get("sqlId") != JSON_QUERY:
        raise ValueError("Unexpected SSE option risk report")
    rows = payload.get("result")
    if not isinstance(rows, list) or not rows:
        raise ValueError("Empty SSE option risk report")
    staged = []
    contracts = set()
    fields = ("TRADE_DATE", "SECURITY_ID", "CONTRACT_ID", "CONTRACT_SYMBOL", *_JSON_GREEKS)
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Unexpected SSE option risk row")
        values = [row.get(key) for key in fields]
        iv = row.get("IMPLC_VOLATLTY")
        if any(not isinstance(value, str) for value in values) or not isinstance(iv, str):
            raise ValueError("Missing native SSE option risk field")
        if not _NUMBER.fullmatch(iv.strip()):
            raise ValueError("Invalid native SSE option IV")
        staged.append(_risk_row(values, day, JSON_SOURCE, receipt_id, contracts, native_iv=Decimal(iv)))
    return staged
