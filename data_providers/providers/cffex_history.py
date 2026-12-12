"""Parse original CFFEX daily reports without transport or store mutation."""
import csv
from datetime import date
from decimal import Decimal
from io import StringIO
import re
from xml.etree import ElementTree


SOURCE = "cffex_official_daily"
FUTURE = re.compile(r"(IF|IH|IC|IM|T|TF|TS|TL)\d{2}(?:0[1-9]|1[0-2])")
OPTION = re.compile(r"(?:HO|IO|MO)\d{2}(?:0[1-9]|1[0-2])-[CP]-\d+(?:\.\d+)?")
FIELDS = ("今开盘", "最高价", "最低价", "今收盘", "今结算", "成交量", "持仓量")
XML_FIELDS = ("openprice", "highestprice", "lowestprice", "closeprice",
              "settlementprice", "volume", "openinterest")


def number(value):
    if value is None:
        return None
    text = str(value).strip().replace(",", "")
    if text.lower() in {"", "-", "--", "null"}:
        return None
    value = Decimal(text)
    if not value.is_finite():
        raise ValueError("Non-finite CFFEX daily value")
    return float(value)


def records(content, day):
    if content.removeprefix(b"\xef\xbb\xbf").lstrip().startswith(b"<"):
        root = ElementTree.fromstring(content)
        if root.tag != "dailydatas":
            raise ValueError("Expected a CFFEX daily XML report")
        for entry in root:
            fields = {node.tag: node.text for node in entry}
            if fields.get("tradingday") != day.strftime("%Y%m%d"):
                raise ValueError("CFFEX XML trading day mismatch")
            yield {"合约代码": fields["instrumentid"],
                   **{name: fields[key] for name, key in zip(FIELDS, XML_FIELDS)}}
        return
    encoding = "utf-8-sig" if content.startswith(b"\xef\xbb\xbf") else "gb18030"
    reader = csv.DictReader(StringIO(content.decode(encoding)))
    if not {"合约代码", *FIELDS}.issubset(reader.fieldnames or ()):
        raise ValueError("Expected CFFEX daily CSV columns")
    yield from reader


def futures_daily(content, day):
    """Return native twelve-column futures rows for one explicitly dated report."""
    day = date.fromisoformat(str(day))
    result = []
    seen = set()
    for record in records(content, day):
        contract = record["合约代码"].strip()
        if contract in {"小计", "合计"} or OPTION.fullmatch(contract):
            continue
        match = FUTURE.fullmatch(contract)
        if match is None or contract in seen:
            raise ValueError(f"Invalid or duplicated CFFEX futures contract {contract!r}")
        seen.add(contract)
        o, h, low, close, settle, volume, oi = (number(record[key]) for key in FIELDS)
        if settle is None or settle <= 0 or volume is None or oi is None:
            raise ValueError(f"Missing CFFEX futures values for {contract}")
        if volume < 0 or oi < 0 or not volume.is_integer() or not oi.is_integer():
            raise ValueError(f"Invalid CFFEX contract counts for {contract}")
        if h is not None and low is not None and h < low:
            raise ValueError(f"Invalid CFFEX price range for {contract}")
        result.append(("CFFEX", match[1], contract, day, o, h, low, close,
                       settle, volume, oi, SOURCE))
    if not result:
        raise ValueError("CFFEX daily report has no actual futures contracts")
    return result
