"""Capture public quote versions for the ML1 shadow evaluation."""

import argparse
import hashlib
import html
import json
import re
import sqlite3
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from xml.etree import ElementTree

VN = timezone(timedelta(hours=7))
FX_URL = "https://portal.vietcombank.com.vn/Usercontrols/TVPortal.TyGia/pXML.aspx"
FUTURES_URL = "https://giacaphe.com/gia-ca-phe-noi-dia-ngay-{date}/"


def utc_text(stamp):
    if stamp.utcoffset() is None:
        raise ValueError("Timestamp must include a timezone")
    return stamp.astimezone(timezone.utc).isoformat(timespec="microseconds")


def quote(source, series, day, value, unit, source_timestamp, quality):
    number = Decimal(value.replace(",", "").strip())
    if not number.is_finite() or number <= 0:
        raise ValueError(f"Invalid quote for {series}")
    return {
        "source": source, "series": series, "observation_date": day.isoformat(),
        "value": format(number.normalize(), "f"), "unit": unit,
        "source_timestamp": source_timestamp, "source_timezone": "Asia/Ho_Chi_Minh (assumed)",
        "published_at_utc": None, "quality": quality,
    }


def parse_fx(raw):
    root = ElementTree.fromstring(raw)
    stamp = root.findtext("DateTime")
    display = datetime.strptime(stamp, "%m/%d/%Y %I:%M:%S %p")
    usd = root.find("Exrate[@CurrencyCode='USD']")
    return [quote("vietcombank", "USD_VND_SELL", display.date(), usd.attrib["Sell"],
                  "VND/USD", stamp, "BANK_SELL_NOT_MARKET_CLOSE")]


def parse_futures(raw):
    document = raw.decode("utf-8")
    section = re.search(r'<section\b[^>]*id=["\']robusta-london["\'][^>]*>(.*?)</section>', document, re.S)
    if not section:
        raise ValueError("Missing London Robusta section")
    content = section[1]
    stamp = re.search(r"Cập nhật:\s*(\d{2}/\d{2}/\d{4})", content)[1]
    observed = datetime.strptime(stamp, "%d/%m/%Y").date()
    results = []
    for row in re.findall(r"<tr\b[^>]*>(.*?)</tr>", content, re.S):
        cells = re.findall(r"<td\b[^>]*>(.*?)</td>", row, re.S)
        if len(cells) < 2:
            continue
        contract, price = [html.unescape(re.sub(r"<[^>]+>", "", cell)).strip() for cell in cells[:2]]
        if not re.fullmatch(r"(?:0[1-9]|1[0-2])/\d{2}", contract):
            continue
        maturity = datetime.strptime(contract, "%m/%y").strftime("%Y-%m")
        results.append(quote("giacaphe", f"ICE_RC_{maturity}_LAST", observed, price, "USD/tonne",
                             stamp, "REPORTED_DATE_SESSION_AND_CLOSE_UNVERIFIED"))
    if not results or len({row["series"] for row in results}) != len(results):
        raise ValueError("Missing or duplicate London contract rows")
    return results


def initialize(db):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS payloads (
            sha256 TEXT PRIMARY KEY, source_url TEXT NOT NULL, content BLOB NOT NULL
        );
        CREATE TABLE IF NOT EXISTS quote_versions (
            version TEXT PRIMARY KEY, source TEXT NOT NULL, series TEXT NOT NULL,
            observation_date TEXT NOT NULL, value TEXT NOT NULL, unit TEXT NOT NULL,
            source_timestamp TEXT, source_timezone TEXT, published_at_utc TEXT,
            quality TEXT NOT NULL, first_seen_at_utc TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS quote_events (
            source TEXT NOT NULL, series TEXT NOT NULL, observation_date TEXT NOT NULL,
            seen_at_utc TEXT NOT NULL, version TEXT NOT NULL REFERENCES quote_versions(version),
            payload_sha256 TEXT NOT NULL REFERENCES payloads(sha256),
            PRIMARY KEY (source, series, observation_date, seen_at_utc)
        );
    """)


def capture(db, rows, raw, url, received):
    seen = utc_text(received)
    payload = hashlib.sha256(raw).hexdigest()
    events = versions = 0
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("INSERT OR IGNORE INTO payloads VALUES (?, ?, ?)", (payload, url, raw))
        for row in rows:
            if date.fromisoformat(row["observation_date"]) > received.astimezone(VN).date():
                raise ValueError("Source observation date is in the future")
            key = (row["source"], row["series"], row["observation_date"])
            # Source display times are evidence of what the page says, not a version ID.
            identity = [*key, row["value"], row["unit"], row["published_at_utc"]]
            version = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
            prior = db.execute("""
                SELECT version, seen_at_utc FROM quote_events
                WHERE source=? AND series=? AND observation_date=? ORDER BY seen_at_utc DESC LIMIT 1
            """, key).fetchone()
            if prior and prior[0] == version:
                continue
            if prior and prior[1] >= seen:
                raise ValueError("Out-of-order or conflicting capture for one observation")
            versions += db.execute("""
                INSERT OR IGNORE INTO quote_versions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (version, *key, row["value"], row["unit"], row["source_timestamp"],
                  row["source_timezone"], row["published_at_utc"], row["quality"], seen)).rowcount
            db.execute("INSERT INTO quote_events VALUES (?, ?, ?, ?, ?, ?)", (*key, seen, version, payload))
            events += 1
    return versions, events


def as_of(db, source, series, origin, max_age_days=7):
    stamp = utc_text(origin)
    local_day = origin.astimezone(VN).date()
    db.row_factory = sqlite3.Row
    row = db.execute("""
        SELECT v.*, e.seen_at_utc AS version_observed_at_utc, e.payload_sha256, p.source_url
        FROM quote_events e JOIN quote_versions v ON e.version=v.version
        JOIN payloads p ON p.sha256=e.payload_sha256
        WHERE e.source=? AND e.series=? AND e.seen_at_utc<=?
          AND (v.published_at_utc IS NULL OR v.published_at_utc<=?)
          AND e.observation_date BETWEEN ? AND ?
        ORDER BY e.observation_date DESC, e.seen_at_utc DESC LIMIT 1
    """, (source, series, stamp, stamp, (local_day - timedelta(days=max_age_days)).isoformat(),
          local_day.isoformat())).fetchone()
    return dict(row) if row else None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    collect = commands.add_parser("collect")
    collect.add_argument("--source", choices=("all", "futures", "fx"), default="all")
    query = commands.add_parser("as-of")
    query.add_argument("--source", required=True)
    query.add_argument("--series", required=True)
    query.add_argument("--origin", type=datetime.fromisoformat, required=True)
    args = parser.parse_args()
    if args.command == "as-of":
        with closing(sqlite3.connect(f"{args.db.resolve().as_uri()}?mode=ro", uri=True)) as db:
            result = as_of(db, args.source, args.series, args.origin)
        if result:
            for field in ("first_seen_at_utc", "version_observed_at_utc"):
                result[field.replace("_utc", "_vn")] = datetime.fromisoformat(result[field]).astimezone(VN).isoformat()
        print(json.dumps(result, ensure_ascii=True, indent=2))
        return

    import requests

    args.db.parent.mkdir(parents=True, exist_ok=True)
    today = datetime.now(VN).date().isoformat()
    sources = {"futures": (FUTURES_URL.format(date=today), parse_futures), "fx": (FX_URL, parse_fx)}
    failures = []
    with closing(sqlite3.connect(args.db)) as db:
        initialize(db)
        for name, (url, parse) in sources.items():
            if args.source not in ("all", name):
                continue
            try:
                response = requests.get(url, timeout=20)
                received = datetime.now(timezone.utc)
                response.raise_for_status()
                versions, events = capture(db, parse(response.content), response.content, response.url, received)
                print(f"{name}: captured {utc_text(received)}, new_versions={versions}, change_events={events}")
            except (requests.RequestException, ValueError, TypeError, KeyError, AttributeError, IndexError,
                    ArithmeticError, ElementTree.ParseError) as exc:
                failures.append(name)
                print(f"{name}: capture failed ({exc})")
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
