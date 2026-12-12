"""Petrolimex retail fuel price history from its press releases (thong-cao-bao-chi).

Each price change has a release "Petrolimex điều chỉnh giá xăng dầu từ HH giờ MM ngày D.M.YYYY"
whose price table is an image; the image is read with Windows OCR (src/bronze/ocr_image.ps1).
PVOIL is not used: its site sits behind a Cloudflare bot challenge.

    python -m src.bronze.crawl_petrolimex_fuel --since 2019-06-01

Writes output/fuel/petrolimex_fuel_prices.csv (one row per release and product, Vùng 1 and
Vùng 2 prices) and petrolimex_rejects.csv for releases whose table could not be read.
HTML and images are cached under output/fuel/petrolimex_cache, so reruns only fetch new releases.
shortcut: OCR needs Windows (WinRT), so this runs on the host, not in the Linux DAG containers;
move to a cross-platform OCR (tesseract) before scheduling it.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import subprocess
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import requests

BASE = "https://www.petrolimex.com.vn"
LIST = BASE + "/ndi/thong-cao-bao-chi{}.html"
OUT = Path("output/fuel")
OCR = Path(__file__).with_name("ocr_image.ps1")
UA = {"User-Agent": "CoffeeLakehouseResearch/1.0 (academic project)"}
DELAY = 1.0  # seconds between requests to petrolimex.com.vn
SLUG = re.compile(r"(?:dieu-chinh|giam|tang|giu-nguyen)-gia-xang-dau-tu-(\d{1,2})-gio(?:-(\d{2}))?(?:-phut)?"
                  r"-ngay-(\d{1,2})-(\d{1,2})-(\d{4})")
PRICE = re.compile(r"^[1-9]\d?[.,]\d{3}$")  # "0,001" (from 0,001S) is not a price
UNITS = {"XANG": "VND/L", "DO": "VND/L", "DAU_HOA": "VND/L"}
REQUIRED = {"XANG_E5_RON92", "DO_0_05S"}


def get(session, url, cache: Path, binary=False):
    """GET with a file cache keyed by URL."""
    path = cache / (hashlib.sha1(url.encode()).hexdigest() + (".bin" if binary else ".html"))
    if not path.exists():
        r = session.get(url, timeout=60)
        r.raise_for_status()
        path.write_bytes(r.content)
        time.sleep(DELAY)
    return path


def release_links(session, cache, since: date, max_pages: int):
    """Price-change releases from the paginated list, newest first, until older than `since`."""
    found = {}
    for page in range(1, max_pages + 1):
        url = LIST.format("" if page == 1 else f"/{page}")
        html = session.get(url, timeout=60).text  # list pages change, never cached
        time.sleep(DELAY)
        hrefs = re.findall(r'href="(/ndi/thong-cao-bao-chi/[^"]+\.html)"', html)
        if not hrefs:
            break
        dates = []
        for href in hrefs:
            m = SLUG.search(href)
            if m:
                hh, mm, d, mo, y = (int(g or 0) for g in m.groups())
                found[href] = datetime(y, mo, d) + timedelta(hours=hh, minutes=mm)  # '24 giờ 00' = next midnight
                dates.append(found[href].date())
        if dates and max(dates) < since:
            break
    return {h: t for h, t in found.items() if t.date() >= since}


def table_image(html: str):
    """First image after 'như sau' / 'mức giá mới': the price table."""
    i = max(html.find("như sau"), html.find("mức giá mới"))
    m = re.search(r'<img[^>]*?src="([^"]+)"', html[i:] if i >= 0 else "")
    return None if not m else ("https:" + m.group(1) if m.group(1).startswith("//") else m.group(1))


def ocr(paths, min_width=0):
    """Run Windows OCR on many images in one PowerShell process; returns {path: lines}."""
    out = {}
    for i in range(0, len(paths), 40):
        chunk = [str(p) for p in paths[i:i + 40]]
        res = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(OCR), "-MinWidth", str(min_width), *chunk],
                             capture_output=True, text=True, encoding="utf-8", check=True)
        for line in res.stdout.splitlines():
            if line.strip().startswith("{"):
                d = json.loads(line)
                out[d["path"]] = d["lines"]
    return out


def product(label: str):
    """Map an OCR'd product label to a code. OCR runs in English, so accents come out garbled."""
    t = label.lower().replace(" ", "")
    if "mazut" in t:
        return None
    if "ron" in t and "92" in t:
        return "XANG_E5_RON92"
    if "ron" in t and "95" in t:
        tail = t.split("95", 1)[1]
        if re.search(r"iii|lll|111|ii1|1ii|3", tail):  # OCR reads III as lll or 111
            return "XANG_RON95_III"
        if re.search(r"-?v|5", tail):
            return "XANG_RON95_V"
        return None
    if re.search(r"di[eé]?[zs]en|zen", t):  # only two diesel grades; small images turn 0,05S into "o,oss"
        return "DO_0_001S" if re.search(r"[0o][0o][1il]", t) else "DO_0_05S"
    if re.search(r"h[oöô]a", t) and "2" in t:
        return "DAU_HOA"
    return None


def parse_table(lines):
    """Group OCR lines into table rows by y, then read label words and the Vùng 1 / Vùng 2 numbers."""
    rows, current = [], []
    for line in sorted(lines, key=lambda l: l["y"]):
        if current and line["y"] - current[0]["y"] > 12:
            rows.append(current)
            current = []
        current.append(line)
    rows.append(current)
    prices = {}
    for row in rows:
        words = sorted((w for line in row for w in line["words"]), key=lambda w: w["x"])
        numbers = [w for w in words if PRICE.match(w["t"])]
        if len(numbers) < 2:
            continue
        label = " ".join(w["t"] for w in words if w["x"] < numbers[0]["x"] and not PRICE.match(w["t"])
                         and not w["t"].lower().startswith(("dbng", "đồng", "dong", "döng")))
        code = product(label)
        if code in REQUIRED and code in prices:  # two rows read as RON92 or DO 0,05S: a grade was misread
            prices[code + "#duplicate"] = prices[code]
        elif code and code not in prices:  # 2025+ tables list E10 and plain RON95 grades: keep the first
            v1, v2 = (int(re.sub(r"\D", "", n["t"])) for n in numbers[:2])
            prices[code] = (label, v1, v2)
    return prices


def valid(prices):
    """Required products present, prices in a plausible retail range, Vùng 2 not below Vùng 1."""
    return (REQUIRED <= prices.keys() and not any(k.endswith("#duplicate") for k in prices)
            and all(5_000 <= v1 <= 60_000 and v1 <= v2 <= v1 * 1.1 for _, v1, v2 in prices.values()))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--since", type=date.fromisoformat, default=date(2019, 6, 1))
    ap.add_argument("--max-pages", type=int, default=80)
    ap.add_argument("--output", type=Path, default=OUT)
    a = ap.parse_args()
    cache = a.output / "petrolimex_cache"
    cache.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    session.headers.update(UA)

    links = release_links(session, cache, a.since, a.max_pages)
    print(f"releases since {a.since}: {len(links)}", flush=True)
    images, rejects = {}, []
    for href, effective in sorted(links.items(), key=lambda kv: kv[1]):
        html = get(session, BASE + href, cache).read_text(encoding="utf-8", errors="replace")
        img = table_image(html)
        if not img:
            rejects.append((effective, href, "", "no table image"))
            continue
        images[href] = (effective, img, get(session, img, cache, binary=True))
    read = ocr([p for _, _, p in images.values()])
    # Upscaling fixes some small old tables but garbles others: retry only the unreadable ones.
    retry = [p for _, _, p in images.values() if not valid(parse_table(read.get(str(p), [])))]
    read.update({k: v for k, v in ocr(retry, min_width=1000).items() if valid(parse_table(v))})

    rows = []
    for href, (effective, img, path) in images.items():
        prices = parse_table(read.get(str(path), []))
        if not valid(prices):
            rejects.append((effective, href, img, f"unreadable table: {sorted(prices)}"))
            continue
        for code, (label, v1, v2) in sorted(prices.items()):
            rows.append({"effective_at": effective.isoformat(sep=" "), "effective_date": effective.date().isoformat(),
                         "product_code": code, "ocr_label": label, "region1_vnd": v1, "region2_vnd": v2,
                         "unit": UNITS[code.split("_")[0] if not code.startswith("DAU_HOA") else "DAU_HOA"],
                         "article_url": BASE + href, "image_url": img,
                         "image_sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
    rows.sort(key=lambda r: (r["effective_at"], r["product_code"]))
    with (a.output / "petrolimex_fuel_prices.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    with (a.output / "petrolimex_rejects.csv").open("w", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows([("effective_at", "article", "image", "reason"), *sorted(rejects)])
    print(f"releases read: {len(images) - sum(1 for r in rejects if r[2])}, rejected: {len(rejects)}, rows: {len(rows)}")


if __name__ == "__main__":
    main()
