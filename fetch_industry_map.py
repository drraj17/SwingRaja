#!/usr/bin/env python3
"""Builds data/industry.json: SYMBOL -> [macro, sector, industry, basic industry]
(NSE Indices 4-level classification: 12 macro sectors / 22 sectors / 59 industries / 197 basic industries).

Incremental and polite: keeps what it already has, fetches only symbols that are missing (up to
IND_MAX_PER_RUN per run, so the full map fills in over a few daily runs), and never fails the workflow.
Source: NSE quote page data (industryInfo). NOTE: this reads NSE's website API, which is unofficial and can
change or block cloud IPs - if it stops working the app simply keeps the sector level.
"""
import gzip
import json
import os
import time
import urllib.parse
from datetime import datetime, timezone

import requests

DATA_GZ = "data/eod_data.json.gz"
OUT = "data/industry.json"
MAX_PER_RUN = int(os.environ.get("IND_MAX_PER_RUN", "700"))
DELAY = float(os.environ.get("IND_DELAY", "0.35"))
MISS_RETRY_DAYS = 30
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
}


def new_session():
    s = requests.Session()
    s.headers.update(HEADERS)
    s.get("https://www.nseindia.com", timeout=20)  # sets the cookies the API needs
    return s


def fetch_one(sess, sym):
    r = sess.get(
        "https://www.nseindia.com/api/quote-equity",
        params={"symbol": sym},
        headers={"Referer": "https://www.nseindia.com/get-quotes/equity?symbol=" + urllib.parse.quote(sym)},
        timeout=20,
    )
    if r.status_code != 200:
        raise RuntimeError(f"HTTP {r.status_code}")
    info = (r.json() or {}).get("industryInfo") or {}
    vals = [str(info.get(k) or "").strip() for k in ("macro", "sector", "industry", "basicIndustry")]
    return vals if all(vals) else None


def save(mp, miss):
    os.makedirs("data", exist_ok=True)
    payload = {"v": 1, "updated": datetime.now(timezone.utc).strftime("%Y-%m-%d"), "map": mp, "miss": miss}
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(payload, f, separators=(",", ":"), ensure_ascii=False)


def main():
    with gzip.open(DATA_GZ, "rt", encoding="utf-8") as f:
        symbols = [s["s"] for s in json.load(f).get("stocks", [])]
    mp, miss = {}, {}
    if os.path.exists(OUT):
        try:
            with open(OUT, encoding="utf-8") as f:
                old = json.load(f)
            mp, miss = old.get("map", {}), old.get("miss", {})
        except Exception:
            pass
    today = datetime.now(timezone.utc).date()

    def recently_missed(sym):
        d = miss.get(sym)
        try:
            return d is not None and (today - datetime.strptime(d, "%Y-%m-%d").date()).days < MISS_RETRY_DAYS
        except Exception:
            return False

    todo = [s for s in symbols if s not in mp and not recently_missed(s)][:MAX_PER_RUN]
    print(f"{len(symbols)} symbols | {len(mp)} mapped | {len(todo)} to fetch this run")
    if not todo:
        save(mp, miss)
        return
    try:
        sess = new_session()
    except Exception as e:
        print("Could not open an NSE session:", e)
        return

    fails_in_row = fetched = 0
    for i, sym in enumerate(todo):
        try:
            vals = fetch_one(sess, sym)
            if vals:
                mp[sym] = vals
                miss.pop(sym, None)
                fetched += 1
            else:
                miss[sym] = str(today)
            fails_in_row = 0
        except Exception as e:
            fails_in_row += 1
            if fails_in_row >= 8:
                print("Too many consecutive errors, stopping early:", e)
                break
            try:
                sess = new_session()
            except Exception:
                pass
        time.sleep(DELAY)
        if (i + 1) % 100 == 0:
            save(mp, miss)
            print(f"  ...{i + 1}/{len(todo)}")
    save(mp, miss)
    print(f"Done: +{fetched} mapped, {len(mp)} total, {len(miss)} without classification")


if __name__ == "__main__":
    main()
