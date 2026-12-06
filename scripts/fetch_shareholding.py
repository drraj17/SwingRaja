import gzip
import io
import json
import os
import re
import time
from datetime import datetime, timezone
import pandas as pd
import requests

EOD_PATH = os.path.join("data", "eod_data.json.gz")
OUT_PATH = os.path.join("data", "shareholding.json")
REFRESH_DAYS = 30        # Re-fetch a symbol only after 30 days
MAX_PER_RUN = 350        # Caps requests per run to avoid rate limits
DELAY_SEC = 1.2

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}


def parse_pct(val):
    if pd.isna(val):
        return None
    s = re.sub(r"[^0-9.\-]", "", str(val))
    try:
        return float(s)
    except ValueError:
        return None


def fetch_symbol_sh(session, sym):
    """Fetch quarterly Promoter/FII/DII holdings from Screener.in."""
    for suffix in ("/consolidated/", "/"):
        url = f"https://www.screener.in/company/{sym}{suffix}"
        try:
            r = session.get(url, headers=HEADERS, timeout=20)
            if r.status_code == 429:
                time.sleep(15)
                r = session.get(url, headers=HEADERS, timeout=20)
            if r.status_code != 200:
                continue

            m = re.search(r'<section[^>]*id="shareholding"[^>]*>(.*?)</section>', r.text, re.S | re.I)
            if not m:
                continue
            tables = pd.read_html(io.StringIO(m.group(1)))
            if not tables:
                continue

            df = tables[0]
            if df.shape[1] < 2:
                continue

            qtr_label = str(df.columns[-1]).strip()
            cols = df.columns[1:]

            def extract_row(prefix):
                row = df[df.iloc[:, 0].astype(str).str.strip().str.lower().str.startswith(prefix)]
                if row.empty:
                    return None, None, None
                vals = [parse_pct(row.iloc[0][c]) for c in cols]
                vals = [v for v in vals if v is not None]
                if not vals:
                    return None, None, None
                cur = round(vals[-1], 2)
                qoq = round(vals[-1] - vals[-2], 2) if len(vals) >= 2 else None
                y3 = round(vals[-1] - vals[max(0, len(vals) - 13)], 2) if len(vals) >= 9 else None
                return cur, qoq, y3

            p, pq, p3 = extract_row("promoter")
            f, fq, f3 = extract_row("fii")
            d, dq, d3 = extract_row("dii")
            if p is None and f is None and d is None:
                continue

            # Compact array: [prom, fii, dii, promQoQ, fiiQoQ, diiQoQ, prom3Y, fii3Y, dii3Y, qtr]
            return [p, f, d, pq, fq, dq, p3, f3, d3, qtr_label]
        except Exception:
            continue
    return None


def main():
    if not os.path.exists(EOD_PATH):
        print(f"Missing {EOD_PATH}; run fetch_nse_eod.py first.")
        return

    with gzip.open(EOD_PATH, "rt", encoding="utf-8") as f:
        eod = json.load(f)
    symbols = [s["s"] for s in eod.get("stocks", [])]

    existing = {"map": {}, "ts": {}}
    if os.path.exists(OUT_PATH):
        try:
            with open(OUT_PATH, "r", encoding="utf-8") as f:
                existing = json.load(f)
        except Exception:
            pass

    sh_map = existing.get("map", {})
    ts_map = existing.get("ts", {})
    now = time.time()
    cutoff = now - REFRESH_DAYS * 86400

    todo = [s for s in symbols if ts_map.get(s, 0) < cutoff][:MAX_PER_RUN]
    print(f"Total symbols: {len(symbols)} | Cached: {len(sh_map)} | Fetching this run: {len(todo)}")

    session = requests.Session()
    updated = 0
    for idx, sym in enumerate(todo, 1):
        res = fetch_symbol_sh(session, sym)
        if res:
            sh_map[sym] = res
            updated += 1
        ts_map[sym] = int(now)
        if idx % 25 == 0:
            print(f"Progress {idx}/{len(todo)} (updated {updated})")
        time.sleep(DELAY_SEC)

    os.makedirs("data", exist_ok=True)
    payload = {
        "updatedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "count": len(sh_map),
        "map": sh_map,
        "ts": ts_map,
    }
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, separators=(",", ":"))
    print(f"Saved {len(sh_map)} shareholding records to {OUT_PATH}")


if __name__ == "__main__":
    main()
