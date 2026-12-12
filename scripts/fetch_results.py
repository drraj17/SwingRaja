#!/usr/bin/env python3
"""
Swing Raja — NSE Financial Results & Upcoming Calendar Fetcher
==============================================================
Generates data/results.json for Swing Raja:
  - Upcoming results calendar (next 45 days) from NSE event-calendar API
  - Recently announced result dates from NSE corporates-financial-results API
  - Quarterly & Annual financials from Screener.in (consolidated -> standalone fallback)

Quarterly array schema (`q`):
  [0]  sales     (Rs Cr)
  [1]  sQ        Sales QoQ %
  [2]  sY        Sales YoY %
  [3]  opm       OPM % (latest quarter)
  [4]  opmP      OPM % (previous quarter)
  [5]  np        Net Profit (Rs Cr)
  [6]  npQ       Net Profit QoQ %
  [7]  npY       Net Profit YoY %
  [8]  eps       EPS (Rs)
  [9]  epsQ      EPS QoQ %
  [10] epsY      EPS YoY %
  [11] ebitdaY   Operating Profit / EBITDA YoY %  (used for Result Grade)
  [12] npPY      Same-quarter year-ago Net Profit in Rs Cr (used for Turnaround / Trash Grade)

Annual array schema (`a`):
  [0] sales, [1] sY, [2] opm, [3] opmP, [4] np, [5] npY, [6] eps, [7] epsY

Dependencies:
  pip install requests   (uses Python stdlib html.parser — no BeautifulSoup required)
"""

import gzip
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from urllib.parse import quote

import requests

# ================= CONFIGURATION =================
EOD_GZ_PATH = os.path.join("data", "eod_data.json.gz")
EOD_JSON_PATH = os.path.join("data", "eod_data.json")
OUT_PATH = os.path.join("data", "results.json")

# Per-run Screener fetch budget (keeps GitHub Actions fast & polite to Screener.in)
MAX_FETCH_PER_RUN = int(os.environ.get("RESULTS_MAX_FETCH", "350"))
STALE_DAYS = int(os.environ.get("RESULTS_STALE_DAYS", "30"))
WORKERS = int(os.environ.get("RESULTS_WORKERS", "4"))
REQUEST_DELAY = float(os.environ.get("RESULTS_DELAY", "0.35"))
FORCE_REFRESH = os.environ.get("RESULTS_FORCE", "0") == "1"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/128.0.0.0 Safari/537.36"
)


# ================= STDLIB HTML TABLE PARSER =================
class ScreenerSectionTableParser(HTMLParser):
    """Extracts the first table inside <section id="quarters"> and <section id="profit-loss">."""

    def __init__(self, target_ids=("quarters", "profit-loss")):
        super().__init__()
        self.target_ids = set(target_ids)
        self.tables = {}  # section_id -> {"headers": [...], "rows": {label: [...]}}
        self._sec_id = None
        self._sec_depth = 0
        self._in_table = False
        self._table_done = set()
        self._in_thead = False
        self._in_tbody = False
        self._in_tr = False
        self._in_cell = False
        self._cell_buf = []
        self._cur_row = []

    def handle_starttag(self, tag, attrs):
        t = tag.lower()
        attr_map = dict(attrs)
        if t == "section":
            if self._sec_id is not None:
                self._sec_depth += 1
            else:
                sid = attr_map.get("id", "")
                if sid in self.target_ids and sid not in self._table_done:
                    self._sec_id = sid
                    self._sec_depth = 1
                    self.tables[sid] = {"headers": [], "rows": {}}
            return
        if self._sec_id is None:
            return
        if t == "table" and not self._in_table and self._sec_id not in self._table_done:
            self._in_table = True
        elif self._in_table:
            if t == "thead":
                self._in_thead = True
            elif t == "tbody":
                self._in_tbody = True
            elif t == "tr":
                self._in_tr = True
                self._cur_row = []
            elif t in ("th", "td") and self._in_tr:
                self._in_cell = True
                self._cell_buf = []

    def handle_endtag(self, tag):
        t = tag.lower()
        if t == "section" and self._sec_id is not None:
            self._sec_depth -= 1
            if self._sec_depth <= 0:
                self._sec_id = None
                self._in_table = False
                self._in_thead = False
                self._in_tbody = False
                self._in_tr = False
                self._in_cell = False
            return
        if self._sec_id is None or not self._in_table:
            return
        if t in ("th", "td") and self._in_cell:
            txt = " ".join("".join(self._cell_buf).split())
            self._cur_row.append(txt)
            self._in_cell = False
            self._cell_buf = []
        elif t == "tr" and self._in_tr:
            if self._cur_row:
                if self._in_thead or not self.tables[self._sec_id]["headers"]:
                    self.tables[self._sec_id]["headers"] = self._cur_row[1:]
                elif self._in_tbody or len(self._cur_row) >= 2:
                    raw_lbl = self._cur_row[0]
                    lbl = re.sub(r"\s*\+\s*$", "", raw_lbl).strip().lower()
                    if lbl:
                        self.tables[self._sec_id]["rows"][lbl] = [
                            parse_num(x) for x in self._cur_row[1:]
                        ]
            self._in_tr = False
            self._cur_row = []
        elif t == "thead":
            self._in_thead = False
        elif t == "tbody":
            self._in_tbody = False
        elif t == "table":
            self._in_table = False
            self._table_done.add(self._sec_id)

    def handle_data(self, data):
        if self._in_cell:
            self._cell_buf.append(data)


# ================= HELPERS =================
def load_eod_universe():
    """Load stock symbols + market cap + watchlist flag from EOD data file."""
    raw = None
    if os.path.exists(EOD_GZ_PATH):
        with gzip.open(EOD_GZ_PATH, "rt", encoding="utf-8") as f:
            raw = json.load(f)
    elif os.path.exists(EOD_JSON_PATH):
        with open(EOD_JSON_PATH, "r", encoding="utf-8") as f:
            raw = json.load(f)
    if not raw or "stocks" not in raw:
        return []
    out = []
    for item in raw["stocks"]:
        sym = (item.get("s") or item.get("symbol") or "").strip().upper()
        if not sym:
            continue
        mc = item.get("mc")
        wl = bool(item.get("w") or item.get("watchlist"))
        out.append({"symbol": sym, "mc": float(mc) if mc is not None else 0.0, "wl": wl})
    return out


def load_existing_results():
    if not os.path.exists(OUT_PATH):
        return {"updatedAt": "", "upcoming": [], "map": {}}
    try:
        with open(OUT_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            data.setdefault("map", {})
            data.setdefault("upcoming", [])
            return data
    except Exception:
        pass
    return {"updatedAt": "", "upcoming": [], "map": {}}


def parse_num(txt):
    if txt is None:
        return None
    s = str(txt).strip().replace(",", "").replace("%", "").replace("\u20b9", "").strip()
    if not s or s in ("-", "--", "N/A", "NA", "—"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def pct_change(cur, prev):
    """Consistent signed YoY/QoQ % change: positive = improved, negative = worsened."""
    if cur is None or prev is None:
        return None
    if abs(prev) < 1e-6:
        return None
    val = ((cur - prev) / abs(prev)) * 100.0
    if val > 9999.0:
        val = 9999.0
    elif val < -9999.0:
        val = -9999.0
    return round(val, 1)


def parse_date_any(s):
    if not s:
        return ""
    s = str(s).strip()
    for fmt in ("%d-%b-%Y", "%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%d %b %Y", "%b %d, %Y"):
        try:
            return datetime.strptime(s[:11].strip(), fmt).strftime("%Y-%m-%d")
        except ValueError:
            pass
    m = re.search(r"(\d{4}-\d{2}-\d{2})", s)
    return m.group(1) if m else ""


# ================= NSE API (UPCOMING & ANNOUNCED DATES) =================
def make_nse_session():
    sess = requests.Session()
    sess.headers.update({
        "User-Agent": UA,
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.nseindia.com/",
    })
    try:
        sess.get("https://www.nseindia.com/", timeout=12)
        time.sleep(0.5)
    except Exception:
        pass
    return sess


def fetch_nse_calendar_and_dates(valid_syms):
    """Fetch upcoming board meetings for results + recently announced result dates from NSE."""
    sess = make_nse_session()
    upcoming = []
    announced_dates = {}

    today = datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)
    today_str = today.strftime("%Y-%m-%d")
    cutoff_str = (today + timedelta(days=45)).strftime("%Y-%m-%d")

    # 1. Upcoming results from NSE event-calendar
    try:
        r = sess.get("https://www.nseindia.com/api/event-calendar", timeout=15)
        if r.ok:
            rows = r.json()
            if isinstance(rows, list):
                seen = set()
                for row in rows:
                    sym = str(row.get("symbol") or "").strip().upper()
                    if not sym or (valid_syms and sym not in valid_syms):
                        continue
                    purpose = str(row.get("purpose") or row.get("bm_desc") or "").strip()
                    if "result" not in purpose.lower():
                        continue
                    dt = parse_date_any(row.get("date") or row.get("bm_date"))
                    if not dt or dt < today_str or dt > cutoff_str:
                        continue
                    key = (sym, dt)
                    if key in seen:
                        continue
                    seen.add(key)
                    upcoming.append({"s": sym, "d": dt, "p": purpose[:80] or "Financial Results"})
                upcoming.sort(key=lambda x: (x["d"], x["s"]))
                print(f"[NSE] Upcoming results fetched: {len(upcoming)}")
    except Exception as e:
        print(f"[NSE] Event calendar warning: {e}")

    # 2. Recently announced results (last 90 days) for `ad` (announced date)
    try:
        from_d = (today - timedelta(days=90)).strftime("%d-%m-%Y")
        to_d = today.strftime("%d-%m-%Y")
        url = (
            "https://www.nseindia.com/api/corporates-financial-results"
            f"?index=equities&from_date={from_d}&to_date={to_d}&period=Quarterly"
        )
        r = sess.get(url, timeout=18)
        if r.ok:
            rows = r.json()
            if isinstance(rows, list):
                for row in rows:
                    sym = str(row.get("symbol") or "").strip().upper()
                    if not sym or (valid_syms and sym not in valid_syms):
                        continue
                    dt = parse_date_any(
                        row.get("filingDate")
                        or row.get("broadcastDate")
                        or row.get("xbrl")
                        or row.get("reBroadcastTimestamp")
                    )
                    if dt and dt > announced_dates.get(sym, ""):
                        announced_dates[sym] = dt
                print(f"[NSE] Announced result dates fetched: {len(announced_dates)}")
    except Exception as e:
        print(f"[NSE] Announced results warning: {e}")

    return upcoming, announced_dates


# ================= SCREENER.IN EXTRACTION =================
def pick_row(rows, candidates):
    for key in candidates:
        if key in rows:
            return rows[key]
    for key in candidates:
        for rk, rv in rows.items():
            if rk.startswith(key):
                return rv
    return None


def find_yoy_quarter_idx(headers, latest_idx):
    """Match same month from previous year (e.g. 'Sep 2026' -> 'Sep 2025'), fallback to latest_idx - 4."""
    if latest_idx < 1:
        return None
    m = re.match(r"^([A-Za-z]{3})\s+(\d{4})$", headers[latest_idx].strip())
    if m:
        target = f"{m.group(1)} {int(m.group(2)) - 1}"
        for i in range(latest_idx - 1, -1, -1):
            if headers[i].strip().lower() == target.lower():
                return i
    return latest_idx - 4 if latest_idx >= 4 else None


def extract_quarterly(tbl):
    if not tbl:
        return "", None
    headers = tbl.get("headers") or []
    rows = tbl.get("rows") or {}
    if not headers or not rows:
        return "", None

    sales_row = pick_row(rows, ["sales", "revenue", "total income"])
    op_row = pick_row(rows, ["operating profit", "financing profit", "ebitda", "ebidt"])
    opm_row = pick_row(rows, ["opm %", "financing margin %"])
    np_row = pick_row(rows, ["net profit", "profit after tax"])
    eps_row = pick_row(rows, ["eps in rs", "eps"])

    if not sales_row and not np_row:
        return "", None

    latest_idx = len(headers) - 1
    while latest_idx >= 0:
        sv = sales_row[latest_idx] if sales_row and latest_idx < len(sales_row) else None
        nv = np_row[latest_idx] if np_row and latest_idx < len(np_row) else None
        if sv is not None or nv is not None:
            break
        latest_idx -= 1
    if latest_idx < 0:
        return "", None

    prev_q_idx = latest_idx - 1 if latest_idx >= 1 else None
    prev_y_idx = find_yoy_quarter_idx(headers, latest_idx)

    def val_at(row, idx):
        if row is None or idx is None or idx < 0 or idx >= len(row):
            return None
        return row[idx]

    sales = val_at(sales_row, latest_idx)
    s_pq = val_at(sales_row, prev_q_idx)
    s_py = val_at(sales_row, prev_y_idx)

    op_now = val_at(op_row, latest_idx)
    op_py = val_at(op_row, prev_y_idx)

    opm = val_at(opm_row, latest_idx)
    opm_pq = val_at(opm_row, prev_q_idx)

    np_now = val_at(np_row, latest_idx)
    np_pq = val_at(np_row, prev_q_idx)
    np_py = val_at(np_row, prev_y_idx)

    eps_now = val_at(eps_row, latest_idx)
    eps_pq = val_at(eps_row, prev_q_idx)
    eps_py = val_at(eps_row, prev_y_idx)

    if op_now is None and sales is not None and opm is not None:
        op_now = sales * (opm / 100.0)
    if op_py is None and s_py is not None:
        opm_py = val_at(opm_row, prev_y_idx)
        if opm_py is not None:
            op_py = s_py * (opm_py / 100.0)

    q_arr = [
        round(sales, 2) if sales is not None else None,     # [0]  sales
        pct_change(sales, s_pq),                             # [1]  sQ
        pct_change(sales, s_py),                             # [2]  sY
        round(opm, 1) if opm is not None else None,         # [3]  opm
        round(opm_pq, 1) if opm_pq is not None else None,   # [4]  opmP
        round(np_now, 2) if np_now is not None else None,   # [5]  np
        pct_change(np_now, np_pq),                           # [6]  npQ
        pct_change(np_now, np_py),                           # [7]  npY
        round(eps_now, 2) if eps_now is not None else None, # [8]  eps
        pct_change(eps_now, eps_pq),                         # [9]  epsQ
        pct_change(eps_now, eps_py),                         # [10] epsY
        pct_change(op_now, op_py),                           # [11] ebitdaY (Operating Profit / EBITDA YoY %)
        round(np_py, 2) if np_py is not None else None,     # [12] npPY (Year-ago Quarter Net Profit, signed)
    ]
    return headers[latest_idx].strip(), q_arr


def extract_annual(tbl):
    if not tbl:
        return "", None
    headers = tbl.get("headers") or []
    rows = tbl.get("rows") or {}
    if not headers or not rows:
        return "", None

    sales_row = pick_row(rows, ["sales", "revenue", "total income"])
    opm_row = pick_row(rows, ["opm %", "financing margin %"])
    np_row = pick_row(rows, ["net profit", "profit after tax"])
    eps_row = pick_row(rows, ["eps in rs", "eps"])

    valid_indices = [i for i, h in enumerate(headers) if "ttm" not in h.lower()]
    if not valid_indices:
        return "", None

    latest_idx = None
    for idx in reversed(valid_indices):
        sv = sales_row[idx] if sales_row and idx < len(sales_row) else None
        nv = np_row[idx] if np_row and idx < len(np_row) else None
        if sv is not None or nv is not None:
            latest_idx = idx
            break
    if latest_idx is None:
        return "", None

    pos = valid_indices.index(latest_idx)
    prev_idx = valid_indices[pos - 1] if pos >= 1 else None

    def val_at(row, idx):
        if row is None or idx is None or idx < 0 or idx >= len(row):
            return None
        return row[idx]

    sales = val_at(sales_row, latest_idx)
    s_py = val_at(sales_row, prev_idx)
    opm = val_at(opm_row, latest_idx)
    opm_py = val_at(opm_row, prev_idx)
    np_now = val_at(np_row, latest_idx)
    np_py = val_at(np_row, prev_idx)
    eps_now = val_at(eps_row, latest_idx)
    eps_py = val_at(eps_row, prev_idx)

    a_arr = [
        round(sales, 2) if sales is not None else None,     # [0] sales
        pct_change(sales, s_py),                             # [1] sY
        round(opm, 1) if opm is not None else None,         # [2] opm
        round(opm_py, 1) if opm_py is not None else None,   # [3] opmP
        round(np_now, 2) if np_now is not None else None,   # [4] np
        pct_change(np_now, np_py),                           # [5] npY
        round(eps_now, 2) if eps_now is not None else None, # [6] eps
        pct_change(eps_now, eps_py),                         # [7] epsY
    ]
    return headers[latest_idx].strip(), a_arr


def parse_screener_html(html_text):
    parser = ScreenerSectionTableParser()
    parser.feed(html_text)
    ql, q_arr = extract_quarterly(parser.tables.get("quarters"))
    yl, a_arr = extract_annual(parser.tables.get("profit-loss"))
    if q_arr is None and a_arr is None:
        return None
    return {"ql": ql, "yl": yl, "q": q_arr, "a": a_arr}


def fetch_screener_symbol(sym):
    """Fetch Screener.in consolidated page (fallback to standalone) for one NSE symbol."""
    sess = requests.Session()
    sess.headers.update({"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9"})
    enc = quote(sym, safe="")
    urls = [
        f"https://www.screener.in/company/{enc}/consolidated/",
        f"https://www.screener.in/company/{enc}/",
    ]
    for url in urls:
        try:
            r = sess.get(url, timeout=15)
            if r.status_code == 429:
                time.sleep(3.0)
                r = sess.get(url, timeout=15)
            if r.status_code != 200:
                continue
            parsed = parse_screener_html(r.text)
            if parsed is not None:
                return parsed
        except Exception:
            continue
    return None


# ================= MAIN PIPELINE =================
def main():
    universe = load_eod_universe()
    valid_syms = {u["symbol"] for u in universe}
    print(f"Loaded {len(universe)} symbols from EOD universe")

    existing = load_existing_results()
    res_map = existing.get("map", {})

    # 1. Fetch NSE upcoming & announced dates
    upcoming, announced_dates = fetch_nse_calendar_and_dates(valid_syms)
    if not upcoming and existing.get("upcoming"):
        today_str = (datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)).strftime("%Y-%m-%d")
        upcoming = [u for u in existing["upcoming"] if u.get("d", "") >= today_str]

    for sym, ad in announced_dates.items():
        if sym in res_map and ad > (res_map[sym].get("ad") or ""):
            res_map[sym]["ad"] = ad

    # 2. Prioritize symbols to fetch from Screener.in this run:
    #    Priority 0: Newly announced result date > last fetched date
    #    Priority 1: Missing from res_map OR missing q[11]/q[12] (ebitdaY & npPY backfill)
    #    Priority 2: Stale (> STALE_DAYS old) or FORCE_REFRESH
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    stale_cutoff = (datetime.now(timezone.utc) - timedelta(days=STALE_DAYS)).strftime("%Y-%m-%d")

    queue = []
    for u in universe:
        sym = u["symbol"]
        cur = res_map.get(sym)
        ad = announced_dates.get(sym, "")
        needs_backfill = bool(cur and isinstance(cur.get("q"), list) and len(cur["q"]) < 13)
        fetched_on = (cur or {}).get("fd", "")

        if FORCE_REFRESH:
            prio = 1
        elif ad and (not cur or ad > fetched_on):
            prio = 0
        elif not cur or needs_backfill:
            prio = 1
        elif not fetched_on or fetched_on < stale_cutoff:
            prio = 2
        else:
            continue

        queue.append((prio, 0 if u["wl"] else 1, -u["mc"], sym))

    queue.sort()
    targets = [x[3] for x in queue[:MAX_FETCH_PER_RUN]]
    print(f"Fetching {len(targets)} symbols from Screener.in (out of {len(queue)} queued)...")

    updated = 0
    failed = 0

    def worker(sym):
        time.sleep(REQUEST_DELAY)
        return sym, fetch_screener_symbol(sym)

    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = [ex.submit(worker, s) for s in targets]
        for idx, fut in enumerate(as_completed(futs), 1):
            sym, data = fut.result()
            if data:
                prev_ad = (res_map.get(sym) or {}).get("ad", "")
                ad = max(prev_ad, announced_dates.get(sym, ""))
                res_map[sym] = {
                    "ql": data["ql"],
                    "yl": data["yl"],
                    "ad": ad,
                    "fd": now_iso,
                    "q": data["q"],
                    "a": data["a"],
                }
                updated += 1
            else:
                failed += 1
            if idx % 50 == 0 or idx == len(targets):
                print(f"  Progress: {idx}/{len(targets)} (ok={updated}, fail={failed})")

    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    payload = {
        "updatedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "upcoming": upcoming,
        "map": res_map,
    }
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, separators=(",", ":"))

    kb = os.path.getsize(OUT_PATH) / 1024.0
    print(f"Saved {OUT_PATH} ({len(res_map)} stocks, {len(upcoming)} upcoming, {kb:.1f} KB)")


if __name__ == "__main__":
    main()
