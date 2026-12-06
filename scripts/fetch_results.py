import gzip
import io
import json
import os
import re
import time
from datetime import datetime, timedelta, timezone
import pandas as pd
import requests

EOD_PATH = os.path.join("data", "eod_data.json.gz")
OUT_PATH = os.path.join("data", "results.json")
REFRESH_DAYS = 14        # Re-fetch a symbol's Screener results after 14 days
MAX_PER_RUN = 600        # Screener requests per run (polite rate)
DELAY_SEC = 0.8
SAVE_EVERY = 100

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

NSE_HEADERS = {
    "User-Agent": HEADERS["User-Agent"],
    "Accept": "application/json,text/plain,*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-event-calendar",
}


def parse_num(val):
    if pd.isna(val):
        return None
    s = re.sub(r"[^0-9.\-]", "", str(val))
    try:
        return float(s)
    except ValueError:
        return None


def pct_chg(cur, prev):
    if cur is None or prev is None or prev == 0:
        return None
    # Use abs(prev) in denominator so turnaround from negative to positive shows positive %
    return round(((cur - prev) / abs(prev)) * 100.0, 1)


def parse_date_any(raw):
    if not raw:
        return ""
    s = str(raw).strip()
    for fmt in ("%d-%b-%Y", "%d-%B-%Y", "%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%d-%b-%Y %H:%M:%S"):
        try:
            return datetime.strptime(s[:20], fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    # Try "Sep 2026" -> approximate month end for fallback sorting
    m = re.match(r"([A-Za-z]{3})\s+(\d{4})", s)
    if m:
        try:
            dt = datetime.strptime(f"01 {m.group(1)} {m.group(2)}", "%d %b %Y")
            return dt.strftime("%Y-%m-28")
        except ValueError:
            pass
    return ""


def make_nse_session():
    sess = requests.Session()
    try:
        sess.get("https://www.nseindia.com", headers=HEADERS, timeout=15)
        time.sleep(1.0)
    except Exception:
        pass
    return sess


def fetch_nse_calendar_and_announced(valid_syms):
    """Fetch upcoming result dates (next 35 days) & recently announced result dates from NSE."""
    upcoming = []
    announced_dates = {}
    sess = make_nse_session()

    today = datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)
    today_str = today.strftime("%Y-%m-%d")
    end_dt = today + timedelta(days=35)

    # 1) Upcoming Board Meetings / Event Calendar
    try:
        url = (
            "https://www.nseindia.com/api/event-calendar"
            f"?index=equities&from_date={today.strftime('%d-%m-%Y')}&to_date={end_dt.strftime('%d-%m-%Y')}"
        )
        r = sess.get(url, headers=NSE_HEADERS, timeout=20)
        if r.status_code == 200:
            data = r.json()
            if isinstance(data, list):
                seen = set()
                for row in data:
                    sym = str(row.get("symbol", "")).strip().upper()
                    purpose = str(row.get("purpose", "") or row.get("bm_desc", "")).strip()
                    if not sym or (valid_syms and sym not in valid_syms):
                        continue
                    if "result" not in purpose.lower() and "financial" not in purpose.lower():
                        continue
                    dt_str = parse_date_any(row.get("date") or row.get("bm_date"))
                    if dt_str and dt_str >= today_str:
                        key = (sym, dt_str)
                        if key not in seen:
                            seen.add(key)
                            upcoming.append({"s": sym, "d": dt_str, "p": purpose[:60]})
        print(f"NSE upcoming results fetched: {len(upcoming)}")
    except Exception as e:
        print(f"NSE event-calendar skipped: {e}")

    # 2) Recently Announced Financial Results (last 90 days)
    try:
        start_dt = today - timedelta(days=90)
        url = (
            "https://www.nseindia.com/api/corporates-financial-results"
            f"?index=equities&from_date={start_dt.strftime('%d-%m-%Y')}&to_date={today.strftime('%d-%m-%Y')}"
        )
        r = sess.get(url, headers=NSE_HEADERS, timeout=20)
        if r.status_code == 200:
            data = r.json()
            if isinstance(data, list):
                for row in data:
                    sym = str(row.get("symbol", "")).strip().upper()
                    dt_str = parse_date_any(
                        row.get("filingDate") or row.get("broadcastDate") or row.get("reBroadcastDate")
                    )
                    if sym and dt_str:
                        if sym not in announced_dates or dt_str > announced_dates[sym]:
                            announced_dates[sym] = dt_str
        print(f"NSE announced dates fetched: {len(announced_dates)}")
    except Exception as e:
        print(f"NSE announced results skipped: {e}")

    upcoming.sort(key=lambda x: (x["d"], x["s"]))
    return upcoming, announced_dates


def extract_table_series(df, prefixes):
    """Find first row matching any prefix (case-insensitive) and return values across columns."""
    col0 = df.iloc[:, 0].astype(str).str.strip().str.lower()
    for pref in prefixes:
        m = df[col0.str.startswith(pref)]
        if not m.empty:
            return [parse_num(m.iloc[0][c]) for c in df.columns[1:]]
    return None


def fetch_symbol_results(session, sym):
    """Fetch Quarterly (#quarters) and Annual (#profit-loss) results from Screener.in."""
    for suffix in ("/consolidated/", "/"):
        url = f"https://www.screener.in/company/{sym}{suffix}"
        try:
            r = session.get(url, headers=HEADERS, timeout=20)
            if r.status_code == 429:
                time.sleep(20)
                r = session.get(url, headers=HEADERS, timeout=20)
            if r.status_code != 200:
                continue

            q_out = None
            q_label = ""
            m_q = re.search(r'<section[^>]*id="quarters"[^>]*>(.*?)</section>', r.text, re.S | re.I)
            if m_q:
                tables = pd.read_html(io.StringIO(m_q.group(1)))
                if tables and tables[0].shape[1] >= 3:
                    df = tables[0]
                    cols = list(df.columns[1:])
                    q_label = str(cols[-1]).strip()
                    sales = extract_table_series(df, ["sales", "revenue", "financing profit"])
                    opm = extract_table_series(df, ["opm %", "financing margin %"])
                    np_s = extract_table_series(df, ["net profit"])
                    eps = extract_table_series(df, ["eps in rs"])

                    def last_val(arr, idx=-1):
                        if not arr or len(arr) < abs(idx):
                            return None
                        return arr[idx]

                    s_cur = last_val(sales, -1)
                    s_qoq = pct_chg(s_cur, last_val(sales, -2))
                    s_yoy = pct_chg(s_cur, last_val(sales, -5))

                    opm_cur = last_val(opm, -1)
                    opm_prev = last_val(opm, -2)

                    np_cur = last_val(np_s, -1)
                    np_qoq = pct_chg(np_cur, last_val(np_s, -2))
                    np_yoy = pct_chg(np_cur, last_val(np_s, -5))

                    eps_cur = last_val(eps, -1)
                    eps_qoq = pct_chg(eps_cur, last_val(eps, -2))
                    eps_yoy = pct_chg(eps_cur, last_val(eps, -5))

                    if any(x is not None for x in (s_cur, np_cur, eps_cur)):
                        q_out = [
                            round(s_cur, 1) if s_cur is not None else None,
                            s_qoq,
                            s_yoy,
                            round(opm_cur, 1) if opm_cur is not None else None,
                            round(opm_prev, 1) if opm_prev is not None else None,
                            round(np_cur, 1) if np_cur is not None else None,
                            np_qoq,
                            np_yoy,
                            round(eps_cur, 2) if eps_cur is not None else None,
                            eps_qoq,
                            eps_yoy,
                        ]

            a_out = None
            a_label = ""
            m_a = re.search(r'<section[^>]*id="profit-loss"[^>]*>(.*?)</section>', r.text, re.S | re.I)
            if m_a:
                tables = pd.read_html(io.StringIO(m_a.group(1)))
                if tables and tables[0].shape[1] >= 3:
                    df = tables[0]
                    # Drop TTM column if present at the end so Annual compares full FY vs prev FY
                    cols = list(df.columns)
                    if str(cols[-1]).strip().upper() == "TTM":
                        df = df.iloc[:, :-1]
                        cols = list(df.columns)
                    if len(cols) >= 3:
                        a_label = str(cols[-1]).strip()
                        sales = extract_table_series(df, ["sales", "revenue", "financing profit"])
                        opm = extract_table_series(df, ["opm %", "financing margin %"])
                        np_s = extract_table_series(df, ["net profit"])
                        eps = extract_table_series(df, ["eps in rs"])

                        def lv(arr, idx=-1):
                            return arr[idx] if (arr and len(arr) >= abs(idx)) else None

                        s_cur = lv(sales, -1)
                        s_yoy = pct_chg(s_cur, lv(sales, -2))
                        opm_cur = lv(opm, -1)
                        opm_prev = lv(opm, -2)
                        np_cur = lv(np_s, -1)
                        np_yoy = pct_chg(np_cur, lv(np_s, -2))
                        eps_cur = lv(eps, -1)
                        eps_yoy = pct_chg(eps_cur, lv(eps, -2))

                        if any(x is not None for x in (s_cur, np_cur, eps_cur)):
                            a_out = [
                                round(s_cur, 1) if s_cur is not None else None,
                                s_yoy,
                                round(opm_cur, 1) if opm_cur is not None else None,
                                round(opm_prev, 1) if opm_prev is not None else None,
                                round(np_cur, 1) if np_cur is not None else None,
                                np_yoy,
                                round(eps_cur, 2) if eps_cur is not None else None,
                                eps_yoy,
                            ]

            if q_out or a_out:
                return {"ql": q_label, "q": q_out, "yl": a_label, "a": a_out}
        except Exception:
            continue
    return None


def save_output(res_map, upcoming, ts_map):
    os.makedirs("data", exist_ok=True)
    payload = {
        "updatedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "count": len(res_map),
        "upcoming": upcoming,
        "map": res_map,
        "ts": ts_map,
    }
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, separators=(",", ":"))


def main():
    if not os.path.exists(EOD_PATH):
        print(f"Missing {EOD_PATH}; run fetch_nse_eod.py first.")
        return

    with gzip.open(EOD_PATH, "rt", encoding="utf-8") as f:
        eod = json.load(f)
    stocks = eod.get("stocks", [])
    valid_syms = {s["s"] for s in stocks}

    existing = {"map": {}, "upcoming": [], "ts": {}}
    if os.path.exists(OUT_PATH):
        try:
            with open(OUT_PATH, "r", encoding="utf-8") as f:
                existing = json.load(f)
        except Exception:
            pass

    res_map = existing.get("map", {})
    ts_map = existing.get("ts", {})

    # 1. Fetch NSE upcoming results & recently announced dates
    upcoming, announced_dates = fetch_nse_calendar_and_announced(valid_syms)
    if not upcoming and existing.get("upcoming"):
        # Keep non-expired previous upcoming entries if NSE rate-limited this run
        today_str = (datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)).strftime("%Y-%m-%d")
        upcoming = [u for u in existing["upcoming"] if u.get("d", "") >= today_str]

    # Attach newly announced dates to already-cached records & prioritize re-fetching them!
    recently_announced = set()
    for sym, ad in announced_dates.items():
        if sym in res_map:
            if res_map[sym].get("ad", "") < ad:
                res_map[sym]["ad"] = ad
                recently_announced.add(sym)
        else:
            recently_announced.add(sym)

    now = time.time()
    cutoff = now - REFRESH_DAYS * 86400

    # Priority: 1) Newly announced results, 2) Watchlist, 3) Uncached by Mkt Cap desc, 4) Stale oldest-first
    due = [s for s in stocks if (s["s"] in recently_announced or ts_map.get(s["s"], 0) < cutoff)]
    due.sort(
        key=lambda s: (
            0 if s["s"] in recently_announced else 1,
            0 if s.get("w") else 1,
            0 if s["s"] not in res_map else 1,
            -(s.get("mc") or 0) if s["s"] not in res_map else ts_map.get(s["s"], 0),
        )
    )
    todo = [s["s"] for s in due[:MAX_PER_RUN]]
    print(
        f"Total: {len(stocks)} | Cached: {len(res_map)} | "
        f"Fetching: {len(todo)} | Upcoming: {len(upcoming)}"
    )

    session = requests.Session()
    updated = 0
    for idx, sym in enumerate(todo, 1):
        res = fetch_symbol_results(session, sym)
        if res:
            prev_ad = res_map.get(sym, {}).get("ad", "")
            ad = announced_dates.get(sym) or prev_ad or parse_date_any(res.get("ql", ""))
            res["ad"] = ad
            res_map[sym] = res
            updated += 1
        ts_map[sym] = int(now)

        if idx % 25 == 0:
            print(f"Progress {idx}/{len(todo)} (updated {updated})")
        if idx % SAVE_EVERY == 0:
            save_output(res_map, upcoming, ts_map)
        time.sleep(DELAY_SEC)

    save_output(res_map, upcoming, ts_map)
    print(f"Saved {len(res_map)} results & {len(upcoming)} upcoming events to {OUT_PATH}")


if __name__ == "__main__":
    main()
