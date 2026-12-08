import gzip
import io
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import pandas as pd
import requests
import yfinance as yf

# ==========================================
# 1. CUSTOM WATCHLIST (Always included, bypasses liquidity filters)
# ==========================================
CUSTOM_WATCHLIST = [
    "TRENT", "BEL", "HAL", "DIXON", "TITAN",
    "RELIANCE", "TATAMOTORS", "PERSISTENT", "POLYCAB", "SUZLON",
    "CUMMINSIND", "CHOLAFIN", "BAJFINANCE", "SUNPHARMA", "INDHOTEL",
    "ZOMATO", "MAZDOCK", "KPITTECH", "KAYNES", "BSE"
]

# ==========================================
# 2. UNIVERSE & HISTORY SETTINGS (INCREMENTAL + AUTO 5Y REFRESH)
# ==========================================
MIN_PRICE = 20            # Minimum closing price (INR)
MIN_TURNOVER_CR = 0.5     # Minimum 20-day avg daily turnover in ₹ Cr
HISTORY_PERIOD = "5y"     # Full 5-year history for new/split-adjusted stocks
INCREMENTAL_PERIOD = "10d"  # Overlap window for already-cached stocks
PROBE_PERIOD = "1mo"      # Lightweight liquidity probe for uncached symbols
MAX_BARS = 1300           # ~5.2 years of daily trading sessions
BATCH_SIZE = 80           # Symbols per yfinance batch
ADJUST_TOL = 0.003        # 0.3% close mismatch on overlap triggers 5y re-fetch (splits/bonuses/dividends)
GZ_PATH = os.path.join("data", "eod_data.json.gz")
FORCE_FULL = os.environ.get("FORCE_FULL", "").strip().lower() in ("1", "true", "yes")

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/csv,application/json,*/*"
}


def parse_listing_date(raw):
    if pd.isna(raw):
        return ""
    s = str(raw).strip()
    for fmt in ("%d-%b-%Y", "%d-%B-%Y", "%Y-%m-%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return ""


def load_existing_cache(path=None):
    """Load previous eod_data.json.gz if present; returns (existing_map, cached_market)."""
    path = path or GZ_PATH
    if FORCE_FULL or not os.path.exists(path):
        return {}, None
    try:
        with gzip.open(path, "rb") as f:
            raw = json.loads(f.read().decode("utf-8"))
        existing = {}
        for item in raw.get("stocks", []):
            sym = str(item.get("s", "")).strip().upper()
            bars = item.get("b", [])
            if sym and isinstance(bars, list) and len(bars) >= 15:
                existing[sym] = item
        print(f"Loaded {len(existing)} cached stocks from {path} (tradingDate={raw.get('tradingDate', '')})")
        return existing, raw.get("market")
    except Exception as e:
        print(f"Could not read existing cache ({e}); falling back to full 5y download.")
        return {}, None


def get_nse_equity_list():
    """Fetch all active EQ-series symbols + official DATE OF LISTING from NSE EQUITY_L.csv."""
    urls = [
        "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv",
        "https://archives.nseindia.com/content/equities/EQUITY_L.csv",
        "https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv",
    ]
    for url in urls:
        try:
            resp = requests.get(url, headers=HEADERS, timeout=25)
            resp.raise_for_status()
            df = pd.read_csv(io.StringIO(resp.text))
            df.columns = [c.strip().upper() for c in df.columns]

            if "SERIES" in df.columns:
                df = df[df["SERIES"].astype(str).str.strip() == "EQ"]

            sym_col = "SYMBOL"
            name_col = (
                "NAME OF COMPANY" if "NAME OF COMPANY" in df.columns else
                "COMPANY NAME" if "COMPANY NAME" in df.columns else sym_col
            )
            list_col = "DATE OF LISTING" if "DATE OF LISTING" in df.columns else None

            meta = {}
            for _, row in df.iterrows():
                if pd.isna(row[sym_col]):
                    continue
                sym = str(row[sym_col]).strip().upper()
                if not sym:
                    continue
                meta[sym] = {
                    "name": str(row[name_col]).strip() if pd.notna(row[name_col]) else sym,
                    "listingDate": parse_listing_date(row[list_col]) if list_col else ""
                }
            print(f"Loaded {len(meta)} symbols from {url}")
            return meta
        except Exception as e:
            print(f"Failed {url}: {e}")

    print("Fallback: using CUSTOM_WATCHLIST only.")
    return {s: {"name": s, "listingDate": ""} for s in CUSTOM_WATCHLIST}


def extract_bars(sub_df):
    if sub_df is None or sub_df.empty:
        return []
    sub_df = sub_df.dropna(subset=["Open", "High", "Low", "Close", "Volume"]).tail(MAX_BARS)
    bars = []
    for idx, row in sub_df.iterrows():
        o = float(row["Open"].iloc[0] if hasattr(row["Open"], "iloc") else row["Open"])
        h = float(row["High"].iloc[0] if hasattr(row["High"], "iloc") else row["High"])
        l = float(row["Low"].iloc[0] if hasattr(row["Low"], "iloc") else row["Low"])
        c = float(row["Close"].iloc[0] if hasattr(row["Close"], "iloc") else row["Close"])
        v = int(row["Volume"].iloc[0] if hasattr(row["Volume"], "iloc") else row["Volume"])
        if c <= 0 or h < l:
            continue
        bars.append([idx.strftime("%Y-%m-%d"), round(o, 2), round(h, 2), round(l, 2), round(c, 2), v])
    return bars


def slice_ticker_df(df, tkr, batch_len):
    if df is None or df.empty:
        return None
    if isinstance(df.columns, pd.MultiIndex):
        lvl0 = df.columns.get_level_values(0)
        if tkr in lvl0:
            return df[tkr]
        if batch_len == 1:
            return df.droplevel(0, axis=1)
        return None
    return df if batch_len == 1 else None


def download_batches(symbols, period, label):
    """Download OHLCV bars in batches for given symbols and yfinance period."""
    results = {}
    if not symbols:
        return results
    total_batches = (len(symbols) - 1) // BATCH_SIZE + 1
    for i in range(0, len(symbols), BATCH_SIZE):
        batch = symbols[i : i + BATCH_SIZE]
        yf_tickers = [f"{s}.NS" for s in batch]
        print(f"[{label}] Batch {i // BATCH_SIZE + 1}/{total_batches} ({len(batch)} symbols, period={period})...")
        try:
            df = yf.download(
                tickers=yf_tickers,
                period=period,
                interval="1d",
                group_by="ticker",
                auto_adjust=True,
                threads=True,
                progress=False,
            )
        except Exception as e:
            print(f"[{label}] Batch error: {e}")
            time.sleep(1.2)
            continue

        for sym in batch:
            try:
                sub = slice_ticker_df(df, f"{sym}.NS", len(batch))
                bars = extract_bars(sub)
                if bars:
                    results[sym] = bars
            except Exception:
                continue

        if i + BATCH_SIZE < len(symbols):
            time.sleep(1.0)
    return results


def merge_incremental_bars(old_bars, new_bars):
    """
    Merge new incremental bars into cached bars.
    Returns (merged_bars, needs_full_refresh).
    Triggers full 5y refresh if there is a date gap or a split/bonus/dividend price adjustment.
    """
    if not new_bars:
        return old_bars, False

    old_map = {b[0]: b for b in old_bars}
    overlap_dates = [b[0] for b in new_bars if b[0] in old_map]

    if not overlap_dates:
        # Gap wider than incremental window -> re-fetch full history to avoid missing days
        if new_bars[0][0] > old_bars[-1][0]:
            return old_bars, True
        return old_bars, False

    # Check historical overlap (excluding the very latest cached bar when >=2 overlaps exist,
    # so minor preliminary EOD close revisions don't trigger unnecessary 5y downloads,
    # while splits/bonuses/dividends rescale all earlier bars and are always caught)
    check_dates = overlap_dates[:-1] if len(overlap_dates) >= 2 else overlap_dates
    new_map = {b[0]: b for b in new_bars}
    for dt in check_dates:
        old_c = old_map[dt][4]
        new_c = new_map[dt][4]
        if old_c > 0 and abs(new_c - old_c) / old_c > ADJUST_TOL:
            return old_bars, True

    old_map.update(new_map)
    merged = [old_map[k] for k in sorted(old_map.keys())][-MAX_BARS:]
    return merged, False


def passes_liquidity(sym, bars, custom_set):
    if len(bars) < 15:
        return False
    if sym in custom_set:
        return True
    last_close = bars[-1][4]
    if last_close < MIN_PRICE:
        return False
    recent20 = bars[-20:]
    avg_turnover_cr = sum(b[4] * b[5] for b in recent20) / max(1, len(recent20)) / 1e7
    return avg_turnover_cr >= MIN_TURNOVER_CR


def fetch_nifty_index(cached_market=None):
    """Fetch 5-year NIFTY 50 (^NSEI) data for global market regime & RS line calculation."""
    try:
        df = yf.download("^NSEI", period=HISTORY_PERIOD, interval="1d", auto_adjust=True, progress=False)
        if df.empty:
            return cached_market
        bars = extract_bars(df)
        if not bars:
            return cached_market
        closes = [b[4] for b in bars]
        ema50 = closes[0]
        k50 = 2 / 51.0
        for c in closes[1:]:
            ema50 = c * k50 + ema50 * (1 - k50)
        sma200 = sum(closes[-200:]) / min(200, len(closes))
        sma200_prev = sum(closes[-221:-21]) / 200.0 if len(closes) >= 221 else sma200
        last_c = closes[-1]

        if last_c > ema50 and last_c > sma200 and ema50 >= sma200:
            regime = "UPTREND"
        elif last_c < ema50 and last_c < sma200 and (ema50 < sma200 or sma200 < sma200_prev):
            regime = "CONFIRMED DOWNTREND"
        else:
            regime = "NEUTRAL / CHOPPY"

        return {
            "symbol": "NIFTY 50",
            "regime": regime,
            "close": round(last_c, 2),
            "ema50": round(ema50, 2),
            "sma200": round(sma200, 2),
            "bars": [[b[0], b[4]] for b in bars]
        }
    except Exception as e:
        print(f"NIFTY fetch error: {e}")
        return cached_market


SECTOR_URLS = [
    "https://nsearchives.nseindia.com/content/indices/ind_niftytotalmarket_list.csv",
]


def get_sector_map():
    """SYMBOL -> NSE industry/sector, from the official Nifty Total Market list."""
    out = {}
    for url in SECTOR_URLS:
        try:
            resp = requests.get(url, headers=HEADERS, timeout=25)
            resp.raise_for_status()
            df = pd.read_csv(io.StringIO(resp.text))
            df.columns = [c.strip().upper() for c in df.columns]
            if "SYMBOL" in df.columns and "INDUSTRY" in df.columns:
                for sym, ind in zip(df["SYMBOL"], df["INDUSTRY"]):
                    if pd.notna(sym) and pd.notna(ind):
                        out.setdefault(str(sym).strip().upper(), str(ind).strip())
            print(f"Sector map: {len(out)} symbols after {url}")
        except Exception as e:
            print(f"Sector list failed {url}: {e}")
    return out


def fetch_mcap_cr(sym):
    """Market cap in INR crore (1 Cr = 1e7) via yfinance fast_info; None if unavailable."""
    try:
        mc = yf.Ticker(f"{sym}.NS").fast_info["marketCap"]
        return sym, (round(float(mc) / 1e7, 1) if mc else None)
    except Exception:
        return sym, None


def fetch_all_eod():
    t0 = time.time()
    existing_map, cached_market = load_existing_cache()
    symbol_meta = get_nse_equity_list()
    custom_set = {s.strip().upper() for s in CUSTOM_WATCHLIST if s.strip()}

    for s in custom_set:
        if s not in symbol_meta:
            symbol_meta[s] = {"name": s, "listingDate": ""}

    sector_map = get_sector_map()
    market_info = fetch_nifty_index(cached_market)
    all_symbols = sorted(symbol_meta.keys())

    final_bars = {}
    full_refresh_syms = set()

    if not existing_map:
        # Cold start or FORCE_FULL=1: fetch full 5y history for all symbols
        print(f"Running FULL 5y download for {len(all_symbols)} symbols...")
        fetched_5y = download_batches(all_symbols, HISTORY_PERIOD, "FULL-5Y")
        final_bars.update(fetched_5y)
        full_refresh_syms.update(fetched_5y.keys())
    else:
        cached_syms = [s for s in all_symbols if s in existing_map]
        uncached_syms = [s for s in all_symbols if s not in existing_map]
        print(f"Incremental mode: {len(cached_syms)} cached symbols, {len(uncached_syms)} uncached symbols")

        # Step 1: Download 10d incremental bars for all cached symbols
        inc_fetched = download_batches(cached_syms, INCREMENTAL_PERIOD, "INC-10D")
        need_full = []
        for sym in cached_syms:
            old_bars = existing_map[sym]["b"]
            new_bars = inc_fetched.get(sym, [])
            merged, needs_5y = merge_incremental_bars(old_bars, new_bars)
            if needs_5y:
                need_full.append(sym)
            else:
                final_bars[sym] = merged

        # Step 2: Probe uncached symbols with 1mo window to find newly liquid stocks / IPOs
        if uncached_syms:
            probe_fetched = download_batches(uncached_syms, PROBE_PERIOD, "PROBE-1M")
            newly_qualified = [
                sym for sym, bars in probe_fetched.items()
                if passes_liquidity(sym, bars, custom_set)
            ]
            print(f"Probe found {len(newly_qualified)} newly qualifying symbols out of {len(uncached_syms)} uncached.")
            need_full.extend(newly_qualified)

        # Step 3: Download full 5y ONLY for adjusted stocks + newly qualified symbols
        need_full = sorted(set(need_full))
        if need_full:
            print(f"Fetching full 5y history for {len(need_full)} adjusted/new symbols...")
            refetched = download_batches(need_full, HISTORY_PERIOD, "REFRESH-5Y")
            for sym in need_full:
                if sym in refetched:
                    final_bars[sym] = refetched[sym]
                    full_refresh_syms.add(sym)
                elif sym in existing_map:
                    final_bars[sym] = existing_map[sym]["b"]

    # Build output stock list applying liquidity & price filters
    stocks_out = []
    latest_date = ""
    for sym in all_symbols:
        bars = final_bars.get(sym)
        if not bars or not passes_liquidity(sym, bars, custom_set):
            continue
        if bars[-1][0] > latest_date:
            latest_date = bars[-1][0]
        meta = symbol_meta.get(sym, {})
        old_item = existing_map.get(sym)
        stocks_out.append({
            "s": sym,
            "n": meta.get("name", sym),
            "ld": meta.get("listingDate", "") or (old_item.get("ld", "") if old_item else ""),
            "w": 1 if sym in custom_set else 0,
            "sec": sector_map.get(sym, "") or (old_item.get("sec", "") if old_item else ""),
            "b": bars
        })

    # Smart Market Cap update:
    # - Fetch fresh fast_info on Fridays, cold starts, FORCE_FULL, new/adjusted stocks, or missing mc
    # - On Mon-Thu for unchanged cached stocks, scale previous mc by new_close / old_close
    is_friday = datetime.now(timezone.utc).weekday() == 4
    mcap_to_fetch = []
    for s in stocks_out:
        sym = s["s"]
        old_item = existing_map.get(sym)
        old_mc = old_item.get("mc") if old_item else None
        if FORCE_FULL or is_friday or not existing_map or sym in full_refresh_syms or old_mc is None:
            mcap_to_fetch.append(sym)
        else:
            old_close = old_item["b"][-1][4]
            new_close = s["b"][-1][4]
            s["mc"] = round(old_mc * (new_close / old_close), 1) if old_close > 0 else old_mc

    if mcap_to_fetch:
        print(f"Fetching market caps for {len(mcap_to_fetch)}/{len(stocks_out)} stocks...")
        with ThreadPoolExecutor(max_workers=8) as ex:
            caps = dict(ex.map(fetch_mcap_cr, mcap_to_fetch))
        for s in stocks_out:
            if s["s"] in caps:
                old_mc = existing_map[s["s"]].get("mc") if s["s"] in existing_map else None
                s["mc"] = caps[s["s"]] if caps[s["s"]] is not None else old_mc
    else:
        print(f"Scaled cached market caps for all {len(stocks_out)} stocks (0 fast_info calls).")

    os.makedirs("data", exist_ok=True)
    payload = {
        "v": 3,
        "tradingDate": latest_date or datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "updatedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "count": len(stocks_out),
        "market": market_info,
        "stocks": stocks_out
    }

    raw_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    with gzip.open(GZ_PATH, "wb", compresslevel=9) as f:
        f.write(raw_bytes)

    gz_mb = os.path.getsize(GZ_PATH) / (1024 * 1024)
    raw_mb = len(raw_bytes) / (1024 * 1024)
    elapsed = time.time() - t0
    print(f"Saved {len(stocks_out)} NSE stocks to {GZ_PATH} ({gz_mb:.2f} MB gzipped from {raw_mb:.2f} MB) in {elapsed:.1f}s")


if __name__ == "__main__":
    fetch_all_eod()
