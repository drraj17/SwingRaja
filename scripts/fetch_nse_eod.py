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
# 2. UNIVERSE & HISTORY SETTINGS (5-YEAR EOD + 3-MONTH 1H)
# ==========================================
MIN_PRICE = 20           # Minimum closing price (INR)
MIN_TURNOVER_CR = 0.5    # Minimum 20-day avg daily turnover in ₹ Cr (0.5 Cr keeps mobile fast)
HISTORY_PERIOD = "5y"    # Full 5-year daily history for Multi-Year Breakout (104/156/260 weeks)
MAX_BARS = 1300          # ~5.2 years of daily trading sessions
HOURLY_PERIOD = "3mo"    # ~63 trading days (~440 hourly candles, enough to warm up 200 EMA on 1H)
MAX_1H_BARS = 460
BATCH_SIZE = 80          # Symbols per yfinance batch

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


def extract_bars(sub_df, max_bars=MAX_BARS, intraday=False):
    sub_df = sub_df.dropna(subset=["Open", "High", "Low", "Close", "Volume"]).tail(max_bars)
    bars = []
    for idx, row in sub_df.iterrows():
        o = float(row["Open"].iloc[0] if hasattr(row["Open"], "iloc") else row["Open"])
        h = float(row["High"].iloc[0] if hasattr(row["High"], "iloc") else row["High"])
        l = float(row["Low"].iloc[0] if hasattr(row["Low"], "iloc") else row["Low"])
        c = float(row["Close"].iloc[0] if hasattr(row["Close"], "iloc") else row["Close"])
        v = int(row["Volume"].iloc[0] if hasattr(row["Volume"], "iloc") else row["Volume"])
        if c <= 0 or h < l:
            continue
        ts = idx
        if intraday:
            try:
                if getattr(ts, "tzinfo", None) is not None:
                    ts = ts.tz_convert("Asia/Kolkata")
            except Exception:
                pass
            label = ts.strftime("%Y-%m-%d %H:%M")
        else:
            label = ts.strftime("%Y-%m-%d")
        bars.append([label, round(o, 2), round(h, 2), round(l, 2), round(c, 2), v])
    return bars


def backfill_daily_from_1h(daily_bars, hourly_bars):
    """If 1H bars contain newer trading day(s) than daily bars, aggregate those 1H bars into daily OHLCV."""
    if not daily_bars or not hourly_bars:
        return daily_bars, 0
    last_d = daily_bars[-1][0]
    by_day = {}
    for b in hourly_bars:
        day = b[0][:10]
        if day > last_d:
            by_day.setdefault(day, []).append(b)
    if not by_day:
        return daily_bars, 0

    added = 0
    for day in sorted(by_day.keys()):
        day_bars = by_day[day]
        o = day_bars[0][1]
        h = max(x[2] for x in day_bars)
        l = min(x[3] for x in day_bars)
        c = day_bars[-1][4]
        v = sum(x[5] for x in day_bars)
        if c > 0 and h >= l:
            daily_bars.append([day, round(o, 2), round(h, 2), round(l, 2), round(c, 2), int(v)])
            added += 1
    if len(daily_bars) > MAX_BARS:
        daily_bars = daily_bars[-MAX_BARS:]
    return daily_bars, added


def fetch_nifty_index():
    """Fetch 5-year NIFTY 50 (^NSEI) data for global market regime & RS line calculation."""
    try:
        df = yf.download("^NSEI", period=HISTORY_PERIOD, interval="1d", auto_adjust=True, progress=False)
        if df.empty:
            return None
        bars = extract_bars(df)
        if not bars:
            return None

        # Backfill today's NIFTY daily bar from 1H if Yahoo's daily bar hasn't finalized yet
        try:
            df_1h = yf.download("^NSEI", period="5d", interval="1h", auto_adjust=True, progress=False)
            if not df_1h.empty:
                h_bars = extract_bars(df_1h, max_bars=60, intraday=True)
                bars, added = backfill_daily_from_1h(bars, h_bars)
                if added:
                    print(f"NIFTY 50: backfilled {added} daily bar(s) from 1H ({bars[-1][0]})")
        except Exception:
            pass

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
        return None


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


def load_prev_mcap_map(gz_path):
    """Read previously saved market caps so transient Yahoo failures don't wipe known values."""
    prev = {}
    if not os.path.exists(gz_path):
        return prev
    try:
        with gzip.open(gz_path, "rt", encoding="utf-8") as f:
            old = json.load(f)
        for st in old.get("stocks", []):
            sym = st.get("s")
            mc = st.get("mc")
            bars = st.get("b") or []
            if sym and mc is not None and mc > 0:
                prev_close = bars[-1][4] if bars else None
                prev[sym] = (float(mc), float(prev_close) if prev_close else None)
    except Exception as e:
        print(f"Could not read previous mcap cache: {e}")
    return prev


def fetch_mcap_cr(args):
    """Market cap in INR crore (1 Cr = 1e7) with fast_info -> shares*close -> info -> cached fallback."""
    sym, last_close, prev_info = args
    t = yf.Ticker(f"{sym}.NS")

    # 1. Fast path: fast_info marketCap or shares * last_close
    try:
        fi = t.fast_info
        mc = fi.get("marketCap") if hasattr(fi, "get") else getattr(fi, "market_cap", None)
        if mc and float(mc) > 0:
            return sym, round(float(mc) / 1e7, 1)
        shares = fi.get("shares") if hasattr(fi, "get") else getattr(fi, "shares", None)
        if shares and float(shares) > 0 and last_close > 0:
            return sym, round((float(shares) * last_close) / 1e7, 1)
    except Exception:
        pass

    # 2. Fallback path: Ticker.info (handles small-caps, new IPOs, and transient fast_info gaps)
    try:
        time.sleep(0.35)
        info = t.info or {}
        mc = info.get("marketCap")
        if mc and float(mc) > 0:
            return sym, round(float(mc) / 1e7, 1)
        shares = info.get("sharesOutstanding") or info.get("impliedSharesOutstanding")
        if shares and float(shares) > 0 and last_close > 0:
            return sym, round((float(shares) * last_close) / 1e7, 1)
    except Exception:
        pass

    # 3. Last-known cached mcap adjusted by price ratio
    if prev_info:
        prev_mc, prev_close = prev_info
        if prev_close and prev_close > 0 and last_close > 0:
            return sym, round(prev_mc * (last_close / prev_close), 1)
        return sym, round(prev_mc, 1)

    return sym, None


def fetch_1h_bars_map(symbols):
    """Fetch 3-month 1H bars for the filtered liquid NSE universe."""
    bars_map = {}
    if not symbols:
        return bars_map
    total_batches = (len(symbols) - 1) // BATCH_SIZE + 1
    for i in range(0, len(symbols), BATCH_SIZE):
        batch = symbols[i : i + BATCH_SIZE]
        yf_tickers = [f"{s}.NS" for s in batch]
        print(f"[1H] Batch {i // BATCH_SIZE + 1}/{total_batches} ({len(batch)} symbols)...")
        try:
            df = yf.download(
                tickers=yf_tickers,
                period=HOURLY_PERIOD,
                interval="1h",
                group_by="ticker",
                auto_adjust=True,
                threads=True,
                progress=False,
            )
        except Exception as e:
            print(f"[1H] Batch error: {e}")
            continue

        for sym in batch:
            tkr = f"{sym}.NS"
            try:
                sub = df[tkr] if len(batch) > 1 else df
                bars = extract_bars(sub, max_bars=MAX_1H_BARS, intraday=True)
                if len(bars) >= 5:
                    bars_map[sym] = bars
            except Exception:
                continue

        time.sleep(1.0)
    return bars_map


def fetch_all_eod():
    gz_path = os.path.join("data", "eod_data.json.gz")
    prev_mcap_map = load_prev_mcap_map(gz_path)

    symbol_meta = get_nse_equity_list()
    custom_set = {s.strip().upper() for s in CUSTOM_WATCHLIST if s.strip()}

    for s in custom_set:
        if s not in symbol_meta:
            symbol_meta[s] = {"name": s, "listingDate": ""}

    sector_map = get_sector_map()
    market_info = fetch_nifty_index()
    all_symbols = sorted(symbol_meta.keys())
    stocks_out = []
    latest_date = ""

    total_batches = (len(all_symbols) - 1) // BATCH_SIZE + 1
    for i in range(0, len(all_symbols), BATCH_SIZE):
        batch = all_symbols[i : i + BATCH_SIZE]
        yf_tickers = [f"{s}.NS" for s in batch]
        print(f"Batch {i // BATCH_SIZE + 1}/{total_batches} ({len(batch)} symbols)...")

        try:
            df = yf.download(
                tickers=yf_tickers,
                period=HISTORY_PERIOD,
                interval="1d",
                group_by="ticker",
                auto_adjust=True,
                threads=True,
                progress=False,
            )
        except Exception as e:
            print(f"Batch error: {e}")
            continue

        for sym in batch:
            tkr = f"{sym}.NS"
            try:
                sub = df[tkr] if len(batch) > 1 else df
                bars = extract_bars(sub)
                if len(bars) < 15:
                    continue

                last_close = bars[-1][4]
                recent20 = bars[-20:]
                avg_turnover_cr = sum(b[4] * b[5] for b in recent20) / max(1, len(recent20)) / 1e7

                if sym not in custom_set:
                    if last_close < MIN_PRICE or avg_turnover_cr < MIN_TURNOVER_CR:
                        continue

                if bars[-1][0] > latest_date:
                    latest_date = bars[-1][0]

                meta = symbol_meta.get(sym, {})
                stocks_out.append({
                    "s": sym,
                    "n": meta.get("name", sym),
                    "ld": meta.get("listingDate", ""),
                    "w": 1 if sym in custom_set else 0,
                    "sec": sector_map.get(sym, ""),
                    "b": bars
                })
            except Exception:
                continue

        time.sleep(1.2)

    # Fetch 1H bars BEFORE saving daily data so any lagging daily candle is backfilled from 1H
    bars_1h_map = fetch_1h_bars_map([s["s"] for s in stocks_out])

    backfilled_stocks = 0
    for s in stocks_out:
        h_bars = bars_1h_map.get(s["s"])
        if h_bars:
            s["b"], added = backfill_daily_from_1h(s["b"], h_bars)
            if added:
                backfilled_stocks += 1
            if s["b"] and s["b"][-1][0] > latest_date:
                latest_date = s["b"][-1][0]
    if backfilled_stocks:
        print(f"Backfilled missing latest daily bar from 1H for {backfilled_stocks}/{len(stocks_out)} stocks")

    print(f"Fetching market caps for {len(stocks_out)} stocks...")
    mcap_args = [(s["s"], s["b"][-1][4], prev_mcap_map.get(s["s"])) for s in stocks_out]
    with ThreadPoolExecutor(max_workers=5) as ex:
        caps = dict(ex.map(fetch_mcap_cr, mcap_args))
    missing_mc = 0
    for s in stocks_out:
        s["mc"] = caps.get(s["s"])
        if s["mc"] is None:
            missing_mc += 1
    print(f"Market cap populated for {len(stocks_out) - missing_mc}/{len(stocks_out)} stocks ({missing_mc} missing)")

    os.makedirs("data", exist_ok=True)
    updated_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    final_date = latest_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")

    payload = {
        "v": 3,
        "tradingDate": final_date,
        "updatedAt": updated_at,
        "count": len(stocks_out),
        "market": market_info,
        "stocks": stocks_out
    }

    raw_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    with gzip.open(gz_path, "wb", compresslevel=9) as f:
        f.write(raw_bytes)

    gz_mb = os.path.getsize(gz_path) / (1024 * 1024)
    raw_mb = len(raw_bytes) / (1024 * 1024)
    print(f"Saved {len(stocks_out)} NSE stocks to {gz_path} ({gz_mb:.2f} MB gzipped from {raw_mb:.2f} MB)")

    payload_1h = {
        "v": 1,
        "interval": "1h",
        "tradingDate": final_date,
        "updatedAt": updated_at,
        "count": len(bars_1h_map),
        "bars": bars_1h_map,
    }
    gz_1h_path = os.path.join("data", "eod_1h.json.gz")
    raw_1h_bytes = json.dumps(payload_1h, separators=(",", ":")).encode("utf-8")
    with gzip.open(gz_1h_path, "wb", compresslevel=9) as f:
        f.write(raw_1h_bytes)
    gz_1h_mb = os.path.getsize(gz_1h_path) / (1024 * 1024)
    raw_1h_mb = len(raw_1h_bytes) / (1024 * 1024)
    print(f"Saved 1H bars for {len(bars_1h_map)} NSE stocks to {gz_1h_path} ({gz_1h_mb:.2f} MB gzipped from {raw_1h_mb:.2f} MB)")


if __name__ == "__main__":
    fetch_all_eod()
