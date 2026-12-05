import gzip
import io
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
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
# 2. UNIVERSE & HISTORY SETTINGS (5-YEAR EOD)
# ==========================================
MIN_PRICE = 20           # Minimum closing price (INR)
MIN_TURNOVER_CR = 0.5    # Minimum 20-day avg daily turnover in ₹ Cr
HISTORY_PERIOD = "5y"    # Full 5-year history (covers 19M Early Uptrend + 2-5Y MYBO)
MAX_BARS = 1300
BATCH_SIZE = 80
FETCH_MCAP = True        # Fetch Market Cap (₹ Cr) via fast_info in parallel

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


def extract_bars(sub_df):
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


def fetch_mcap_one(sym):
    try:
        fi = yf.Ticker(f"{sym}.NS").fast_info
        mc = fi.get("marketCap", None) if hasattr(fi, "get") else getattr(fi, "market_cap", None)
        if mc and mc > 0:
            return sym, round(float(mc) / 1e7, 1)  # Convert INR to ₹ Crores
    except Exception:
        pass
    return sym, None


def fetch_nifty_index():
    try:
        df = yf.download("^NSEI", period=HISTORY_PERIOD, interval="1d", auto_adjust=True, progress=False)
        if df.empty:
            return None
        bars = extract_bars(df)
        if not bars:
            return None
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


def fetch_all_eod():
    symbol_meta = get_nse_equity_list()
    custom_set = {s.strip().upper() for s in CUSTOM_WATCHLIST if s.strip()}

    for s in custom_set:
        if s not in symbol_meta:
            symbol_meta[s] = {"name": s, "listingDate": ""}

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
                    "mc": None,
                    "w": 1 if sym in custom_set else 0,
                    "b": bars
                })
            except Exception:
                continue

        time.sleep(1.0)

    # Fetch Market Cap (₹ Cr) in parallel for surviving liquid stocks
    if FETCH_MCAP and stocks_out:
        print(f"Fetching Market Cap for {len(stocks_out)} liquid stocks...")
        mcap_map = {}
        with ThreadPoolExecutor(max_workers=12) as ex:
            futs = [ex.submit(fetch_mcap_one, s["s"]) for s in stocks_out]
            for fut in as_completed(futs):
                sym, mc = fut.result()
                if mc is not None:
                    mcap_map[sym] = mc
        for s in stocks_out:
            if s["s"] in mcap_map:
                s["mc"] = mcap_map[s["s"]]
        print(f"Populated Market Cap for {len(mcap_map)}/{len(stocks_out)} stocks.")

    os.makedirs("data", exist_ok=True)
    payload = {
        "v": 4,
        "tradingDate": latest_date or datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "updatedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "count": len(stocks_out),
        "market": market_info,
        "stocks": stocks_out
    }

    gz_path = os.path.join("data", "eod_data.json.gz")
    raw_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    with gzip.open(gz_path, "wb", compresslevel=9) as f:
        f.write(raw_bytes)

    gz_mb = os.path.getsize(gz_path) / (1024 * 1024)
    raw_mb = len(raw_bytes) / (1024 * 1024)
    print(f"Saved {len(stocks_out)} NSE stocks to {gz_path} ({gz_mb:.2f} MB gzipped from {raw_mb:.2f} MB)")


if __name__ == "__main__":
    fetch_all_eod()
