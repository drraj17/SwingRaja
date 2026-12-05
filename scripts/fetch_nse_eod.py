import io
import json
import os
import time
from datetime import datetime
import pandas as pd
import requests
import yfinance as yf

# ==========================================
# 1. CUSTOM WATCHLIST (Always included, bypasses filters)
# ==========================================
CUSTOM_WATCHLIST = [
    "TRENT", "BEL", "HAL", "DIXON", "TITAN",
    "RELIANCE", "TATAMOTORS", "PERSISTENT", "POLYCAB", "SUZLON"
]

# ==========================================
# 2. FILTERS (Keeps mobile loading fast)
# Set both to 0 if you want literally every NSE stock
# ==========================================
MIN_PRICE = 20          # Minimum closing price (INR)
MIN_AVG_VOL = 50000     # Minimum 20-day average daily volume
HISTORY_DAYS = 260      # ~1 year (enough for 200 SMA & 1Y returns)
BATCH_SIZE = 100        # Symbols per yfinance batch

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/csv,application/json,*/*"
}


def get_nse_equity_list():
    """Fetch all active EQ-series symbols from NSE official CSV."""
    urls = [
        "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv",
        "https://archives.nseindia.com/content/equities/EQUITY_L.csv",
        "https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv",
    ]
    for url in urls:
        try:
            resp = requests.get(url, headers=HEADERS, timeout=20)
            resp.raise_for_status()
            df = pd.read_csv(io.StringIO(resp.text))
            df.columns = [c.strip().upper() for c in df.columns]

            if "SERIES" in df.columns:
                df = df[df["SERIES"].str.strip() == "EQ"]

            sym_col = "SYMBOL"
            name_col = "NAME OF COMPANY" if "NAME OF COMPANY" in df.columns else (
                "COMPANY NAME" if "COMPANY NAME" in df.columns else sym_col
            )
            symbols = {
                str(row[sym_col]).strip(): str(row[name_col]).strip()
                for _, row in df.iterrows()
                if pd.notna(row[sym_col])
            }
            print(f"Loaded {len(symbols)} symbols from {url}")
            return symbols
        except Exception as e:
            print(f"Failed {url}: {e}")

    print("Fallback: using CUSTOM_WATCHLIST only.")
    return {s: s for s in CUSTOM_WATCHLIST}


def fetch_all_eod():
    symbol_map = get_nse_equity_list()

    # Merge custom watchlist
    custom_set = {s.strip().upper() for s in CUSTOM_WATCHLIST if s.strip()}
    for s in custom_set:
        if s not in symbol_map:
            symbol_map[s] = s

    all_symbols = sorted(symbol_map.keys())
    stocks_out = []
    latest_date = ""

    for i in range(0, len(all_symbols), BATCH_SIZE):
        batch = all_symbols[i : i + BATCH_SIZE]
        yf_tickers = [f"{s}.NS" for s in batch]
        print(f"Fetching batch {i // BATCH_SIZE + 1}/{(len(all_symbols) - 1) // BATCH_SIZE + 1} ({len(batch)} stocks)...")

        try:
            df = yf.download(
                tickers=yf_tickers,
                period="15mo",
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
                sub = sub.dropna(subset=["Open", "High", "Low", "Close", "Volume"])
                if len(sub) < 30:
                    continue

                sub = sub.tail(HISTORY_DAYS)
                last_close = float(sub["Close"].iloc[-1])
                avg_vol = float(sub["Volume"].tail(20).mean())

                # Apply liquidity filter unless in CUSTOM_WATCHLIST
                if sym not in custom_set:
                    if last_close < MIN_PRICE or avg_vol < MIN_AVG_VOL:
                        continue

                candles = []
                for idx, row in sub.iterrows():
                    d_str = idx.strftime("%Y-%m-%d")
                    candles.append({
                        "d": d_str,
                        "o": round(float(row["Open"]), 2),
                        "h": round(float(row["High"]), 2),
                        "l": round(float(row["Low"]), 2),
                        "c": round(float(row["Close"]), 2),
                        "v": int(row["Volume"]),
                    })

                if candles[-1]["d"] > latest_date:
                    latest_date = candles[-1]["d"]

                stocks_out.append({
                    "symbol": sym,
                    "name": symbol_map.get(sym, sym),
                    "sector": "Watchlist" if sym in custom_set else "NSE",
                    "watchlist": sym in custom_set,
                    "data": candles,
                })
            except Exception:
                continue

        time.sleep(1.5)  # Avoid Yahoo Finance rate limiting

    os.makedirs("data", exist_ok=True)
    payload = {
        "updated_at": latest_date or datetime.utcnow().strftime("%Y-%m-%d"),
        "count": len(stocks_out),
        "stocks": stocks_out,
    }

    out_path = os.path.join("data", "eod_data.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, separators=(",", ":"))

    size_mb = os.path.getsize(out_path) / (1024 * 1024)
    print(f"Saved {len(stocks_out)} stocks to {out_path} ({size_mb:.2f} MB)")


if __name__ == "__main__":
    fetch_all_eod()
