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
# 2. UNIVERSE & HISTORY SETTINGS (5-YEAR DAILY EOD)
# ==========================================
MIN_PRICE = 20           # Minimum closing price (INR)
MIN_TURNOVER_CR = 0.5    # Minimum 20-day avg daily turnover in INR Cr
HISTORY_PERIOD = "5y"    # Full 5-year daily history for Multi-Year Breakout (104/156/260 weeks)
MAX_BARS = 1300          # ~5.2 years of daily trading sessions
BATCH_SIZE = 80          # Symbols per yfinance batch

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/csv,application/json,*/*"
}

# Official NSE Constituent CSVs for Sidebar Universe Index Filters
INDEX_CONSTITUENT_URLS = {
    "N500":  ["https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv"],
    "N50":   ["https://nsearchives.nseindia.com/content/indices/ind_nifty50list.csv"],
    "NN50":  ["https://nsearchives.nseindia.com/content/indices/ind_niftynext50list.csv"],
    "M150":  ["https://nsearchives.nseindia.com/content/indices/ind_niftymidcap150list.csv"],
    "S250":  ["https://nsearchives.nseindia.com/content/indices/ind_niftysmallcap250list.csv"],
    "MC250": [
        "https://nsearchives.nseindia.com/content/indices/ind_niftymicrocap250_list.csv",
        "https://nsearchives.nseindia.com/content/indices/ind_niftymicrocap250list.csv",
    ],
}

# Full Set of Chartable & Live-Trackable NSE Indices (Broad + Sectoral)
# Each entry: (Symbol, Display Name, Category, [Yahoo candidate tickers], Optional constituent tag for synthetic fallback)
NSE_INDICES_SPEC = [
    ("NIFTY 50",       "Nifty 50 Index",           "broad",  ["^NSEI"],                         "N50"),
    ("NIFTY NEXT 50",  "Nifty Next 50 Index",      "broad",  ["^NSMIDCP"],                      "NN50"),
    ("NIFTY 500",      "Nifty 500 Index",          "broad",  ["^CRSLDX"],                       "N500"),
    ("BANK NIFTY",     "Nifty Bank Index",         "broad",  ["^NSEBANK"],                      None),
    ("MIDCAP 150",     "Nifty Midcap 150 Index",   "broad",  ["NIFTYMIDCAP150.NS", "^NSEMDCP50"], "M150"),
    ("SMALLCAP 250",   "Nifty Smallcap 250 Index", "broad",  ["NIFTYSMLCAP250.NS", "^CNXSC"],   "S250"),
    ("MICROCAP 250",   "Nifty Microcap 250 Index", "broad",  [],                                "MC250"),
    ("INDIA VIX",      "India VIX Volatility",     "broad",  ["^INDIAVIX"],                     None),
    ("NIFTY IT",       "Nifty IT Index",           "sector", ["^CNXIT"],                        None),
    ("NIFTY PHARMA",   "Nifty Pharma Index",       "sector", ["^CNXPHARMA"],                    None),
    ("NIFTY AUTO",     "Nifty Auto Index",         "sector", ["^CNXAUTO"],                      None),
    ("NIFTY FMCG",     "Nifty FMCG Index",         "sector", ["^CNXFMCG"],                      None),
    ("NIFTY METAL",    "Nifty Metal Index",        "sector", ["^CNXMETAL"],                     None),
    ("NIFTY ENERGY",   "Nifty Energy Index",       "sector", ["^CNXENERGY"],                    None),
    ("NIFTY REALTY",   "Nifty Realty Index",       "sector", ["^CNXREALTY"],                    None),
    ("NIFTY INFRA",    "Nifty Infra Index",        "sector", ["^CNXINFRA"],                     None),
    ("NIFTY FIN SERV", "Nifty Financial Services", "sector", ["^CNXFIN"],                       None),
    ("NIFTY PSU BANK", "Nifty PSU Bank Index",     "sector", ["^CNXPSUBANK"],                   None),
    ("NIFTY MEDIA",    "Nifty Media Index",        "sector", ["^CNXMEDIA"],                     None),
]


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


def get_index_memberships():
    """Fetch official NSE constituent CSVs -> ({sym: [tags]}, {tag: set(syms)})."""
    sym_tags = {}
    tag_sets = {}
    for code, urls in INDEX_CONSTITUENT_URLS.items():
        syms = set()
        for url in urls:
            try:
                resp = requests.get(url, headers=HEADERS, timeout=25)
                resp.raise_for_status()
                df = pd.read_csv(io.StringIO(resp.text))
                df.columns = [c.strip().upper() for c in df.columns]
                if "SYMBOL" in df.columns:
                    for raw_s in df["SYMBOL"].dropna():
                        s = str(raw_s).strip().upper()
                        if s:
                            syms.add(s)
                if syms:
                    print(f"Index {code}: loaded {len(syms)} constituents from {url}")
                    break
            except Exception as e:
                print(f"Index {code} failed {url}: {e}")
        tag_sets[code] = syms
        for s in syms:
            sym_tags.setdefault(s, []).append(code)
    return sym_tags, tag_sets


def extract_bars(sub_df, max_bars=MAX_BARS):
    sub_df = sub_df.dropna(subset=["Open", "High", "Low", "Close"]).tail(max_bars)
    bars = []
    for idx, row in sub_df.iterrows():
        o = float(row["Open"].iloc[0] if hasattr(row["Open"], "iloc") else row["Open"])
        h = float(row["High"].iloc[0] if hasattr(row["High"], "iloc") else row["High"])
        l = float(row["Low"].iloc[0] if hasattr(row["Low"], "iloc") else row["Low"])
        c = float(row["Close"].iloc[0] if hasattr(row["Close"], "iloc") else row["Close"])
        v_raw = row["Volume"].iloc[0] if hasattr(row["Volume"], "iloc") else row["Volume"]
        v = 0 if pd.isna(v_raw) else max(0, int(v_raw))
        if c <= 0 or h < l:
            continue
        label = idx.strftime("%Y-%m-%d")
        bars.append([label, round(o, 2), round(h, 2), round(l, 2), round(c, 2), v])
    return bars


def build_synthetic_index_bars(stocks_out, member_syms, max_bars=MAX_BARS):
    """Build an equal-weighted daily OHLC index (base 1000) from constituent stocks when Yahoo lacks a direct ticker."""
    if not member_syms:
        return []
    members = [s for s in stocks_out if s["s"] in member_syms and len(s.get("b") or []) >= 20]
    if len(members) < 5:
        return []

    by_date = {}
    for st in members:
        b = st["b"]
        for i in range(1, len(b)):
            pc = b[i - 1][4]
            if pc <= 0:
                continue
            d, o, h, l, c, v = b[i]
            rec = by_date.get(d)
            if rec is None:
                rec = [0.0, 0.0, 0.0, 0.0, 0, 0]
                by_date[d] = rec
            rec[0] += (o - pc) / pc
            rec[1] += (h - pc) / pc
            rec[2] += (l - pc) / pc
            rec[3] += (c - pc) / pc
            rec[4] += v
            rec[5] += 1

    dates = sorted(by_date.keys())[-max_bars:]
    out = []
    val = 1000.0
    for d in dates:
        ro, rh, rl, rc, vsum, cnt = by_date[d]
        if cnt < 5:
            continue
        bo = val * (1.0 + ro / cnt)
        bh = val * (1.0 + rh / cnt)
        bl = val * (1.0 + rl / cnt)
        bc = val * (1.0 + rc / cnt)
        bh = max(bh, bo, bc)
        bl = min(bl, bo, bc)
        if bc > 0:
            out.append([d, round(bo, 2), round(bh, 2), round(bl, 2), round(bc, 2), int(vsum)])
            val = bc
    return out


def fetch_all_indices(stocks_out, tag_sets):
    """Fetch 5-year daily OHLCV for all Broad + Sectoral NSE indices (with synthetic fallback where needed)."""
    indices_out = []
    nifty_bars = None

    for sym, name, cat, yt_list, fallback_tag in NSE_INDICES_SPEC:
        bars = []
        used_yt = ""
        for yt in yt_list:
            try:
                df = yf.download(yt, period=HISTORY_PERIOD, interval="1d", auto_adjust=True, progress=False)
                if df is not None and not df.empty:
                    b = extract_bars(df)
                    if len(b) >= 30:
                        bars = b
                        used_yt = yt
                        break
            except Exception as e:
                print(f"Index {sym} ({yt}) error: {e}")

        if not bars and fallback_tag and fallback_tag in tag_sets:
            bars = build_synthetic_index_bars(stocks_out, tag_sets[fallback_tag])
            if bars:
                print(f"Index {sym}: built synthetic 5Y index ({len(bars)} bars) from {fallback_tag}")

        if bars:
            if sym == "NIFTY 50":
                nifty_bars = bars
            indices_out.append({
                "s": sym,
                "n": name,
                "cat": cat,
                "yt": used_yt,
                "b": bars,
            })
            print(f"Index {sym}: {len(bars)} daily bars (last {bars[-1][0]} @ {bars[-1][4]})")
        else:
            print(f"Index {sym}: skipped (no data)")

    # Build global market regime info from NIFTY 50 bars
    market_info = None
    if nifty_bars:
        closes = [b[4] for b in nifty_bars]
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

        market_info = {
            "symbol": "NIFTY 50",
            "regime": regime,
            "close": round(last_c, 2),
            "ema50": round(ema50, 2),
            "sma200": round(sma200, 2),
            "bars": [[b[0], b[4]] for b in nifty_bars],
        }

    return indices_out, market_info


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

    if prev_info:
        prev_mc, prev_close = prev_info
        if prev_close and prev_close > 0 and last_close > 0:
            return sym, round(prev_mc * (last_close / prev_close), 1)
        return sym, round(prev_mc, 1)

    return sym, None


def fetch_all_eod():
    gz_path = os.path.join("data", "eod_data.json.gz")
    prev_mcap_map = load_prev_mcap_map(gz_path)

    symbol_meta = get_nse_equity_list()
    custom_set = {s.strip().upper() for s in CUSTOM_WATCHLIST if s.strip()}

    for s in custom_set:
        if s not in symbol_meta:
            symbol_meta[s] = {"name": s, "listingDate": ""}

    sym_idx_tags, idx_tag_sets = get_index_memberships()
    all_idx_members = set().union(*idx_tag_sets.values()) if idx_tag_sets else set()
    for s in all_idx_members:
        if s not in symbol_meta:
            symbol_meta[s] = {"name": s, "listingDate": ""}

    sector_map = get_sector_map()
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

                # Always keep Custom Watchlist & official Nifty 500/Microcap 250 constituents
                if sym not in custom_set and sym not in all_idx_members:
                    if last_close < MIN_PRICE or avg_turnover_cr < MIN_TURNOVER_CR:
                        continue

                if bars[-1][0] > latest_date:
                    latest_date = bars[-1][0]

                meta = symbol_meta.get(sym, {})
                rec = {
                    "s": sym,
                    "n": meta.get("name", sym),
                    "ld": meta.get("listingDate", ""),
                    "w": 1 if sym in custom_set else 0,
                    "sec": sector_map.get(sym, ""),
                    "b": bars,
                }
                tags = sym_idx_tags.get(sym)
                if tags:
                    rec["idx"] = tags
                stocks_out.append(rec)
            except Exception:
                continue

        time.sleep(1.2)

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

    print("Fetching 5-year NSE Broad & Sectoral Indices...")
    indices_out, market_info = fetch_all_indices(stocks_out, idx_tag_sets)

    os.makedirs("data", exist_ok=True)
    updated_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    final_date = latest_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")

    payload = {
        "v": 4,
        "tradingDate": final_date,
        "updatedAt": updated_at,
        "count": len(stocks_out),
        "market": market_info,
        "indices": indices_out,
        "stocks": stocks_out,
    }

    raw_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    with gzip.open(gz_path, "wb", compresslevel=9) as f:
        f.write(raw_bytes)

    gz_mb = os.path.getsize(gz_path) / (1024 * 1024)
    raw_mb = len(raw_bytes) / (1024 * 1024)
    print(f"Saved {len(stocks_out)} NSE stocks + {len(indices_out)} indices to {gz_path} ({gz_mb:.2f} MB gzipped from {raw_mb:.2f} MB)")


if __name__ == "__main__":
    fetch_all_eod()