import gzip
import io
import json
import os
import sys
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
BATCH_SIZE = 60          # Symbols per yfinance batch (safer against Yahoo rate-limits)
MIN_VALID_STOCKS = 100   # Safety guard: refuse to overwrite eod_data.json.gz if fewer stocks fetched

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "text/csv,application/json,text/plain,*/*",
    "Accept-Language": "en-US,en;q=0.9",
}

# Official NSE Constituent CSVs — niftyindices.com FIRST (403-safe on GitHub Actions), nsearchives as fallback
INDEX_CONSTITUENT_URLS = {
    "N500": [
        "https://www.niftyindices.com/IndexConstituent/ind_nifty500list.csv",
        "https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv",
    ],
    "N50": [
        "https://www.niftyindices.com/IndexConstituent/ind_nifty50list.csv",
        "https://nsearchives.nseindia.com/content/indices/ind_nifty50list.csv",
    ],
    "NN50": [
        "https://www.niftyindices.com/IndexConstituent/ind_niftynext50list.csv",
        "https://nsearchives.nseindia.com/content/indices/ind_niftynext50list.csv",
    ],
    "M150": [
        "https://www.niftyindices.com/IndexConstituent/ind_niftymidcap150list.csv",
        "https://nsearchives.nseindia.com/content/indices/ind_niftymidcap150list.csv",
    ],
    "S250": [
        "https://www.niftyindices.com/IndexConstituent/ind_niftysmallcap250list.csv",
        "https://nsearchives.nseindia.com/content/indices/ind_niftysmallcap250list.csv",
    ],
    "MC250": [
        "https://www.niftyindices.com/IndexConstituent/ind_niftymicrocap250_list.csv",
        "https://nsearchives.nseindia.com/content/indices/ind_niftymicrocap250_list.csv",
        "https://www.niftyindices.com/IndexConstituent/ind_niftymicrocap250list.csv",
    ],
}

SECTOR_URLS = [
    "https://www.niftyindices.com/IndexConstituent/ind_niftytotalmarket_list.csv",
    "https://nsearchives.nseindia.com/content/indices/ind_niftytotalmarket_list.csv",
]

# Full Set of Chartable & Live-Trackable NSE Indices (Broad + Sectoral)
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


def load_repo_symbol_cache(gz_path):
    """Recover symbol metadata, market caps, and previous index tags from existing repo data files."""
    prev_meta = {}
    prev_mcap = {}
    prev_idx = {}
    prev_count = 0

    if os.path.exists(gz_path):
        try:
            with gzip.open(gz_path, "rt", encoding="utf-8") as f:
                old = json.load(f)
            old_stocks = old.get("stocks", [])
            prev_count = len(old_stocks)
            for st in old_stocks:
                sym = str(st.get("s") or "").strip().upper()
                if not sym:
                    continue
                prev_meta[sym] = {
                    "name": str(st.get("n") or sym).strip(),
                    "listingDate": str(st.get("ld") or "").strip(),
                }
                if isinstance(st.get("idx"), list) and st["idx"]:
                    prev_idx[sym] = list(st["idx"])
                mc = st.get("mc")
                bars = st.get("b") or []
                if mc is not None and mc > 0:
                    prev_close = bars[-1][4] if bars else None
                    prev_mcap[sym] = (float(mc), float(prev_close) if prev_close else None)
            print(f"Repo cache (eod_data.json.gz): {prev_count} stocks, {len(prev_mcap)} mcaps")
        except Exception as e:
            print(f"Could not read previous eod_data.json.gz: {e}")

    # Also harvest symbols from data/industry.json, data/results.json, data/shareholding.json
    # so even if eod_data.json.gz was emptied AND NSE blocks 403, we still have the full NSE universe!
    for aux_name in ("industry.json", "results.json", "shareholding.json"):
        aux_path = os.path.join("data", aux_name)
        if not os.path.exists(aux_path):
            continue
        try:
            with open(aux_path, "r", encoding="utf-8") as f:
                raw = json.load(f)
            mapping = raw.get("stocks") or raw.get("data") or raw.get("map") or raw
            added = 0
            if isinstance(mapping, dict):
                for k in mapping.keys():
                    sym = str(k).strip().upper()
                    if sym and sym.replace("&", "").replace("-", "").isalnum() and len(sym) <= 20:
                        if sym not in prev_meta:
                            prev_meta[sym] = {"name": sym, "listingDate": ""}
                            added += 1
            if added:
                print(f"Repo fallback ({aux_name}): recovered +{added} symbols (total {len(prev_meta)})")
        except Exception as e:
            print(f"Could not read {aux_name}: {e}")

    return prev_meta, prev_mcap, prev_idx, prev_count


def get_nse_equity_list(repo_meta):
    """Fetch active EQ-series symbols from NSE EQUITY_L.csv, with niftyindices + repo cache fallback."""
    urls = [
        "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv",
        "https://archives.nseindia.com/content/equities/EQUITY_L.csv",
        "https://www.niftyindices.com/IndexConstituent/ind_niftytotalmarket_list.csv",
        "https://www.niftyindices.com/IndexConstituent/ind_nifty500list.csv",
    ]
    meta = dict(repo_meta)
    loaded_remote = False

    for url in urls:
        try:
            resp = requests.get(url, headers=HEADERS, timeout=25)
            resp.raise_for_status()
            if "<html" in resp.text[:300].lower():
                raise ValueError("Received HTML block page instead of CSV")
            df = pd.read_csv(io.StringIO(resp.text))
            df.columns = [c.strip().upper() for c in df.columns]

            if "SERIES" in df.columns:
                df = df[df["SERIES"].astype(str).str.strip() == "EQ"]

            sym_col = "SYMBOL"
            if sym_col not in df.columns:
                raise ValueError(f"Missing SYMBOL column (got {list(df.columns)})")

            name_col = (
                "NAME OF COMPANY" if "NAME OF COMPANY" in df.columns else
                "COMPANY NAME" if "COMPANY NAME" in df.columns else sym_col
            )
            list_col = "DATE OF LISTING" if "DATE OF LISTING" in df.columns else None

            count_url = 0
            for _, row in df.iterrows():
                if pd.isna(row[sym_col]):
                    continue
                sym = str(row[sym_col]).strip().upper()
                if not sym:
                    continue
                nm = str(row[name_col]).strip() if pd.notna(row[name_col]) else sym
                ld = parse_listing_date(row[list_col]) if list_col else ""
                prev = meta.get(sym, {})
                meta[sym] = {
                    "name": nm or prev.get("name", sym),
                    "listingDate": ld or prev.get("listingDate", ""),
                }
                count_url += 1

            print(f"Loaded {count_url} symbols from {url}")
            if count_url >= 500:
                loaded_remote = True
                break
        except Exception as e:
            print(f"Failed {url}: {e}")

    if not loaded_remote and len(meta) >= 50:
        print(f"Using cached repo + remote fallback universe ({len(meta)} symbols)")
    elif not meta:
        print("Fallback: using CUSTOM_WATCHLIST only.")
        meta = {s: {"name": s, "listingDate": ""} for s in CUSTOM_WATCHLIST}
    return meta


def get_index_memberships(prev_idx_map):
    """Fetch official NSE constituent CSVs -> ({sym: [tags]}, {tag: set(syms)})."""
    sym_tags = {}
    tag_sets = {}
    for code, urls in INDEX_CONSTITUENT_URLS.items():
        syms = set()
        for url in urls:
            try:
                resp = requests.get(url, headers=HEADERS, timeout=25)
                resp.raise_for_status()
                if "<html" in resp.text[:300].lower():
                    raise ValueError("HTML block page")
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
        # Fallback to previous repo index tags if CSV temporarily blocked
        if not syms and prev_idx_map:
            syms = {s for s, tags in prev_idx_map.items() if code in tags}
            if syms:
                print(f"Index {code}: restored {len(syms)} constituents from repo cache")
        tag_sets[code] = syms
        for s in syms:
            sym_tags.setdefault(s, []).append(code)
    return sym_tags, tag_sets


def flatten_ohlcv_df(sub_df):
    """Normalize any yfinance single- or MultiIndex DataFrame into flat Open/High/Low/Close/Volume columns."""
    if sub_df is None or sub_df.empty:
        return None
    df = sub_df.copy()
    if isinstance(df.columns, pd.MultiIndex):
        price_cols = {"Open", "High", "Low", "Close", "Volume", "Adj Close"}
        lvl0 = set(df.columns.get_level_values(0))
        lvl1 = set(df.columns.get_level_values(1))
        if lvl0 & price_cols:
            df.columns = df.columns.get_level_values(0)
        elif lvl1 & price_cols:
            df.columns = df.columns.get_level_values(1)
        else:
            df.columns = [c[-1] for c in df.columns]
    # Deduplicate column names if any
    if df.columns.duplicated().any():
        df = df.loc[:, ~df.columns.duplicated()]
    return df


def extract_ticker_df(batch_df, tkr, batch_len):
    """Safely slice a single ticker's OHLCV DataFrame from any yfinance download layout."""
    if batch_df is None or batch_df.empty:
        return None
    if isinstance(batch_df.columns, pd.MultiIndex):
        lvl0 = batch_df.columns.get_level_values(0)
        lvl1 = batch_df.columns.get_level_values(1)
        if tkr in lvl0:
            return flatten_ohlcv_df(batch_df[tkr])
        if tkr in lvl1:
            return flatten_ohlcv_df(batch_df.xs(tkr, level=1, axis=1))
        if batch_len == 1:
            return flatten_ohlcv_df(batch_df)
        return None
    return flatten_ohlcv_df(batch_df) if batch_len == 1 else None


def extract_bars(sub_df, max_bars=MAX_BARS):
    df = flatten_ohlcv_df(sub_df)
    if df is None or df.empty:
        return []
    req = ["Open", "High", "Low", "Close"]
    if not all(col in df.columns for col in req):
        return []
    df = df.dropna(subset=req).tail(max_bars)
    has_vol = "Volume" in df.columns
    bars = []
    for idx, row in df.iterrows():
        o = float(row["Open"])
        h = float(row["High"])
        l = float(row["Low"])
        c = float(row["Close"])
        v = 0
        if has_vol:
            v_raw = row["Volume"]
            v = 0 if pd.isna(v_raw) else max(0, int(float(v_raw)))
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


def get_sector_map():
    """SYMBOL -> NSE industry/sector, from the official Nifty Total Market list."""
    out = {}
    for url in SECTOR_URLS:
        try:
            resp = requests.get(url, headers=HEADERS, timeout=25)
            resp.raise_for_status()
            if "<html" in resp.text[:300].lower():
                raise ValueError("HTML block page")
            df = pd.read_csv(io.StringIO(resp.text))
            df.columns = [c.strip().upper() for c in df.columns]
            if "SYMBOL" in df.columns and "INDUSTRY" in df.columns:
                for sym, ind in zip(df["SYMBOL"], df["INDUSTRY"]):
                    if pd.notna(sym) and pd.notna(ind):
                        out.setdefault(str(sym).strip().upper(), str(ind).strip())
            if out:
                print(f"Sector map: {len(out)} symbols from {url}")
                break
        except Exception as e:
            print(f"Sector list failed {url}: {e}")
    return out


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
        time.sleep(0.25)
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
    repo_meta, prev_mcap_map, prev_idx_map, prev_count = load_repo_symbol_cache(gz_path)

    symbol_meta = get_nse_equity_list(repo_meta)
    custom_set = {s.strip().upper() for s in CUSTOM_WATCHLIST if s.strip()}

    for s in custom_set:
        if s not in symbol_meta:
            symbol_meta[s] = {"name": s, "listingDate": ""}

    sym_idx_tags, idx_tag_sets = get_index_memberships(prev_idx_map)
    all_idx_members = set().union(*idx_tag_sets.values()) if idx_tag_sets else set()
    for s in all_idx_members:
        if s not in symbol_meta:
            symbol_meta[s] = {"name": s, "listingDate": ""}

    sector_map = get_sector_map()
    all_symbols = sorted(symbol_meta.keys())
    print(f"Total candidate symbols to download: {len(all_symbols)}")

    stocks_out = []
    latest_date = ""

    total_batches = (len(all_symbols) - 1) // BATCH_SIZE + 1
    for i in range(0, len(all_symbols), BATCH_SIZE):
        batch = all_symbols[i : i + BATCH_SIZE]
        yf_tickers = [f"{s}.NS" for s in batch]
        batch_no = i // BATCH_SIZE + 1

        df = None
        for attempt in (1, 2):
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
                if df is not None and not df.empty:
                    break
            except Exception as e:
                print(f"Batch {batch_no}/{total_batches} attempt {attempt} error: {e}")
            if attempt == 1:
                time.sleep(3.0)

        if df is None or df.empty:
            print(f"Batch {batch_no}/{total_batches}: empty DataFrame returned by yfinance")
            continue

        batch_ok = 0
        first_err = None
        for sym in batch:
            tkr = f"{sym}.NS"
            try:
                sub = extract_ticker_df(df, tkr, len(batch))
                bars = extract_bars(sub)
                if len(bars) < 15:
                    continue

                last_close = bars[-1][4]
                recent20 = bars[-20:]
                avg_turnover_cr = sum(b[4] * b[5] for b in recent20) / max(1, len(recent20)) / 1e7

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
                batch_ok += 1
            except Exception as e:
                if first_err is None:
                    first_err = f"{sym}: {e}"
                continue

        print(f"Batch {batch_no}/{total_batches} ({len(batch)} syms) -> kept {batch_ok} (total {len(stocks_out)})" + (f" | first err: {first_err}" if first_err else ""))
        time.sleep(1.5)

    # Hard safety guard: NEVER overwrite eod_data.json.gz with an empty or collapsed dataset!
    if len(stocks_out) < MIN_VALID_STOCKS or (prev_count >= 300 and len(stocks_out) < int(prev_count * 0.4)):
        print(f"ABORT: fetched only {len(stocks_out)} stocks (previous={prev_count}). Keeping existing data/eod_data.json.gz untouched.")
        sys.exit(1)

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