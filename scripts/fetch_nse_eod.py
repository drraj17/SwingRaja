import json, os, datetime
import yfinance as yf

SYMBOLS = [
    "TRENT","BEL","HAL","DIXON","TITAN","RELIANCE","TATAMOTORS","CUMMINSIND",
    "PERSISTENT","POLYCAB","CHOLAFIN","BAJFINANCE","SUNPHARMA","INDHOTEL",
    "ZOMATO","SUZLON","MAZDOCK","KPITTECH","KAYNES","BSE"
]

stocks = []
for sym in SYMBOLS:
    df = yf.download(f"{sym}.NS", period="15mo", interval="1d", progress=False)
    if df.empty:
        continue
    bars = []
    for idx, row in df.tail(260).iterrows():
        o = row["Open"].iloc[0] if hasattr(row["Open"], "iloc") else row["Open"]
        h = row["High"].iloc[0] if hasattr(row["High"], "iloc") else row["High"]
        l = row["Low"].iloc[0] if hasattr(row["Low"], "iloc") else row["Low"]
        c = row["Close"].iloc[0] if hasattr(row["Close"], "iloc") else row["Close"]
        v = row["Volume"].iloc[0] if hasattr(row["Volume"], "iloc") else row["Volume"]
        bars.append([idx.strftime("%Y-%m-%d"), round(float(o), 2), round(float(h), 2), round(float(l), 2), round(float(c), 2), int(v)])
    stocks.append({"symbol": sym, "bars": bars})

os.makedirs("data", exist_ok=True)
out = {
    "tradingDate": stocks[0]["bars"][-1][0] if stocks else "",
    "updatedAt": datetime.datetime.utcnow().isoformat() + "Z",
    "stocks": stocks
}
with open("data/eod_data.json", "w") as f:
    json.dump(out, f, separators=(",", ":"))
print(f"Saved {len(stocks)} NSE stocks to data/eod_data.json")
