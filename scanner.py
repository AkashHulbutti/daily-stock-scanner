import json
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from urllib.parse import quote
from zoneinfo import ZoneInfo

import requests
import pandas as pd
from google import genai
from dotenv import load_dotenv

load_dotenv()

UPSTOX_TOKEN_ENV = "UPSTOX_ANALYTICS_TOKEN"
GEMINI_API_KEY_ENV = "GEMINI_API_KEY"
TELEGRAM_BOT_TOKEN_ENV = "TELEGRAM_BOT_TOKEN"
TELEGRAM_CHAT_ID_ENV = "TELEGRAM_CHAT_ID"
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-3.8-flash")
GEMINI_FALLBACK_MODELS = ("gemini-3.5-flash-lite", "gemini-3.1-flash-lite")
GEMINI_MODEL_ATTEMPTS = 2
GEMINI_RETRY_DELAY_SECONDS = 1
FETCH_WORKERS = 8
MODEL_BATCH_SIZE = 20
MAX_TELEGRAM_MESSAGE_LENGTH = 3900
# --- 2. WATCHLIST (NSE Equity Instrument Keys) ---
WATCHLIST = {
    "360ONE": "NSE_EQ|INE466L01038",
    "ABB": "NSE_EQ|INE117A01022"
    # "ABCAPITAL": "NSE_EQ|INE674K01013",
    # "ACUTAAS": "NSE_EQ|INE00FF01025",
    # "ADANIENSOL": "NSE_EQ|INE931S01010",
    # "ADANIENT": "NSE_EQ|INE423A01024",
    # "ADANIGREEN": "NSE_EQ|INE364U01010",
    # "ADANIPORTS": "NSE_EQ|INE742F01042",
    # "ADANIPOWER": "NSE_EQ|INE814H01029",
    # "ALKEM": "NSE_EQ|INE540L01014",
    # "AMBER": "NSE_EQ|INE371P01015",
    # "AMBUJACEM": "NSE_EQ|INE079A01024",
    # "ANANDRATHI": "NSE_EQ|INE463V01026",
    # "ANGELONE": "NSE_EQ|INE732I01021",
    # "APARINDS": "NSE_EQ|INE372A01015",
    # "APLAPOLLO": "NSE_EQ|INE702C01027",
    # "APOLLOHOSP": "NSE_EQ|INE437A01024",
    # "ASHOKLEY": "NSE_EQ|INE208A01029",
    # "ASIANPAINT": "NSE_EQ|INE021A01026",
    # "ASTRAL": "NSE_EQ|INE006I01046",
    # "ATHERENERG": "NSE_EQ|INE0LEZ01016",
    # "AUBANK": "NSE_EQ|INE949L01017",
    # "AUROPHARMA": "NSE_EQ|INE406A01037",
    # "AXISBANK": "NSE_EQ|INE238A01034",
    # "BAJAJ-AUTO": "NSE_EQ|INE917I01010",
    # "BAJAJFINSV": "NSE_EQ|INE918I01026",
    # "BAJFINANCE": "NSE_EQ|INE296A01032",
    # "BANDHANBNK": "NSE_EQ|INE545U01014",
    # "BANKBARODA": "NSE_EQ|INE028A01039",
    # "BANKINDIA": "NSE_EQ|INE084A01016",
    # "BDL": "NSE_EQ|INE171Z01026",
    # "BEL": "NSE_EQ|INE263A01024",
    # "BHARATFORG": "NSE_EQ|INE465A01025",
    # "BHARTIARTL": "NSE_EQ|INE397D01024",
    # "BHEL": "NSE_EQ|INE257A01026",
    # "BIOCON": "NSE_EQ|INE376G01013",
    # "BLUESTARCO": "NSE_EQ|INE472A01039",
    # "BOSCHLTD": "NSE_EQ|INE323A01034",
    # "BPCL": "NSE_EQ|INE029A01011",
    # "BRITANNIA": "NSE_EQ|INE216A01030",
    # "BSE": "NSE_EQ|INE118H01025",
    # "CAMS": "NSE_EQ|INE596I01020",
    # "CANBK": "NSE_EQ|INE476A01022",
    # "CDSL": "NSE_EQ|INE736A01011",
    # "CGPOWER": "NSE_EQ|INE067A01029",
    # "CHOLAFIN": "NSE_EQ|INE121A01024",
    # "CIPLA": "NSE_EQ|INE059A01026",
    # "COALINDIA": "NSE_EQ|INE522F01014",
    # "COCHINSHIP": "NSE_EQ|INE704P01025",
    # "COFORGE": "NSE_EQ|INE591G01025",
    # "COLPAL": "NSE_EQ|INE259A01022",
    # "CONCOR": "NSE_EQ|INE111A01025",
    # "COROMANDEL": "NSE_EQ|INE169A01031",
    # "CROMPTON": "NSE_EQ|INE299U01018",
    # "CUB": "NSE_EQ|INE491A01021",
    # "CUMMINSIND": "NSE_EQ|INE298A01020",
    # "DABUR": "NSE_EQ|INE016A01026",
    # "DATAPATTNS": "NSE_EQ|INE0IX101010",
    # "DELHIVERY": "NSE_EQ|INE148O01028",
    # "DIVISLAB": "NSE_EQ|INE361B01024",
    # "DIXON": "NSE_EQ|INE935N01020",
    # "DLF": "NSE_EQ|INE271C01023",
    # "DMART": "NSE_EQ|INE192R01011",
    # "DRREDDY": "NSE_EQ|INE089A01031",
    # "EICHERMOT": "NSE_EQ|INE066A01021",
    # "ENRIN": "NSE_EQ|INE1NPP01017",
    # "ETERNAL": "NSE_EQ|INE758T01015",
    # "FEDERALBNK": "NSE_EQ|INE171A01029",
    # "FORCEMOT": "NSE_EQ|INE451A01017",
    # "FORTIS": "NSE_EQ|INE061F01013",
    # "GAIL": "NSE_EQ|INE129A01019",
    # "GLENMARK": "NSE_EQ|INE935A01035",
    # "GMRAIRPORT": "NSE_EQ|INE776C01039",
    # "GODFRYPHLP": "NSE_EQ|INE260B01028",
    # "GODREJCP": "NSE_EQ|INE102D01028",
    # "GODREJPROP": "NSE_EQ|INE484J01027",
    # "GRASIM": "NSE_EQ|INE047A01021",
    # "GVT&D": "NSE_EQ|INE200A01026",
    # "HAL": "NSE_EQ|INE066F01020",
    # "HAVELLS": "NSE_EQ|INE176B01034",
    # "HCLTECH": "NSE_EQ|INE860A01027",
    # "HDFCAMC": "NSE_EQ|INE127D01025",
    # "HDFCBANK": "NSE_EQ|INE040A01034",
    # "HDFCLIFE": "NSE_EQ|INE795G01014",
    # "HEROMOTOCO": "NSE_EQ|INE158A01026",
    # "HINDALCO": "NSE_EQ|INE038A01020",
    # "HINDPETRO": "NSE_EQ|INE094A01015",
    # "HINDUNILVR": "NSE_EQ|INE030A01027",
    # "HINDZINC": "NSE_EQ|INE267A01025",
    # "HYUNDAI": "NSE_EQ|INE0V6F01027",
    # "ICICIBANK": "NSE_EQ|INE090A01021",
    # "ICICIGI": "NSE_EQ|INE765G01017",
    # "ICICILIFE": "NSE_EQ|INE726G01019",
    # "IDEA": "NSE_EQ|INE669E01016",
    # "IDFCFIRSTB": "NSE_EQ|INE092T01019",
    # "INDHOTEL": "NSE_EQ|INE053A01029",
    # "INDIANB": "NSE_EQ|INE562A01011",
    # "INDIGO": "NSE_EQ|INE646L01027",
    # "INDUSINDBK": "NSE_EQ|INE095A01012",
    # "INDUSTOWER": "NSE_EQ|INE121J01017",
    # "INFY": "NSE_EQ|INE009A01021",
    # "INOXWIND": "NSE_EQ|INE066P01011",
    # "IOC": "NSE_EQ|INE242A01010",
    # "IRFC": "NSE_EQ|INE053F01010",
    # "ITC": "NSE_EQ|INE154A01025",
    # "JINDALSTEL": "NSE_EQ|INE749A01030",
    # "JIOFIN": "NSE_EQ|INE758E01017",
    # "JSWENERGY": "NSE_EQ|INE121E01018",
    # "JSWSTEEL": "NSE_EQ|INE019A01038",
    # "JUBLFOOD": "NSE_EQ|INE797F01020",
    # "KALYANKJIL": "NSE_EQ|INE303R01014",
    # "KARURVYSYA": "NSE_EQ|INE036D01028",
    # "KAYNES": "NSE_EQ|INE918Z01012",
    # "KEI": "NSE_EQ|INE878B01027",
    # "KFINTECH": "NSE_EQ|INE138Y01010",
    # "KOTAKBANK": "NSE_EQ|INE237A01036",
    # "KPITTECH": "NSE_EQ|INE04I401011",
    # "LAURUSLABS": "NSE_EQ|INE947Q01028",
    # "LICHSGFIN": "NSE_EQ|INE115A01026",
    # "LICI": "NSE_EQ|INE0J1Y01017",
    # "LODHA": "NSE_EQ|INE670K01029",
    # "LT": "NSE_EQ|INE018A01030",
    # "LTF": "NSE_EQ|INE498L01015",
    # "LTM": "NSE_EQ|INE214T01019",
    # "LUPIN": "NSE_EQ|INE326A01037",
    # "M&M": "NSE_EQ|INE101A01026",
    # "MAHABANK": "NSE_EQ|INE457A01014",
    # "MANAPPURAM": "NSE_EQ|INE522D01027",
    # "MANKIND": "NSE_EQ|INE634S01028",
    # "MARICO": "NSE_EQ|INE196A01026",
    # "MARUTI": "NSE_EQ|INE585B01010",
    # "MAXHEALTH": "NSE_EQ|INE027H01010",
    # "MAZDOCK": "NSE_EQ|INE249Z01020",
    # "MCX": "NSE_EQ|INE745G01043",
    # "MFSL": "NSE_EQ|INE180A01020",
    # "MOTHERSON": "NSE_EQ|INE775A01035",
    # "MOTILALOFS": "NSE_EQ|INE338I01027",
    # "MPHASIS": "NSE_EQ|INE356A01018",
    # "MUTHOOTFIN": "NSE_EQ|INE414G01012",
    # "NAM-INDIA": "NSE_EQ|INE298J01013",
    # "NATIONALUM": "NSE_EQ|INE139A01034",
    # "NAUKRI": "NSE_EQ|INE663F01032",
    # "NAVINFLUOR": "NSE_EQ|INE048G01026",
    # "NBCC": "NSE_EQ|INE095N01031",
    # "NESTLEIND": "NSE_EQ|INE239A01024",
    # "NHPC": "NSE_EQ|INE848E01016",
    # "NMDC": "NSE_EQ|INE584A01023",
    # "NTPC": "NSE_EQ|INE733E01010",
    # "NYKAA": "NSE_EQ|INE388Y01029",
    # "OBEROIRLTY": "NSE_EQ|INE093I01010",
    # "OFSS": "NSE_EQ|INE881D01027",
    # "OIL": "NSE_EQ|INE274J01014",
    # "ONGC": "NSE_EQ|INE213A01029",
    # "PAGEIND": "NSE_EQ|INE761H01022",
    # "PATANJALI": "NSE_EQ|INE619A01035",
    # "PAYTM": "NSE_EQ|INE982J01020",
    # "PERSISTENT": "NSE_EQ|INE262H01021",
    # "PETRONET": "NSE_EQ|INE347G01014",
    # "PFC": "NSE_EQ|INE134E01011",
    # "PGEL": "NSE_EQ|INE457L01029",
    # "PHOENIXLTD": "NSE_EQ|INE211B01039",
    # "PIDILITIND": "NSE_EQ|INE318A01026",
    # "PIIND": "NSE_EQ|INE603J01030",
    # "PNB": "NSE_EQ|INE160A01022",
    # "PNBHOUSING": "NSE_EQ|INE572E01012",
    # "POLICYBZR": "NSE_EQ|INE417T01026",
    # "POLYCAB": "NSE_EQ|INE455K01017",
    # "POWERGRID": "NSE_EQ|INE752E01010",
    # "POWERINDIA": "NSE_EQ|INE07Y701011",
    # "PREMIERENE": "NSE_EQ|INE0BS701011",
    # "PRESTIGE": "NSE_EQ|INE811K01011",
    # "RADICO": "NSE_EQ|INE944F01028",
    # "RBLBANK": "NSE_EQ|INE976G01028",
    # "RECLTD": "NSE_EQ|INE020B01018",
    # "RELIANCE": "NSE_EQ|INE002A01018",
    # "RVNL": "NSE_EQ|INE415G01027",
    # "SAGILITY": "NSE_EQ|INE0W2G01015",
    # "SAIL": "NSE_EQ|INE114A01011",
    # "SBICARD": "NSE_EQ|INE018E01016",
    # "SBILIFE": "NSE_EQ|INE123W01016",
    # "SBIN": "NSE_EQ|INE062A01020",
    # "SHREECEM": "NSE_EQ|INE070A01015",
    # "SHRIRAMFIN": "NSE_EQ|INE721A01047",
    # "SIEMENS": "NSE_EQ|INE003A01024",
    # "SOLARINDS": "NSE_EQ|INE343H01029",
    # "SONACOMS": "NSE_EQ|INE073K01018",
    # "SRF": "NSE_EQ|INE647A01010",
    # "SUNPHARMA": "NSE_EQ|INE044A01036",
    # "SUPREMEIND": "NSE_EQ|INE195A01028",
    # "SUZLON": "NSE_EQ|INE040H01021",
    # "SWIGGY": "NSE_EQ|INE00H001014",
    # "SYRMA": "NSE_EQ|INE0DYJ01015",
    # "TATACONSUM": "NSE_EQ|INE192A01025",
    # "TATAELXSI": "NSE_EQ|INE670A01012",
    # "TATAPOWER": "NSE_EQ|INE245A01021",
    # "TATASTEEL": "NSE_EQ|INE081A01020",
    # "TCS": "NSE_EQ|INE467B01029",
    # "TECHM": "NSE_EQ|INE669C01036",
    # "TIINDIA": "NSE_EQ|INE974X01010",
    # "TITAN": "NSE_EQ|INE280A01028",
    # "TMPV": "NSE_EQ|INE155A01022",
    # "TORNTPHARM": "NSE_EQ|INE685A01028",
    # "TRENT": "NSE_EQ|INE849A01020",
    # "TVSMOTOR": "NSE_EQ|INE494B01023",
    # "UJJIVANSFB": "NSE_EQ|INE551W01018",
    # "ULTRACEMCO": "NSE_EQ|INE481G01011",
    # "UNIONBANK": "NSE_EQ|INE692A01016",
    # "UNITDSPR": "NSE_EQ|INE854D01024",
    # "UNOMINDA": "NSE_EQ|INE405E01023",
    # "UPL": "NSE_EQ|INE628A01036",
    # "VBL": "NSE_EQ|INE200M01039",
    # "VEDL": "NSE_EQ|INE205A01025",
    # "VMM": "NSE_EQ|INE01EA01019",
    # "VOLTAS": "NSE_EQ|INE226A01021",
    # "WAAREEENER": "NSE_EQ|INE377N01017",
    # "WIPRO": "NSE_EQ|INE075A01022",
    # "YESBANK": "NSE_EQ|INE528G01035",
    # "ZYDUSLIFE": "NSE_EQ|INE010B01027"
}

def ist_now():
    return datetime.now(ZoneInfo("Asia/Kolkata"))


def require_environment(names, optional=()):
    optional_names = set(optional)
    values = {name: os.environ.get(name, "").strip() for name in names}
    missing = [name for name, value in values.items() if not value and name not in optional_names]
    return values, missing


def fetch_daily_candles(instrument_key, token):
    today = ist_now().date()
    to_date = today.strftime("%Y-%m-%d")
    from_date = (today - timedelta(days=60)).strftime("%Y-%m-%d")
    encoded_key = quote(instrument_key, safe="")
    url = f"https://api.upstox.com/v2/historical-candle/{encoded_key}/day/{to_date}/{from_date}"
    headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}

    for attempt in range(3):
        try:
            response = requests.get(url, headers=headers, timeout=15)
            if response.status_code == 429 or response.status_code >= 500:
                if attempt < 2:
                    retry_after = response.headers.get("Retry-After", "1")
                    try:
                        delay = min(max(float(retry_after), 0.5), 5)
                    except ValueError:
                        delay = 1
                    time.sleep(delay)
                    continue
            response.raise_for_status()
            try:
                payload = response.json()
            except ValueError as error:
                raise RuntimeError("Upstox returned invalid JSON") from error
            if not isinstance(payload, dict) or not isinstance(payload.get("data"), dict):
                raise ValueError("unexpected response shape")
            candles = payload["data"].get("candles", [])
            if not isinstance(candles, list):
                raise ValueError("candles must be a list")
            if not candles:
                return None
            columns = ["timestamp", "open", "high", "low", "close", "volume", "oi"]
            df = pd.DataFrame(candles, columns=columns)
            for column in ("open", "high", "low", "close", "volume"):
                df[column] = pd.to_numeric(df[column], errors="coerce")
            df = df.dropna(subset=["open", "high", "low", "close", "volume"])
            df = df[(df["close"] > 0) & (df["volume"] >= 0)]
            return df.sort_values("timestamp").reset_index(drop=True)
        except requests.RequestException as error:
            status = getattr(getattr(error, "response", None), "status_code", None)
            if attempt < 2 and (status is None or status == 429 or status >= 500):
                time.sleep(attempt + 1)
                continue
            detail = f"HTTP {status}" if status else type(error).__name__
            raise RuntimeError(f"Upstox request failed ({detail})") from error
        except (ValueError, KeyError, TypeError) as error:
            raise RuntimeError(f"Invalid candle response ({type(error).__name__})") from error


def compute_levels(symbol, df):
    if len(df) < 22:
        raise ValueError("at least 22 valid daily candles are required")

    close = df["close"]
    ema9 = close.ewm(span=9, adjust=False).mean().iloc[-1]
    ema21 = close.ewm(span=21, adjust=False).mean().iloc[-1]
    last = df.iloc[-1]
    high, low, price, opening, volume = (float(last[column]) for column in ("high", "low", "close", "open", "volume"))
    average_volume = float(df["volume"].iloc[:-1].tail(20).mean())
    volume_ratio = volume / average_volume if average_volume > 0 else 0.0

    pivot = (high + low + price) / 3
    range_pct = ((high - low) / price) * 100
    if price > ema9 > ema21:
        ema_trend = "bullish"
    elif price < ema9 < ema21:
        ema_trend = "bearish"
    else:
        ema_trend = "mixed"

    score = 2 if ema_trend != "mixed" else 0
    score += 3 if volume_ratio >= 1.5 else (1 if volume_ratio >= 1.2 else 0)
    close_location = (price - low) / (high - low) if high > low else 0.5
    score += 1 if close_location >= 0.75 or close_location <= 0.25 else 0

    return {
        "symbol": symbol,
        "prev_open": round(opening, 2),
        "prev_high": round(high, 2),
        "prev_low": round(low, 2),
        "prev_close": round(price, 2),
        "pivot": round(pivot, 2),
        "r1": round((2 * pivot) - low, 2),
        "s1": round((2 * pivot) - high, 2),
        "daily_range_pct": round(range_pct, 2),
        "ema9": round(float(ema9), 2),
        "ema21": round(float(ema21), 2),
        "ema_trend": ema_trend,
        "volume_vs_20d_avg": round(volume_ratio, 2),
        "volume_breakout": volume_ratio >= 1.5,
        "screen_score": score,
    }


def fetch_watchlist(token):
    results = []
    failures = []
    with ThreadPoolExecutor(max_workers=FETCH_WORKERS) as executor:
        futures = {
            executor.submit(fetch_daily_candles, key, token): (symbol, key)
            for symbol, key in WATCHLIST.items()
        }
        for future in as_completed(futures):
            symbol, key = futures[future]
            try:
                df = future.result()
                if df is None or df.empty:
                    failures.append((symbol, "no candles"))
                    continue
                results.append(compute_levels(symbol, df))
            except Exception as error:
                failures.append((symbol, str(error)))
    results.sort(key=lambda stock: (-stock["screen_score"], -stock["volume_vs_20d_avg"], stock["symbol"]))
    return results, failures


def gemini_overload_status(error):
    for candidate in (
        getattr(error, "code", None),
        getattr(error, "status_code", None),
        getattr(getattr(error, "response", None), "status_code", None),
    ):
        try:
            status = int(candidate)
        except (TypeError, ValueError):
            continue
        if status in (429, 503):
            return status

    message = str(error).upper()
    if "429" in message and "RESOURCE_EXHAUSTED" in message:
        return 429
    if "503" in message and "UNAVAILABLE" in message:
        return 503
    return None


def generate_content(client, prompt):
    models = list(dict.fromkeys((GEMINI_MODEL,) + GEMINI_FALLBACK_MODELS))
    last_error = None
    for model_index, model in enumerate(models):
        for attempt in range(GEMINI_MODEL_ATTEMPTS):
            try:
                response = client.models.generate_content(model=model, contents=prompt)
                text = getattr(response, "text", None)
                if not text or not text.strip():
                    raise RuntimeError("Gemini returned an empty response")
                if model_index:
                    print(f"Gemini recovered using fallback model {model}.")
                return text.strip()
            except Exception as error:
                status = gemini_overload_status(error)
                if status is None:
                    raise
                last_error = error
                if attempt + 1 < GEMINI_MODEL_ATTEMPTS:
                    time.sleep(GEMINI_RETRY_DELAY_SECONDS * (2 ** attempt))
                else:
                    print(f"Gemini model {model} remained overloaded ({status}); trying fallback.")

    raise RuntimeError("All configured Gemini models are unavailable (429/503).") from last_error


def analyze_with_gemini(stock_data, api_key):
    client = genai.Client(api_key=api_key)
    today = ist_now().strftime("%A, %d %b %Y")
    ranked = stock_data[:60]
    shortlisted = []
    failures = 0

    for offset in range(0, len(ranked), MODEL_BATCH_SIZE):
        batch = ranked[offset:offset + MODEL_BATCH_SIZE]
        prompt = f"""ROLE
You are screening a pre-market watchlist using daily NSE technical data for {today}.
This is a screening summary, not a guarantee or personalized financial advice.

TASK
From this batch only, select and rank up to 3 actionable-looking setups. Do not force picks:
if no stock meets the rules, return exactly: No qualified setups in this batch.

SELECTION RULES
- Treat the JSON below as the only source of symbols, prices, and indicators. Never invent or
  estimate a symbol, price, indicator, or market event.
- Use only directional EMA alignment: bullish when prev_close > ema9 > ema21; bearish when
  prev_close < ema9 < ema21. Exclude mixed EMA trends.
- Prefer volume_breakout=true (at least 1.5x the prior 20-session average). Treat 1.2x-1.49x
  as moderate confirmation and below 1.2x as no volume confirmation.
- Prefer candidates with both aligned EMAs and strong volume; do not describe weak volume as a
  breakout. State the actual volume_vs_20d_avg value.
- A bullish trigger is above prev_high, target is r1, and invalidation is below prev_low.
  A bearish trigger is below prev_low, target is s1, and invalidation is above prev_high.
  Use the exact supplied values. If the target is not beyond the trigger in the trade direction,
  exclude that candidate rather than inventing another target.

OUTPUT
Return plain text only, with no introduction or table. Use this exact layout for each selection:
1. SYMBOL | Bullish or Bearish
Trigger: Above previous high INR X / Below previous low INR X
Target: R1 INR X / S1 INR X
Invalidation: Below previous low INR X / Above previous high INR X
Evidence: EMA9 X, EMA21 X; volume Xx vs 20-session average (breakout: yes/no).
Reason: One concise sentence describing why the supplied signals support this watchlist setup.

Do not add a second target because no second resistance/support level is provided. Keep the entire
batch response under 1000 characters.

BATCH DATA (JSON)
{json.dumps(batch, separators=(',', ':'))}"""
        try:
            shortlisted.append(generate_content(client, prompt))
        except Exception as error:
            failures += 1
            print(f"Gemini batch {offset // MODEL_BATCH_SIZE + 1} failed: {type(error).__name__}")

    if not shortlisted:
        raise RuntimeError(f"Gemini analysis failed for all {((len(ranked) + MODEL_BATCH_SIZE - 1) // MODEL_BATCH_SIZE)} data batches")

    shortlist_text = "\n".join(shortlisted)
    final_prompt = f"""ROLE
You are preparing the final pre-market NSE watchlist for {today}. This is informational screening,
not personalized financial advice or a guarantee of performance.

TASK
Review the batch screening results and choose up to 3 distinct, best-supported setups overall.
Rank the strongest first. Do not force a pick: if no batch contains a qualified setup, return exactly:
No qualified setups for today's scan.

RULES
- Use only symbols and exact prices that appear in the batch results. Do not invent, recompute, or
  round any price; do not add news, predictions, or unsupported claims.
- Preserve each setup's bias, trigger, target, invalidation, EMA values, and volume ratio exactly.
- Prefer clear EMA9/EMA21 alignment plus volume breakout >=1.5x. Clearly distinguish moderate volume
  from a breakout; never claim confirmation that the batch result does not state.
- Remove duplicates. Do not promote a candidate marked mixed, weak, or without a valid target.
- If fewer than 3 setups qualify, return fewer than 3.

OUTPUT
Return plain text only, with no preamble or closing commentary. Use this exact layout:
PRE-MARKET SETUPS | {today}

1. SYMBOL | Bullish or Bearish
Trigger: [copy the supplied trigger]
Target: [copy the supplied target]
Invalidation: [copy the supplied invalidation]
Evidence: [copy EMA and volume evidence]
Reason: [one concise reason grounded in that evidence]

Repeat for each pick. End with: Risk reminder: Informational only; validate levels and manage risk.
Keep the complete response under 2500 characters.

BATCH SCREENING RESULTS
{shortlist_text}"""
    try:
        report = generate_content(client, final_prompt)
    except Exception as error:
        failures += 1
        print(f"Gemini final ranking failed: {type(error).__name__}")
        report = "Partial model screening (final ranking unavailable):\n" + "\n\n".join(shortlisted)
    return report, failures


def technical_fallback(stock_data):
    lines = ["AI analysis unavailable. Highest-scoring technical candidates:"]
    for stock in stock_data[:3]:
        lines.append(
            f"{stock['symbol']}: close {stock['prev_close']}, EMA9/21 {stock['ema9']}/{stock['ema21']} "
            f"({stock['ema_trend']}), volume {stock['volume_vs_20d_avg']}x"
        )
    lines.append("Informational scan only; validate levels and risk before trading.")
    return "\n".join(lines)


def split_message(message, max_length=MAX_TELEGRAM_MESSAGE_LENGTH):
    chunks = []
    remaining = message.strip()
    while len(remaining) > max_length:
        split_at = remaining.rfind("\n", 0, max_length + 1)
        if split_at < max_length // 2:
            split_at = remaining.rfind(" ", 0, max_length + 1)
        if split_at < max_length // 2:
            split_at = max_length
        chunks.append(remaining[:split_at].strip())
        remaining = remaining[split_at:].strip()
    if remaining:
        chunks.append(remaining)
    return chunks


def send_telegram(message, bot_token, chat_id):
    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    chunks = split_message(message)
    for index, chunk in enumerate(chunks, start=1):
        try:
            response = requests.post(
                url,
                json={"chat_id": chat_id, "text": chunk},
                timeout=15,
            )
            response.raise_for_status()
            telegram_result = response.json()
            if not isinstance(telegram_result, dict) or not telegram_result.get("ok"):
                raise RuntimeError("Telegram rejected the message")
        except (requests.RequestException, ValueError, RuntimeError) as error:
            raise RuntimeError(f"Telegram message {index}/{len(chunks)} failed ({type(error).__name__})") from error


def main():
    values, missing = require_environment(
        [UPSTOX_TOKEN_ENV, GEMINI_API_KEY_ENV, TELEGRAM_BOT_TOKEN_ENV, TELEGRAM_CHAT_ID_ENV],
        optional=(GEMINI_API_KEY_ENV,),
    )
    if missing:
        error_message = "Daily scanner configuration error: missing " + ", ".join(missing)
        print(error_message)
        if values[TELEGRAM_BOT_TOKEN_ENV] and values[TELEGRAM_CHAT_ID_ENV]:
            try:
                send_telegram(error_message, values[TELEGRAM_BOT_TOKEN_ENV], values[TELEGRAM_CHAT_ID_ENV])
            except RuntimeError as error:
                print(str(error))
        return 1

    try:
        summary, fetch_failures = fetch_watchlist(values[UPSTOX_TOKEN_ENV])
    except Exception as error:
        data_error = type(error).__name__
        print(f"Daily scanner data error: {data_error}")
        summary, fetch_failures = [], []
    else:
        data_error = None

    if not summary:
        error_message = (
            f"Daily scanner could not retrieve usable stock data. Failed/empty symbols: {len(fetch_failures)}. "
            "Check the Upstox token, API status, and candle data."
        )
        if data_error:
            error_message += f" Data error: {data_error}."
        print(error_message)
        report = error_message
    else:
        gemini_api_key = values[GEMINI_API_KEY_ENV]
        try:
            if not gemini_api_key:
                raise RuntimeError(f"missing {GEMINI_API_KEY_ENV}")
            report, analysis_failures = analyze_with_gemini(summary, gemini_api_key)
            if analysis_failures:
                report = f"Partial AI analysis: {analysis_failures} model step(s) failed.\n\n{report}"
        except Exception as error:
            error_label = f"missing {GEMINI_API_KEY_ENV}" if not gemini_api_key else type(error).__name__
            print(f"Gemini analysis unavailable: {error_label}")
            report = technical_fallback(summary)
            report = f"AI analysis unavailable ({error_label}).\n\n{report}"
        if fetch_failures:
            report += f"\n\nData warning: {len(fetch_failures)} of {len(WATCHLIST)} symbols could not be analyzed."
        report = f"Pre-Market Technical Scan - {ist_now().strftime('%d %b %Y')}\n\n{report}"

    try:
        send_telegram(report, values[TELEGRAM_BOT_TOKEN_ENV], values[TELEGRAM_CHAT_ID_ENV])
    except RuntimeError as error:
        print(str(error))
        return 1
    print(f"Scanner completed: {len(summary)} symbols analyzed; {len(fetch_failures)} data issues.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())