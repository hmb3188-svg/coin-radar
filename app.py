"""Coin Radar backend.

Bithumb public API (ticker / candles / market list) + Fear & Greed index are
fetched and combined into a 100-point "surge potential" score, plus a pattern
matcher that compares each coin's current 24-hour flow with the pre-surge
pattern of the most recent surge leaders.
"""

import json
import math
import os
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

import requests
from flask import Flask, jsonify, request, send_from_directory

app = Flask(__name__)
# /api/load 응답을 컴팩트하게 내려 64KB 제한 안에 여유를 둔다(한글 \uXXXX 이스케이프 제거).
app.json.ensure_ascii = False
app.json.compact = True

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
KST = timezone(timedelta(hours=9))
# Render 무료 웹서비스는 배포 폴더가 읽기 전용이므로 쓰기 가능한 /tmp를 기본 캐시 경로로 쓴다.
DATA_DIR = os.environ.get("DATA_DIR", "/tmp")
try:
    os.makedirs(DATA_DIR, exist_ok=True)
except OSError:
    pass
DB_PATH = os.path.join(DATA_DIR, "coin_cache.db")

SCAN_TTL = 90
CANDLE_TTL = 90
TICKER_TTL = 60
FNG_TTL = 300
MARKET_TTL = 6 * 3600

TICKER_URL = "https://api.bithumb.com/public/ticker/ALL_KRW"
MARKET_URL = "https://api.bithumb.com/v1/market/all?market=KRW"
FNG_URL = "https://api.alternative.me/fng/?limit=2"
HOUR_URL = "https://api.bithumb.com/v1/candles/minutes/60?market=KRW-{sym}&count={count}"
MIN1_URL = "https://api.bithumb.com/v1/candles/minutes/1?market=KRW-{sym}&count={count}"
DAY_URL = "https://api.bithumb.com/v1/candles/days?market=KRW-{sym}&count={count}"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; PickleCoinRadar/1.0)",
    "Accept": "application/json",
}

CANDIDATE_LIMIT = 22
TOP_VALUE_N = 16
TOP_GAINER_N = 8
MIN_GAINER_VALUE = 1e8  # 1억 원: ignore dust coins in the 24h gainer pool
QUIET_MIN_VALUE = 5e8  # 5억 원: 오르기 전 후보(조용한 유동성 종목) 최소 거래대금
LEADER_MIN_VALUE = 5e8  # 5억 원: liquidity floor for a "surge leader"
# ---- 횡보(박스권) 매집 후보 풀 (v8: 저등락폭 강화) ----
SIDEWAYS_MIN_VALUE = 3e8   # 3억 원: 횡보 후보 최소 24h 거래대금
SIDEWAYS_POOL_N = 10       # 기존 후보 풀에 추가로 분석할 횡보 전용 종목 수
SIDEWAYS_CHG_MAX = 2.5     # 전일대비 |등락률| ≤ 2.5%
SIDEWAYS_RANGE_MAX = 4.0   # 24h 고가·저가 박스 변동폭 ≤ 4.0% (저등락폭 핵심 기준)
SIDEWAYS_RANGE_RELAX = 4.5 # 후보가 3개 미만일 때만 4.5% 이하까지 완화 표시
SIDEWAYS_MIN_STRICT = 3    # 엄격 후보가 이보다 적으면 완화 기준을 섞어 표시
SIDEWAYS_LOW_RANGE_BONUS = 4.0  # 4.0% 이하 저변동 박스 우선 가점
SIDEWAYS_BROAD_CHG_MAX = 3.5    # 통합 추론 축3용 넓은 기준(기존 v7과 동일)
SIDEWAYS_BROAD_RANGE_MAX = 8.0
SIDEWAYS_BAR_N = 20        # 60분봉 최근 20봉 변동폭
SIDEWAYS_PICK_N = 10       # /api/load sideways_picks 최대 개수
# ---- 거래량 급증 상승(매수 거래량 가속도) 추천 기준 ----
VOL_SURGE_MIN_VALUE = 3e8    # 24h 거래대금 3억 원 이상
VOL_SURGE_POOL_N = 16        # 기존 후보에 없던 종목 중 추가로 1분봉을 훑을 종목 수
VOL_SURGE_PICK_N = 10        # /api/load vol_surge_picks 최대 개수
VOL_SURGE_META_VERSION = "vol-surge-v1"
VOL_SURGE_CHG24_MAX = 12.0   # 전일대비 +12% 초과 = 이미 많이 올라 과열 제외
VOL_SURGE_3H_MAX = 7.0       # 최근 3시간 +7% 초과 = 과열 제외
VOL_SURGE_1M_CHG_MIN = -0.1  # 최근 10분 등락률 ≥ -0.1% (하락·매도 폭탄 제외)
VOL_SURGE_3H_CHG_MIN = -0.1  # 최근 3시간 등락률 ≥ -0.1%
VOL_SURGE_BUY_MIN = 55.0     # 양봉(종가≥시가) 거래대금 비중 ≥ 55% (1분 또는 1시간)
VOL_SURGE_M1_RATIO_MIN = 1.3 # 최근 10분 평균 ÷ 직전 40분 평균 ≥ 1.3배
VOL_SURGE_H1_RATIO_MIN = 1.3 # 최근 3시간 평균 ÷ 직전 18시간 평균 ≥ 1.3배
VOL_SURGE_M1_BARS = 64       # 1분봉 요청 개수(마지막 미완성 봉 제외 후 60개 이상 사용)
INTEGRATED_W_VOL = 8.0       # 통합 추론 매수 거래량 가속 보너스 최대 8점
# ---- 바닥 이평수렴(일봉 7·14·30일선) 추천 기준 ----
MA_BASE_MIN_DAYS = 30        # 일봉 최소 30개(30일선 계산에 필요)
MA_BASE_LOOKBACK = 90        # 바닥 위치·고점 대비 낙폭을 계산할 최근 일봉 수
MA_BASE_BOTTOM_STRONG = 35.0 # 저점~고점 중 35% 이하 = 강바닥
MA_BASE_BOTTOM_PREF = 45.0   # 45% 이하 = 바닥권 선호(바닥 점수 최고 구간 25% 이하)
MA_BASE_BOTTOM_MAX = 55.0    # 55% 초과 = 바닥권 아님(제외)
MA_BASE_CHG_MIN = -5.0       # 전일대비 -5% 미만 = 급락 제외
MA_BASE_CHG_MAX = 6.0        # 전일대비 +6% 초과 = 급등 제외(안정권 -5%~+6%)
MA_BASE_CHG_EXCLUDE = 8.0    # 전일대비 +8% 초과 = 명시적 제외
MA_BASE_SPREAD_STRONG = 5.5  # 7·14·30일선 간격 5.5% 이하 = 강수렴(겹침)
MA_BASE_SPREAD_MAX = 8.0     # 8% 이하 = 수렴
MA_BASE_RANGE_MAX = 20.0     # 최근 14일 고가·저가 변동폭 20% 이하 = 횡보
MA_BASE_MIN_VALUE = 3e8      # 24h 거래대금 3억 원 이상
MA_BASE_PICK_N = 10          # /api/load ma_base_picks 최대 개수
MA_BASE_SERIES_N = 35        # 상세 차트용 일봉 종가·MA7/14/30 시계열 길이
MA_BASE_META_VERSION = "ma-base-v1"
HOUR_BARS = 120
DAY_BARS = 110
PATTERN_LEN = 24
CHART_HOURS = 48
CHART_DAYS = 30

# 3-month daily surge pattern library
LIB3M_TTL = 6 * 3600
LIB3M_KEY = "lib_3m_v1"
PATTERN_3M_DAYS = 14
SURGE3M_MAX_FWD = 5
SURGE3M_MIN_GAIN = 0.30
SURGE3M_WINDOW_DAYS = 90
SURGE3M_UNIVERSE = 40
SURGE3M_FETCH_DAYS = 110
SURGE3M_MAX_CASES = 90

FNG_KO = {
    "Extreme Fear": "극단적 공포",
    "Fear": "공포",
    "Neutral": "중립",
    "Greed": "탐욕",
    "Extreme Greed": "극단적 탐욕",
}


# ---------------------------------------------------------------- cache (SQLite)

def _db():
    conn = sqlite3.connect(DB_PATH, timeout=8)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except sqlite3.Error:
        pass
    conn.execute(
        "CREATE TABLE IF NOT EXISTS cache (key TEXT PRIMARY KEY, payload TEXT NOT NULL, updated_at REAL NOT NULL)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS cache3m (key TEXT PRIMARY KEY, payload TEXT NOT NULL, updated_at REAL NOT NULL)"
    )
    return conn


def cache_get(key, ttl=None):
    """Return (value, updated_at). With ttl, returns (None, None) when stale."""
    try:
        conn = _db()
        row = conn.execute("SELECT payload, updated_at FROM cache WHERE key=?", (key,)).fetchone()
        conn.close()
    except Exception:
        return None, None
    if not row:
        return None, None
    if ttl is not None and (time.time() - row[1]) >= ttl:
        return None, None
    try:
        return json.loads(row[0]), row[1]
    except Exception:
        return None, None


def cache_set(key, value):
    cache_set_many([(key, value)])


def cache_set_many(items):
    try:
        conn = _db()
        now = time.time()
        conn.executemany(
            "INSERT OR REPLACE INTO cache (key, payload, updated_at) VALUES (?,?,?)",
            [(k, json.dumps(v, ensure_ascii=False, separators=(",", ":")), now) for k, v in items],
        )
        conn.commit()
        conn.close()
    except Exception:
        pass


def cache3m_get(key, ttl=None):
    """6-hour library cache kept apart from the 90s scan cache."""
    try:
        conn = _db()
        row = conn.execute("SELECT payload, updated_at FROM cache3m WHERE key=?", (key,)).fetchone()
        conn.close()
    except Exception:
        return None, None
    if not row:
        return None, None
    if ttl is not None and (time.time() - row[1]) >= ttl:
        return None, None
    try:
        return json.loads(row[0]), row[1]
    except Exception:
        return None, None


def cache3m_set(key, value):
    try:
        conn = _db()
        conn.execute(
            "INSERT OR REPLACE INTO cache3m (key, payload, updated_at) VALUES (?,?,?)",
            (key, json.dumps(value, ensure_ascii=False, separators=(",", ":")), time.time()),
        )
        conn.commit()
        conn.close()
    except Exception:
        pass


# ---------------------------------------------------------------- upstream data

# 연결을 재사용해 빗썸 호출의 TLS 핸드셰이크 시간을 줄인다.
_SESSION = requests.Session()
_SESSION.headers.update(HEADERS)


def fetch_json(url, timeout=8):
    r = _SESSION.get(url, timeout=timeout)
    r.raise_for_status()
    return r.json()


def fetch_ticker():
    raw = fetch_json(TICKER_URL, timeout=8)
    data = {}
    for sym, d in (raw.get("data") or {}).items():
        if sym == "date" or not isinstance(d, dict):
            continue
        try:
            price = float(d.get("closing_price") or 0)
            if price <= 0:
                continue
            # 등락률 기준: 전일 종가 대비. 전일 종가가 없을 때만 24시간 변동률로 대체한다.
            prev_closing_price = float(d.get("prev_closing_price") or 0)
            if prev_closing_price > 0:
                change_pct = round((price - prev_closing_price) / prev_closing_price * 100, 2)
            else:
                change_pct = float(d.get("fluctate_rate_24H") or 0)
            data[sym] = {
                "price": price,
                "change_24h": change_pct,
                "value_24h": float(d.get("acc_trade_value_24H") or 0),
                "volume_24h": float(d.get("units_traded_24H") or 0),
                "high_24h": float(d.get("max_price") or 0),
                "low_24h": float(d.get("min_price") or 0),
            }
        except (TypeError, ValueError):
            continue
    if not data:
        raise ValueError("empty ticker")
    cache_set("ticker_v2", data)
    return data


def get_ticker():
    data, _ = cache_get("ticker_v2", TICKER_TTL)
    if data:
        return data
    try:
        return fetch_ticker()
    except Exception:
        old, _ = cache_get("ticker_v2")
        if old:
            return old
        raise


# ---------------------------------------------------------------- live prices (/api/prices)

PRICE_MICRO_TTL = 3  # 실시간 시세는 최대 3초까지만 캐시해서 빗썸을 과하게 부르지 않는다.


def get_live_ticker():
    """Return (ticker, fetched_at) at most PRICE_MICRO_TTL seconds old, fetching Bithumb alone."""
    data, ts = cache_get("ticker_v2", PRICE_MICRO_TTL)
    if data:
        return data, ts
    try:
        data = fetch_ticker()
        return data, time.time()
    except Exception:
        old, old_ts = cache_get("ticker_v2")
        if old:
            return old, old_ts
        raise


def public_price_row(row):
    return {
        "price": price_round(row["price"]),
        "change_24h": round(row["change_24h"], 2),
        "value_24h": row["value_24h"],
        "value_short": won_short(row["value_24h"]),
        "high_24h": price_round(row["high_24h"]),
        "low_24h": price_round(row["low_24h"]),
    }


def build_market_live(ticker, names=None):
    """Market summary (BTC/ETH cards + up/down breadth) built from the ticker alone."""
    names = names or {}
    up = down = flat = 0
    for row in ticker.values():
        ch = row.get("change_24h") or 0
        if ch > 0:
            up += 1
        elif ch < 0:
            down += 1
        else:
            flat += 1
    total = up + down + flat

    def card(sym, default_name):
        row = ticker.get(sym)
        if not row:
            return None
        out = {"symbol": sym, "name": names.get(sym) or default_name}
        out.update(public_price_row(row))
        return out

    return {
        "btc": card("BTC", "비트코인"),
        "eth": card("ETH", "이더리움"),
        "up_count": up,
        "down_count": down,
        "flat_count": flat,
        "total_markets": total,
        "up_ratio": round(up / total, 3) if total else 0,
        "down_ratio": round(down / total, 3) if total else 0,
    }


def apply_ticker_overlay(payload, ticker):
    """Return a copy of a scan/detail payload with only its price fields refreshed from ticker."""
    if not isinstance(payload, dict) or not ticker:
        return payload
    out = dict(payload)
    if isinstance(out.get("market"), dict):
        live = build_market_live(ticker)
        m = dict(out["market"])
        for key in ("up_count", "down_count", "flat_count", "total_markets", "up_ratio", "down_ratio"):
            m[key] = live[key]
        for key in ("btc", "eth"):
            if live.get(key):
                card = dict(m.get(key) or {})
                card.update(live[key])
                m[key] = card
        out["market"] = m

    def patch(item):
        if not isinstance(item, dict):
            return item
        sym_key = item.get("symbol") or item.get("s")
        t = ticker.get(sym_key) if sym_key else None
        if not t:
            return item
        r = dict(item)
        if "s" in r and "p" in r:
            # ma_base_picks 컴팩트 행(s/p/ch/val)
            r["p"] = price_round(t["price"])
            r["ch"] = round(t["change_24h"], 2)
            if "val" in r:
                r["val"] = won_short(t["value_24h"])
            return r
        r["price"] = price_round(t["price"])
        r["change_24h"] = round(t["change_24h"], 2)
        if "value_24h" in r:
            r["value_24h"] = t["value_24h"]
        if "value_short" in r or "value_24h" in r:
            r["value_short"] = won_short(t["value_24h"])
        if "high_24h" in r:
            r["high_24h"] = price_round(t["high_24h"])
        if "low_24h" in r:
            r["low_24h"] = price_round(t["low_24h"])
        if "range_24h_pct" in r and t.get("high_24h") and t.get("low_24h") and t["low_24h"] > 0:
            r["range_24h_pct"] = round((t["high_24h"] - t["low_24h"]) / t["low_24h"] * 100.0, 2)
        if "box_low" in r and t.get("low_24h"):
            r["box_low"] = price_round(t["low_24h"])
        if "box_high" in r and t.get("high_24h"):
            r["box_high"] = price_round(t["high_24h"])
        return r

    for key in ("candidates", "recommendations", "watch_recommendations", "top_picks", "leaders", "sideways_picks", "ma_base_picks", "vol_surge_picks"):
        if isinstance(out.get(key), list):
            out[key] = [patch(x) for x in out[key]]
    if "symbol" in out and "price" in out:
        out = patch(out)
    return out


def fetch_markets():
    raw = fetch_json(MARKET_URL, timeout=8)
    rows = []
    for m in raw or []:
        market = m.get("market") or ""
        if not market.startswith("KRW-"):
            continue
        rows.append(
            {
                "symbol": market.split("-", 1)[1],
                "market": market,
                "name": m.get("korean_name") or "",
                "english_name": m.get("english_name") or "",
            }
        )
    if not rows:
        raise ValueError("empty markets")
    cache_set("markets", rows)
    return rows


def get_markets():
    data, _ = cache_get("markets", MARKET_TTL)
    if data:
        return data
    try:
        return fetch_markets()
    except Exception:
        old, _ = cache_get("markets")
        return old or []


def fetch_fng():
    raw = fetch_json(FNG_URL, timeout=6)
    rows = raw.get("data") or []
    cur = rows[0] if rows else {}
    prev = rows[1] if len(rows) > 1 else {}

    def _int(v):
        try:
            return int(str(v))
        except (TypeError, ValueError):
            return None

    cls = cur.get("value_classification") or ""
    pcls = prev.get("value_classification") or ""
    out = {
        "value": _int(cur.get("value")),
        "classification": cls,
        "label": FNG_KO.get(cls, cls),
        "prev_value": _int(prev.get("value")),
        "prev_classification": pcls,
        "prev_label": FNG_KO.get(pcls, pcls),
    }
    if out["value"] is None:
        raise ValueError("empty fng")
    cache_set("fng", out)
    return out


def get_fng(force=False):
    if not force:
        data, _ = cache_get("fng", FNG_TTL)
        if data:
            return data
    try:
        return fetch_fng()
    except Exception:
        old, _ = cache_get("fng")
        return old or {"value": None, "label": "", "classification": "", "prev_value": None, "prev_label": ""}


def fetch_candles(symbol, interval, days=None):
    if interval == "60":
        url = HOUR_URL.format(sym=symbol, count=HOUR_BARS)
    elif interval == "1m":
        url = MIN1_URL.format(sym=symbol, count=VOL_SURGE_M1_BARS)
    else:
        url = DAY_URL.format(sym=symbol, count=days or DAY_BARS)
    raw = fetch_json(url, timeout=8)
    rows = []
    for x in reversed(raw):  # Bithumb returns newest first
        rows.append(
            {
                "t": x.get("candle_date_time_kst", ""),
                "o": float(x["opening_price"]),
                "h": float(x["high_price"]),
                "l": float(x["low_price"]),
                "c": float(x["trade_price"]),
                "v": float(x.get("candle_acc_trade_volume") or 0),
                "a": float(x.get("candle_acc_trade_price") or 0),
            }
        )
    return rows


def drop_partial(candles, interval):
    """Remove the candle that is still forming (current hour / current day, KST)."""
    if not candles:
        return candles
    last = candles[-1]
    now = datetime.now(KST)
    try:
        dt = datetime.strptime(last["t"][:19], "%Y-%m-%dT%H:%M:%S")
    except Exception:
        return candles
    if interval == "1m":
        if last["t"][:16] == now.strftime("%Y-%m-%dT%H:%M"):
            return candles[:-1]
    elif interval == "60":
        if (dt.year, dt.month, dt.day, dt.hour) == (now.year, now.month, now.day, now.hour):
            return candles[:-1]
    else:
        if (dt.year, dt.month, dt.day) == (now.year, now.month, now.day):
            return candles[:-1]
    return candles


# ---------------------------------------------------------------- indicators

def clamp(v, lo, hi):
    return lo if v < lo else (hi if v > hi else v)


def ema(vals, n):
    out = [None] * len(vals)
    if len(vals) < n:
        return out
    alpha = 2.0 / (n + 1)
    prev = sum(vals[:n]) / n
    out[n - 1] = prev
    for i in range(n, len(vals)):
        prev = vals[i] * alpha + prev * (1 - alpha)
        out[i] = prev
    return out


def rsi(vals, n=14):
    out = [None] * len(vals)
    if len(vals) <= n:
        return out
    gains = 0.0
    losses = 0.0
    for i in range(1, n + 1):
        ch = vals[i] - vals[i - 1]
        gains += max(ch, 0.0)
        losses += max(-ch, 0.0)
    ag = gains / n
    al = losses / n
    out[n] = 100.0 if al == 0 else 100 - 100 / (1 + ag / al)
    for i in range(n + 1, len(vals)):
        ch = vals[i] - vals[i - 1]
        ag = (ag * (n - 1) + max(ch, 0.0)) / n
        al = (al * (n - 1) + max(-ch, 0.0)) / n
        out[i] = 100.0 if al == 0 else 100 - 100 / (1 + ag / al)
    return out


def bollinger(vals, n=20, k=2.0):
    size = len(vals)
    upper = [None] * size
    mid = [None] * size
    lower = [None] * size
    width = [None] * size
    for i in range(n - 1, size):
        window = vals[i - n + 1 : i + 1]
        mean = sum(window) / n
        var = sum((x - mean) ** 2 for x in window) / n
        sd = math.sqrt(var)
        upper[i] = mean + k * sd
        mid[i] = mean
        lower[i] = mean - k * sd
        width[i] = (upper[i] - lower[i]) / mean if mean else None
    return upper, mid, lower, width


def macd(vals, fast=12, slow=26, sig=9):
    ef = ema(vals, fast)
    es = ema(vals, slow)
    size = len(vals)
    line = [None] * size
    for i in range(size):
        if ef[i] is not None and es[i] is not None:
            line[i] = ef[i] - es[i]
    start = next((i for i, v in enumerate(line) if v is not None), None)
    signal = [None] * size
    hist = [None] * size
    if start is not None:
        se = ema(line[start:], sig)
        for j, v in enumerate(se):
            if v is not None:
                signal[start + j] = v
                hist[start + j] = line[start + j] - v
    return line, signal, hist


def compute_indicators(candles):
    closes = [c["c"] for c in candles]
    size = len(closes)
    e5 = ema(closes, 5)
    e20 = ema(closes, 20)
    e60 = ema(closes, 60)
    r = rsi(closes, 14)
    bu, bm, bl, bw = bollinger(closes, 20, 2.0)
    ml, sl, hl = macd(closes)
    bbp = [None] * size
    for i in range(size):
        if bu[i] is not None and bu[i] > bl[i]:
            bbp[i] = (closes[i] - bl[i]) / (bu[i] - bl[i])
    return {
        "closes": closes,
        "ema5": e5,
        "ema20": e20,
        "ema60": e60,
        "rsi": r,
        "bb_upper": bu,
        "bb_mid": bm,
        "bb_lower": bl,
        "bb_width": bw,
        "bb_percent": bbp,
        "macd": ml,
        "macd_signal": sl,
        "macd_hist": hl,
    }


def percentile_rank(series, idx, lookback=48):
    cur = series[idx] if 0 <= idx < len(series) else None
    if cur is None:
        return None
    vals = [v for v in series[max(0, idx - lookback + 1) : idx + 1] if v is not None]
    if len(vals) < 5:
        return None
    return sum(1 for v in vals if v <= cur) / len(vals)


def mean(vals):
    return sum(vals) / len(vals) if vals else 0.0


def stdev(vals):
    if len(vals) < 2:
        return 0.0
    m = mean(vals)
    return math.sqrt(sum((v - m) ** 2 for v in vals) / len(vals))


def last_valid(arr, offset=0):
    """Return the value `offset` valid steps back from the end."""
    i = len(arr) - 1
    count = 0
    while i >= 0:
        if arr[i] is not None:
            if count == offset:
                return arr[i]
            count += 1
        i -= 1
    return None


def build_indicator_summary(inds, price, hourly):
    n = len(inds["closes"])
    r = last_valid(inds["rsi"], 0)
    r_prev = last_valid(inds["rsi"], 3)
    rsi_delta = (r - r_prev) if (r is not None and r_prev is not None) else 0.0
    e5, e20, e60 = last_valid(inds["ema5"]), last_valid(inds["ema20"]), last_valid(inds["ema60"])
    e5_prev = last_valid(inds["ema5"], 2)
    e20_prev = last_valid(inds["ema20"], 4)
    e20_5ago = last_valid(inds["ema20"], 5)
    slope = (e20 / e20_5ago - 1) if (e20 and e20_5ago) else None

    ml = last_valid(inds["macd"], 0)
    sl = last_valid(inds["macd_signal"], 0)
    hl = last_valid(inds["macd_hist"], 0)
    hl_prev = last_valid(inds["macd_hist"], 1)
    hl_prev2 = last_valid(inds["macd_hist"], 2)
    hist_rising = hl is not None and hl_prev is not None and hl > hl_prev
    hist_rising2 = (
        hl is not None and hl_prev is not None and hl_prev2 is not None and hl > hl_prev > hl_prev2
    )
    # golden cross inside the last 3 completed bars
    hist = inds["macd_hist"]
    crossed_up = False
    for i in range(max(1, len(hist) - 3), len(hist)):
        if hist[i] is not None and hist[i - 1] is not None:
            if hist[i] > 0 >= hist[i - 1]:
                crossed_up = True
                break
    if hl is None:
        macd_state = "n/a"
    elif hl > 0:
        macd_state = "cross_up" if crossed_up else ("golden" if (ml is not None and sl is not None and ml > sl) else "bull")
    else:
        macd_state = "bear"

    bbp = inds["bb_percent"][-1] if n else None
    if bbp is None:
        bbp = last_valid(inds["bb_percent"])
    bw = last_valid(inds["bb_width"])
    bw_pct = percentile_rank(inds["bb_width"], n - 1, 60)
    if bw_pct is None:
        # look back up to a few bars where width exists
        for back in range(1, 5):
            bw_pct = percentile_rank(inds["bb_width"], n - 1 - back, 60)
            if bw_pct is not None:
                break

    # volume multiples on completed hourly candles (trade value in KRW)
    values = [c["a"] for c in hourly]
    vol_mult = None
    recent_vol_mult = None
    if len(values) >= 4:
        last_a = values[-1]
        prior = values[-21:-1] if len(values) >= 21 else values[:-1]
        avg20 = mean(prior)
        vol_mult = (last_a / avg20) if avg20 > 0 else None
        if len(values) >= 24:
            r3 = mean(values[-3:])
            prev20 = mean(values[-23:-3])
            recent_vol_mult = (r3 / prev20) if prev20 > 0 else None
        if recent_vol_mult is None and vol_mult is not None:
            recent_vol_mult = vol_mult

    return {
        "price": price,
        "rsi": r,
        "rsi_prev": r_prev,
        "rsi_delta": rsi_delta,
        "rsi_state": "상승" if rsi_delta > 0.5 else ("하락" if rsi_delta < -0.5 else "보합"),
        "macd_line": ml,
        "macd_signal": sl,
        "macd_hist": hl,
        "macd_hist_prev": hl_prev,
        "macd_state": macd_state,
        "hist_rising": hist_rising,
        "hist_rising2": hist_rising2,
        "ema5": e5,
        "ema20": e20,
        "ema60": e60,
        "ema5_rising": (e5 is not None and e5_prev is not None and e5 > e5_prev),
        "ema20_rising": (e20 is not None and e20_prev is not None and e20 > e20_prev),
        "ema_cross_soon": bool(
            e5 is not None and e20 is not None and e5 <= e20 and (e5 / e20 - 1) > -0.005 and (e5 is not None and e5_prev is not None and e5 > e5_prev)
        ),
        "ema20_slope": slope,
        "bb_upper": last_valid(inds["bb_upper"]),
        "bb_mid": last_valid(inds["bb_mid"]),
        "bb_lower": last_valid(inds["bb_lower"]),
        "bb_width": bw,
        "bb_percent": bbp,
        "bb_width_pctile": bw_pct,
        "vol_mult": vol_mult,
        "recent_vol_mult": recent_vol_mult,
    }


# ---------------------------------------------------------------- scoring

def score_coin(t, ind, fng, value_rank):
    # ---- A. 거래량 폭발력 (30)
    val = max(t["value_24h"], 1.0)
    a1 = 12.0 * clamp((math.log10(val) - 8.0) / (math.log10(5e10) - 8.0), 0.0, 1.0)
    r3 = ind["recent_vol_mult"] if ind["recent_vol_mult"] is not None else 0.5
    a2 = 18.0 * clamp((r3 - 0.7) / (3.0 - 0.7), 0.0, 1.0)
    volume_score = a1 + a2

    # ---- B. 시장 관심도·심리 (20)
    b1 = 8.0 * clamp(1.0 - math.log10(max(value_rank, 1)) / 2.1, 0.0, 1.0)
    ch = t["change_24h"]
    if ch >= 40:
        b2 = 2.0
    elif ch >= 20:
        b2 = 4.0
    elif ch >= 5:
        b2 = 7.0
    elif ch >= 1:
        b2 = 5.5
    elif ch >= -3:
        b2 = 4.0
    elif ch >= -8:
        b2 = 2.5
    else:
        b2 = 1.0
    fv = fng.get("value")
    if fv is None:
        b3 = 3.0
    elif fv <= 25:
        b3 = 4.0
    elif fv <= 45:
        b3 = 3.5
    elif fv <= 55:
        b3 = 3.0
    elif fv <= 75:
        b3 = 3.0
    else:
        b3 = 2.5
    interest_score = b1 + b2 + b3

    # ---- C. 추세·차트 패턴 (25)
    e5, e20, e60 = ind["ema5"], ind["ema20"], ind["ema60"]
    c1 = 0.0
    if e5 is not None and e20 is not None:
        if e5 > e20:
            c1 += 6.0
        elif ind["ema_cross_soon"]:
            c1 += 3.0
    if e20 is not None and e60 is not None:
        if e20 > e60:
            c1 += 4.0
        elif (e20 / e60 - 1) > -0.008 and ind["ema20_rising"]:
            c1 += 2.0
    bbp = ind["bb_percent"]
    if bbp is None:
        c2 = 5.0
    elif bbp >= 1.0:
        c2 = 9.0
    elif bbp >= 0.8:
        c2 = 10.0
    elif bbp >= 0.6:
        c2 = 8.0
    elif bbp >= 0.4:
        c2 = 5.0
    elif bbp >= 0.2:
        c2 = 3.0
    else:
        c2 = 1.5
    slope = ind["ema20_slope"]
    if slope is None:
        c3 = 2.5
    else:
        c3 = 5.0 * clamp((slope + 0.015) / 0.03, 0.0, 1.0)
    trend_score = c1 + c2 + c3

    # ---- D. 모멘텀·보조지표 (25)
    r = ind["rsi"]
    rd = ind["rsi_delta"]
    falling = rd < 0
    if r is None:
        d1 = 6.0
    elif r < 25:
        d1 = 3.0 if falling else 7.0
    elif r < 35:
        d1 = 6.0 if falling else 11.0
    elif r < 55:
        d1 = 7.0 if falling else 12.0
    elif r < 65:
        d1 = 6.5 if falling else 11.0
    elif r < 75:
        d1 = 4.5 if falling else 7.0
    elif r < 85:
        d1 = 2.0 if falling else 3.5
    else:
        d1 = 1.5

    hl = ind["macd_hist"]
    ml = ind["macd_line"]
    if hl is None:
        d2 = 5.0
    else:
        d2 = 0.0
        if hl > 0:
            d2 += 6.0
        if ind["hist_rising"]:
            d2 += 3.0
        if ind["macd_state"] == "cross_up":
            d2 += 2.0
        if ml is not None and ml > 0:
            d2 += 2.0
        if hl <= 0 and ind["hist_rising2"]:
            d2 += 4.0
        d2 = min(13.0, d2)
    momentum_score = min(25.0, d1 + d2)

    total = volume_score + interest_score + trend_score + momentum_score
    total = round(clamp(total, 0.0, 100.0), 1)
    if total >= 75:
        grade, grade_key = "강한 급등 신호", "strong"
    elif total >= 60:
        grade, grade_key = "관심 확대", "watch"
    elif total >= 45:
        grade, grade_key = "보통", "neutral"
    else:
        grade, grade_key = "약세·관망", "weak"

    return {
        "total": total,
        "grade": grade,
        "grade_key": grade_key,
        "volume": round(volume_score, 1),
        "interest": round(interest_score, 1),
        "trend": round(trend_score, 1),
        "momentum": round(momentum_score, 1),
    }


def score_details(t, ind, fng, value_rank):
    """Human readable lines for the four score categories."""
    bbp = ind["bb_percent"]
    r = ind["rsi"]
    r3 = ind["recent_vol_mult"] or 0
    vol_detail = f"24h 거래대금 {won_short(t['value_24h'])}원 · 최근 3시간 거래대금 {r3:.1f}배"
    interest_detail = (
        f"거래대금 {value_rank}위 · 전일대비 {t['change_24h']:+.2f}%"
        + (f" · 공포탐욕 {fng['value']}" if fng.get("value") is not None else "")
    )
    e5, e20, e60 = ind["ema5"], ind["ema20"], ind["ema60"]
    if e5 and e20 and e60 and e5 > e20 > e60:
        ema_txt = "EMA 정배열"
    elif e5 and e20 and e5 > e20:
        ema_txt = "EMA 5>20"
    elif ind["ema_cross_soon"]:
        ema_txt = "EMA 골든크로스 임박"
    else:
        ema_txt = "EMA 역배열"
    bb_txt = f"볼린저 {bbp * 100:.0f}%" if bbp is not None else "볼린저 -"
    trend_detail = f"{ema_txt} · {bb_txt}"
    r_txt = f"RSI {r:.1f} {ind['rsi_state']}" if r is not None else "RSI -"
    m_txt = {
        "golden": "MACD 골든크로스",
        "cross_up": "MACD 골든크로스 발생",
        "bull": "MACD 양수",
        "bear": "MACD 음수",
        "n/a": "MACD -",
    }.get(ind["macd_state"], "MACD -")
    momentum_detail = f"{r_txt} · {m_txt}"
    return [
        {"key": "volume", "label": "거래량 폭발력", "score": None, "max": 30, "detail": vol_detail},
        {"key": "interest", "label": "시장 관심도·심리", "score": None, "max": 20, "detail": interest_detail},
        {"key": "trend", "label": "추세·차트 패턴", "score": None, "max": 25, "detail": trend_detail},
        {"key": "momentum", "label": "모멘텀·보조지표", "score": None, "max": 25, "detail": momentum_detail},
    ]


def build_reasons(t, ind, fng, value_rank):
    reasons = []
    r3 = ind["recent_vol_mult"] or 0
    vm = ind["vol_mult"] or 0
    if t["value_24h"] >= 5e9:
        reasons.append(f"24h 거래대금 {won_short(t['value_24h'])}원으로 KRW 마켓 {value_rank}위 — 수급이 몰려 있음")
    elif t["value_24h"] >= 5e8:
        reasons.append(f"24h 거래대금 {won_short(t['value_24h'])}원(시장 {value_rank}위)으로 거래가 활발한 편")
    if r3 >= 1.5:
        reasons.append(f"최근 3시간 평균 거래대금이 직전 20시간 평균의 {r3:.1f}배 — 거래량 급증")
    elif vm >= 1.5:
        reasons.append(f"직전 60분 거래대금이 20시간 평균의 {vm:.1f}배 — 거래량 유입")
    e5, e20, e60 = ind["ema5"], ind["ema20"], ind["ema60"]
    if e5 and e20 and e60:
        if e5 > e20 > e60:
            reasons.append("EMA 5·20·60 정배열 — 단기·중기 추세 모두 상승")
        elif e5 > e20:
            reasons.append("EMA 5선이 20선 위 — 단기 반등 추세")
        elif ind["ema_cross_soon"]:
            reasons.append("EMA 5선이 20선에 근접 — 골든크로스 임박")
    bbp = ind["bb_percent"]
    if bbp is not None:
        if bbp >= 1.0:
            reasons.append(f"볼린저밴드 상단 돌파 (밴드 내 위치 {bbp * 100:.0f}%)")
        elif bbp >= 0.8:
            reasons.append(f"볼린저밴드 상단 부근(밴드 내 위치 {bbp * 100:.0f}%)에서 강세")
        elif bbp <= 0.2:
            reasons.append(f"볼린저밴드 하단 부근(밴드 내 위치 {bbp * 100:.0f}%) — 기술적 반등 자리")
    bw_pct = ind["bb_width_pctile"]
    if bw_pct is not None and bw_pct <= 0.2:
        reasons.append(f"볼린저 밴드 폭이 최근 60시간 중 하위 {max(1, round(bw_pct * 100))}% — 변동성 수축 후 확장 대기")
    r = ind["rsi"]
    if r is not None:
        if r < 35 and ind["rsi_delta"] > 0:
            reasons.append(f"RSI(14) {r:.1f} — 과매도 구간에서 반등 시작")
        elif 35 <= r < 65 and ind["rsi_delta"] > 0:
            reasons.append(f"RSI(14) {r:.1f} — 중립~강세 구간에서 상승 전환")
        elif 35 <= r < 65:
            reasons.append(f"RSI(14) {r:.1f} — 중립권, 추가 상승 여력")
        elif r >= 70:
            reasons.append(f"RSI(14) {r:.1f} — 강한 매수세(과열 주의 구간)")
    if ind["macd_state"] == "golden":
        reasons.append("MACD 골든크로스 상태" + (" · 히스토그램 확대" if ind["hist_rising"] else ""))
    elif ind["macd_state"] == "cross_up":
        reasons.append("MACD 최근 골든크로스 발생 — 상승 모멘텀 전환")
    elif ind["hist_rising2"]:
        reasons.append("MACD 히스토그램 2봉 연속 개선 — 하락 모멘텀 둔화")
    if fng.get("value") is not None and fng["value"] <= 25:
        reasons.append(f"공포·탐욕 지수 {fng['value']}({fng.get('label', '')}) — 시장 공포가 극단이라 역발상 반등 후보 맥락")
    if not reasons:
        reasons.append("현재 뚜렷한 기술적 신호는 아직 없음 — 거래량·추세 확인 필요")
    return reasons[:6]


def build_risks(t, ind, fng):
    risks = []
    ch = t["change_24h"]
    if ch >= 30:
        risks.append(f"전일대비 {ch:+.1f}% 급등 — 차익 실현 매물이 나올 수 있음")
    elif ch >= 15:
        risks.append(f"전일대비 {ch:+.1f}% 상승 — 단기 과열 가능성")
    elif ch <= -10:
        risks.append(f"전일대비 {ch:+.1f}% 하락 — 하락 추세 지속 위험")
    r = ind["rsi"]
    if r is not None and r >= 70:
        risks.append(f"RSI {r:.1f}로 과매수 구간 — 조정 가능성")
    if t["value_24h"] < 10e8:
        risks.append(f"24h 거래대금 {won_short(t['value_24h'])}원 — 유동성이 얇아 슬리피지·급변동 위험")
    if ind["ema60"] and t["price"] < ind["ema60"]:
        risks.append("현재가가 EMA 60선 아래 — 중기 추세는 아직 약세")
    bw_pct = ind["bb_width_pctile"]
    if bw_pct is not None and bw_pct >= 0.85:
        risks.append("볼린저 밴드가 크게 확장된 상태 — 변동성이 높음")
    if ind["macd_hist"] is not None and ind["macd_hist"] < 0:
        risks.append("MACD 히스토그램이 음수 — 단기 모멘텀 약함")
    if ind["recent_vol_mult"] is not None and ind["recent_vol_mult"] < 0.8:
        risks.append(f"최근 3시간 거래대금이 20시간 평균의 {ind['recent_vol_mult']:.1f}배로 부진")
    if fng.get("value") is not None and fng["value"] <= 25:
        risks.append(f"공포·탐욕 지수 {fng['value']}({fng.get('label', '')}) — 시장 전반이 약세")
    if fng.get("value") is not None and fng["value"] >= 75:
        risks.append(f"공포·탐욕 지수 {fng['value']}({fng.get('label', '')}) — 시장 과열 국면")
    risks.append("기술적 지표는 후행 지표로, 급등 후 급락이나 가짜 신호가 나올 수 있음")
    return risks[:5]


def build_summary(ind):
    parts = []
    r3 = ind["recent_vol_mult"] or 0
    vm = ind["vol_mult"] or 0
    if r3 >= 1.5:
        parts.append(f"거래량 {r3:.1f}배")
    elif vm >= 1.3:
        parts.append(f"거래량 {vm:.1f}배")
    if ind["bb_percent"] is not None and ind["bb_percent"] >= 0.8:
        parts.append("볼린저 상단")
    if ind["macd_state"] in ("golden", "cross_up"):
        parts.append("MACD 골든")
    if ind["rsi"] is not None:
        parts.append(f"RSI {ind['rsi']:.0f}")
    if ind["ema5"] and ind["ema20"] and ind["ema60"] and ind["ema5"] > ind["ema20"] > ind["ema60"]:
        parts.append("정배열")
    return " · ".join(parts) if parts else "뚜렷한 신호 없음"


# ---------------------------------------------------------------- pattern matching

def detect_surge(hourly, lookback=18):
    """Find the launch (base breakout) and the top of the recent biggest run-up.

    The peak is searched inside the last `lookback` hourly bars. The launch is
    the first bar in the 48 hours before the peak that closes above the prior
    24-bar high by 1.5% and still leads to the peak with at least a 12% gain.
    The 24 bars before the launch bar become the pre-surge pattern window.
    Requires 24 completed bars before the launch so the full window exists.
    """
    n = len(hourly)
    if n < 36:
        return None
    closes = [c["c"] for c in hourly]
    lo_peak = max(PATTERN_LEN + 1, n - lookback)
    if lo_peak >= n:
        return None
    peak_idx = max(range(lo_peak, n), key=lambda i: closes[i])
    lo = max(PATTERN_LEN, peak_idx - 48)
    launch = None
    for s in range(lo, peak_idx):
        pre = closes[s - PATTERN_LEN : s]
        if not pre:
            continue
        if closes[s] > max(pre) * 1.015 and closes[peak_idx] / closes[s] - 1 >= 0.12:
            launch = s
            break
    if launch is None:
        base_lo = max(0, peak_idx - 24)
        s = min(range(base_lo, peak_idx), key=lambda i: closes[i])
        if s < PATTERN_LEN or closes[peak_idx] / closes[s] - 1 < 0.08:
            return None
        launch = s
    gain = closes[peak_idx] / closes[launch] - 1
    return {"start_idx": launch, "peak_idx": peak_idx, "gain": gain}


def window_features(hourly, inds, start, end, bw_lookback=48):
    seg = hourly[start:end]
    closes = [c["c"] for c in seg]
    vols = [c["a"] for c in seg]
    base = closes[0]
    price_series = [round((c / base - 1) * 100, 2) for c in closes]
    mv = mean(vols) or 1.0
    vol_series = [round(v / mv, 2) for v in vols]
    i_end = end - 1
    rsi_end = inds["rsi"][i_end]
    bw_end = inds["bb_width"][i_end]
    bw_pct = percentile_rank(inds["bb_width"], i_end, bw_lookback)
    bbp_end = inds["bb_percent"][i_end]
    e5, e20, e60 = inds["ema5"][i_end], inds["ema20"][i_end], inds["ema60"][i_end]
    ema_spread = abs(e5 / e20 - 1) if (e5 and e20) else None
    ema_mid_spread = abs(e20 / e60 - 1) if (e20 and e60) else None
    early = vols[:-6]
    late = vols[-6:]
    vol_trend = (mean(late) / mean(early)) if (early and mean(early) > 0) else 1.0
    v6 = mean(vols[-6:])
    vp6 = mean(vols[-12:-6])
    vol_recent_ratio = (v6 / vp6) if vp6 > 0 else 1.0
    rets = [closes[i] / closes[i - 1] - 1 for i in range(1, len(closes))]
    vola = stdev(rets) * 100
    vola_ratio = (stdev(rets[-6:]) / stdev(rets[:-6])) if len(rets) > 12 and stdev(rets[:-6]) > 0 else 1.0
    return {
        "start": start,
        "end": end,
        "start_time": seg[0]["t"],
        "end_time": seg[-1]["t"],
        "price_series": price_series,
        "vol_series": vol_series,
        "ret": (closes[-1] / base - 1) * 100,
        "rsi": rsi_end,
        "bb_width": bw_end,
        "bb_width_pct": bw_pct,
        "bb_percent": bbp_end,
        "ema_spread": ema_spread,
        "ema_mid_spread": ema_mid_spread,
        "ema_align": bool(e5 and e20 and e5 > e20),
        "vol_trend": vol_trend,
        "vol_recent_ratio": vol_recent_ratio,
        "vola": vola,
        "vola_ratio": vola_ratio,
    }


def pearson(a, b):
    n = min(len(a), len(b))
    if n < 4:
        return 0.0
    a = a[:n]
    b = b[:n]
    ma = sum(a) / n
    mb = sum(b) / n
    va = sum((x - ma) ** 2 for x in a)
    vb = sum((y - mb) ** 2 for y in b)
    if va <= 1e-12 or vb <= 1e-12:
        return 0.0
    cov = sum((x - ma) * (y - mb) for x, y in zip(a, b))
    return clamp(cov / math.sqrt(va * vb), -1.0, 1.0)


def zlog(vol_series):
    return [math.log(max(v, 0.01)) for v in vol_series]


def smooth(seq, k=3):
    out = []
    for i in range(len(seq)):
        lo = max(0, i - k + 1)
        out.append(sum(seq[lo : i + 1]) / (i - lo + 1))
    return out


def sim_abs(a, b, scale):
    return max(0.0, 1.0 - abs(a - b) / scale)


def sim_log(a, b, scale):
    return max(0.0, 1.0 - abs(math.log(max(a, 1e-6) / max(b, 1e-6))) / scale)


def pattern_parts(cur, lead):
    """Similarity components between a current window and a leader's pre-surge window.

    - price_shape: normalized price path correlation (smoothed + raw), window
      return and volatility similarity
    - volume_sim: volume-curve correlation and late/early volume growth similarity
    - setup_sim: RSI level, Bollinger squeeze, band position, EMA convergence,
      volatility contraction and EMA alignment
    """
    corr_raw = pearson(cur["price_series"], lead["price_series"])
    corr_smooth = pearson(smooth(cur["price_series"]), smooth(lead["price_series"]))
    corr_p = 0.5 * corr_raw + 0.5 * corr_smooth
    corr_v = pearson(zlog(cur["vol_series"]), zlog(lead["vol_series"]))
    ret_sim = sim_abs(cur["ret"], lead["ret"], 12.0)
    vola_cur = cur["vola"] if cur["vola"] is not None else 1.0
    vola_lead = lead["vola"] if lead["vola"] is not None else 1.0
    vola_sim = sim_log(vola_cur + 0.05, vola_lead + 0.05, 1.2)
    price_shape = 0.62 * max(0.0, corr_p) + 0.23 * ret_sim + 0.15 * vola_sim

    vt_cur = clamp(cur["vol_trend"], 0.05, 20.0)
    vt_lead = clamp(lead["vol_trend"], 0.05, 20.0)
    vt_sim = sim_log(vt_cur, vt_lead, 1.0)
    volume_sim = 0.35 * max(0.0, corr_v) + 0.65 * vt_sim

    rsi_sim = sim_abs(cur["rsi"] if cur["rsi"] is not None else 50.0, lead["rsi"] if lead["rsi"] is not None else 50.0, 30.0)
    cb = cur["bb_width_pct"] if cur["bb_width_pct"] is not None else 0.5
    lb = lead["bb_width_pct"] if lead["bb_width_pct"] is not None else 0.5
    if lb <= 0.30:
        # the leader was in a Bollinger squeeze: the coin must also be tight now
        squeeze_sim = clamp(1.0 - max(0.0, cb - 0.35) / 0.65, 0.0, 1.0)
    else:
        squeeze_sim = 1.0 - abs(cb - lb)
    bp_cur = cur["bb_percent"] if cur["bb_percent"] is not None else 0.5
    bp_lead = lead["bb_percent"] if lead["bb_percent"] is not None else 0.5
    bbpos_sim = max(0.0, 1.0 - abs(bp_cur - bp_lead))
    ema_cur = cur["ema_spread"] if cur["ema_spread"] is not None else 0.02
    ema_lead = lead["ema_spread"] if lead["ema_spread"] is not None else 0.02
    ema_sim = max(0.0, 1.0 - abs(ema_cur - ema_lead) / 0.03)
    vr_cur = clamp(cur["vola_ratio"] if cur["vola_ratio"] is not None else 1.0, 0.05, 10.0)
    vr_lead = clamp(lead["vola_ratio"] if lead["vola_ratio"] is not None else 1.0, 0.05, 10.0)
    vr_sim = sim_log(vr_cur, vr_lead, 0.8)
    align_sim = 1.0 if cur["ema_align"] == lead["ema_align"] else 0.25
    setup_sim = (
        0.16 * rsi_sim
        + 0.22 * squeeze_sim
        + 0.10 * bbpos_sim
        + 0.10 * ema_sim
        + 0.12 * vr_sim
        + 0.10 * vola_sim
        + 0.07 * align_sim
        + 0.13 * ret_sim
    )
    return {
        "price_shape": price_shape,
        "volume_sim": volume_sim,
        "setup_sim": setup_sim,
        "corr_price": corr_raw,
        "corr_vol": corr_v,
    }


def match_pattern(cur, lead):
    p = pattern_parts(cur, lead)
    parts = [max(p["price_shape"], 0.01), max(p["volume_sim"], 0.01), max(p["setup_sim"], 0.01)]
    raw = (parts[0] ** 0.36) * (parts[1] ** 0.20) * (parts[2] ** 0.44)
    similarity = int(round(clamp(raw * 112.0, 0.0, 99.0)))
    return {
        "similarity": similarity,
        "correlation": round(p["corr_price"], 2),
        "vol_correlation": round(p["corr_vol"], 2),
        "indicator_similarity": int(round(clamp(p["setup_sim"], 0.0, 1.0) * 100)),
    }


def common_signals(cur, lead, cur_name, lead_name):
    sigs = []

    def add(title, detail):
        sigs.append({"title": title, "detail": detail})

    # 1) volume
    if cur["vol_trend"] >= 1.12 and lead["vol_trend"] >= 1.12:
        add(
            "거래량 점진적 유입",
            f"후반 6시간 평균 거래대금이 전반 대비 {cur_name} {cur['vol_trend']:.2f}배 · {lead_name} {lead['vol_trend']:.2f}배",
        )
    elif cur["vol_trend"] >= 1.3:
        add("거래량 선행 유입", f"후반 6시간 평균 거래대금이 전반 대비 {cur['vol_trend']:.2f}배로 증가")
    elif cur["vol_recent_ratio"] >= 1.5:
        add("최근 거래량 재유입", f"최근 6시간 평균 거래대금이 직전 6시간의 {cur['vol_recent_ratio']:.1f}배")
    elif cur["vol_trend"] <= 0.6 and lead["vol_trend"] <= 0.6:
        add("거래량 말라붙은 관망세", f"후반 6시간 평균 거래대금이 전반 대비 {cur['vol_trend']:.2f}배로 감소")

    # 2) Bollinger squeeze / breakout
    if cur["bb_width_pct"] is not None and lead["bb_width_pct"] is not None:
        if cur["bb_width_pct"] <= 0.35 and lead["bb_width_pct"] <= 0.35:
            add(
                "볼린저 밴드 수축(변동성 응축)",
                f"밴드 폭이 최근 48시간 대비 {cur_name} 하위 {max(1, round(cur['bb_width_pct'] * 100))}% · "
                f"{lead_name} 하위 {max(1, round(lead['bb_width_pct'] * 100))}%",
            )
    if cur["bb_percent"] is not None and cur["bb_percent"] >= 0.75:
        lead_bb = f" · 급등 직전 {lead['bb_percent'] * 100:.0f}%" if lead["bb_percent"] is not None else ""
        add("볼린저 밴드 상단 접근", f"현재 밴드 내 위치 {cur['bb_percent'] * 100:.0f}%{lead_bb}")
    elif cur["bb_percent"] is not None and cur["bb_percent"] <= 0.35 and lead["bb_percent"] is not None and lead["bb_percent"] <= 0.45:
        add("볼린저 하단권(과매도 자리)", f"밴드 내 위치 {cur_name} {cur['bb_percent'] * 100:.0f}% · {lead_name} {lead['bb_percent'] * 100:.0f}%")

    # 3) RSI
    if cur["rsi"] is not None and lead["rsi"] is not None:
        cr, lr = cur["rsi"], lead["rsi"]
        if cr < 38 and lr < 45:
            add("RSI 과매도 반등 구간", f"RSI(14) {cur_name} {cr:.1f} · {lead_name} {lr:.1f}")
        elif 38 <= cr <= 65 and 38 <= lr <= 65:
            add("RSI 중립권 반등 자리", f"RSI(14) {cur_name} {cr:.1f} · {lead_name} {lr:.1f}")
        elif cr >= 60 and lr >= 60:
            add("RSI 강세 구간", f"RSI(14) {cur_name} {cr:.1f} · {lead_name} {lr:.1f}")

    # 4) EMA convergence / alignment
    if cur["ema_spread"] is not None and lead["ema_spread"] is not None:
        if cur["ema_spread"] <= 0.015 and lead["ema_spread"] <= 0.015:
            add(
                "EMA 5·20선 수렴",
                f"이평선 간격 {cur_name} {cur['ema_spread'] * 100:.2f}% · {lead_name} {lead['ema_spread'] * 100:.2f}%",
            )
    if cur["ema_align"]:
        add("EMA 5선이 20선 위", "단기 이평선이 위로 올라선 상태" + (" (정배열)" if lead["ema_align"] else ""))

    # 5) price flow correlation
    corr = 0.5 * pearson(cur["price_series"], lead["price_series"]) + 0.5 * pearson(smooth(cur["price_series"]), smooth(lead["price_series"]))
    if corr >= 0.35:
        add("가격 흐름 상관도 높음", f"정규화 가격 곡선 상관계수 {corr:.2f} — 급등 직전과 비슷한 흐름")

    # 6) window return
    if -6 <= cur["ret"] <= 15 and -6 <= lead["ret"] <= 15:
        add("급등 전 완만한 횡보·우상향", f"24시간 수익률 {cur_name} {cur['ret']:+.1f}% · {lead_name} {lead['ret']:+.1f}%")

    return sigs[:5]


def leader_pattern(hourly, inds, surge, sym, name, t, gain_7d, kind):
    start_idx = surge["start_idx"]
    peak_idx = surge["peak_idx"]
    win = window_features(hourly, inds, start_idx - PATTERN_LEN, start_idx)
    spike_time = hourly[peak_idx]["t"]
    traits = []
    if win["bb_width_pct"] is not None and win["bb_width_pct"] <= 0.35:
        traits.append(f"볼린저 밴드 수축(하위 {max(1, round(win['bb_width_pct'] * 100))}%)")
    elif win["bb_percent"] is not None and win["bb_percent"] <= 0.35:
        traits.append("볼린저 하단권(과매도 자리)")
    elif win["bb_percent"] is not None and win["bb_percent"] >= 0.75:
        traits.append("볼린저 상단 근접")
    if win["vol_trend"] >= 1.12:
        traits.append(f"거래량 점진 증가({win['vol_trend']:.2f}배)")
    elif win["vol_trend"] <= 0.6:
        traits.append("거래량 말라붙음(관망세)")
    if win["rsi"] is not None:
        r = win["rsi"]
        zone = "과매도" if r < 35 else ("중립" if r < 55 else ("강세" if r < 70 else "과열"))
        traits.append(f"RSI {r:.0f} ({zone})")
    if win["ema_spread"] is not None and win["ema_spread"] <= 0.015:
        traits.append("EMA 5·20선 수렴")
    if win["vola_ratio"] is not None and win["vola_ratio"] <= 0.6:
        traits.append("최근 6시간 변동성 수축")
    if win["ret"] is not None and -8 <= win["ret"] <= 8:
        traits.append(f"완만한 흐름({win['ret']:+.1f}%)")
    if not traits:
        traits.append("뚜렷한 공통 특징 없음")
    return {
        "symbol": sym,
        "name": name,
        "kind": kind,
        "gain_24h": round(t["change_24h"], 2),
        "gain_7d": round(gain_7d, 1) if gain_7d is not None else None,
        "price": price_round(t["price"]),
        "value_24h": t["value_24h"],
        "surge_pct": round(surge["gain"] * 100, 1),
        "surge_start_time": hourly[start_idx]["t"],
        "surge_peak_time": spike_time,
        "window_label": f"{fmt_time(win['start_time'])} ~ {fmt_time(win['end_time'])}",
        "traits": traits,
        "series": win["price_series"],
        "vol_series": win["vol_series"],
        "features": win,
        "label": (
            f"전일대비 +{t['change_24h']:.1f}% 급등"
            if kind == "24h"
            else f"최근 7일 +{gain_7d:.1f}% 급등"
            if gain_7d is not None
            else f"전일대비 +{t['change_24h']:.1f}% 급등"
        ),
    }


def fmt_time(t_str):
    # "2026-12-28T15:00:00" -> "12/28 15:00"
    try:
        return f"{t_str[5:7]}/{t_str[8:10]} {t_str[11:16]}"
    except Exception:
        return t_str


def _fmt_day(d_str):
    # "2026-11-12" -> "11/12"
    try:
        return f"{d_str[5:7]}/{d_str[8:10]}"
    except Exception:
        return d_str


# ---------------------------------------------------------------- 3-month daily surge pattern library

def _parse_day(t_str):
    return datetime.strptime(t_str[:10], "%Y-%m-%d").date()


def detect_daily_surges(daily, lookback_days=SURGE3M_WINDOW_DAYS, max_fwd=SURGE3M_MAX_FWD, min_gain=SURGE3M_MIN_GAIN):
    """Find 1~5 day runs of +30% or more whose launch falls inside the recent 90 days."""
    n = len(daily)
    if n < PATTERN_3M_DAYS + 3:
        return []
    closes = [c["c"] for c in daily]
    cutoff = _parse_day(daily[-1]["t"]) - timedelta(days=lookback_days)
    first_i = 0
    for idx, c in enumerate(daily):
        if _parse_day(c["t"]) >= cutoff:
            first_i = idx
            break
    i = max(PATTERN_3M_DAYS, first_i)
    cases = []
    while i <= n - 2:
        fwd = list(range(i + 1, min(n, i + max_fwd + 1)))
        if not fwd:
            break
        peak_j = max(fwd, key=lambda j: closes[j])
        gain = (closes[peak_j] / closes[i] - 1.0) if closes[i] > 0 else 0.0
        if gain >= min_gain:
            cases.append({"base_idx": i, "peak_idx": peak_j, "gain": gain, "days": peak_j - i})
            i = peak_j + 1  # skip past this run so the same move is not counted twice
        else:
            i += 1
    return cases


def classify_3m_case(win):
    vt = win.get("vol_trend") or 1.0
    ret = win.get("ret") or 0.0
    rsi = win.get("rsi")
    bbp = win.get("bb_percent")
    if vt >= 1.35 and -10.0 <= ret <= 15.0:
        return "거래량 선행형"
    if ret <= -5.0 or (bbp is not None and bbp <= 0.30 and (rsi is None or rsi < 50)) or (rsi is not None and rsi < 38):
        return "바닥 반등형"
    return "박스권 돌파형"


def traits_3m(win):
    traits = []
    if win["bb_width_pct"] is not None and win["bb_width_pct"] <= 0.35:
        traits.append(f"볼린저 밴드 수축(60일 하위 {max(1, round(win['bb_width_pct'] * 100))}%)")
    elif win["bb_percent"] is not None and win["bb_percent"] <= 0.35:
        traits.append("볼린저 하단권(과매도 자리)")
    elif win["bb_percent"] is not None and win["bb_percent"] >= 0.75:
        traits.append("볼린저 상단 근접")
    if win["vol_trend"] >= 1.15:
        traits.append(f"거래대금 점진 유입({win['vol_trend']:.2f}배)")
    elif win["vol_trend"] <= 0.65:
        traits.append("거래대금 말라붙음(관망세)")
    if win["rsi"] is not None:
        r = win["rsi"]
        zone = "과매도" if r < 35 else ("중립" if r < 55 else ("강세" if r < 70 else "과열"))
        traits.append(f"RSI {r:.0f} ({zone})")
    if win["ema_spread"] is not None and win["ema_spread"] <= 0.02:
        traits.append("EMA 5·20선 수렴")
    if win.get("ema_mid_spread") is not None and win["ema_mid_spread"] <= 0.03:
        traits.append("EMA 20·60선 수렴")
    ret = win["ret"]
    if ret is not None:
        if -8 <= ret <= 8:
            traits.append(f"완만한 흐름({ret:+.1f}%)")
        elif ret > 8:
            traits.append(f"상승 추세 지속({ret:+.1f}%)")
        elif ret <= -8:
            traits.append(f"조정 후 반등({ret:+.1f}%)")
    if not traits:
        traits.append("뚜렷한 공통 특징 없음")
    return traits[:5]


def pattern_parts_daily(cur, lead):
    """Similarity components for 14-day daily windows before a surge."""
    corr_raw = pearson(cur["price_series"], lead["price_series"])
    corr_smooth = pearson(smooth(cur["price_series"]), smooth(lead["price_series"]))
    corr_p = 0.5 * corr_raw + 0.5 * corr_smooth
    corr_v = pearson(zlog(cur["vol_series"]), zlog(lead["vol_series"]))
    ret_sim = sim_abs(cur["ret"], lead["ret"], 18.0)
    vola_cur = cur["vola"] if cur["vola"] is not None else 2.0
    vola_lead = lead["vola"] if lead["vola"] is not None else 2.0
    vola_sim = sim_log(vola_cur + 0.5, vola_lead + 0.5, 1.2)
    price_shape = 0.60 * max(0.0, corr_p) + 0.25 * ret_sim + 0.15 * vola_sim

    vt_cur = clamp(cur["vol_trend"], 0.05, 20.0)
    vt_lead = clamp(lead["vol_trend"], 0.05, 20.0)
    vt_sim = sim_log(vt_cur, vt_lead, 1.0)
    volume_sim = 0.35 * max(0.0, corr_v) + 0.65 * vt_sim

    rsi_sim = sim_abs(
        cur["rsi"] if cur["rsi"] is not None else 50.0,
        lead["rsi"] if lead["rsi"] is not None else 50.0,
        35.0,
    )
    cb = cur["bb_width_pct"] if cur["bb_width_pct"] is not None else 0.5
    lb = lead["bb_width_pct"] if lead["bb_width_pct"] is not None else 0.5
    if lb <= 0.30:
        squeeze_sim = clamp(1.0 - max(0.0, cb - 0.35) / 0.65, 0.0, 1.0)
    else:
        squeeze_sim = 1.0 - abs(cb - lb)
    bp_cur = cur["bb_percent"] if cur["bb_percent"] is not None else 0.5
    bp_lead = lead["bb_percent"] if lead["bb_percent"] is not None else 0.5
    bbpos_sim = max(0.0, 1.0 - abs(bp_cur - bp_lead))
    ema_cur = cur["ema_spread"] if cur["ema_spread"] is not None else 0.03
    ema_lead = lead["ema_spread"] if lead["ema_spread"] is not None else 0.03
    ema_sim = max(0.0, 1.0 - abs(ema_cur - ema_lead) / 0.05)
    ema2_cur = cur.get("ema_mid_spread") if cur.get("ema_mid_spread") is not None else 0.05
    ema2_lead = lead.get("ema_mid_spread") if lead.get("ema_mid_spread") is not None else 0.05
    ema2_sim = max(0.0, 1.0 - abs(ema2_cur - ema2_lead) / 0.08)
    vr_cur = clamp(cur["vola_ratio"] if cur["vola_ratio"] is not None else 1.0, 0.05, 10.0)
    vr_lead = clamp(lead["vola_ratio"] if lead["vola_ratio"] is not None else 1.0, 0.05, 10.0)
    vr_sim = sim_log(vr_cur, vr_lead, 0.8)
    align_sim = 1.0 if cur["ema_align"] == lead["ema_align"] else 0.25
    setup_sim = (
        0.16 * rsi_sim
        + 0.21 * squeeze_sim
        + 0.11 * bbpos_sim
        + 0.09 * ema_sim
        + 0.07 * ema2_sim
        + 0.09 * vr_sim
        + 0.07 * vola_sim
        + 0.08 * align_sim
        + 0.12 * ret_sim
    )
    return {
        "price_shape": price_shape,
        "volume_sim": volume_sim,
        "setup_sim": setup_sim,
        "corr_price": corr_raw,
        "corr_vol": corr_v,
    }


def match_pattern_daily(cur, lead):
    p = pattern_parts_daily(cur, lead)
    parts = [max(p["price_shape"], 0.01), max(p["volume_sim"], 0.01), max(p["setup_sim"], 0.01)]
    raw = (parts[0] ** 0.36) * (parts[1] ** 0.20) * (parts[2] ** 0.44)
    similarity = int(round(clamp(raw * 112.0, 0.0, 99.0)))
    return {
        "similarity": similarity,
        "correlation": round(p["corr_price"], 2),
        "vol_correlation": round(p["corr_vol"], 2),
        "indicator_similarity": int(round(clamp(p["setup_sim"], 0.0, 1.0) * 100)),
    }


def common_signals_3m(cur, lead, cur_name, lead_name, pattern_type):
    sigs = []

    def add(title, detail):
        sigs.append({"title": title, "detail": detail})

    type_line = {
        "박스권 돌파형": ("박스권 돌파형 사례", "좁은 박스권·이평선 수렴 뒤 거래대금을 동반한 상단 돌파로 급등한 유형"),
        "바닥 반등형": ("바닥 반등형 사례", "과매도·볼린저 하단권에서 반등을 시작해 급등한 유형"),
        "거래량 선행형": ("거래량 선행형 사례", "가격은 완만한데 거래대금이 먼저 늘어난 뒤 급등한 유형"),
    }.get(pattern_type)
    if type_line:
        add(type_line[0], type_line[1])

    if cur["vol_trend"] >= 1.15 and lead["vol_trend"] >= 1.15:
        add(
            "일봉 거래대금 점진 유입",
            f"급등 전 14일 중 후반 6일 평균 거래대금이 전반 대비 {cur_name} {cur['vol_trend']:.2f}배 · {lead_name} {lead['vol_trend']:.2f}배",
        )
    elif cur["vol_trend"] >= 1.3:
        add("일봉 거래대금 선행 유입", f"후반 6일 평균 거래대금이 전반 대비 {cur['vol_trend']:.2f}배로 증가")
    elif cur["vol_recent_ratio"] >= 1.4:
        add("최근 거래대금 재유입", f"최근 6일 평균 거래대금이 직전 6일의 {cur['vol_recent_ratio']:.1f}배")
    elif cur["vol_trend"] <= 0.65 and lead["vol_trend"] <= 0.65:
        add("거래대금 말라붙은 관망세", f"후반 6일 평균 거래대금이 전반 대비 {cur['vol_trend']:.2f}배로 감소")

    if cur["bb_width_pct"] is not None and lead["bb_width_pct"] is not None:
        if cur["bb_width_pct"] <= 0.35 and lead["bb_width_pct"] <= 0.35:
            add(
                "일봉 볼린저 밴드 수축(변동성 응축)",
                f"밴드 폭이 최근 60일 대비 {cur_name} 하위 {max(1, round(cur['bb_width_pct'] * 100))}% · "
                f"{lead_name} 하위 {max(1, round(lead['bb_width_pct'] * 100))}%",
            )
    if cur["bb_percent"] is not None and cur["bb_percent"] >= 0.75:
        lead_bb = f" · 급등 직전 {lead['bb_percent'] * 100:.0f}%" if lead["bb_percent"] is not None else ""
        add("볼린저 밴드 상단 접근", f"현재 밴드 내 위치 {cur['bb_percent'] * 100:.0f}%{lead_bb}")
    elif cur["bb_percent"] is not None and cur["bb_percent"] <= 0.35 and lead["bb_percent"] is not None and lead["bb_percent"] <= 0.45:
        add("볼린저 하단권(과매도 자리)", f"밴드 내 위치 {cur_name} {cur['bb_percent'] * 100:.0f}% · {lead_name} {lead['bb_percent'] * 100:.0f}%")

    if cur["rsi"] is not None and lead["rsi"] is not None:
        cr, lr = cur["rsi"], lead["rsi"]
        if cr < 38 and lr < 45:
            add("RSI 과매도 반등 구간", f"일봉 RSI(14) {cur_name} {cr:.1f} · {lead_name} {lr:.1f}")
        elif 38 <= cr <= 65 and 38 <= lr <= 65:
            add("RSI 중립권 반등 자리", f"일봉 RSI(14) {cur_name} {cr:.1f} · {lead_name} {lr:.1f}")
        elif cr >= 60 and lr >= 60:
            add("RSI 강세 구간", f"일봉 RSI(14) {cur_name} {cr:.1f} · {lead_name} {lr:.1f}")

    if cur["ema_spread"] is not None and lead["ema_spread"] is not None:
        if cur["ema_spread"] <= 0.02 and lead["ema_spread"] <= 0.02:
            add(
                "EMA 5·20선 수렴",
                f"이평선 간격 {cur_name} {cur['ema_spread'] * 100:.2f}% · {lead_name} {lead['ema_spread'] * 100:.2f}%",
            )
    if cur.get("ema_mid_spread") is not None and lead.get("ema_mid_spread") is not None:
        if cur["ema_mid_spread"] <= 0.03 and lead["ema_mid_spread"] <= 0.03:
            add(
                "EMA 20·60선 수렴",
                f"중기 이평선 간격 {cur_name} {cur['ema_mid_spread'] * 100:.2f}% · {lead_name} {lead['ema_mid_spread'] * 100:.2f}%",
            )
    if cur["ema_align"]:
        add("EMA 5선이 20선 위", "단기 이평선이 위로 올라선 상태" + (" (사례도 동일)" if lead["ema_align"] else ""))

    corr = 0.5 * pearson(cur["price_series"], lead["price_series"]) + 0.5 * pearson(smooth(cur["price_series"]), smooth(lead["price_series"]))
    if corr >= 0.4:
        add("14일 가격 흐름 상관도 높음", f"정규화 가격 곡선 상관계수 {corr:.2f} — 급등 직전 사례와 비슷한 흐름")

    if -8 <= cur["ret"] <= 12 and -8 <= lead["ret"] <= 12:
        add("급등 전 완만한 횡보·우상향", f"14일 수익률 {cur_name} {cur['ret']:+.1f}% · {lead_name} {lead['ret']:+.1f}%")

    return sigs[:5]


def pattern_3m_payload(m, case, cur_win, signals):
    return {
        "ref_symbol": case["ref_symbol"],
        "ref_name": case["ref_name"],
        "surge_date": case["surge_date"],
        "surge_date_label": case["surge_date_label"],
        "surge_month": case["surge_month"],
        "surge_peak_date": case["surge_peak_date"],
        "surge_pct": case["surge_pct"],
        "surge_days": case["surge_days"],
        "pattern_type": case["pattern_type"],
        "window_label": case["window_label"],
        "similarity": m["similarity"],
        "correlation": m["correlation"],
        "vol_correlation": m["vol_correlation"],
        "indicator_similarity": m["indicator_similarity"],
        "label": f"3개월 급등[{case['ref_name']} {case['surge_month']}월 +{case['surge_pct']:.0f}%] {m['similarity']}% 유사",
        "signals": signals,
        "current_series": cur_win["price_series"],
        "ref_series": case["series"],
    }


def public_leader_3m(c, rank):
    return {
        "rank": rank,
        "symbol": c["ref_symbol"],
        "name": c["ref_name"],
        "surge_date": c["surge_date"],
        "surge_date_label": c["surge_date_label"],
        "surge_month": c["surge_month"],
        "surge_peak_date": c["surge_peak_date"],
        "surge_peak_label": c["surge_peak_label"],
        "surge_pct": c["surge_pct"],
        "surge_days": c["surge_days"],
        "pattern_type": c["pattern_type"],
        "window_label": c["window_label"],
        "traits": c["traits"],
        "series": c["series"],
    }


def select_leaders_3m(cases, max_n=8):
    """Representative cases: biggest case of each type, then the largest cases from other coins."""
    chosen = []
    seen = set()
    used_syms = set()

    def take(c):
        if c["key"] in seen:
            return
        seen.add(c["key"])
        used_syms.add(c["ref_symbol"])
        chosen.append(c)

    for ptype in ("박스권 돌파형", "바닥 반등형", "거래량 선행형"):
        top = next(
            (c for c in cases if c["pattern_type"] == ptype and c["ref_symbol"] not in used_syms),
            None,
        ) or next((c for c in cases if c["pattern_type"] == ptype), None)
        if top:
            take(top)
    for c in cases:
        if len(chosen) >= max_n:
            break
        if c["ref_symbol"] in used_syms:
            continue
        take(c)
    for c in cases:
        if len(chosen) >= max_n:
            break
        take(c)
    chosen.sort(key=lambda c: -c["surge_pct"])
    return chosen[:max_n]


def lib3m_empty():
    return {
        "generated_at": None,
        "generated_label": None,
        "universe": 0,
        "coins_scanned": 0,
        "cases_total": 0,
        "by_type": {},
        "cases": [],
        "leaders": [],
    }


def build_library_3m(ticker=None, markets=None):
    """Scan the top ~40 KRW coins' 110 daily bars and extract 90-day surge cases."""
    if ticker is None:
        ticker = get_ticker()
    if markets is None:
        markets = get_markets()
    name_map = {m["symbol"]: (m.get("name") or m["symbol"]) for m in markets}
    valid = {m["symbol"] for m in markets}
    items = [(s, r) for s, r in ticker.items() if s in valid and s not in STABLE_SYMBOLS]
    items.sort(key=lambda kv: -kv[1]["value_24h"])
    universe = [s for s, _ in items[:SURGE3M_UNIVERSE]]

    candles_map = {}
    with ThreadPoolExecutor(max_workers=10) as ex:
        futs = {ex.submit(fetch_candles, s, "day", SURGE3M_FETCH_DAYS): s for s in universe}
        for fut in as_completed(futs):
            sym = futs[fut]
            try:
                candles_map[sym] = fut.result()
            except Exception:
                pass

    cases = []
    coins_scanned = 0
    for sym in universe:
        raw = candles_map.get(sym)
        if not raw:
            continue
        daily = drop_partial(raw, "day")
        if len(daily) < PATTERN_3M_DAYS + 5:
            continue
        coins_scanned += 1
        inds = compute_indicators(daily)
        for sc in detect_daily_surges(daily):
            i = sc["base_idx"]
            win_start = i - PATTERN_3M_DAYS + 1
            if win_start < 0:
                continue
            win = window_features(daily, inds, win_start, i + 1, 60)
            ptype = classify_3m_case(win)
            surge_date = daily[i + 1]["t"][:10]
            peak_date = daily[sc["peak_idx"]]["t"][:10]
            cases.append(
                {
                    "key": f"{sym}-{surge_date}",
                    "ref_symbol": sym,
                    "ref_name": name_map.get(sym, sym),
                    "surge_date": surge_date,
                    "surge_date_label": _fmt_day(surge_date),
                    "surge_month": int(surge_date[5:7]),
                    "surge_peak_date": peak_date,
                    "surge_peak_label": _fmt_day(peak_date),
                    "surge_pct": round(sc["gain"] * 100.0, 1),
                    "surge_days": sc["days"],
                    "pattern_type": ptype,
                    "window_label": f"{_fmt_day(daily[win_start]['t'])} ~ {_fmt_day(daily[i]['t'])}",
                    "traits": traits_3m(win),
                    "series": win["price_series"],
                    "vol_series": win["vol_series"],
                    "features": win,
                }
            )
    cases.sort(key=lambda c: (-c["surge_pct"], c["surge_date"]))
    if len(cases) > SURGE3M_MAX_CASES:
        cases = cases[:SURGE3M_MAX_CASES]
    by_type = {}
    for c in cases:
        by_type[c["pattern_type"]] = by_type.get(c["pattern_type"], 0) + 1
    leaders = select_leaders_3m(cases, 8)
    lib = {
        "generated_at": time.time(),
        "generated_label": datetime.fromtimestamp(time.time(), KST).strftime("%m/%d %H:%M"),
        "universe": len(universe),
        "coins_scanned": coins_scanned,
        "cases_total": len(cases),
        "by_type": by_type,
        "cases": cases,
        "leaders": [public_leader_3m(c, i + 1) for i, c in enumerate(leaders)],
    }
    cache3m_set(LIB3M_KEY, lib)
    return lib


def get_pattern_library_3m(ticker=None, markets=None, force=False):
    if not force:
        lib, _ = cache3m_get(LIB3M_KEY, LIB3M_TTL)
        if lib and "cases" in lib:
            return lib
    try:
        return build_library_3m(ticker, markets)
    except Exception:
        return get_stale_library_3m()


def get_stale_library_3m():
    old, _ = cache3m_get(LIB3M_KEY)
    if old and "cases" in old:
        return old
    return lib3m_empty()


def match_3m_for_window(cur_win, sym, name, lib):
    cases = (lib or {}).get("cases") or []
    if cur_win is None or not cases:
        return None
    best = None
    for c in cases:
        if c["ref_symbol"] == sym:
            continue
        m = match_pattern_daily(cur_win, c["features"])
        if best is None or m["similarity"] > best[0]["similarity"]:
            best = (m, c)
    if best is None:
        for c in cases:
            m = match_pattern_daily(cur_win, c["features"])
            if best is None or m["similarity"] > best[0]["similarity"]:
                best = (m, c)
    if not best:
        return None
    m, c = best
    sigs = common_signals_3m(cur_win, c["features"], name, c["ref_name"], c["pattern_type"])
    return pattern_3m_payload(m, c, cur_win, sigs)


def public_leaders_3m(lib):
    return (lib or {}).get("leaders") or []


def leaders_3m_meta(lib):
    lib = lib or {}
    return {
        "generated_label": lib.get("generated_label"),
        "universe": lib.get("universe", 0),
        "coins_scanned": lib.get("coins_scanned", 0),
        "cases_total": lib.get("cases_total", 0),
        "by_type": lib.get("by_type") or {},
        "window_days": SURGE3M_WINDOW_DAYS,
        "min_surge_pct": round(SURGE3M_MIN_GAIN * 100),
        "max_surge_days": SURGE3M_MAX_FWD,
    }


# ---------------------------------------------------------------- helpers

def won_short(v):
    if v is None:
        return "-"
    v = float(v)
    if v >= 1e12:
        return f"{v / 1e12:.1f}조"
    if v >= 1e8:
        x = v / 1e8
        return f"{x:,.0f}억" if x >= 100 else f"{x:.1f}억"
    if v >= 1e4:
        return f"{v / 1e4:,.0f}만"
    return f"{v:,.0f}"


def price_round(p):
    if p is None:
        return None
    if p <= 0:
        return p
    digits = max(0, min(8, 4 - int(math.floor(math.log10(p)))))
    return round(p, digits)


def rnd(v, digits=2):
    if v is None:
        return None
    return round(v, digits)


# ---------------------------------------------------------------- recommendations

STABLE_SYMBOLS = {"USDT", "USDC", "DAI", "TUSD", "BUSD", "FDUSD", "USDE", "PYUSD", "USDS", "USD1"}


def _won_price(p):
    if p is None:
        return "-"
    p = float(p)
    if p >= 1000:
        s = f"{p:,.0f}"
    elif p >= 100:
        s = f"{p:,.2f}"
    elif p >= 1:
        s = f"{p:,.3f}"
    elif p >= 0.01:
        s = f"{p:,.4f}"
    else:
        s = f"{p:,.8f}"
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s + "원"


# ---- 오르기 전(선취매) 추천 필터 기준 ----
PRE_CHG_MIN = -8.0        # 전일대비 -8% 미만은 하락 추세로 제외
PRE_CHG_MAX = 8.0         # 전일대비 +8% 초과는 이미 상승 중으로 간주해 TOP 3에서 제외
PRE_GAIN3_MAX = 0.045     # 최근 3시간 +4.5% 이상 제외
PRE_GAIN6_MAX = 0.065     # 최근 6시간 +6.5% 이상 제외
PRE_RSI_MAX = 65.0        # RSI 65 이상 과열 제외 (32~63 선호)
PRE_RSI_IDEAL_LO = 32.0
PRE_RSI_IDEAL_HI = 63.0
PRE_BB_MAX = 0.88         # 볼린저 %B 0.88 이상 상단 돌파 제외 (0.15~0.78 선호)
PRE_BB_IDEAL_LO = 0.15
PRE_BB_IDEAL_HI = 0.78
PRE_MIN_VALUE = 5e8       # 24h 거래대금 5억 원 이상
PRE_VOLX_MIN = 1.3        # 조용한 거래량 유입 구간 (평소 1.3~4.0배)
PRE_VOLX_MAX = 4.0
PRE_VOLX_BURST = 8.0      # 8배 초과는 이미 분출로 낮게 평가
PRE_TOP_N = 3
PRE_WATCH_N = 2

SCAN_KEY = "scan_v7"
DETAIL_KEY_PREFIX = "d_v7_"
LEADER_FEATS_KEY = "leader_feats_v7"


def _legacy_pick_score(det, t):
    """이전(v2) 추천 점수. 새 로직에서 TOP 3가 어떻게 바뀌었는지 비교·표시용으로만 계산한다."""
    ind = det["indicators"]
    hourly = det.get("_hourly") or []
    closes = [c["c"] for c in hourly]
    price = t["price"]
    chg24 = t["change_24h"]
    rsi = ind.get("rsi")
    rsi_delta = ind.get("rsi_delta") or 0.0
    bb = ind.get("bb_percent")
    volx = ind.get("recent_vol_mult")
    volx = float(volx) if volx is not None else 0.0
    e5, e20, e60 = ind.get("ema5"), ind.get("ema20"), ind.get("ema60")
    ema_align = bool(e5 and e20 and e60 and e5 > e20 > e60)
    gain3 = (price / closes[-4] - 1.0) if len(closes) >= 4 and closes[-4] > 0 else 0.0
    gain6 = (price / closes[-7] - 1.0) if len(closes) >= 7 and closes[-7] > 0 else 0.0
    prior = closes[-25:-1] if len(closes) >= 25 else closes[:-1]
    prior_high = max(prior) if prior else price
    near_high = price >= prior_high * 0.98
    pm = det.get("pattern_match")
    sim = pm["similarity"] if pm else None
    p3 = det.get("pattern_3m")
    sim3 = p3["similarity"] if p3 else None
    total = det["scores"]["total"]
    is_leader = bool(det.get("is_leader"))

    over = 0.0
    if rsi is not None:
        if rsi >= 78:
            over += 26.0 + min(10.0, rsi - 78.0)
        elif rsi >= 72:
            over += 10.0 + (rsi - 72.0) * 1.5
        elif rsi >= 68:
            over += 4.0
    if chg24 >= 35:
        over += 22.0
    elif chg24 >= 25:
        over += 12.0
    elif chg24 >= 18:
        over += 5.0
    if gain6 >= 0.20:
        over += 16.0
    elif gain6 >= 0.12:
        over += 8.0
    if gain3 >= 0.15:
        over += 10.0
    elif gain3 >= 0.09:
        over += 4.0
    if e20:
        ext = price / e20 - 1.0
        if ext >= 0.25:
            over += 12.0
        elif ext >= 0.15:
            over += 5.0
    if bb is not None:
        if bb >= 1.15:
            over += 10.0
        elif bb >= 1.0:
            over += 4.0
    if is_leader:
        over += 28.0
    if volx >= 9.0:
        over += 4.0

    pick = 0.45 * total
    if sim is not None:
        pick += 18.0 * clamp((sim - 35.0) / 50.0, 0.0, 1.0)
    if sim3 is not None:
        pick += 16.0 * clamp((sim3 - 35.0) / 50.0, 0.0, 1.0)
    if volx >= 5.0:
        pick += 7.0
    elif volx >= 3.0:
        pick += 6.0
    elif volx >= 1.8:
        pick += 4.0
    elif volx >= 1.2:
        pick += 2.0
    if ema_align:
        pick += 4.0
    elif e5 and e20 and e5 > e20:
        pick += 2.0
    elif ind.get("ema_cross_soon"):
        pick += 3.0
    if rsi is not None:
        if 45 <= rsi < 65:
            pick += 4.0
        elif 40 <= rsi < 70:
            pick += 2.5
        elif rsi < 40:
            pick += 3.0 if rsi_delta > 0 else 0.5
    if ind.get("macd_state") in ("golden", "cross_up"):
        pick += 3.0
    elif ind.get("hist_rising"):
        pick += 2.0
    if bb is not None and 0.8 <= bb <= 1.1:
        pick += 3.0
    if near_high and bb is not None and bb >= 0.6:
        pick += 2.0
    if rsi is not None and rsi < 40 and rsi_delta > 0 and bb is not None and bb <= 0.35:
        pick += 5.0
    if det["value_24h"] < 5e8:
        pick -= 5.0
    return round(clamp(pick - over, 0.0, 100.0), 1)


def _rec_metrics(det, t):
    """오르기 전(선취매·매집·압축) 점수 입력값.

    이미 오른 종목은 하드 필터(pump_reasons)로 TOP 3에서 제외하고, 통과 종목은
    변동성 압축·조용한 거래량 유입·추세 전환 직전 신호·패턴 유사도로 점수를 매긴다.
    """
    ind = det["indicators"]
    inds = det.get("_inds") or {}
    hourly = det.get("_hourly") or []
    closes = [c["c"] for c in hourly]
    price = t["price"]
    chg24 = t["change_24h"]
    value = t.get("value_24h") or det.get("value_24h") or 0.0
    rsi = ind.get("rsi")
    rsi_delta = ind.get("rsi_delta") or 0.0
    bb = ind.get("bb_percent")
    bb_pct = ind.get("bb_width_pctile")
    volx = ind.get("recent_vol_mult")
    volx = float(volx) if volx is not None else 0.0
    vm = ind.get("vol_mult")
    vm = float(vm) if vm is not None else 0.0
    e5, e20, e60 = ind.get("ema5"), ind.get("ema20"), ind.get("ema60")
    ema_align = bool(e5 and e20 and e60 and e5 > e20 > e60)
    ema_above = bool(e5 and e20 and e5 > e20)
    cross_soon = bool(ind.get("ema_cross_soon"))
    ema5_rising = bool(ind.get("ema5_rising"))
    hist = ind.get("macd_hist")
    hist_rising = bool(ind.get("hist_rising"))
    hist_rising2 = bool(ind.get("hist_rising2"))
    macd_state = ind.get("macd_state")
    gain3 = (price / closes[-4] - 1.0) if len(closes) >= 4 and closes[-4] > 0 else 0.0
    gain6 = (price / closes[-7] - 1.0) if len(closes) >= 7 and closes[-7] > 0 else 0.0
    pm = det.get("pattern_match")
    sim = pm["similarity"] if pm else None
    p3 = det.get("pattern_3m")
    sim3 = p3["similarity"] if p3 else None
    is_leader = bool(det.get("is_leader"))
    sw = det.get("sideways") or {}
    sw_on = bool(sw.get("is_sideways"))

    # ---- 볼린저 밴드폭 추세(스퀴즈): 현재 폭이 최근 평균·과거보다 좁아지고 있는지
    bw_series = [w for w in (inds.get("bb_width") or []) if w is not None]
    bw_now = bw_series[-1] if bw_series else ind.get("bb_width")
    if len(bw_series) >= 4:
        bw_avg12 = mean(bw_series[-12:])
    else:
        bw_avg12 = bw_now
    squeeze_ratio = (bw_now / bw_avg12) if (bw_now and bw_avg12 and bw_avg12 > 0) else 1.0
    bw_6ago = bw_series[-7] if len(bw_series) >= 7 else (bw_series[0] if bw_series else None)
    bw_change_pct = ((bw_now / bw_6ago - 1.0) * 100.0) if (bw_now and bw_6ago and bw_6ago > 0) else 0.0

    # ---- 하드 필터: 이미 오른/과열 종목(pump) vs 추세·유동성 사유(other)
    pump_reasons = []
    if chg24 > PRE_CHG_MAX:
        pump_reasons.append(f"전일대비 {chg24:+.1f}% 이미 상승 (+{PRE_CHG_MAX:.0f}% 초과)")
    if gain3 >= PRE_GAIN3_MAX:
        pump_reasons.append(f"최근 3시간 {gain3 * 100:+.1f}% 상승 (+{PRE_GAIN3_MAX * 100:.1f}% 이상)")
    if gain6 >= PRE_GAIN6_MAX:
        pump_reasons.append(f"최근 6시간 {gain6 * 100:+.1f}% 상승 (+{PRE_GAIN6_MAX * 100:.1f}% 이상)")
    if rsi is not None and rsi >= PRE_RSI_MAX:
        pump_reasons.append(f"RSI {rsi:.1f} 과열 ({PRE_RSI_MAX:.0f} 이상)")
    if bb is not None and bb >= PRE_BB_MAX:
        pump_reasons.append(f"볼린저 밴드 내 {bb * 100:.0f}% 상단 돌파 ({PRE_BB_MAX * 100:.0f}% 이상)")
    if is_leader:
        pump_reasons.append("최근 급등 기준(리더) 종목")

    other_blocks = []
    if chg24 < PRE_CHG_MIN:
        other_blocks.append(f"전일대비 {chg24:+.1f}% 급락세 ({PRE_CHG_MIN:.0f}% 미만)")
    if value < PRE_MIN_VALUE:
        other_blocks.append(f"24h 거래대금 {won_short(value)}원 (5억 미만)")
    already_pumped = len(pump_reasons) > 0
    strict_ok = (not pump_reasons) and (not other_blocks)
    block_reasons = pump_reasons + other_blocks

    # ---- 1) 변동성 압축(볼린저 스퀴즈) 0~30점 — 가장 중요한 선행 신호
    sq = 0.0
    if bb_pct is not None:
        sq += 22.0 * clamp((0.45 - bb_pct) / 0.35, 0.0, 1.0)  # 밴드폭 하위 10% → 22점, 45% → 0점
    else:
        sq += 6.0
    sq += 8.0 * clamp((1.0 - squeeze_ratio) / 0.25, 0.0, 1.0)  # 최근 12시간 평균 대비 75% 이하 → 8점
    sq = min(30.0, sq)

    # ---- 2) 조용한 거래량 유입 0~20점: 1.3~4.0배 점진 유입, 8배 초과 폭증은 낮게
    vq = 0.0
    if PRE_VOLX_MIN <= volx <= 2.2:
        vq = 12.0 + 6.0 * clamp((volx - PRE_VOLX_MIN) / 0.7, 0.0, 1.0)
    elif 2.2 < volx <= PRE_VOLX_MAX:
        vq = 18.0 - 4.0 * clamp((volx - 2.2) / (PRE_VOLX_MAX - 2.2), 0.0, 1.0)
    elif PRE_VOLX_MAX < volx <= PRE_VOLX_BURST:
        vq = 14.0 - 11.0 * clamp((volx - PRE_VOLX_MAX) / (PRE_VOLX_BURST - PRE_VOLX_MAX), 0.0, 1.0)
    elif 1.0 <= volx < PRE_VOLX_MIN:
        vq = 6.0 * clamp((volx - 1.0) / (PRE_VOLX_MIN - 1.0), 0.0, 1.0)
    elif volx > PRE_VOLX_BURST:
        vq = 0.0
    if PRE_VOLX_MIN <= volx <= PRE_VOLX_MAX and vm >= 1.5:
        vq += 2.0
    vq = min(20.0, vq)

    # ---- 3) 추세 전환 직전 0~22점
    tr = 0.0
    if hist is not None and hist < 0 and hist_rising:
        tr += 9.0
        if hist_rising2:
            tr += 4.0
    elif macd_state == "cross_up":
        tr += 10.0
    elif macd_state == "golden":
        tr += 5.0
    if cross_soon:
        tr += 8.0
    elif ema_above:
        tr += 3.0
    elif e5 and e20 and ema5_rising:
        tr += 3.0
    if rsi is not None:
        if PRE_RSI_IDEAL_LO <= rsi <= 55 and rsi_delta > 0:
            tr += 5.0
        elif 55 < rsi <= PRE_RSI_IDEAL_HI and rsi_delta > 0:
            tr += 3.0
        elif rsi < PRE_RSI_IDEAL_LO and rsi_delta > 0:
            tr += 3.0
    tr = min(22.0, tr)

    # ---- 4) 가격이 아직 조용한 정도와 밴드 내 위치 0~14점
    pq = 0.0
    if -3.0 <= chg24 <= 5.0:
        pq += 7.0
    elif PRE_CHG_MIN <= chg24 <= PRE_CHG_MAX:
        pq += 4.0
    if bb is not None:
        if 0.25 <= bb <= 0.62:
            pq += 5.0
        elif PRE_BB_IDEAL_LO <= bb < 0.25 or 0.62 < bb <= PRE_BB_IDEAL_HI:
            pq += 3.0
        elif bb < PRE_BB_IDEAL_LO:
            pq += 1.0
    if e20:
        ext = price / e20 - 1.0
        if -0.02 <= ext <= 0.06:
            pq += 2.0
    pq = min(14.0, pq)

    # ---- 5) 과거 급등 직전 패턴 유사도 0~16점 (60분봉 + 3개월 일봉)
    pt = 0.0
    if sim is not None:
        pt += 8.0 * clamp((sim - 40.0) / 45.0, 0.0, 1.0)
    if sim3 is not None:
        pt += 8.0 * clamp((sim3 - 40.0) / 45.0, 0.0, 1.0)
    pt = min(16.0, pt)

    # ---- 6) 유동성 0~6점
    if value >= 5e10:
        liq = 6.0
    elif value >= 5e9:
        liq = 4.5
    elif value >= PRE_MIN_VALUE:
        liq = 3.0
    else:
        liq = 0.0

    # ---- 감점: 하드 필터 경계에 가까운 과열 조짐
    over = 0.0
    if chg24 > 5.0:
        over += (chg24 - 5.0) * 1.5
    if gain3 > 0.03:
        over += (gain3 * 100.0 - 3.0) * 1.5
    if gain6 > 0.045:
        over += (gain6 * 100.0 - 4.5) * 1.5
    if rsi is not None:
        if rsi > 58.0:
            over += (rsi - 58.0) * 1.5
        elif rsi < 28.0:
            over += (28.0 - rsi) * 1.0
    if bb is not None:
        if bb > 0.72:
            over += (bb - 0.72) * 50.0
        elif bb < 0.12:
            over += (0.12 - bb) * 30.0
    if volx > PRE_VOLX_MAX:
        over += (volx - PRE_VOLX_MAX) * 2.0
    if volx > PRE_VOLX_BURST:
        over += 8.0
    if is_leader:
        over += 30.0
    if value < PRE_MIN_VALUE:
        over += 6.0

    # ---- 7) 횡보 박스권 매집 보너스 0~6점 — 강한 횡보 종목이 TOP 3에도 자연스럽게 경쟁하도록
    sw_bonus = 0.0
    if sw_on:
        sw_bonus = 6.0 * clamp(((sw.get("sideways_score") or 0.0) - 40.0) / 45.0, 0.0, 1.0)

    # ---- 8) 바닥 이평수렴(7·14·30일선) 보너스 0~6점 — 바닥권에서 이평선이 겹치거나 돌파 직전인 종목 가점
    mb = det.get("ma_base") or {}
    mb_bonus = 0.0
    if mb.get("is_ma_base"):
        mb_bonus = 6.0 * clamp(((mb.get("ma_base_score") or 0.0) - 40.0) / 45.0, 0.0, 1.0)

    comp = {
        "squeeze": round(sq, 1),
        "volume": round(vq, 1),
        "trend": round(tr, 1),
        "quiet": round(pq, 1),
        "pattern": round(pt, 1),
        "liquidity": round(liq, 1),
        "sideways": round(sw_bonus, 1),
        "ma_base": round(mb_bonus, 1),
        "over": round(over, 1),
    }
    pre = round(clamp(sq + vq + tr + pq + pt + liq - over + sw_bonus + mb_bonus, 0.0, 100.0), 1)

    # 차선 후보(엄격 조건에 하나 정도 못 미친 종목) 허용 범위
    near_ok = (
        PRE_CHG_MIN <= chg24 <= 10.0
        and gain3 < 0.065
        and gain6 < 0.09
        and (rsi is None or rsi < 69.0)
        and (bb is None or bb < 0.95)
        and value >= 2e8
    )

    return {
        "pre": pre,
        "over": round(over, 1),
        "rsi": rsi,
        "rsi_delta": rsi_delta,
        "bb": bb,
        "bb_pct": bb_pct,
        "volx": volx,
        "vm": vm,
        "chg24": chg24,
        "gain3": gain3,
        "gain6": gain6,
        "squeeze_ratio": round(squeeze_ratio, 3),
        "bw_change_pct": round(bw_change_pct, 1),
        "sim": sim,
        "leader_name": pm.get("leader_name") if pm else None,
        "sim3": sim3,
        "ref3_name": p3.get("ref_name") if p3 else None,
        "ref3_symbol": p3.get("ref_symbol") if p3 else None,
        "ref3_month": p3.get("surge_month") if p3 else None,
        "ref3_pct": p3.get("surge_pct") if p3 else None,
        "ref3_date": p3.get("surge_date") if p3 else None,
        "ref3_type": p3.get("pattern_type") if p3 else None,
        "ema_align": ema_align,
        "e5": e5,
        "e20": e20,
        "e60": e60,
        "macd_state": macd_state,
        "hist": hist,
        "hist_rising": hist_rising,
        "hist_rising2": hist_rising2,
        "cross_soon": cross_soon,
        "is_leader": is_leader,
        "is_sideways": sw_on,
        "sideways_score": sw.get("sideways_score"),
        "value_24h": value,
        "already_pumped": already_pumped,
        "strict_ok": strict_ok,
        "near_ok": near_ok,
        "pump_reasons": pump_reasons,
        "other_blocks": other_blocks,
        "block_reasons": block_reasons,
        "components": comp,
    }


def _rec_stage(m):
    comp = m["components"]
    options = [
        (comp["squeeze"] / 30.0, "에너지 응축"),
        (comp["volume"] / 20.0, "거래량 유입 초입"),
        (comp["trend"] / 22.0, "추세 전환 직전"),
    ]
    ratio, name = max(options, key=lambda x: x[0])
    if ratio >= 0.45:
        return name
    if (m["sim3"] or 0) >= 60 or (m["sim"] or 0) >= 55:
        return "급등 전 패턴 닮음"
    return "조용한 매집"


def _rec_tags(det, m):
    """선정 이유 태그 2~3개. 첫 태그는 항상 '아직 조용한 가격'."""
    tags = []
    chg = m["chg24"]
    if -3.0 <= chg <= 5.0:
        tags.append(f"전일 {chg:+.1f}% 아직 조용")
    else:
        tags.append(f"전일 {chg:+.1f}% 초입 구간")
    signals = []
    sw = det.get("sideways") or {}
    if sw.get("is_sideways"):
        signals.append((m["components"].get("sideways", 0.0) * 5.0, f"횡보 박스 변동폭 {sw.get('range_24h_pct', 0.0):.1f}% · 박스권 매집"))
    if m["bb_pct"] is not None and m["bb_pct"] <= 0.3:
        signals.append((m["components"]["squeeze"], f"BB 스퀴즈 압축 (밴드폭 하위 {max(1, round(m['bb_pct'] * 100))}%)"))
    elif m["squeeze_ratio"] <= 0.88:
        signals.append((m["components"]["squeeze"], f"BB 밴드폭 {(1.0 - m['squeeze_ratio']) * 100:.0f}% 수축"))
    volx = m["volx"]
    if PRE_VOLX_MIN <= volx <= PRE_VOLX_MAX:
        signals.append((m["components"]["volume"], f"거래량 {volx:.1f}배 유입"))
    elif 1.0 < volx < PRE_VOLX_MIN:
        signals.append((m["components"]["volume"], f"거래량 {volx:.1f}배 소폭 증가"))
    elif volx > PRE_VOLX_MAX:
        signals.append((m["components"]["volume"], f"거래량 {volx:.1f}배 — 분출 조짐 주의"))
    if m["cross_soon"]:
        signals.append((m["components"]["trend"], "EMA 5선 골든크로스 임박"))
    elif m["hist"] is not None and m["hist"] < 0 and m["hist_rising"]:
        signals.append((m["components"]["trend"], "MACD 히스토그램 상승 전환"))
    elif m["macd_state"] == "cross_up":
        signals.append((m["components"]["trend"], "MACD 골든크로스 발생"))
    elif m["macd_state"] == "golden":
        signals.append((m["components"]["trend"], "MACD 양전세 유지"))
    if m["rsi"] is not None and m["rsi_delta"] > 0 and m["rsi"] <= PRE_RSI_IDEAL_HI:
        signals.append((m["components"]["quiet"] + m["components"]["trend"], f"RSI {m['rsi']:.1f} 상승 전환"))
    if m["sim3"] is not None and m["sim3"] >= 60 and m.get("ref3_name"):
        signals.append((m["components"]["pattern"], f"3개월 급등 사례와 {m['sim3']}% 유사"))
    if m["sim"] is not None and m["sim"] >= 55 and m["leader_name"]:
        signals.append((m["components"]["pattern"], f"{m['leader_name']} 급등 직전과 {m['sim']}% 유사"))
    signals.sort(key=lambda x: -x[0])
    for _, text in signals:
        if len(tags) >= 3:
            break
        if text not in tags:
            tags.append(text)
    if len(tags) < 3 and m["rsi"] is not None and PRE_RSI_IDEAL_LO <= m["rsi"] <= PRE_RSI_IDEAL_HI:
        tags.append(f"RSI {m['rsi']:.1f} 과열 전 구간")
    if len(tags) < 3 and m["bb"] is not None and PRE_BB_IDEAL_LO <= m["bb"] <= PRE_BB_IDEAL_HI:
        tags.append(f"볼린저 밴드 내 {m['bb'] * 100:.0f}% 안정권")
    if len(tags) < 3 and m["value_24h"] >= PRE_MIN_VALUE:
        tags.append(f"24h 거래대금 {won_short(m['value_24h'])}원")
    if len(tags) < 3:
        tags.append("거래량·추세 지켜보는 중")
    return tags[:3]


def _rec_badge(m, rank, tier="strict"):
    if tier == "watch":
        return "차선 후보"
    pre = m["pre"]
    if pre >= 62 or (rank == 1 and pre >= 55):
        return "선취매 유력"
    if pre >= 52:
        return "매집 포착"
    if (m["sim3"] or 0) >= 60 or (m["sim"] or 0) >= 55:
        return "패턴 유사"
    return "조용한 반등"


def _rec_factors(det, m):
    """추천 상세에 보여 줄 선정 근거(오르기 전 신호 중심)."""
    factors = []
    sw = det.get("sideways") or {}
    if sw.get("is_sideways"):
        factors.append(
            f"24시간 박스권 변동폭 {sw.get('range_24h_pct', 0.0):.1f}%의 횡보 구간 — 박스 하단 {_won_price(sw.get('box_low'))} ~ 상단 {_won_price(sw.get('box_high'))} 사이 등락, 횡보 매집 점수 {sw.get('sideways_score', 0.0)}점"
        )
    if m["bb_pct"] is not None and m["bb_pct"] <= 0.3:
        factors.append(
            f"볼린저 밴드폭이 최근 60시간 중 하위 {max(1, round(m['bb_pct'] * 100))}% — 변동성 압축(스퀴즈)으로 확장 대기"
        )
    elif m["squeeze_ratio"] <= 0.88:
        factors.append(
            f"볼린저 밴드폭이 최근 12시간 평균보다 {(1.0 - m['squeeze_ratio']) * 100:.0f}% 좁아짐 — 에너지 응축"
        )
    volx = m["volx"]
    if PRE_VOLX_MIN <= volx <= PRE_VOLX_MAX:
        factors.append(
            f"최근 3시간 거래대금이 직전 20시간 평균의 {volx:.1f}배 — 가격은 조용한데 거래량만 점진 유입"
        )
    elif 1.0 < volx < PRE_VOLX_MIN:
        factors.append(f"최근 3시간 거래대금이 직전 20시간 평균의 {volx:.1f}배 — 거래량 서서히 증가")
    elif volx > PRE_VOLX_MAX:
        factors.append(f"최근 3시간 거래대금이 직전 20시간 평균의 {volx:.1f}배 — 거래량 급증, 분출 여부 주의")
    if m["cross_soon"]:
        factors.append("EMA 5선이 EMA 20선 아래에서 수렴·상승 — 골든크로스 임박")
    elif m["hist"] is not None and m["hist"] < 0 and m["hist_rising"]:
        factors.append("MACD 히스토그램이 음수 구간에서 상승 전환 — 하락 모멘텀 둔화")
    elif m["macd_state"] in ("cross_up", "golden"):
        factors.append("MACD 골든크로스 상태 — 상승 모멘텀 전환")
    if m["rsi"] is not None and m["rsi"] < PRE_RSI_MAX:
        if m["rsi_delta"] > 0 and m["rsi"] >= PRE_RSI_IDEAL_LO:
            factors.append(f"RSI(14) {m['rsi']:.1f} — 과열(65) 전 구간에서 상승 전환")
        elif PRE_RSI_IDEAL_LO <= m["rsi"] <= PRE_RSI_IDEAL_HI:
            factors.append(f"RSI(14) {m['rsi']:.1f} — 중립권, 상승 여력")
    if m["sim"] is not None and m["sim"] >= 45 and m["leader_name"]:
        factors.append(f"{m['leader_name']} 급등 직전 패턴과 {m['sim']}% 유사")
    if m.get("sim3") is not None and m["sim3"] >= 50 and m.get("ref3_name"):
        factors.append(
            f"3개월 전 {m['ref3_name']}({m['ref3_month']}월 +{m['ref3_pct']:.0f}% 급등) 직전 패턴과 {m['sim3']}% 유사 — {m['ref3_type']}"
        )
    factors.append(
        f"전일대비 {m['chg24']:+.1f}% · 최근 3시간 {m['gain3'] * 100:+.1f}% · 6시간 {m['gain6'] * 100:+.1f}% — 아직 급등 전 구간"
    )
    if m["bb"] is not None:
        factors.append(
            f"볼린저 밴드 내 {m['bb'] * 100:.0f}% · 24h 거래대금 {won_short(m['value_24h'])}원 — 유동성·위치 양호"
        )
    return factors[:6]


def _rec_levels(det, t):
    """Reference support/target lines from recent 60m/daily lows-highs and Bollinger bands."""
    ind = det["indicators"]
    hourly = det.get("_hourly") or []
    daily = det.get("_daily") or []
    price = t["price"]
    seg24 = hourly[-24:]
    seg48 = hourly[-48:]
    low24 = min((c["l"] for c in seg24), default=None)
    low48 = min((c["l"] for c in seg48), default=None)
    high48 = max((c["h"] for c in seg48), default=None)
    d7 = daily[-7:]
    low7d = min((c["l"] for c in d7), default=None) if d7 else None
    high7d = max((c["h"] for c in d7), default=None) if d7 else None

    supports = []
    if ind.get("bb_mid") and ind["bb_mid"] < price:
        supports.append((ind["bb_mid"], "볼린저 중단"))
    if ind.get("ema20") and ind["ema20"] < price:
        supports.append((ind["ema20"], "EMA 20"))
    if low24 and low24 < price:
        supports.append((low24, "최근 24시간 저점"))
    if low7d and low7d < price:
        supports.append((low7d, "최근 7일 저점"))
    if low48 and low48 < price:
        supports.append((low48, "최근 48시간 저점"))
    if ind.get("bb_lower") and ind["bb_lower"] < price:
        supports.append((ind["bb_lower"], "볼린저 하단"))
    near = [(v, b) for v, b in supports if v <= price * 0.995]
    if near:
        sup, sup_b = max(near, key=lambda x: x[0])
    elif supports:
        sup, sup_b = max(supports, key=lambda x: x[0])
    else:
        sup, sup_b = price * 0.97, "변동성 기준 추정"

    targets = []
    if ind.get("bb_upper") and ind["bb_upper"] > price:
        targets.append((ind["bb_upper"], "볼린저 상단"))
    h24 = t.get("high_24h")
    if h24 and h24 > price:
        targets.append((h24, "24시간 고가"))
    if high48 and high48 > price:
        targets.append((high48, "최근 48시간 고점"))
    if high7d and high7d > price:
        targets.append((high7d, "최근 7일 고점"))
    reach = [(v, b) for v, b in targets if v >= price * 1.02]
    if reach:
        tgt, tgt_b = min(reach, key=lambda x: x[0])
    elif targets:
        tgt, tgt_b = max(targets, key=lambda x: x[0])
    else:
        bwid = ind.get("bb_width") or 0.06
        tgt, tgt_b = price * (1.0 + max(0.04, min(0.15, bwid / 2.0))), "변동성 기준 추정"

    sup_r = price_round(sup)
    tgt_r = price_round(tgt)
    if sup_r is not None and sup_r >= t["price"]:
        sup_r = price_round(t["price"] * 0.97)
    if tgt_r is not None and tgt_r <= t["price"]:
        tgt_r = price_round(t["price"] * 1.05)
    upside = round((tgt_r / t["price"] - 1.0) * 100.0, 1) if tgt_r and t["price"] else None
    downside = round((sup_r / t["price"] - 1.0) * 100.0, 1) if sup_r and t["price"] else None
    return {
        "support_price": sup_r,
        "support_basis": sup_b,
        "support_pct": downside,
        "target_price": tgt_r,
        "target_basis": tgt_b,
        "target_pct": upside,
    }


def _rec_risk(det, t, m, levels):
    parts = []
    rsi, chg = m["rsi"], m["chg24"]
    if rsi is not None and rsi >= 60:
        parts.append(f"RSI {rsi:.1f}로 과열 문턱(65)에 가까움")
    if chg >= 5:
        parts.append(f"전일대비 +{chg:.1f}% 초기 상승분이 있어 되돌림 주의")
    if det["value_24h"] < 10e8:
        parts.append(f"24h 거래대금 {won_short(det['value_24h'])}원으로 유동성이 얇음")
    if m["e60"] and t["price"] < m["e60"]:
        parts.append("EMA 60선 아래로 중기 추세는 약세")
    if m["volx"] < 1.0:
        parts.append(f"최근 3시간 거래량이 평균의 {m['volx']:.1f}배로 아직 부진 — 거래량 유입 확인 필요")
    if m.get("bb_pct") is not None and m["bb_pct"] >= 0.85:
        parts.append("볼린저 밴드가 확장된 상태 — 변동성이 큼")
    if m["hist"] is not None and m["hist"] < 0 and not m["hist_rising"]:
        parts.append("MACD 히스토그램 음수로 모멘텀 약함")
    if not parts:
        parts.append("압축 구간이 꺾이면 신호가 무효화될 수 있음")
    if levels.get("support_price") is not None:
        parts.append(f"참고 지지선 {_won_price(levels['support_price'])} 이탈 시 손절 고려")
    return " · ".join(parts[:3])


# ---- 횡보(박스권) 매집 판정·점수 ----
SIDEWAYS_W_BOX = 25.0
SIDEWAYS_W_SQUEEZE = 20.0
SIDEWAYS_W_VOLUME = 20.0
SIDEWAYS_W_TREND = 17.0
SIDEWAYS_W_PATTERN = 12.0
SIDEWAYS_W_LIQUIDITY = 6.0


def _sideways_metrics(det, t):
    """횡보(박스권) 매집 여부와 0~100 점수, 박스 하단·상단, 이유 태그를 계산한다.

    v8 저등락폭 강화 — 표시 기준: 스테이블코인·급등 리더 제외, 24h 거래대금 3억↑,
          전일대비 |±2.5%| 이내, 24h 고가·저가 변동폭 4.0% 이하.
          후보가 3개 미만이면 4.5% 이하까지 '완화' tier로 섞고, 4.0% 이하는 우선 가점·배지.
          통합 추론 축3(횡보 매집)은 기존 넓은 기준(전일 ±3.5%, 변동폭 8% 이하)을
          is_sideways_broad로 따로 유지한다.
    점수: 박스 안정성(25) + BB 스퀴즈(20) + 거래량 점진 유입(20) +
          이평·MACD 수렴(17) + 과거 급등 직전 패턴 유사도(12) + 유동성(6) +
          4% 이하 저변동 가점(4) - 경계 감점.
    """
    ind = det.get("indicators") or {}
    inds = det.get("_inds") or {}
    hourly = det.get("_hourly") or []
    sym = det.get("symbol") or ""
    price = float(t["price"])
    chg = float(t["change_24h"])
    value = float(t.get("value_24h") or det.get("value_24h") or 0.0)
    is_leader = bool(det.get("is_leader"))

    # 24h 박스(고가·저가) — 빗썸 ticker의 24h 고가/저가, 없으면 60분봉 24개로 대체
    seg24 = hourly[-24:] if hourly else []
    h24 = t.get("high_24h") or (max((c["h"] for c in seg24), default=price))
    l24 = t.get("low_24h") or (min((c["l"] for c in seg24), default=price))
    h24 = max(float(h24), price)
    l24 = min(float(l24), price)
    if l24 <= 0:
        l24 = price if price > 0 else 1e-12
    range_24h = _range_pct(h24, l24) or 0.0

    # 60분봉 최근 20봉 변동폭
    seg20 = hourly[-SIDEWAYS_BAR_N:] if hourly else []
    if seg20:
        range_20h = _range_pct(max(c["h"] for c in seg20), min(c["l"] for c in seg20)) or 0.0
    else:
        range_20h = range_24h

    rsi = ind.get("rsi")
    rsi_delta = ind.get("rsi_delta") or 0.0
    bb = ind.get("bb_percent")
    bb_pct = ind.get("bb_width_pctile")
    volx = ind.get("recent_vol_mult")
    volx = float(volx) if volx is not None else 0.0
    e5, e20, e60 = ind.get("ema5"), ind.get("ema20"), ind.get("ema60")
    macd_state = ind.get("macd_state")
    hist = ind.get("macd_hist")
    hist_rising = bool(ind.get("hist_rising"))
    hist_rising2 = bool(ind.get("hist_rising2"))
    cross_soon = bool(ind.get("ema_cross_soon"))
    ema_above = bool(e5 and e20 and e5 > e20)

    # 볼린저 밴드폭 수축 비율(현재 폭 ÷ 최근 12시간 평균 폭)
    bw_series = [w for w in (inds.get("bb_width") or []) if w is not None]
    bw_now = bw_series[-1] if bw_series else ind.get("bb_width")
    bw_avg12 = mean(bw_series[-12:]) if len(bw_series) >= 12 else (mean(bw_series) if bw_series else bw_now)
    squeeze_ratio = (bw_now / bw_avg12) if (bw_now and bw_avg12 and bw_avg12 > 0) else 1.0

    # EMA 5·20·60 수렴도(%)
    ema_vals = [v for v in (e5, e20, e60) if v]
    if len(ema_vals) >= 3 and min(ema_vals) > 0:
        ema_spread_pct = (max(ema_vals) - min(ema_vals)) / min(ema_vals) * 100.0
    else:
        ema_spread_pct = None

    pm = det.get("pattern_match")
    sim = pm["similarity"] if pm else None
    p3 = det.get("pattern_3m")
    sim3 = p3["similarity"] if p3 else None

    base_ok = (
        sym not in STABLE_SYMBOLS
        and not is_leader
        and value >= SIDEWAYS_MIN_VALUE
    )
    # v8: 탭·목록 표시용 엄격 기준(변동폭 ≤ 4.0%, 전일 ±2.5%)
    is_sideways = (
        base_ok
        and abs(chg) <= SIDEWAYS_CHG_MAX
        and range_24h <= SIDEWAYS_RANGE_MAX
    )
    # 후보가 3개 미만일 때만 섞는 완화 기준(변동폭 4.0~4.5%)
    is_relaxed = (
        base_ok
        and abs(chg) <= SIDEWAYS_CHG_MAX
        and SIDEWAYS_RANGE_MAX < range_24h <= SIDEWAYS_RANGE_RELAX
    )
    # 통합 추론 축3·기존 호환용 넓은 기준(전일 ±3.5%, 변동폭 8% 이하)
    is_broad = (
        base_ok
        and abs(chg) <= SIDEWAYS_BROAD_CHG_MAX
        and range_24h <= SIDEWAYS_BROAD_RANGE_MAX
    )
    scored = is_sideways or is_relaxed or is_broad

    # 1) 박스권 안정성 0~25: 24h 변동폭(60%) + 20봉 변동폭(40%), 좁을수록 높음
    tight24 = clamp((SIDEWAYS_BROAD_RANGE_MAX - range_24h) / 6.0, 0.0, 1.0)
    tight20 = clamp((SIDEWAYS_BROAD_RANGE_MAX - range_20h) / 6.0, 0.0, 1.0)
    box = SIDEWAYS_W_BOX * (0.6 * tight24 + 0.4 * tight20)
    # 4.0% 이하 저변동 박스 우선 가점(최대 +4)
    low_range_bonus = (
        SIDEWAYS_LOW_RANGE_BONUS
        if (base_ok and abs(chg) <= SIDEWAYS_CHG_MAX and range_24h <= SIDEWAYS_RANGE_MAX)
        else 0.0
    )

    # 2) BB 스퀴즈 0~20: 밴드폭 백분위(16) + 최근 12시간 대비 수축(4)
    if bb_pct is not None:
        sq = 16.0 * clamp((0.5 - bb_pct) / 0.4, 0.0, 1.0)
    else:
        sq = 4.0
    sq += 4.0 * clamp((1.0 - squeeze_ratio) / 0.2, 0.0, 1.0)
    sq = min(SIDEWAYS_W_SQUEEZE, sq)

    # 3) 거래량 점진 유입 0~20: 1.2~3.5배 구간 최고, 6배 초과 분출은 낮게
    if 1.2 <= volx <= 2.2:
        vq = 14.0 + 6.0 * clamp((volx - 1.2) / 1.0, 0.0, 1.0)
    elif 2.2 < volx <= 3.5:
        vq = 20.0 - 4.0 * clamp((volx - 2.2) / 1.3, 0.0, 1.0)
    elif 3.5 < volx <= 6.0:
        vq = 16.0 - 10.0 * clamp((volx - 3.5) / 2.5, 0.0, 1.0)
    elif 6.0 < volx <= 10.0:
        vq = 6.0 - 6.0 * clamp((volx - 6.0) / 4.0, 0.0, 1.0)
    elif 0.8 <= volx < 1.2:
        vq = 14.0 * clamp((volx - 0.8) / 0.4, 0.0, 1.0)
    else:
        vq = 0.0
    vq = min(SIDEWAYS_W_VOLUME, vq)

    # 4) 이평·MACD 수렴 및 전환 신호 0~17
    tr = 0.0
    if ema_spread_pct is not None:
        tr += 6.0 * clamp((3.5 - ema_spread_pct) / 2.5, 0.0, 1.0)  # 3.5% 이상 흩어짐→0, 1% 이하→6
    if hist is not None and hist < 0 and hist_rising:
        tr += 4.0
        if hist_rising2:
            tr += 2.0
    elif macd_state == "cross_up":
        tr += 6.0
    elif macd_state == "golden":
        tr += 4.0
    elif macd_state == "bull":
        tr += 3.0
    if cross_soon:
        tr += 3.0
    elif ema_above and ind.get("ema5_rising"):
        tr += 2.0
    if rsi is not None:
        if 40.0 <= rsi <= 60.0:
            tr += 3.0 if rsi_delta > 0 else 1.5
        elif 60.0 < rsi <= 65.0 and rsi_delta > 0:
            tr += 1.5
        elif 30.0 <= rsi < 40.0 and rsi_delta > 0:
            tr += 2.0
    tr = min(SIDEWAYS_W_TREND, tr)

    # 5) 과거 급등 직전 패턴 유사도 0~12 (60분봉 급등 리더 + 3개월 일봉 사례)
    pt = 0.0
    if sim is not None:
        pt += 6.0 * clamp((sim - 45.0) / 40.0, 0.0, 1.0)
    if sim3 is not None:
        pt += 6.0 * clamp((sim3 - 45.0) / 40.0, 0.0, 1.0)
    pt = min(SIDEWAYS_W_PATTERN, pt)

    # 6) 유동성 0~6
    if value >= 1e10:
        liq = 6.0
    elif value >= 3e9:
        liq = 5.0
    elif value >= 1e9:
        liq = 4.0
    elif value >= SIDEWAYS_MIN_VALUE:
        liq = 3.0
    else:
        liq = 0.0

    # 감점: 전일 등락률이 ±2.5%를 넘어 필터 경계에 가깝거나 변동폭·거래량이 경계일 때
    over = 0.0
    if abs(chg) > SIDEWAYS_CHG_MAX:
        over += (abs(chg) - SIDEWAYS_CHG_MAX) * 4.0
    if range_24h > SIDEWAYS_RANGE_MAX:
        over += (range_24h - SIDEWAYS_RANGE_MAX) * 3.0
    if volx > 6.0:
        over += (volx - 6.0) * 1.5

    comp = {
        "box": round(box, 1),
        "squeeze": round(sq, 1),
        "volume": round(vq, 1),
        "convergence": round(tr, 1),
        "pattern": round(pt, 1),
        "liquidity": round(liq, 1),
        "low_range": round(low_range_bonus, 1),
        "over": round(over, 1),
    }
    score = round(clamp(box + sq + vq + tr + pt + liq + low_range_bonus - over, 0.0, 100.0), 1) if scored else 0.0

    box_low = price_round(l24)
    box_high = price_round(h24)
    box_pos = round(clamp((price - l24) / (h24 - l24) * 100.0, 0.0, 100.0), 1) if h24 > l24 else 50.0

    options = [
        (sq / SIDEWAYS_W_SQUEEZE, "BB 스퀴즈 응축"),
        (vq / SIDEWAYS_W_VOLUME, "거래량 점진 유입"),
        (tr / SIDEWAYS_W_TREND, "이평·MACD 수렴"),
        (pt / SIDEWAYS_W_PATTERN, "급등 전 패턴 유사"),
        (box / SIDEWAYS_W_BOX, "조용한 박스권"),
    ]
    if low_range_bonus > 0:
        options.append((1.01, "저변동폭 박스권"))
    stage = max(options, key=lambda x: x[0])[1] if scored else None
    if not scored:
        badge = None
    elif is_sideways:
        if score >= 72:
            badge = "저변동 매집 유력"
        elif score >= 62:
            badge = "매집 포착"
        elif score >= 52:
            badge = "횡보 응축"
        else:
            badge = "박스권 관찰"
    elif is_relaxed:
        badge = "완화 기준 포착"
    else:
        badge = "박스권 관찰"

    tags = []
    if is_sideways or is_relaxed:
        signals = []
        if bb_pct is not None and bb_pct <= 0.3:
            signals.append((sq, f"BB 밴드폭 하위 {max(1, round(bb_pct * 100))}% 스퀴즈"))
        elif squeeze_ratio <= 0.88:
            signals.append((sq + 1.0, f"BB 밴드폭 최근 12시간 대비 {(1.0 - squeeze_ratio) * 100:.0f}% 수축"))
        if 1.2 <= volx <= 3.5:
            signals.append((vq + 2.0, f"거래량 {volx:.1f}배 점진 유입"))
        elif 1.0 < volx < 1.2:
            signals.append((vq, f"거래량 {volx:.1f}배 소폭 증가"))
        elif volx > 3.5:
            signals.append((vq, f"거래량 {volx:.1f}배 — 분출 조짐 주의"))
        if hist is not None and hist < 0 and hist_rising:
            signals.append((tr + 1.0, "MACD 하락 모멘텀 둔화"))
        elif macd_state == "cross_up":
            signals.append((tr + 1.0, "MACD 골든크로스 발생"))
        elif macd_state == "golden":
            signals.append((tr, "MACD 양전세 유지"))
        if cross_soon:
            signals.append((tr + 1.0, "EMA 5·20 골든크로스 임박"))
        if ema_spread_pct is not None and ema_spread_pct <= 2.0:
            signals.append((tr, f"EMA 5·20·60 {ema_spread_pct:.1f}% 수렴"))
        if rsi is not None and 40.0 <= rsi <= 60.0 and rsi_delta > 0:
            signals.append((tr + 2.0, f"RSI {rsi:.1f} 중립권 상승 전환"))
        if sim3 is not None and sim3 >= 55 and p3 and p3.get("ref_name"):
            signals.append((pt + 2.0, f"3개월 급등 사례와 {sim3}% 유사"))
        if sim is not None and sim >= 55 and pm and pm.get("leader_name"):
            signals.append((pt + 2.0, f"{pm['leader_name']} 급등 직전과 {sim}% 유사"))
        if is_relaxed:
            signals.append((200.0, f"변동폭 {range_24h:.1f}% · 4.5% 이하 완화 기준"))
        if range_24h <= SIDEWAYS_RANGE_MAX:
            signals.append((box + 2.0, f"24h 변동폭 {range_24h:.1f}% 저변동 박스(4% 이하)"))
        signals.sort(key=lambda x: -x[0])
        for _, text in signals:
            if len(tags) >= 2:
                break
            if text not in tags:
                tags.append(text)
        tags = [f"박스 변동폭 {range_24h:.1f}% · 전일 {chg:+.1f}%"] + tags
        if len(tags) < 3:
            tags.append(f"24h 거래대금 {won_short(value)}원")
        tags = tags[:3]

    return {
        "is_sideways": bool(is_sideways),
        "is_sideways_relaxed": bool(is_relaxed),
        "is_sideways_broad": bool(is_broad),
        "tier": "strict" if is_sideways else ("relaxed" if is_relaxed else ("broad" if is_broad else None)),
        "low_range": bool(low_range_bonus > 0),
        "range_24h_pct": round(range_24h, 2),
        "range_20h_pct": round(range_20h, 2),
        "sideways_score": score,
        "box_low": box_low,
        "box_high": box_high,
        "box_pos_pct": box_pos,
        "stage": stage,
        "badge": badge,
        "tags": tags,
        "rsi": round(rsi, 1) if rsi is not None else None,
        "bb_percent": round(bb, 3) if bb is not None else None,
        "bb_width_pctile": round(bb_pct, 2) if bb_pct is not None else None,
        "squeeze_ratio": round(squeeze_ratio, 3),
        "vol_mult_3h": round(volx, 2),
        "ema_spread_pct": round(ema_spread_pct, 2) if ema_spread_pct is not None else None,
        "components": comp,
    }


def _ma_base_metrics(daily, t, det=None):
    """일봉 기준 바닥권 횡보 + 7·14·30일 단순이동평균(SMA) 겹침·돌파 직전 판정과 0~100 점수.

    - 바닥 위치: 최근 90일 일봉 고가·저가(현재가 포함) 대비 현재가 위치 0~100%
      (≤35% 강바닥, ≤45% 바닥권 선호, >55% 제외), 고점 대비 낙폭 drawdown_pct
    - 횡보: 최근 14일 일봉 고가·저가 변동폭(range_14d_pct)과 전일대비 등락률 안정권(-5%~+6%)
    - 이평: 완료된 일봉 종가 기준 SMA7·14·30과 전일 값(기울기)
    - ma_state: 겹침 수렴 / 14·30일선 돌파 직전 / 14일선 돌파 · 30일선 직전 / 수렴 접근
    - 점수: 바닥 위치(30) + 이평 겹침·돌파 직전(35) + 횡보 안정성(20) + 유동성·조용한 유입(15)
    """
    det = det or {}
    daily = daily or []
    sym = det.get("symbol") or ""
    empty = {
        "is_ma_base": False,
        "ma_base_score": 0.0,
        "ma_state": None,
        "bottom_pos_pct": None,
        "drawdown_pct": None,
        "bottom_zone": None,
        "range_14d_pct": None,
        "ma_spread_pct": None,
        "gap_7_14_pct": None,
        "gap_7_30_pct": None,
        "ma7": None,
        "ma14": None,
        "ma30": None,
        "ma7_prev": None,
        "ma14_prev": None,
        "ma30_prev": None,
        "ma7_rising": None,
        "ma14_rising": None,
        "ma30_rising": None,
        "high_90d": None,
        "low_90d": None,
        "value_ratio": None,
        "days": len(daily),
        "exclude_reasons": ["일봉 30개 미만"] if daily else [],
        "components": {},
        "tags": [],
        "series": [],
    }
    if len(daily) < MA_BASE_MIN_DAYS or not t:
        return empty
    try:
        price = float(t["price"])
        chg = float(t.get("change_24h") or 0.0)
        value = float(t.get("value_24h") or det.get("value_24h") or 0.0)
    except (TypeError, ValueError, KeyError):
        return empty
    if price <= 0:
        return empty
    is_leader = bool(det.get("is_leader"))
    closes = [c["c"] for c in daily]

    # 1) 바닥 위치·고점 대비 낙폭 (최근 90일 일봉 + 현재가)
    seg = daily[-MA_BASE_LOOKBACK:]
    hi = max(max(c["h"] for c in seg), price)
    lo = min(min(c["l"] for c in seg), price)
    bottom_pos = clamp((price - lo) / (hi - lo) * 100.0, 0.0, 100.0) if hi > lo else 50.0
    drawdown = (price / hi - 1.0) * 100.0 if hi > 0 else 0.0
    if bottom_pos <= MA_BASE_BOTTOM_STRONG:
        bottom_zone = "강바닥"
    elif bottom_pos <= MA_BASE_BOTTOM_PREF:
        bottom_zone = "바닥권"
    elif bottom_pos <= MA_BASE_BOTTOM_MAX:
        bottom_zone = "중하단"
    else:
        bottom_zone = "상단"

    # 2) 7·14·30일 단순이동평균 (완료된 일봉 종가 기준)과 전일 값
    ma7 = sum(closes[-7:]) / 7.0
    ma14 = sum(closes[-14:]) / 14.0
    ma30 = sum(closes[-30:]) / 30.0
    ma7_prev = sum(closes[-8:-1]) / 7.0
    ma14_prev = sum(closes[-15:-1]) / 14.0
    ma30_prev = sum(closes[-31:-1]) / 30.0
    ma7_rising = ma7 > ma7_prev
    ma14_rising = ma14 > ma14_prev
    ma30_rising = ma30 > ma30_prev
    spread = (max(ma7, ma14, ma30) - min(ma7, ma14, ma30)) / price * 100.0
    gap14 = (ma7 - ma14) / ma14 * 100.0 if ma14 > 0 else 0.0
    gap30 = (ma7 - ma30) / ma30 * 100.0 if ma30 > 0 else 0.0

    # 3) 최근 14일 일봉 횡보폭 (현재가 포함)
    seg14 = daily[-14:]
    hi14 = max(max(c["h"] for c in seg14), price)
    lo14 = min(min(c["l"] for c in seg14), price)
    range14 = (hi14 - lo14) / lo14 * 100.0 if lo14 > 0 else 0.0

    # 4) 최근 3일 거래대금 ÷ 직전 20일 평균 (조용한 유입)
    recent_amt = sum(c.get("a") or 0 for c in daily[-3:]) / 3.0
    base_slice = daily[-23:-3] if len(daily) >= 23 else daily[:-3]
    base_amt = (sum(c.get("a") or 0 for c in base_slice) / len(base_slice)) if base_slice else 0.0
    value_ratio = (recent_amt / base_amt) if base_amt > 0 else 1.0

    # 5) 7·14·30일선 겹침/돌파 직전 판정
    below = (ma7 < ma14) or (ma7 < ma30)
    ma_state = None
    if spread <= MA_BASE_SPREAD_STRONG and not below:
        ma_state = "겹침 수렴"
    elif ma7 >= ma14 and -3.5 <= gap30 <= 0.8 and spread <= MA_BASE_SPREAD_MAX:
        ma_state = "14일선 돌파 · 30일선 직전"
    elif below and ma7_rising and -4.5 <= gap14 <= 0.8 and -4.5 <= gap30 <= 0.8:
        ma_state = "14·30일선 돌파 직전"
    elif spread <= MA_BASE_SPREAD_STRONG:
        ma_state = "겹침 수렴"
    elif spread <= MA_BASE_SPREAD_MAX:
        ma_state = "수렴 접근"

    # 6) 제외 조건
    exclude = []
    if sym in STABLE_SYMBOLS:
        exclude.append("스테이블코인")
    if is_leader:
        exclude.append("최근 급등 리더")
    if chg > MA_BASE_CHG_EXCLUDE:
        exclude.append(f"전일대비 {chg:+.1f}% 이미 급등")
    if chg > MA_BASE_CHG_MAX or chg < MA_BASE_CHG_MIN:
        exclude.append(f"전일대비 {chg:+.1f}% 안정권(-5%~+6%) 벗어남")
    if bottom_pos > MA_BASE_BOTTOM_MAX:
        exclude.append(f"바닥 위치 {bottom_pos:.0f}% (55% 초과)")
    if range14 > MA_BASE_RANGE_MAX:
        exclude.append(f"14일 횡보폭 {range14:.1f}% (20% 초과)")
    if value < MA_BASE_MIN_VALUE:
        exclude.append(f"24h 거래대금 {won_short(value)}원 (3억 미만)")
    if ma_state is None:
        exclude.append("7·14·30일선 수렴·돌파 직전 아님")

    # 7) 점수 설계 (0~100)
    # 7-1) 바닥권 위치 0~30: 저점~고점 중 25% 이하 최고, 45%에서 0
    bottom_pts = 30.0 * clamp((MA_BASE_BOTTOM_PREF - bottom_pos) / 20.0, 0.0, 1.0)
    # 7-2) 이평 겹침·돌파 직전 0~35: 세 선 간격(15) + 상태·근접도(20)
    spread_pts = 15.0 * clamp((MA_BASE_SPREAD_MAX - spread) / (MA_BASE_SPREAD_MAX - 2.5), 0.0, 1.0)
    if ma_state == "14일선 돌파 · 30일선 직전":
        below30 = max(0.0, -gap30)
        stage_pts = 20.0 * clamp(1.0 - below30 / 3.5, 0.55, 1.0)
    elif ma_state == "14·30일선 돌파 직전":
        dist = max(0.0, -max(gap14, gap30)) if below else 0.0
        stage_pts = 20.0 * clamp(1.0 - max(0.0, dist - 0.5) / 4.0, 0.55, 1.0)
    elif ma_state == "겹침 수렴":
        stage_pts = 18.0 if ma7_rising else 15.0
    elif ma_state == "수렴 접근":
        stage_pts = 8.0
    else:
        stage_pts = 0.0
    ma_pts = spread_pts + stage_pts
    # 7-3) 최근 일봉 횡보 안정성 0~20: 14일 변동폭(12) + 전일대비 안정(8)
    range_pts = 12.0 * clamp((MA_BASE_RANGE_MAX - range14) / 13.0, 0.0, 1.0)
    calm_pts = 8.0 * clamp(1.0 - abs(chg) / 6.0, 0.0, 1.0)
    side_pts = range_pts + calm_pts
    # 7-4) 유동성·조용한 거래대금 유입 0~15
    if value >= 1e11:
        liq_pts = 10.0
    elif value >= 1e10:
        liq_pts = 8.5
    elif value >= 3e9:
        liq_pts = 7.0
    elif value >= 1e9:
        liq_pts = 5.5
    else:
        liq_pts = 4.0
    if 1.0 <= value_ratio <= 3.0:
        flow_pts = 5.0 * clamp((value_ratio - 1.0) / 1.0, 0.0, 1.0)
    elif 3.0 < value_ratio <= 6.0:
        flow_pts = 5.0 - 3.0 * clamp((value_ratio - 3.0) / 3.0, 0.0, 1.0)
    elif value_ratio > 6.0:
        flow_pts = 1.0
    else:
        flow_pts = 0.0
    liq_total = liq_pts + flow_pts

    is_ma_base = len(exclude) == 0
    score = round(clamp(bottom_pts + ma_pts + side_pts + liq_total, 0.0, 100.0), 1) if is_ma_base else 0.0

    # 8) 이유 태그 (최대 3개)
    tags = []
    if bottom_pos <= MA_BASE_BOTTOM_STRONG:
        tags.append(f"90일 저점~고점 중 {bottom_pos:.0f}% 강바닥")
    elif bottom_pos <= MA_BASE_BOTTOM_PREF:
        tags.append(f"90일 저점~고점 중 {bottom_pos:.0f}% 바닥권")
    else:
        tags.append(f"90일 저점~고점 중 {bottom_pos:.0f}%")
    if ma_state == "14일선 돌파 · 30일선 직전":
        tags.append(f"MA7 {gap14:+.1f}% · MA30 {gap30:+.1f}% 접근")
    elif ma_state == "14·30일선 돌파 직전":
        tags.append(f"MA7 우상향 · 14·30일선 {gap14:+.1f}%/{gap30:+.1f}%")
    elif ma_state == "겹침 수렴":
        tags.append(f"7·14·30일선 간격 {spread:.1f}% 겹침")
    elif ma_state == "수렴 접근":
        tags.append(f"7·14·30일선 간격 {spread:.1f}% 수렴")
    tags.append(f"14일 횡보폭 {range14:.1f}% · 전일 {chg:+.1f}%")
    if 1.0 <= value_ratio <= 3.0 and flow_pts >= 1.5:
        tags.append(f"최근 3일 거래대금 평소 {value_ratio:.1f}배")
    tags = tags[:3]

    # 9) 상세 차트용 최근 35일 종가·MA7/14/30 시계열
    series = []
    start = max(0, len(closes) - MA_BASE_SERIES_N)
    for idx in range(start, len(closes)):
        end = idx + 1
        row = {"t": daily[idx]["t"][:10], "c": round(closes[idx], 6), "m7": None, "m14": None, "m30": None}
        if end >= 7:
            row["m7"] = round(sum(closes[end - 7 : end]) / 7.0, 6)
        if end >= 14:
            row["m14"] = round(sum(closes[end - 14 : end]) / 14.0, 6)
        if end >= 30:
            row["m30"] = round(sum(closes[end - 30 : end]) / 30.0, 6)
        series.append(row)

    return {
        "is_ma_base": bool(is_ma_base),
        "ma_base_score": score,
        "ma_state": ma_state,
        "bottom_pos_pct": round(bottom_pos, 1),
        "drawdown_pct": round(drawdown, 1),
        "bottom_zone": bottom_zone,
        "range_14d_pct": round(range14, 1),
        "ma_spread_pct": round(spread, 2),
        "gap_7_14_pct": round(gap14, 2),
        "gap_7_30_pct": round(gap30, 2),
        "ma7": round(ma7, 6),
        "ma14": round(ma14, 6),
        "ma30": round(ma30, 6),
        "ma7_prev": round(ma7_prev, 6),
        "ma14_prev": round(ma14_prev, 6),
        "ma30_prev": round(ma30_prev, 6),
        "ma7_rising": bool(ma7_rising),
        "ma14_rising": bool(ma14_rising),
        "ma30_rising": bool(ma30_rising),
        "high_90d": price_round(hi),
        "low_90d": price_round(lo),
        "value_ratio": round(value_ratio, 2),
        "days": len(daily),
        "exclude_reasons": exclude,
        "components": {
            "bottom": round(bottom_pts, 1),
            "spread": round(spread_pts, 1),
            "stage": round(stage_pts, 1),
            "range": round(range_pts, 1),
            "calm": round(calm_pts, 1),
            "liquidity": round(liq_pts, 1),
            "flow": round(flow_pts, 1),
        },
        "tags": tags,
        "series": series,
    }


# ---- 4대 조건 통합 추론(Integrated Inference) ----
# 축1 바닥·7/14/30일선 수렴(30) + 축2 60분봉 압축·전환 직전(30)
# + 축3 횡보 박스권 매집(20) + 축4 유사패턴·수급(20) + 동시 충족 가점(3개 +5 · 4개 +10, 상한 100)
INTEGRATED_TOP_N = 5
INTEGRATED_W_MA = 30.0
INTEGRATED_W_PRE = 30.0
INTEGRATED_W_SIDE = 20.0
INTEGRATED_W_PATTERN = 20.0
INTEGRATED_PRE_OK = 45.0
INTEGRATED_MIN_VALUE = 3e8   # 24h 거래대금 3억 원 미만 제외
INTEGRATED_VOLX_LO = 1.1     # 거래량 초입 유입 구간 1.1~3.5배
INTEGRATED_VOLX_HI = 3.5
MA_OK_STATES = ("겹침 수렴", "14일선 돌파 · 30일선 직전", "14·30일선 돌파 직전")


def _integrated_pillar_ma(mb):
    """축1: 일봉 바닥 위치 + 7·14·30일선 수렴/돌파 직전 (0~30)."""
    if not mb:
        return 0.0
    if mb.get("is_ma_base"):
        return round(INTEGRATED_W_MA * clamp((mb.get("ma_base_score") or 0.0) / 100.0, 0.0, 1.0), 1)
    bp = mb.get("bottom_pos_pct")
    if bp is None:
        return 0.0
    # 엄격 제외(등락률·이평 상태 등)로 ma_base_score가 0이어도 각 요소로 부분 점수를 준다.
    pts = 12.0 * clamp((MA_BASE_BOTTOM_PREF - bp) / 20.0, 0.0, 1.0)
    st = mb.get("ma_state")
    if st in MA_OK_STATES:
        pts += 11.0
    elif st == "수렴 접근":
        pts += 4.0
    sp = mb.get("ma_spread_pct")
    if sp is not None:
        pts += 4.0 * clamp((MA_BASE_SPREAD_MAX - sp) / (MA_BASE_SPREAD_MAX - 2.5), 0.0, 1.0)
    rg = mb.get("range_14d_pct")
    if rg is not None:
        pts += 3.0 * clamp((MA_BASE_RANGE_MAX - rg) / 13.0, 0.0, 1.0)
    return round(clamp(pts, 0.0, INTEGRATED_W_MA), 1)


def _integrated_pillar_side(sw, chg24):
    """축3: 24h 박스권·안정성·조용한 거래대금 유입 기반 횡보 매집 (0~20)."""
    if sw.get("is_sideways_broad") or sw.get("is_sideways"):
        return round(INTEGRATED_W_SIDE * clamp((sw.get("sideways_score") or 0.0) / 100.0, 0.0, 1.0), 1)
    rng = sw.get("range_24h_pct")
    if rng is None:
        return 0.0
    tight = clamp((12.0 - rng) / 8.0, 0.0, 1.0)
    calm = clamp((5.0 - abs(chg24)) / 3.5, 0.0, 1.0)
    return round(8.0 * tight * calm, 1)


def _integrated_pillar_pattern(m):
    """축4: 과거 급등 유사패턴(최대 12) + 거래량 초입 유입(최대 8) (0~20)."""
    sim, sim3 = m.get("sim"), m.get("sim3")
    volx = m.get("volx") or 0.0
    pts = 0.0
    if sim is not None:
        pts += 6.0 * clamp((sim - 40.0) / 45.0, 0.0, 1.0)
    if sim3 is not None:
        pts += 6.0 * clamp((sim3 - 40.0) / 45.0, 0.0, 1.0)
    if 1.1 <= volx <= 2.5:
        pts += 4.0 + 4.0 * clamp((volx - 1.1) / 1.0, 0.0, 1.0)      # 1.1배 4점 → 2.5배 8점
    elif 2.5 < volx <= INTEGRATED_VOLX_HI:
        pts += 8.0 - 2.0 * clamp((volx - 2.5) / 1.0, 0.0, 1.0)      # 3.5배 6점
    elif INTEGRATED_VOLX_HI < volx <= 6.0:
        pts += 6.0 - 4.0 * clamp((volx - INTEGRATED_VOLX_HI) / 2.5, 0.0, 1.0)  # 분출 조짐은 낮게
    elif 1.0 <= volx < 1.1:
        pts += 2.0 * clamp((volx - 1.0) / 0.1, 0.0, 1.0)
    return round(clamp(pts, 0.0, INTEGRATED_W_PATTERN), 1)


def _integrated_exclusions(det, t, m):
    """통합 추천 하드 제외: 급등 완료·과열·급락·저유동성·리더·스테이블코인."""
    sym = det.get("symbol") or ""
    chg = float(t.get("change_24h") or 0.0)
    value = float(t.get("value_24h") or det.get("value_24h") or 0.0)
    reasons = []
    if sym in STABLE_SYMBOLS:
        reasons.append("스테이블코인")
    if m.get("is_leader") or det.get("is_leader"):
        reasons.append("최근 급등 기준(리더) 종목")
    if chg > PRE_CHG_MAX:
        reasons.append(f"전일대비 {chg:+.1f}% 이미 상승 (+{PRE_CHG_MAX:.0f}% 초과)")
    if chg < PRE_CHG_MIN:
        reasons.append(f"전일대비 {chg:+.1f}% 급락 ({PRE_CHG_MIN:.0f}% 미만)")
    gain3 = m.get("gain3") or 0.0
    gain6 = m.get("gain6") or 0.0
    if gain3 >= PRE_GAIN3_MAX:
        reasons.append(f"최근 3시간 {gain3 * 100:+.1f}% 상승 (+{PRE_GAIN3_MAX * 100:.1f}% 이상)")
    if gain6 >= PRE_GAIN6_MAX:
        reasons.append(f"최근 6시간 {gain6 * 100:+.1f}% 상승 (+{PRE_GAIN6_MAX * 100:.1f}% 이상)")
    rsi = m.get("rsi")
    if rsi is not None and rsi >= PRE_RSI_MAX:
        reasons.append(f"RSI {rsi:.1f} 과열 ({PRE_RSI_MAX:.0f} 이상)")
    bb = m.get("bb")
    if bb is not None and bb >= PRE_BB_MAX:
        reasons.append(f"볼린저 밴드 내 {bb * 100:.0f}% 상단 ({PRE_BB_MAX * 100:.0f}% 이상)")
    if value < INTEGRATED_MIN_VALUE:
        reasons.append(f"24h 거래대금 {won_short(value)}원 (3억 미만)")
    return reasons


def _integrated_summary_line(det, t, m, mb, sw, inf):
    """왜 이 종목이 지금 뽑혔는지 4개 축을 실제 수치로 엮은 한국어 추론 문장."""
    volx = m.get("volx") or 0.0
    pre = m.get("pre") or 0.0
    clauses = []

    # 축1) 바닥 + 7·14·30일선
    bp = mb.get("bottom_pos_pct")
    ma_state = mb.get("ma_state")
    spread = mb.get("ma_spread_pct")
    if bp is not None:
        if bp <= MA_BASE_BOTTOM_STRONG:
            zone = f"90일 강바닥({bp:.1f}%)"
        elif bp <= MA_BASE_BOTTOM_PREF:
            zone = f"90일 바닥권({bp:.1f}%)"
        elif bp <= MA_BASE_BOTTOM_MAX:
            zone = f"90일 하단권({bp:.1f}%)"
        else:
            zone = f"90일 고점권({bp:.0f}%)"
        if ma_state == "겹침 수렴" and spread is not None:
            clauses.append(f"{zone}에서 7·14·30일선이 {spread:.1f}%로 겹쳐 있고")
        elif ma_state == "14일선 돌파 · 30일선 직전" and spread is not None:
            clauses.append(f"{zone}에서 7일선이 14일선을 돌파하고 30일선 직전이며")
        elif ma_state == "14·30일선 돌파 직전":
            clauses.append(f"{zone}에서 7일선이 14·30일선 돌파를 앞두고 있고")
        elif ma_state == "수렴 접근" and spread is not None:
            clauses.append(f"{zone}에서 7·14·30일선이 {spread:.1f}%로 수렴 중이고")
        else:
            clauses.append(f"{zone}에 위치하고")

    # 축3) 횡보 박스권
    rng = sw.get("range_24h_pct")
    if sw.get("is_sideways") and rng is not None:
        clauses.append(f"24h 박스권 변동폭 {rng:.1f}%로 횡보 중이며")
    elif rng is not None:
        clauses.append(f"24h 변동폭 {rng:.1f}%로 박스권(8% 이하)에 가깝고")

    # 축2) 60분봉 BB 압축
    bb_pct = m.get("bb_pct")
    sq = m.get("squeeze_ratio")
    if bb_pct is not None and bb_pct <= 0.30:
        clauses.append(f"60분봉 볼린저 밴드폭이 최근 60시간 하위 {max(1, round(bb_pct * 100))}%까지 압축돼 있고")
    elif sq is not None and sq <= 0.88:
        clauses.append(f"60분봉 볼린저 밴드폭이 최근 12시간 평균보다 {(1.0 - sq) * 100:.0f}% 수축했고")
    elif pre >= INTEGRATED_PRE_OK:
        clauses.append(f"60분봉 압축·전환 점수 {pre:.0f}점으로 단기 반등 신호가 살아 있고")

    # 축4) 유사패턴·수급
    sim, sim3 = m.get("sim"), m.get("sim3")
    flow_ok = INTEGRATED_VOLX_LO <= volx <= INTEGRATED_VOLX_HI
    pat_head = None
    if sim3 is not None and sim3 >= 55 and m.get("ref3_name"):
        pat_head = f"3개월 전 {m['ref3_name']} 급등 직전 패턴과 {sim3}% 닮았"
    elif sim is not None and sim >= 55 and m.get("leader_name"):
        pat_head = f"{m['leader_name']} 급등 직전 패턴과 {sim}% 닮았"
    if pat_head and flow_ok:
        clauses.append(pat_head + f"고 최근 3시간 거래량도 평균의 {volx:.1f}배로 초입 유입 중이고")
    elif pat_head:
        clauses.append(pat_head + "고")
    elif flow_ok:
        clauses.append(f"최근 3시간 거래량이 평균의 {volx:.1f}배로 초입 유입 중이고")
    elif volx > INTEGRATED_VOLX_HI:
        clauses.append(f"최근 3시간 거래량이 평균의 {volx:.1f}배로 늘어난 상태이고")

    # v8) 매수 거래량 가속 — 거래량 급증 상승 종목이면 추론 문장에 반영
    vs = det.get("vol_surge") or {}
    if vs.get("is_vol_surge") and len(clauses) < 4:
        clauses.append(
            f"최근 1분 거래대금이 직전 40분 평균의 {vs.get('m1_ratio')}배(1시간 {vs.get('h1_ratio')}배)로 "
            f"늘며 양봉 비중 {vs.get('m1_buy_pct'):.0f}%로 매수 거래량이 가속 중이고"
        )

    # 전환 신호는 자리가 남을 때만 한 줄 추가
    if len(clauses) < 4:
        if m.get("cross_soon"):
            clauses.append("EMA 5·20선 골든크로스가 임박했고")
        elif m.get("hist") is not None and m["hist"] < 0 and m.get("hist_rising"):
            clauses.append("MACD 히스토그램이 음수 구간에서 상승 전환 중이고")
        elif m.get("macd_state") == "cross_up":
            clauses.append("MACD가 골든크로스로 전환했고")
        elif m.get("rsi") is not None and (m.get("rsi_delta") or 0) > 0 and 35.0 <= m["rsi"] <= 62.0:
            clauses.append(f"RSI {m['rsi']:.1f}로 안정권에서 반등 중이고")

    clauses = clauses[:4]
    matched = inf["matched"]
    score = inf["score"]
    if not clauses:
        return f"뚜렷하게 강한 축은 아직 없지만 4개 축 통합 점수 {score:.1f}점으로 후보에 남아 있어요."
    if matched >= 4:
        tail = "네 가지 조건이 모두 맞아떨어진 다중 신호 자리예요."
    elif matched == 3:
        tail = "세 가지 조건이 동시에 충족된 다중 신호 자리예요."
    elif matched == 2:
        tail = "두 가지 조건이 겹쳐 지켜볼 만한 자리예요."
    else:
        tail = "아직 동시 충족이 1개 이하라 관찰이 필요한 자리예요."
    return " ".join(clauses).rstrip(",") + ", " + tail


def _integrated_risk_note(det, t, m, mb, sw, inf, levels):
    """가장 약한 축이나 확인이 필요한 리스크를 솔직하게 짚는 한 줄."""
    pillars = {p["k"]: p for p in inf["pillars"]}
    volx = m.get("volx") or 0.0
    rsi = m.get("rsi")
    chg = float(t.get("change_24h") or 0.0)
    value = float(t.get("value_24h") or det.get("value_24h") or 0.0)
    notes = []

    if not pillars["pat"]["ok"]:
        if volx < INTEGRATED_VOLX_LO:
            notes.append(f"최근 3시간 거래량이 평균의 {volx:.1f}배로 아직 약해 거래량 유입 확인 후 판단하는 게 좋아요.")
        elif volx > INTEGRATED_VOLX_HI:
            notes.append(f"최근 3시간 거래량이 평균의 {volx:.1f}배로 이미 늘어 추가 분출 여부를 확인하는 게 좋아요.")
        else:
            notes.append("과거 급등 사례와의 유사패턴 점수가 낮아 패턴 근거는 약한 편이에요.")
    if not pillars["sw"]["ok"]:
        rng = sw.get("range_24h_pct")
        if abs(chg) > SIDEWAYS_CHG_MAX:
            notes.append(f"전일대비 {chg:+.1f}%로 횡보 안정권(±{SIDEWAYS_CHG_MAX:.1f}%)을 벗어나 있어요.")
        elif rng is not None:
            notes.append(f"24h 변동폭이 {rng:.1f}%로 박스권 기준(8% 이하)을 넘어 횡보 매집은 아직 부족해요.")
        else:
            notes.append("24h 박스권 횡보 근거가 부족해요.")
    if not pillars["ma"]["ok"]:
        bp = mb.get("bottom_pos_pct")
        if bp is None:
            notes.append("일봉 데이터가 부족해 바닥 이평수렴 판단이 어려워요.")
        elif bp > MA_BASE_BOTTOM_PREF:
            notes.append(f"90일 바닥 위치가 {bp:.0f}%로 바닥권(45% 이하)까지 여유가 있어요.")
        elif not mb.get("ma_state"):
            notes.append("7·14·30일선이 아직 수렴·돌파 직전 상태가 아니에요.")
        else:
            notes.append("7·14·30일선 겹침이 약해 일봉 바닥 신호가 부족해요.")
    if not pillars["bb"]["ok"]:
        notes.append(f"60분봉 압축·전환 점수가 {m.get('pre') or 0.0:.0f}점으로 아직 약해(45점 미만) 단기 반등 확인이 필요해요.")

    extra = None
    if rsi is not None and rsi >= 60.0:
        extra = f"RSI {rsi:.1f}로 과열 문턱(65)에 가까우니 추격은 주의하세요."
    elif chg >= 5.0:
        extra = f"전일대비 {chg:+.1f}% 초기 상승분이 있어 되돌림을 주의하세요."
    elif value < 1e9:
        extra = f"24h 거래대금 {won_short(value)}원으로 유동성이 얇아요."
    elif m.get("e60") and t["price"] < m["e60"]:
        extra = "EMA 60선 아래로 중기 추세는 아직 약세예요."
    if not notes:
        notes.append(extra or "압축 구간이 꺾이면 신호가 무효화될 수 있어요.")
    elif extra and len(notes[0]) + len(extra) <= 110:
        notes.append(extra)
    text = " ".join(notes[:2])
    sup = (levels or {}).get("support_price")
    if sup is not None and len(text) <= 80:
        text += f" 참고 지지선 {_won_price(sup)} 이탈 시 신호가 약해질 수 있어요."
    return text


def _integrated_inference(det, t, m, levels=None):
    """4개 축을 100점 척도로 결합하고 동시 충족(Confluence) 개수·가점·자연어 추론을 만든다."""
    mb = det.get("ma_base") or {}
    sw = det.get("sideways") or {}
    excluded = _integrated_exclusions(det, t, m)
    if excluded:
        return {"excluded": True, "reasons": excluded, "score": 0.0, "matched": 0, "bonus": 0.0, "pillars": []}

    pts_ma = _integrated_pillar_ma(mb)
    pts_pre = round(INTEGRATED_W_PRE * clamp((m.get("pre") or 0.0) / 100.0, 0.0, 1.0), 1)
    pts_side = _integrated_pillar_side(sw, float(t.get("change_24h") or 0.0))
    pts_pat = _integrated_pillar_pattern(m)

    sim, sim3 = m.get("sim"), m.get("sim3")
    volx = m.get("volx") or 0.0
    bp = mb.get("bottom_pos_pct")
    ok_ma = bool(bp is not None and bp <= MA_BASE_BOTTOM_PREF and mb.get("ma_state") in MA_OK_STATES)
    ok_pre = (m.get("pre") or 0.0) >= INTEGRATED_PRE_OK
    ok_side = bool(sw.get("is_sideways_broad") or sw.get("is_sideways") or sw.get("is_sideways_relaxed"))
    ok_pat = bool(
        (sim3 is not None and sim3 >= 60)
        or (sim is not None and sim >= 55)
        or (INTEGRATED_VOLX_LO <= volx <= INTEGRATED_VOLX_HI)
    )
    matched = int(ok_ma) + int(ok_pre) + int(ok_side) + int(ok_pat)
    bonus = 10.0 if matched == 4 else (5.0 if matched == 3 else 0.0)

    # v8: 매수 거래량 가속(거래량 급증 상승) 보너스 최대 8점 + 카드 칩
    vs = det.get("vol_surge") or {}
    vol_ok = bool(vs.get("is_vol_surge"))
    vol_bonus = round(INTEGRATED_W_VOL * clamp((vs.get("vol_score") or 0.0) / 100.0, 0.0, 1.0), 1) if vol_ok else 0.0
    vol_chip = None
    if vol_ok:
        vol_chip = {
            "s": vol_bonus,
            "m": INTEGRATED_W_VOL,
            "l": f"매수 거래량 1분 {vs.get('m1_ratio')}배 · 1시간 {vs.get('h1_ratio')}배",
            "d": f"가속 1분 {vs.get('m1_accel')}배 · 양봉 {vs.get('m1_buy_pct')}% · 10분 {vs.get('m1_chg'):+.1f}%",
        }
    score = round(clamp(pts_ma + pts_pre + pts_side + pts_pat + vol_bonus + bonus, 0.0, 100.0), 1)

    pillars = [
        {"k": "ma", "l": "바닥 이평", "s": pts_ma, "m": 30, "ok": ok_ma},
        {"k": "bb", "l": "BB 압축", "s": pts_pre, "m": 30, "ok": ok_pre},
        {"k": "sw", "l": "횡보 매집", "s": pts_side, "m": 20, "ok": ok_side},
        {"k": "pat", "l": "패턴·수급", "s": pts_pat, "m": 20, "ok": ok_pat},
    ]
    inf = {
        "excluded": False,
        "score": score,
        "matched": matched,
        "bonus": bonus,
        "vol_bonus": vol_bonus,
        "vol_chip": vol_chip,
        "pillars": pillars,
    }
    inf["summary_line"] = _integrated_summary_line(det, t, m, mb, sw, inf)
    inf["risk_note"] = _integrated_risk_note(det, t, m, mb, sw, inf, levels)
    return inf


def build_integrated_recommendations(analyzed, ticker):
    """4대 조건 통합 추론 상위 5종목 + 추론 메타 + 후보별 점수 맵을 만든다."""
    rows, excluded_rows = [], []
    for det in analyzed:
        sym = det["symbol"]
        t = ticker.get(sym)
        if not t:
            continue
        m = det.get("_rec_m") or _rec_metrics(det, t)
        levels = _rec_levels(det, t)
        inf = det.get("inference") or _integrated_inference(det, t, m, levels)
        det["inference"] = inf
        if inf.get("excluded"):
            excluded_rows.append((det, t, m, inf))
        else:
            rows.append({"det": det, "t": t, "m": m, "inf": inf})

    rows.sort(key=lambda r: (-r["inf"]["score"], -r["inf"]["matched"], -(r["m"].get("pre") or 0.0), -(r["det"].get("value_24h") or 0.0)))
    excluded_rows.sort(key=lambda x: -(x[2].get("pre") or 0.0))

    def _stage(matched):
        if matched >= 4:
            return "4축 완전 정렬"
        if matched == 3:
            return "3축 동시 충족"
        if matched == 2:
            return "2축 부분 충족"
        return "1축 이하 관찰"

    pick_map = {}
    for r in rows:
        det, inf = r["det"], r["inf"]
        matched = inf["matched"]
        pick_map[det["symbol"]] = {
            "pick_score": inf["score"],
            "pick_badge": f"{matched}/4 동시 충족",
            "recommend_rank": None,
            "pick_stage": _stage(matched),
            "already_pumped": False,
            "reason_tags": [p["l"] for p in inf["pillars"] if p["ok"]],
            "tier": "integrated",
        }
    for det, t, m, inf in excluded_rows:
        pick_map[det["symbol"]] = {
            "pick_score": round(m.get("pre") or 0.0, 1),
            "pick_badge": None,
            "recommend_rank": None,
            "pick_stage": None,
            "already_pumped": bool(m.get("pump_reasons")),
            "reason_tags": m.get("reason_tags") or [],
            "tier": None,
        }

    recs = []
    for i, r in enumerate(rows[:INTEGRATED_TOP_N]):
        det, t, m, inf = r["det"], r["t"], r["m"], r["inf"]
        levels = _rec_levels(det, t)
        item = {
            "rank": i + 1,
            "symbol": det["symbol"],
            "name": det["name"],
            "badge": f"{inf['matched']}/4 조건 동시 충족",
            "matched": inf["matched"],
            "int_score": inf["score"],
            "stage": _stage(inf["matched"]),
            "price": det["price"],
            "change_24h": det["change_24h"],
            "value_short": won_short(det["value_24h"]),
            "pillars": inf["pillars"],
            "vol_bonus": inf.get("vol_bonus", 0.0),
            "vol_chip": inf.get("vol_chip"),
            "summary_line": inf["summary_line"],
            "risk_note": inf["risk_note"],
            "support_price": levels["support_price"],
            "support_basis": levels["support_basis"],
            "support_pct": levels["support_pct"],
            "target_price": levels["target_price"],
            "target_basis": levels["target_basis"],
            "target_pct": levels["target_pct"],
        }
        recs.append(item)
        pick_map[det["symbol"]]["recommend_rank"] = i + 1

    # /api/load 64KB 제한을 위해 컴팩트 키로 상위 5종목 요약을 함께 내려준다.
    top_picks = [
        {
            "s": r["det"]["symbol"],
            "n": r["det"]["name"],
            "p": r["det"]["price"],
            "ch": r["det"]["change_24h"],
            "sc": r["inf"]["score"],
            "m": r["inf"]["matched"],
        }
        for r in rows[:INTEGRATED_TOP_N]
    ]

    dist = {"0": 0, "1": 0, "2": 0, "3": 0, "4": 0}
    for r in rows:
        key = str(r["inf"]["matched"])
        dist[key] = dist.get(key, 0) + 1

    excluded_public = []
    for det, t, m, inf in excluded_rows[:5]:
        excluded_public.append(
            {
                "symbol": det["symbol"],
                "name": det["name"],
                "price": det["price"],
                "change_24h": det["change_24h"],
                "rsi": m.get("rsi"),
                "bb_percent": m.get("bb"),
                "reasons": (inf.get("reasons") or [])[:3],
            }
        )

    shortfall = None
    if len(recs) < INTEGRATED_TOP_N:
        shortfall = f"통합 추론 통과 종목 {len(recs)}개 — 급등 완료·과열 종목으로 채우지 않았습니다."

    rec_meta = {
        "version": "integrated-v2",
        "criteria": "4개 축(바닥 이평 30 · BB 압축 30 · 횡보 매집 20 · 패턴·수급 20) + 매수 거래량 가속 보너스(최대 8) + 동시 충족 가점(3개 +5 · 4개 +10) · 급등 완료/과열 제외",
        "top_n": len(recs),
        "target": INTEGRATED_TOP_N,
        "shortfall_note": shortfall,
    }
    inference_meta = {
        "version": "integrated-v2",
        "weights": {"ma": 30, "pre": 30, "side": 20, "pattern": 20, "vol": 8},
        "bonus": {"3": 5, "4": 10},
        "matched_dist": dist,
        "eligible": len(rows),
        "excluded": len(excluded_rows),
        "excluded_overheated": excluded_public,
    }
    return recs, rec_meta, pick_map, inference_meta, top_picks


# ---------------------------------------------------------------- scan

def build_market_summary(ticker, fng, markets):
    names = {m["symbol"]: m["name"] for m in markets}
    up = down = flat = 0
    for sym, row in ticker.items():
        ch = row["change_24h"]
        if ch > 0:
            up += 1
        elif ch < 0:
            down += 1
        else:
            flat += 1
    total = up + down + flat
    ranked = sorted(ticker.items(), key=lambda kv: -kv[1]["value_24h"])
    value_rank = {sym: i + 1 for i, (sym, _) in enumerate(ranked)}

    def coin_card(sym):
        row = ticker.get(sym)
        if not row:
            return None
        return {
            "symbol": sym,
            "name": names.get(sym, sym),
            "price": price_round(row["price"]),
            "change_24h": round(row["change_24h"], 2),
            "value_24h": row["value_24h"],
        }

    return {
        "fng": fng,
        "btc": coin_card("BTC"),
        "eth": coin_card("ETH"),
        "up_count": up,
        "down_count": down,
        "flat_count": flat,
        "total_markets": total,
        "up_ratio": round(up / total, 3) if total else 0,
        "down_ratio": round(down / total, 3) if total else 0,
    }, value_rank, names


def select_candidates(ticker, markets):
    valid = {m["symbol"] for m in markets}
    items = [(s, r) for s, r in ticker.items() if s in valid]
    by_value = sorted(items, key=lambda kv: -kv[1]["value_24h"])
    by_gain = sorted(
        [(s, r) for s, r in items if r["value_24h"] >= MIN_GAINER_VALUE],
        key=lambda kv: -kv[1]["change_24h"],
    )
    sel = []
    for s, _ in by_value[:TOP_VALUE_N]:
        if s not in sel:
            sel.append(s)
    for s, _ in by_gain[:TOP_GAINER_N]:
        if s not in sel and len(sel) < CANDIDATE_LIMIT:
            sel.append(s)
    # 오르기 전(조용한) 종목을 넓게 훑기 위해 등락률 -8%~+8%의 유동성 종목을 거래대금 순으로 먼저 채운다.
    quiet = [
        (s, r)
        for s, r in by_value
        if s not in sel and r["value_24h"] >= QUIET_MIN_VALUE and -8.0 <= r["change_24h"] <= 8.0
    ]
    for s, _ in quiet:
        if len(sel) >= CANDIDATE_LIMIT:
            break
        if s not in sel:
            sel.append(s)
    for s, _ in by_value:
        if len(sel) >= CANDIDATE_LIMIT:
            break
        if s not in sel:
            sel.append(s)
    return sel


def _range_pct(high, low):
    """(고가 - 저가) / 저가 * 100 — 박스권 변동폭을 %로 돌려준다."""
    try:
        high = float(high or 0)
        low = float(low or 0)
    except (TypeError, ValueError):
        return None
    if high <= 0 or low <= 0 or high < low:
        return None
    return (high - low) / low * 100.0


def select_sideways_pool(ticker, markets, exclude=None):
    """ALL_KRW 티커 단계에서 횡보(박스권) 후보 풀을 따로 뽑는다.

    기존 후보 풀(거래대금 상위·급등·조용한 종목)에 들지 않은 종목 중에서
    스테이블코인·24h 거래대금 3억 미만·전일 |±2.5%| 초과·24h 변동폭 4.5% 초과를
    걸러 내고, 변동폭이 좁고(4.0% 이하 우선) 등락이 작으며 유동성이 큰 순으로 상위 N개를 고른다.
    """
    valid = {m["symbol"] for m in markets}
    exclude = exclude or set()
    pool = []
    for s, r in ticker.items():
        if s not in valid or s in exclude or s in STABLE_SYMBOLS:
            continue
        if r["value_24h"] < SIDEWAYS_MIN_VALUE:
            continue
        chg = r["change_24h"]
        if abs(chg) > SIDEWAYS_CHG_MAX:
            continue
        rng = _range_pct(r.get("high_24h"), r.get("low_24h"))
        if rng is None or rng > SIDEWAYS_RANGE_RELAX:
            continue
        tight = 50.0 * clamp((SIDEWAYS_RANGE_RELAX - rng) / 3.0, 0.0, 1.0)
        strict_bonus = 8.0 if rng <= SIDEWAYS_RANGE_MAX else 0.0
        calm = 30.0 * clamp((SIDEWAYS_CHG_MAX - abs(chg)) / SIDEWAYS_CHG_MAX, 0.0, 1.0)
        liq = 20.0 * clamp(math.log10(max(r["value_24h"] / SIDEWAYS_MIN_VALUE, 1.0)) / 3.0, 0.0, 1.0)
        pool.append((tight + strict_bonus + calm + liq, s))
    pool.sort(key=lambda x: (-x[0], -ticker[x[1]]["value_24h"]))
    return [s for _, s in pool[:SIDEWAYS_POOL_N]]


# ---- 거래량 급증 상승(매수 거래량 가속도) 판정·점수 ----


def select_vol_surge_pool(ticker, markets, exclude=None):
    """기존 스캔 후보 밖에서 거래량 급증 상승을 훑을 종목을 고른다.

    24h 거래대금 3억↑, 전일대비 -1%~+12%(이미 급등 제외), 상승 흐름과 거래대금 순.
    """
    valid = {m["symbol"] for m in markets}
    exclude = exclude or set()
    pool = []
    for s, r in ticker.items():
        if s not in valid or s in exclude or s in STABLE_SYMBOLS:
            continue
        if r["value_24h"] < VOL_SURGE_MIN_VALUE:
            continue
        chg = r["change_24h"]
        if chg < -1.0 or chg > VOL_SURGE_CHG24_MAX:
            continue
        score = 2.0 * clamp(chg, 0.0, VOL_SURGE_CHG24_MAX) + 2.0 * min(
            math.log10(max(r["value_24h"] / 1e8, 1.0)), 3.0
        )
        pool.append((score, s))
    pool.sort(key=lambda x: (-x[0], -ticker[x[1]]["value_24h"]))
    return [s for _, s in pool[:VOL_SURGE_POOL_N]]


def _candle_ts(c):
    """'YYYY-MM-DDTHH:MM:SS' 문자열을 datetime으로 바꾼다."""
    try:
        return datetime.strptime(c["t"][:19], "%Y-%m-%dT%H:%M:%S")
    except Exception:
        return None


def _vol_metrics_1m(m1):
    """완료 1분봉을 시각 기준 창으로 나눠 최근 10분 거래대금 배수·가속도·양봉 비중·등락률을 계산한다.

    거래가 없어 빠진 분봉은 0원으로 보고 창의 분 수로 나눠 분당 평균을 낸다.
    m1_ratio: 최근 10분 분당 평균 거래대금 ÷ 직전 40분 분당 평균
    m1_accel: 최근 15분 평균 ÷ 직전 15분 평균
    m1_buy_pct: 최근 10분 양봉(종가≥시가) 거래대금 비중 %
    m1_chg: 최근 10분 등락률 %
    """
    bars = [( _candle_ts(c), c) for c in (m1 or [])]
    bars = [(ts, c) for ts, c in bars if ts is not None]
    if len(bars) < 10:
        return None
    end = bars[-1][0]
    if (end - bars[0][0]).total_seconds() < 49 * 60:
        return None
    recent, base, late, early = [], [], [], []
    ref = None
    for ts, c in bars:
        ago = (end - ts).total_seconds() / 60.0
        if ago < 10.0:
            recent.append(c)
        elif ago < 50.0:
            base.append(c)
        if ago < 15.0:
            late.append(c)
        elif ago < 30.0:
            early.append(c)
        if ago >= 10.0:
            ref = c["c"]
    if not recent or ref is None or ref <= 0:
        return None
    recent_sum = sum(c["a"] for c in recent)
    base_sum = sum(c["a"] for c in base)
    late_sum = sum(c["a"] for c in late)
    early_sum = sum(c["a"] for c in early)
    a_recent = recent_sum / 10.0
    a_base = base_sum / 40.0
    a_late = late_sum / 15.0
    a_early = early_sum / 15.0
    buy = sum(c["a"] for c in recent if c["c"] >= c["o"])
    return {
        "ratio": (a_recent / a_base) if a_base > 0 else 0.0,
        "accel": (a_late / a_early) if a_early > 0 else 0.0,
        "buy_pct": (buy / recent_sum * 100.0) if recent_sum > 0 else 0.0,
        "chg": ((recent[-1]["c"] / ref - 1.0) * 100.0) if ref > 0 else 0.0,
        "krw_man": a_recent / 1e4,
        "last_green": bool(recent[-1]["c"] >= recent[-1]["o"]),
    }


def _vol_metrics_1h(hourly):
    """완료 60분봉을 시각 기준 창으로 나눠 최근 3시간 거래대금 배수·가속도·양봉 비중·등락률을 계산한다.

    h1_ratio: 최근 3시간 시간당 평균 거래대금 ÷ 직전 18시간 시간당 평균
    h1_accel: 최근 1시간 평균 ÷ 직전 2시간 평균
    h1_buy_pct: 최근 3시간 양봉(종가≥시가) 거래대금 비중 %
    h1_chg: 최근 3시간 등락률 %
    """
    bars = [( _candle_ts(c), c) for c in (hourly or [])]
    bars = [(ts, c) for ts, c in bars if ts is not None]
    if len(bars) < 10:
        return None
    end = bars[-1][0]
    if (end - bars[0][0]).total_seconds() < 20 * 3600:
        return None
    recent, base, late, early = [], [], [], []
    ref = None
    for ts, c in bars:
        ago = (end - ts).total_seconds() / 3600.0
        if ago < 3.0:
            recent.append(c)
        elif ago < 21.0:
            base.append(c)
        if ago < 1.0:
            late.append(c)
        elif ago < 3.0:
            early.append(c)
        if ago >= 3.0:
            ref = c["c"]
    if not recent or ref is None or ref <= 0:
        return None
    recent_sum = sum(c["a"] for c in recent)
    base_sum = sum(c["a"] for c in base)
    late_sum = sum(c["a"] for c in late)
    early_sum = sum(c["a"] for c in early)
    a_recent = recent_sum / 3.0
    a_base = base_sum / 18.0
    a_late = late_sum / 1.0
    a_early = early_sum / 2.0
    buy = sum(c["a"] for c in recent if c["c"] >= c["o"])
    return {
        "ratio": (a_recent / a_base) if a_base > 0 else 0.0,
        "accel": (a_late / a_early) if a_early > 0 else 0.0,
        "buy_pct": (buy / recent_sum * 100.0) if recent_sum > 0 else 0.0,
        "chg": ((recent[-1]["c"] / ref - 1.0) * 100.0) if ref > 0 else 0.0,
        "krw_eok": a_recent / 1e8,
    }


def _vol_surge_metrics(sym, t, hourly, m1_all):
    """거래량 급증 상승(매수 가속) 판정과 0~100 점수, 칩·태그용 지표를 계산한다.

    하드 제외: 스테이블코인, 24h 거래대금 3억 미만, 최근 10분 또는 3시간 등락률
              < -0.1%(하락·매도 폭탄), 최근 10분·3시간 모두 상승 아님,
              양봉 매수 거래대금 비중 1분·1시간 모두 55% 미만,
              1분·1시간 거래대금 배수 모두 1.3배 미만,
              전일대비 +12% 초과 또는 최근 3시간 +7% 초과 과열.
    점수: 거래대금 급증 강도 40(1분 24 + 1시간 16) + 가속도 20(1분 12 + 1시간 8) +
          상승 전환 25(10분 12 + 3시간 10 + 현재 양봉 3) + 양봉 매수 비중 15 - 과열 감점.
    """
    chg24 = float(t.get("change_24h") or 0.0)
    value = float(t.get("value_24h") or 0.0)
    m1 = drop_partial(m1_all or [], "1m")
    m1m = _vol_metrics_1m(m1)
    h1m = _vol_metrics_1h(hourly or [])
    reasons = []
    if sym in STABLE_SYMBOLS:
        reasons.append("스테이블코인")
    if value < VOL_SURGE_MIN_VALUE:
        reasons.append(f"24h 거래대금 {won_short(value)}원 (3억 미만)")
    if m1m is None:
        reasons.append("1분봉 50분 커버리지 미달")
    if h1m is None:
        reasons.append("60분봉 21개 미만")
    if m1m is None or h1m is None:
        return {"is_vol_surge": False, "eligible": False, "vol_score": 0.0, "reasons": reasons}

    m1_ratio, m1_accel, m1_buy, m1_chg = m1m["ratio"], m1m["accel"], m1m["buy_pct"], m1m["chg"]
    h1_ratio, h1_accel, h1_buy, h1_chg = h1m["ratio"], h1m["accel"], h1m["buy_pct"], h1m["chg"]

    # ---- 하드 필터
    if m1_chg < VOL_SURGE_1M_CHG_MIN or h1_chg < VOL_SURGE_3H_CHG_MIN:
        reasons.append("최근 10분·3시간 하락(매도 우위 제외)")
    if not (m1_chg > 0 or h1_chg > 0):
        reasons.append("최근 10분·3시간 모두 상승 아님(보합·하락)")
    if not (m1_buy >= VOL_SURGE_BUY_MIN or h1_buy >= VOL_SURGE_BUY_MIN):
        reasons.append("양봉 매수 거래대금 비중 55% 미만")
    if not (m1_ratio >= VOL_SURGE_M1_RATIO_MIN or h1_ratio >= VOL_SURGE_H1_RATIO_MIN):
        reasons.append("거래대금 급증 배수 부족(1분·1시간 모두 1.3배 미만)")
    if chg24 > VOL_SURGE_CHG24_MAX:
        reasons.append(f"전일대비 {chg24:+.1f}% 과열 (+{VOL_SURGE_CHG24_MAX:.0f}% 초과)")
    if h1_chg > VOL_SURGE_3H_MAX:
        reasons.append(f"최근 3시간 {h1_chg:+.1f}% 과열 (+{VOL_SURGE_3H_MAX:.0f}% 초과)")
    eligible = not reasons

    # ---- 점수 구성
    r1 = 24.0 * clamp((m1_ratio - 1.2) / 3.8, 0.0, 1.0)      # 1.2배 0점 → 5.0배 24점
    r1h = 16.0 * clamp((h1_ratio - 1.2) / 2.8, 0.0, 1.0)     # 1.2배 0점 → 4.0배 16점
    a1 = 12.0 * clamp((m1_accel - 1.0) / 1.5, 0.0, 1.0)      # 가속 1.0배 0점 → 2.5배 12점
    a1h = 8.0 * clamp((h1_accel - 1.0) / 1.5, 0.0, 1.0)
    p1 = 12.0 * clamp(m1_chg / 2.0, 0.0, 1.0)                # 10분 +2% 만점
    ph = 10.0 * clamp(h1_chg / 4.0, 0.0, 1.0)                # 3시간 +4% 만점
    pg = 3.0 if m1m["last_green"] else 0.0
    b1 = 9.0 * clamp((m1_buy - 50.0) / 35.0, 0.0, 1.0)       # 양봉 비중 85% 만점
    bh = 6.0 * clamp((h1_buy - 50.0) / 35.0, 0.0, 1.0)
    over = 0.0
    if chg24 > 8.0:
        over += (chg24 - 8.0) * 2.0
    if h1_chg > 5.0:
        over += (h1_chg - 5.0) * 3.0
    if m1_ratio < 1.0:
        over += 4.0
    score = round(clamp(r1 + r1h + a1 + a1h + p1 + ph + pg + b1 + bh - over, 0.0, 100.0), 1) if eligible else 0.0

    if not eligible:
        badge = None
    elif score >= 75:
        badge = "매수 가속"
    elif score >= 60:
        badge = "거래량 급증"
    elif score >= 45:
        badge = "매수 유입 초입"
    else:
        badge = "관찰"

    stage_opts = [
        (r1 / 24.0, "1분봉 거래량 급증"),
        (r1h / 16.0, "1시간봉 거래량 급증"),
        ((a1 + a1h) / 20.0, "거래량 가속 확대"),
        ((p1 + ph + pg) / 25.0, "상승 전환·양봉 우위"),
    ]
    stage = max(stage_opts, key=lambda x: x[0])[1] if eligible else None

    tags = [
        f"1분 거래대금 {m1_ratio:.1f}배",
        f"1시간 거래대금 {h1_ratio:.1f}배",
        f"양봉 비중 1분 {m1_buy:.0f}% · 1시간 {h1_buy:.0f}%",
    ] if eligible else []

    return {
        "is_vol_surge": bool(eligible),
        "eligible": bool(eligible),
        "vol_score": score,
        "badge": badge,
        "stage": stage,
        "tags": tags,
        "m1_ratio": round(m1_ratio, 2),
        "m1_accel": round(m1_accel, 2),
        "m1_buy_pct": round(m1_buy, 1),
        "m1_chg": round(m1_chg, 2),
        "h1_ratio": round(h1_ratio, 2),
        "h1_accel": round(h1_accel, 2),
        "h1_buy_pct": round(h1_buy, 1),
        "h1_chg": round(h1_chg, 2),
        "m1_krw_man": round(m1m["krw_man"], 1),
        "h1_krw_eok": round(h1m["krw_eok"], 3),
        "value_short": won_short(value),
        "reasons": reasons,
        "components": {
            "m1_surge": round(r1, 1),
            "h1_surge": round(r1h, 1),
            "m1_accel": round(a1, 1),
            "h1_accel": round(a1h, 1),
            "rise": round(p1 + ph + pg, 1),
            "buy": round(b1 + bh, 1),
            "over": round(over, 1),
        },
    }


def analyze_symbol(sym, t, name, english_name, fng, value_rank):
    """Full analysis from raw candles (not cached). Returns a detail dict."""
    hourly_all = fetch_candles(sym, "60")
    daily_all = fetch_candles(sym, "day")
    try:
        m1_all = fetch_candles(sym, "1m")
    except Exception:
        m1_all = []
    cache_set_many([(f"c_{sym}_60", hourly_all), (f"c_{sym}_day", daily_all)])
    return analyze_with_candles(sym, t, name, english_name, fng, value_rank, hourly_all, daily_all, m1_all)


def analyze_with_candles(sym, t, name, english_name, fng, value_rank, hourly_all, daily_all, m1_all=None):
    hourly = drop_partial(hourly_all, "60")
    daily = drop_partial(daily_all, "day")
    inds = compute_indicators(hourly)
    ind = build_indicator_summary(inds, t["price"], hourly)
    scores = score_coin(t, ind, fng, value_rank)

    # 7-day return from completed daily candles + current price
    gain_7d = None
    if len(daily) >= 7:
        base = daily[-7]["c"]
        if base > 0:
            gain_7d = (t["price"] / base - 1) * 100

    # surge detection on hourly bars (recent 18h peak)
    surge = detect_surge(hourly, lookback=18)
    cur_win = None
    if len(hourly) >= PATTERN_LEN:
        cur_win = window_features(hourly, inds, len(hourly) - PATTERN_LEN, len(hourly))

    # daily indicators + latest 14-day window for the 3-month surge pattern comparison
    inds_d = compute_indicators(daily)
    cur_d_win = None
    if len(daily) >= PATTERN_3M_DAYS + 1:
        cur_d_win = window_features(daily, inds_d, len(daily) - PATTERN_3M_DAYS, len(daily), 60)

    score_items = score_details(t, ind, fng, value_rank)
    for it in score_items:
        it["score"] = scores[it["key"]]

    detail = {
        "symbol": sym,
        "market": f"KRW-{sym}",
        "name": name,
        "english_name": english_name,
        "price": price_round(t["price"]),
        "change_24h": round(t["change_24h"], 2),
        "value_24h": t["value_24h"],
        "volume_24h": t["volume_24h"],
        "value_rank": value_rank,
        "high_24h": price_round(t.get("high_24h")),
        "low_24h": price_round(t.get("low_24h")),
        "scores": scores,
        "score_items": score_items,
        "gain_7d": round(gain_7d, 1) if gain_7d is not None else None,
        "summary": build_summary(ind),
        "reasons": build_reasons(t, ind, fng, value_rank),
        "risks": build_risks(t, ind, fng),
        "indicators": {
            "rsi": rnd(ind["rsi"], 1),
            "rsi_prev": rnd(ind["rsi_prev"], 1),
            "rsi_delta": rnd(ind["rsi_delta"], 1),
            "rsi_state": ind["rsi_state"],
            "macd": rnd_sig(ind["macd_line"], t["price"]),
            "macd_signal": rnd_sig(ind["macd_signal"], t["price"]),
            "macd_hist": rnd_sig(ind["macd_hist"], t["price"]),
            "macd_state": ind["macd_state"],
            "hist_rising": ind["hist_rising"],
            "ema5": rnd_sig(ind["ema5"], t["price"]),
            "ema20": rnd_sig(ind["ema20"], t["price"]),
            "ema60": rnd_sig(ind["ema60"], t["price"]),
            "bb_upper": rnd_sig(ind["bb_upper"], t["price"]),
            "bb_mid": rnd_sig(ind["bb_mid"], t["price"]),
            "bb_lower": rnd_sig(ind["bb_lower"], t["price"]),
            "bb_percent": rnd(ind["bb_percent"], 3),
            "bb_width": rnd(ind["bb_width"], 4),
            "bb_width_pctile": rnd(ind["bb_width_pctile"], 2),
            "vol_mult": rnd(ind["vol_mult"], 2),
            "recent_vol_mult": rnd(ind["recent_vol_mult"], 2),
            "ema_cross_soon": ind["ema_cross_soon"],
            "ema5_rising": ind["ema5_rising"],
            "ema20_rising": ind["ema20_rising"],
            "ema20_slope": rnd(ind["ema20_slope"], 4),
            "hist_rising2": ind["hist_rising2"],
        },
        "_hourly": hourly,
        "_daily": daily,
        "_inds": inds,
        "_inds_d": inds_d,
        "_cur_win": cur_win,
        "_cur_d_win": cur_d_win,
        "_surge": surge,
        "_m1": drop_partial(m1_all or [], "1m"),
    }
    # v8: 거래량 급증 상승(매수 거래량 가속) 판정
    try:
        detail["vol_surge"] = _vol_surge_metrics(sym, t, hourly, m1_all or [])
    except Exception:
        detail["vol_surge"] = {"is_vol_surge": False, "eligible": False, "vol_score": 0.0}
    return detail


def rnd_sig(v, price):
    if v is None:
        return None
    if price >= 1000:
        return round(v, 1)
    if price >= 1:
        return round(v, 4)
    return round(v, 6)


def chart_series(hourly, daily, inds_h, inds_d):
    def pack(candles, inds, limit):
        start = max(0, len(candles) - limit)
        rows = []
        for i in range(start, len(candles)):
            c = candles[i]
            rows.append(
                {
                    "t": c["t"][5:16].replace("T", " "),
                    "o": c["o"],
                    "h": c["h"],
                    "l": c["l"],
                    "c": c["c"],
                    "v": c["a"],
                    "bbu": rnd(inds["bb_upper"][i], 6),
                    "bbm": rnd(inds["bb_mid"][i], 6),
                    "bbl": rnd(inds["bb_lower"][i], 6),
                    "e5": rnd(inds["ema5"][i], 6),
                    "e20": rnd(inds["ema20"][i], 6),
                    "rsi": rnd(inds["rsi"][i], 1),
                    "macd": rnd(inds["macd"][i], 6),
                    "sig": rnd(inds["macd_signal"][i], 6),
                    "hist": rnd(inds["macd_hist"][i], 6),
                }
            )
        return rows

    return pack(hourly, inds_h, CHART_HOURS), pack(daily, inds_d, CHART_DAYS)


def build_scan():
    with ThreadPoolExecutor(max_workers=4) as ex:
        ft = ex.submit(fetch_ticker)
        ff = ex.submit(get_fng)
        fm = ex.submit(get_markets)
        ticker = ft.result()
        fng = ff.result()
        markets = fm.result()

    market_summary, value_rank, names = build_market_summary(ticker, fng, markets)
    mk_map = {m["symbol"]: m for m in markets}
    sel = select_candidates(ticker, markets)
    # 횡보(박스권) 전용 후보 풀을 따로 뽑아 기존 후보 풀에 더해 분석한다.
    sideways_pool = select_sideways_pool(ticker, markets, exclude=set(sel))
    sel = sel + sideways_pool
    # 거래량 급증 상승 전용 풀: 기존 후보에 없는 종목도 1분봉까지 훑는다.
    vol_pool = select_vol_surge_pool(ticker, markets, exclude=set(sel))

    # 3-month surge library: cached 6h; on a miss it is built alongside the candle fetch
    lib3m_pool = ThreadPoolExecutor(max_workers=1)
    lib3m_fut = lib3m_pool.submit(get_pattern_library_3m, ticker, markets)

    # parallel candle fetch for candidates (+ 1분봉: 거래량 급증 상승 분석, + 거래량 전용 풀)
    candle_data = {}
    m1_data = {}
    vol_pool_data = {}

    def fetch_both(sym):
        h = fetch_candles(sym, "60")
        d = fetch_candles(sym, "day")
        return h, d

    def fetch_m1(sym):
        return fetch_candles(sym, "1m")

    def fetch_vol_extra(sym):
        return fetch_candles(sym, "60"), fetch_candles(sym, "1m")

    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {}
        for s in sel:
            futs[ex.submit(fetch_both, s)] = ("hd", s)
            futs[ex.submit(fetch_m1, s)] = ("m1", s)
        for s in vol_pool:
            futs[ex.submit(fetch_vol_extra, s)] = ("extra", s)
        for fut in as_completed(futs):
            kind, sym = futs[fut]
            try:
                res = fut.result()
            except Exception:
                res = None
            if kind == "hd":
                candle_data[sym] = res if res is not None else (None, None)
            elif kind == "m1":
                m1_data[sym] = res
            else:
                vol_pool_data[sym] = res if res is not None else (None, None)
    for sym in vol_pool:
        if sym not in vol_pool_data:
            vol_pool_data[sym] = (None, None)

    try:
        lib3m = lib3m_fut.result(timeout=7)
    except Exception:
        lib3m = get_stale_library_3m()
    lib3m_pool.shutdown(wait=False)

    cache_pairs = []
    analyzed = []
    for sym in sel:
        t = ticker.get(sym)
        h, d = candle_data.get(sym, (None, None))
        if not t or not h or not d:
            continue
        cache_pairs.append((f"c_{sym}_60", h))
        cache_pairs.append((f"c_{sym}_day", d))
        m = mk_map.get(sym, {})
        try:
            det = analyze_with_candles(sym, t, m.get("name") or sym, m.get("english_name") or "", fng, value_rank.get(sym, 999), h, d, m1_data.get(sym))
        except Exception:
            continue
        analyzed.append(det)
    for sym in vol_pool:
        pair = vol_pool_data.get(sym) or (None, None)
        if pair and pair[0]:
            cache_pairs.append((f"c_{sym}_60", pair[0]))
    if cache_pairs:
        cache_set_many(cache_pairs)

    # ---- surge leaders: top 24h gainer, top 7d gainer, next 24h gainer
    eligible = []
    for det in analyzed:
        t = ticker[det["symbol"]]
        if t["value_24h"] < LEADER_MIN_VALUE:
            continue
        surge_24 = det["_surge"]
        surge_7 = detect_surge(det["_hourly"], lookback=len(det["_hourly"]))
        if surge_24 and surge_24["gain"] >= 0.08:
            eligible.append((det, surge_24, det["gain_7d"]))
        elif surge_7 and surge_7["gain"] >= 0.25 and (det["gain_7d"] or 0) >= 20:
            eligible.append((det, surge_7, det["gain_7d"]))

    leaders = []
    chosen = set()

    def add_leader(det, kind, surge):
        if det["symbol"] in chosen:
            return
        chosen.add(det["symbol"])
        leaders.append(
            leader_pattern(
                det["_hourly"],
                det["_inds"],
                surge,
                det["symbol"],
                det["name"],
                ticker[det["symbol"]],
                det["gain_7d"],
                kind,
            )
        )

    by24 = sorted(eligible, key=lambda x: -ticker[x[0]["symbol"]]["change_24h"])
    # 1) top 24h gainer
    if by24:
        add_leader(by24[0][0], "24h", by24[0][1])
    # 2) top 7d gainer (if a different coin)
    by7 = sorted(
        [x for x in eligible if x[0]["gain_7d"] is not None],
        key=lambda x: -x[0]["gain_7d"],
    )
    if by7 and by7[0][0]["symbol"] not in chosen:
        det7 = by7[0][0]
        add_leader(det7, "7d", detect_surge(det7["_hourly"], lookback=len(det7["_hourly"])) or by7[0][1])
    # 3) fill up to three leaders with the next biggest 24h gainers
    for det, surge, g7 in by24:
        if len(leaders) >= 3:
            break
        add_leader(det, "24h", surge)
    # relax: if fewer than 2 leaders, add next gainers that were excluded by threshold
    if len(leaders) < 2:
        for det, surge, g7 in by24[1:5]:
            add_leader(det, "24h", surge)
            if len(leaders) >= 2:
                break

    # leader features for on-demand /api/coin/<sym> matching
    cache_set(
        LEADER_FEATS_KEY,
        [
            {
                "symbol": lp["symbol"],
                "name": lp["name"],
                "label": lp["label"],
                "gain_24h": lp["gain_24h"],
                "gain_7d": lp["gain_7d"],
                "surge_peak_time": lp["surge_peak_time"],
                "window_label": lp["window_label"],
                "series": lp["series"],
                "vol_series": lp["vol_series"],
                "features": lp["features"],
            }
            for lp in leaders
        ],
    )

    # ---- pattern matching for each candidate
    now_ts = time.time()
    candidates = []
    detail_cache_pairs = []
    leader_syms = {lp["symbol"] for lp in leaders}
    for det in analyzed:
        sym = det["symbol"]
        cur_win = det["_cur_win"]
        pm = None
        if cur_win is not None and leaders and sym not in leader_syms:
            best = None
            for lp in leaders:
                if lp["symbol"] == sym:
                    continue
                m = match_pattern(cur_win, lp["features"])
                if best is None or m["similarity"] > best[0]["similarity"]:
                    best = (m, lp)
            if best:
                m, lp = best
                sigs = common_signals(cur_win, lp["features"], det["name"], lp["name"])
                pm = {
                    "leader_symbol": lp["symbol"],
                    "leader_name": lp["name"],
                    "leader_gain_24h": lp["gain_24h"],
                    "leader_gain_7d": lp["gain_7d"],
                    "leader_label": lp["label"],
                    "leader_surge_time": fmt_time(lp["surge_peak_time"]),
                    "leader_window": lp["window_label"],
                    "similarity": m["similarity"],
                    "correlation": m["correlation"],
                    "vol_correlation": m["vol_correlation"],
                    "indicator_similarity": m["indicator_similarity"],
                    "label": f"최근 급등한 {lp['name']}의 급등 직전과 {m['similarity']}% 유사",
                    "signals": sigs,
                    "current_series": cur_win["price_series"],
                    "leader_series": lp["series"],
                }
        det["pattern_match"] = pm
        det["is_leader"] = sym in leader_syms
        p3 = None
        cur_d_win = det.get("_cur_d_win")
        if cur_d_win is not None:
            p3 = match_3m_for_window(cur_d_win, sym, det["name"], lib3m)
        det["pattern_3m"] = p3
        # 횡보 매집 판정 — is_leader·pattern_match·pattern_3m가 모두 정해진 뒤 계산한다.
        try:
            det["sideways"] = _sideways_metrics(det, ticker[sym])
        except Exception:
            det["sideways"] = {"is_sideways": False, "sideways_score": 0.0}
        # 바닥 이평수렴 판정 — 일봉 30개 이상 + is_leader가 정해진 뒤 계산한다.
        try:
            det["ma_base"] = _ma_base_metrics(det.get("_daily") or [], ticker[sym], det)
        except Exception:
            det["ma_base"] = {"is_ma_base": False, "ma_base_score": 0.0, "ma_state": None}
        # 4대 조건 통합 추론 — 4개 축 점수·동시 충족·자연어 추론을 종목별로 계산해 둔다.
        try:
            det["_rec_m"] = _rec_metrics(det, ticker[sym])
            det["inference"] = _integrated_inference(det, ticker[sym], det["_rec_m"], _rec_levels(det, ticker[sym]))
        except Exception:
            det["_rec_m"] = None
            det["inference"] = None

        # public candidate row for /api/load (목록에서는 쓰지 않는 시리즈·신호 상세는 빼서 응답을 가볍게 유지)
        sc = det["scores"]
        pm_public = None
        if pm is not None:
            # 목록 행에서 쓰는 필드만(상세는 /api/coin/<sym>이 전체를 내려준다)
            pm_public = {
                "leader_name": pm["leader_name"],
                "similarity": pm["similarity"],
            }
        p3_public = None
        if p3 is not None:
            # 목록 배지·정렬에 쓰는 필드만(상세는 /api/coin/<sym>이 전체를 내려준다)
            p3_public = {
                "ref_name": p3.get("ref_name"),
                "surge_month": p3.get("surge_month"),
                "surge_pct": p3.get("surge_pct"),
                "pattern_type": p3.get("pattern_type"),
                "similarity": p3.get("similarity"),
            }
        candidates.append(
            {
                "symbol": sym,
                "name": det["name"],
                "english_name": det["english_name"],
                "price": det["price"],
                "change_24h": det["change_24h"],
                "value_24h": det["value_24h"],
                "value_short": won_short(det["value_24h"]),
                "value_rank": det["value_rank"],
                "scores": {
                    "total": sc.get("total"),
                    "grade": sc.get("grade"),
                    "volume": sc.get("volume"),
                    "momentum": sc.get("momentum"),
                },
                "gain_7d": det["gain_7d"],
                "rsi": det["indicators"]["rsi"],
                "vol_mult": det["indicators"]["vol_mult"],
                "recent_vol_mult": det["indicators"]["recent_vol_mult"],
                "bb_percent": det["indicators"]["bb_percent"],
                "macd_state": det["indicators"]["macd_state"],
                "summary": det["summary"],
                "is_leader": sym in leader_syms,
                "pattern_match": pm_public,
                "pattern_3m": p3_public,
                "is_sideways": bool((det.get("sideways") or {}).get("is_sideways")),
                "range_24h_pct": (det.get("sideways") or {}).get("range_24h_pct"),
                "sideways_score": (det.get("sideways") or {}).get("sideways_score"),
                "box_low": (det.get("sideways") or {}).get("box_low"),
                "box_high": (det.get("sideways") or {}).get("box_high"),
            }
        )
        # cache the full detail so /api/coin/<sym> answers quickly within TTL
        detail_payload = finalize_detail(det, leaders)
        detail_cache_pairs.append((f"{DETAIL_KEY_PREFIX}{sym}", detail_payload))

    candidates.sort(key=lambda c: -c["scores"]["total"])
    for i, c in enumerate(candidates):
        c["rank"] = i + 1

    # ---- 4대 조건 통합 추론 추천 TOP 5 + 제외된 급등·과열 종목
    recommendations, rec_meta, pick_map, inference_meta, top_picks = build_integrated_recommendations(analyzed, ticker)
    watch_recommendations = []
    inference_meta["as_of"] = now_ts
    inference_meta["as_of_label"] = datetime.fromtimestamp(now_ts, KST).strftime("%m/%d %H:%M")
    for c in candidates:
        pk = pick_map.get(c["symbol"]) or {}
        c["pick_score"] = pk.get("pick_score")
        c["pick_badge"] = pk.get("pick_badge")
        c["recommend_rank"] = pk.get("recommend_rank")
        c["pick_stage"] = pk.get("pick_stage")
        c["already_pumped"] = pk.get("already_pumped")
        c["reason_tags"] = pk.get("reason_tags")
        c["tier"] = pk.get("tier")

    public_leaders = []
    for lp in leaders:
        public_leaders.append(
            {
                "symbol": lp["symbol"],
                "name": lp["name"],
                "kind": lp["kind"],
                "label": lp["label"],
                "gain_24h": lp["gain_24h"],
                "gain_7d": lp["gain_7d"],
                "price": lp["price"],
                "surge_pct": lp["surge_pct"],
                "surge_start_time": fmt_time(lp["surge_start_time"]),
                "surge_peak_time": fmt_time(lp["surge_peak_time"]),
                "window_label": lp["window_label"],
                "traits": lp["traits"],
                "series": lp["series"],
            }
        )

    # ---- 횡보 매집 상위 종목(저등락폭: 24h 변동폭 ≤4.0% · 전일 ±2.5% 우선, 3개 미만이면 4.5%까지 완화 표시)
    sw_strict = [det for det in analyzed if (det.get("sideways") or {}).get("is_sideways")]
    sw_relaxed = [det for det in analyzed if (det.get("sideways") or {}).get("is_sideways_relaxed")]
    sw_strict.sort(
        key=lambda d: (-(d["sideways"].get("sideways_score") or 0.0), -(d.get("value_24h") or 0.0))
    )
    sw_relaxed.sort(
        key=lambda d: (-(d["sideways"].get("sideways_score") or 0.0), -(d.get("value_24h") or 0.0))
    )
    sideways_dets = sw_strict[:SIDEWAYS_PICK_N]
    relaxed_used = 0
    if len(sideways_dets) < SIDEWAYS_MIN_STRICT:
        for det in sw_relaxed:
            if len(sideways_dets) >= SIDEWAYS_MIN_STRICT or len(sideways_dets) >= SIDEWAYS_PICK_N:
                break
            sideways_dets.append(det)
            relaxed_used += 1
    sideways_picks = []
    for i, det in enumerate(sideways_dets):
        sw = det["sideways"]
        sideways_picks.append(
            {
                "rank": i + 1,
                "symbol": det["symbol"],
                "name": det["name"],
                "price": det["price"],
                "change_24h": det["change_24h"],
                "sideways_score": sw["sideways_score"],
                "badge": sw.get("badge"),
                "stage": sw.get("stage"),
                "tier": sw.get("tier"),
                "low_range": bool(sw.get("low_range")),
                "range_24h_pct": sw["range_24h_pct"],
                "range_20h_pct": sw["range_20h_pct"],
                "box_low": sw["box_low"],
                "box_high": sw["box_high"],
                "box_pos_pct": sw["box_pos_pct"],
                "rsi": sw.get("rsi"),
                "bb_percent": sw.get("bb_percent"),
                "bb_width_pctile": sw.get("bb_width_pctile"),
                "vol_mult_3h": sw.get("vol_mult_3h"),
                "value_short": won_short(det["value_24h"]),
                "high_24h": det.get("high_24h"),
                "low_24h": det.get("low_24h"),
                "tags": sw.get("tags") or [],
            }
        )
    sideways_meta = {
        "version": "sideways-v2",
        "criteria": "전일대비 ±2.5% 이내 · 24h 박스권 변동폭 4.0% 이하(후보 3개 미만 시 4.5% 이하 완화 표시) · 4.0% 이하 저변동 가점 +4 · 60분봉 20봉 변동폭·볼린저 밴드폭 압축 · 급등 리더·스테이블코인 제외 · 24h 거래대금 3억 원 이상",
        "count": len(sideways_picks),
        "pool_size": len(sideways_pool),
        "sideways_candidates": len(sw_strict),
        "strict_count": len(sw_strict),
        "relaxed_used": relaxed_used,
    }

    # ---- 거래량 급증 상승(매수 거래량 가속) 상위 종목
    vol_rows = []
    for det in analyzed:
        vs = det.get("vol_surge") or {}
        if vs.get("is_vol_surge"):
            vol_rows.append(
                (
                    vs.get("vol_score") or 0.0,
                    det.get("value_24h") or 0.0,
                    det["symbol"],
                    det["name"],
                    det["price"],
                    det["change_24h"],
                    vs,
                )
            )
    for sym in vol_pool:
        t = ticker.get(sym)
        pair = vol_pool_data.get(sym) or (None, None)
        h, m1 = pair[0], pair[1]
        if not t or not h or not m1:
            continue
        m = mk_map.get(sym, {})
        try:
            vs = _vol_surge_metrics(sym, t, drop_partial(h, "60"), m1)
        except Exception:
            continue
        if vs.get("is_vol_surge"):
            vol_rows.append(
                (
                    vs.get("vol_score") or 0.0,
                    t.get("value_24h") or 0.0,
                    sym,
                    m.get("name") or sym,
                    price_round(t["price"]),
                    round(t["change_24h"], 2),
                    vs,
                )
            )
    vol_rows.sort(key=lambda r: (-r[0], -r[1]))
    vol_surge_picks = []
    for i, (score, _val, sym, name, price, chg, vs) in enumerate(vol_rows[:VOL_SURGE_PICK_N]):
        vol_surge_picks.append(
            {
                "rank": i + 1,
                "symbol": sym,
                "name": name,
                "price": price,
                "change_24h": chg,
                "vol_score": score,
                "badge": vs.get("badge"),
                "stage": vs.get("stage"),
                "m1_ratio": vs.get("m1_ratio"),
                "m1_accel": vs.get("m1_accel"),
                "m1_buy_pct": vs.get("m1_buy_pct"),
                "m1_chg": vs.get("m1_chg"),
                "h1_ratio": vs.get("h1_ratio"),
                "h1_accel": vs.get("h1_accel"),
                "h1_buy_pct": vs.get("h1_buy_pct"),
                "h1_chg": vs.get("h1_chg"),
                "m1_krw_man": vs.get("m1_krw_man"),
                "h1_krw_eok": vs.get("h1_krw_eok"),
                "value_short": vs.get("value_short"),
                "tags": vs.get("tags") or [],
            }
        )
    vol_surge_meta = {
        "version": VOL_SURGE_META_VERSION,
        "criteria": "완료 1분봉·60분봉 기준 · 최근 10분·3시간 등락률 ≥ -0.1%이고 한쪽이라도 상승 · 양봉(종가≥시가) 거래대금 비중 1분 또는 1시간 ≥ 55% · 거래대금 배수(최근 10분÷직전 40분, 최근 3시간÷직전 18시간) 1.3배 이상 · 전일대비 +12%·최근 3시간 +7% 초과 과열 제외 · 24h 거래대금 3억 원 이상 · 스테이블코인 제외",
        "count": len(vol_surge_picks),
        "checked": len(analyzed) + len(vol_pool),
        "matched": len(vol_rows),
    }

    # ---- 바닥 이평수렴 상위 종목(컴팩트 요약: /api/load 64KB 제한을 위해 짧은 필드명 사용)
    # s=심볼, n=이름, p=현재가, ch=전일대비%, sc=점수, st=상태, bp=바닥위치%, dd=고점대비낙폭%,
    # m7/m14/m30=7·14·30일 이평, sp=세 선 간격%, g14/g30=MA7의 14·30일선 대비 이격%, rg=14일 횡보폭%, val=거래대금, tg=이유 태그
    ma_base_dets = [det for det in analyzed if (det.get("ma_base") or {}).get("is_ma_base")]
    ma_base_dets.sort(
        key=lambda d: (-(d["ma_base"].get("ma_base_score") or 0.0), -(d.get("value_24h") or 0.0))
    )
    ma_base_picks = []
    for i, det in enumerate(ma_base_dets[:MA_BASE_PICK_N]):
        mb = det["ma_base"]
        ma_base_picks.append(
            {
                "rank": i + 1,
                "s": det["symbol"],
                "n": det["name"],
                "p": det["price"],
                "ch": det["change_24h"],
                "sc": mb["ma_base_score"],
                "st": mb["ma_state"],
                "bp": mb["bottom_pos_pct"],
                "dd": mb["drawdown_pct"],
                "m7": mb["ma7"],
                "m14": mb["ma14"],
                "m30": mb["ma30"],
                "sp": mb["ma_spread_pct"],
                "g14": mb["gap_7_14_pct"],
                "g30": mb["gap_7_30_pct"],
                "rg": mb["range_14d_pct"],
                "val": won_short(det["value_24h"]),
                "tg": mb.get("tags") or [],
            }
        )
    ma_base_meta = {
        "version": MA_BASE_META_VERSION,
        "criteria": "일봉 30개 이상 · 최근 90일 저점~고점 중 45% 이하 선호(55% 초과 제외) · 전일 -5%~+6% 안정권 · 14일 횡보폭 20% 이하 · 7·14·30일선 겹침(간격 5.5% 이하) 또는 돌파 직전 · 24h 거래대금 3억 원 이상 · 급등 리더·스테이블코인 제외",
        "count": len(ma_base_picks),
        "pool_size": len(analyzed),
        "matched": len(ma_base_dets),
    }

    payload = {
        "updated_at": now_ts,
        "updated_label": datetime.fromtimestamp(now_ts, KST).strftime("%m/%d %H:%M"),
        "cache_ttl": SCAN_TTL,
        "stale": False,
        "market": market_summary,
        "recommendations": recommendations,
        "watch_recommendations": watch_recommendations,
        "rec_meta": rec_meta,
        "top_picks": top_picks,
        "inference_meta": inference_meta,
        "sideways_picks": sideways_picks,
        "sideways_meta": sideways_meta,
        "vol_surge_picks": vol_surge_picks,
        "vol_surge_meta": vol_surge_meta,
        "ma_base_picks": ma_base_picks,
        "ma_base_meta": ma_base_meta,
        "leaders": public_leaders,
        "leaders_3m": public_leaders_3m(lib3m),
        "leaders_3m_meta": leaders_3m_meta(lib3m),
        "candidates": candidates,
        "counts": {
            "candidates": len(candidates),
            "leaders": len(public_leaders),
            "leaders_3m": len(public_leaders_3m(lib3m)),
            "recommendations": len(recommendations),
            "watch_recommendations": len(watch_recommendations),
            "sideways": len(sideways_picks),
            "vol_surge": len(vol_surge_picks),
            "ma_base": len(ma_base_picks),
        },
    }
    cache_set(SCAN_KEY, payload)
    if detail_cache_pairs:
        cache_set_many(detail_cache_pairs)
    return payload


def finalize_detail(det, leaders=None):
    """Strip internal keys and add chart arrays + pattern match."""
    hourly = det["_hourly"]
    daily = det["_daily"]
    inds_h = det["_inds"]
    inds_d = det.get("_inds_d") or compute_indicators(daily)
    hourly_chart, daily_chart = chart_series(hourly, daily, inds_h, inds_d)
    sc = det["scores"]
    items = det.get("score_items") or []

    pm = det.get("pattern_match")
    if pm is not None and det.get("_cur_win") is not None:
        pm = dict(pm)
        pm["current_vol_series"] = det["_cur_win"]["vol_series"]
    return {
        "symbol": det["symbol"],
        "market": det["market"],
        "name": det["name"],
        "english_name": det["english_name"],
        "price": det["price"],
        "change_24h": det["change_24h"],
        "value_24h": det["value_24h"],
        "value_short": won_short(det["value_24h"]),
        "volume_24h": det["volume_24h"],
        "value_rank": det["value_rank"],
        "high_24h": det["high_24h"],
        "low_24h": det["low_24h"],
        "gain_7d": det["gain_7d"],
        "scores": sc,
        "score_items": items,
        "summary": det["summary"],
        "reasons": det["reasons"],
        "risks": det["risks"],
        "indicators": det["indicators"],
        "hourly": hourly_chart,
        "daily": daily_chart,
        "pattern_match": pm,
        "pattern_3m": det.get("pattern_3m"),
        "is_sideways": bool((det.get("sideways") or {}).get("is_sideways")),
        "range_24h_pct": (det.get("sideways") or {}).get("range_24h_pct"),
        "sideways_score": (det.get("sideways") or {}).get("sideways_score"),
        "box_low": (det.get("sideways") or {}).get("box_low"),
        "box_high": (det.get("sideways") or {}).get("box_high"),
        "sideways": det.get("sideways"),
        "ma_base": det.get("ma_base"),
        "vol_surge": det.get("vol_surge"),
        "inference": det.get("inference"),
        "is_leader": bool(det.get("is_leader")),
        "updating": False,
    }


def get_scan(force=False):
    if not force:
        cached, _ = cache_get(SCAN_KEY, SCAN_TTL)
        if cached and "recommendations" in cached and "rec_meta" in cached and "leaders_3m" in cached and "sideways_picks" in cached and "ma_base_picks" in cached and "inference_meta" in cached and "top_picks" in cached and "vol_surge_picks" in cached and "vol_surge_meta" in cached:
            return cached
    try:
        return build_scan()
    except Exception as exc:
        old, _ = cache_get(SCAN_KEY)
        if old:
            old = dict(old)
            old["stale"] = True
            return old
        return {
            "updated_at": time.time(),
            "updated_label": datetime.fromtimestamp(time.time(), KST).strftime("%m/%d %H:%M"),
            "cache_ttl": SCAN_TTL,
            "stale": True,
            "error": f"빗썸 시세를 불러오지 못했습니다: {exc}",
            "market": {
                "fng": {"value": None, "label": ""},
                "btc": None,
                "eth": None,
                "up_count": 0,
                "down_count": 0,
                "flat_count": 0,
                "total_markets": 0,
                "up_ratio": 0,
                "down_ratio": 0,
            },
            "recommendations": [],
            "watch_recommendations": [],
            "rec_meta": None,
            "top_picks": [],
            "inference_meta": None,
            "sideways_picks": [],
            "sideways_meta": None,
            "vol_surge_picks": [],
            "vol_surge_meta": None,
            "ma_base_picks": [],
            "ma_base_meta": None,
            "leaders": [],
            "leaders_3m": [],
            "leaders_3m_meta": leaders_3m_meta(None),
            "candidates": [],
            "counts": {"candidates": 0, "leaders": 0, "leaders_3m": 0, "recommendations": 0, "sideways": 0, "vol_surge": 0, "ma_base": 0},
        }


# ---------------------------------------------------------------- routes

@app.get("/api/load")
def api_load():
    payload = get_scan(force=False)
    try:
        ticker, fetched_at = get_live_ticker()
    except Exception:
        ticker, fetched_at = None, None
    if ticker:
        payload = apply_ticker_overlay(payload, ticker)
        if isinstance(payload, dict):
            ts = fetched_at or time.time()
            payload["price_updated_at"] = ts
            payload["price_updated_label"] = datetime.fromtimestamp(ts, KST).strftime("%H:%M:%S")
    return jsonify(payload)


@app.get("/api/prices")
def api_prices():
    """Ultra-light live prices straight from Bithumb ticker (no scan, no candles)."""
    try:
        ticker, fetched_at = get_live_ticker()
    except Exception as exc:
        return jsonify({"error": f"빗썸 시세를 불러오지 못했습니다: {exc}"}), 502
    markets, _ = cache_get("markets")
    names = {m["symbol"]: m["name"] for m in (markets or []) if isinstance(m, dict) and m.get("symbol")}
    ts = fetched_at or time.time()
    payload = {
        "updated_at": time.time(),
        "price_updated_at": ts,
        "price_updated_label": datetime.fromtimestamp(ts, KST).strftime("%H:%M:%S"),
        "count": len(ticker),
        "prices": {sym: public_price_row(row) for sym, row in ticker.items()},
    }
    payload.update(build_market_live(ticker, names))
    resp = jsonify(payload)
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.get("/api/scan")
def api_scan():
    refresh = request.args.get("refresh", "0") not in ("0", "", "false", "False")
    return jsonify(get_scan(force=refresh))


@app.get("/api/coin/<symbol>")
def api_coin(symbol):
    sym = (symbol or "").upper().replace("KRW-", "").strip()
    if not sym or not sym.isalnum():
        return jsonify({"error": "잘못된 심볼입니다."}), 400

    cached, _ = cache_get(f"{DETAIL_KEY_PREFIX}{sym}", CANDLE_TTL)
    if cached and "pattern_3m" in cached and "ma_base" in cached and "inference" in cached and "vol_surge" in cached:
        try:
            live_ticker, _ = get_live_ticker()
            cached = apply_ticker_overlay(cached, live_ticker)
        except Exception:
            pass
        return jsonify(cached)

    scan = get_scan(force=False)
    mk = get_markets()
    mk_map = {m["symbol"]: m for m in mk}
    if sym not in mk_map:
        return jsonify({"error": f"KRW 마켓에 {sym} 코인이 없습니다."}), 404

    try:
        ticker = get_ticker()
    except Exception:
        ticker = {}
    t = ticker.get(sym)
    if not t:
        # ticker cache may be older than the newly listed market; refresh once
        try:
            t = fetch_ticker().get(sym)
            ticker = ticker or {}
        except Exception:
            t = None
    if not t:
        return jsonify({"error": f"{sym} 시세를 불러오지 못했습니다."}), 502

    ranked = sorted(ticker.items(), key=lambda kv: -kv[1]["value_24h"])
    value_rank = {s: i + 1 for i, (s, _) in enumerate(ranked)}
    fng = scan.get("market", {}).get("fng") or {"value": None, "label": ""}
    m = mk_map[sym]
    try:
        det = analyze_symbol(sym, t, m["name"] or sym, m["english_name"] or "", fng, value_rank.get(sym, 999))
    except Exception as exc:
        return jsonify({"error": f"{sym} 캔들 데이터를 불러오지 못했습니다: {exc}"}), 502

    # pattern match against the leaders stored in the scan
    pm = None
    cur_win = det["_cur_win"]
    leader_syms = {lp["symbol"] for lp in (scan.get("leaders") or [])}
    det["is_leader"] = sym in leader_syms
    if cur_win is not None and sym not in leader_syms:
        best = None
        leader_feats, _ = cache_get(LEADER_FEATS_KEY, SCAN_TTL)
        if leader_feats:
            for lf in leader_feats:
                if lf["symbol"] == sym:
                    continue
                mres = match_pattern(cur_win, lf["features"])
                if best is None or mres["similarity"] > best[0]["similarity"]:
                    best = (mres, lf)
        if best:
            mres, lf = best
            sigs = common_signals(cur_win, lf["features"], det["name"], lf["name"])
            pm = {
                "leader_symbol": lf["symbol"],
                "leader_name": lf["name"],
                "leader_gain_24h": lf["gain_24h"],
                "leader_gain_7d": lf["gain_7d"],
                "leader_label": lf["label"],
                "leader_surge_time": fmt_time(lf["surge_peak_time"]),
                "leader_window": lf["window_label"],
                "similarity": mres["similarity"],
                "correlation": mres["correlation"],
                "vol_correlation": mres["vol_correlation"],
                "indicator_similarity": mres["indicator_similarity"],
                "label": f"최근 급등한 {lf['name']}의 급등 직전과 {mres['similarity']}% 유사",
                "signals": sigs,
                "current_series": cur_win["price_series"],
                "leader_series": lf["series"],
                "current_vol_series": cur_win["vol_series"],
                "leader_vol_series": lf.get("vol_series"),
            }
    det["pattern_match"] = pm
    try:
        lib3m = get_pattern_library_3m(ticker, mk)
        det["pattern_3m"] = match_3m_for_window(det.get("_cur_d_win"), sym, det["name"], lib3m)
    except Exception:
        det["pattern_3m"] = None
    try:
        det["sideways"] = _sideways_metrics(det, t)
    except Exception:
        det["sideways"] = None
    try:
        det["ma_base"] = _ma_base_metrics(det.get("_daily") or [], t, det)
    except Exception:
        det["ma_base"] = None
    try:
        det["_rec_m"] = _rec_metrics(det, t)
        det["inference"] = _integrated_inference(det, t, det["_rec_m"], _rec_levels(det, t))
    except Exception:
        det["inference"] = None
    payload = finalize_detail(det)
    try:
        live_ticker, _ = get_live_ticker()
        payload = apply_ticker_overlay(payload, live_ticker)
    except Exception:
        pass
    cache_set(f"{DETAIL_KEY_PREFIX}{sym}", payload)
    return jsonify(payload)


@app.get("/api/search")
def api_search():
    q = (request.args.get("q") or "").strip().lower()
    mk = get_markets()
    try:
        ticker = get_ticker()
    except Exception:
        ticker = {}

    def price_info(sym):
        row = ticker.get(sym)
        if not row:
            return None
        return {
            "price": price_round(row["price"]),
            "change_24h": round(row["change_24h"], 2),
            "value_24h": row["value_24h"],
            "value_short": won_short(row["value_24h"]),
        }

    results = []
    if not q:
        ranked = sorted(
            [(s, r) for s, r in ticker.items() if any(m["symbol"] == s for m in mk)],
            key=lambda kv: -kv[1]["value_24h"],
        )
        for s, _ in ranked[:15]:
            m = next(x for x in mk if x["symbol"] == s)
            info = price_info(s)
            results.append({"symbol": s, "name": m["name"], "english_name": m["english_name"], **info})
    else:
        # symbol prefix matches first, then name contains
        scored = []
        for m in mk:
            sym = m["symbol"].lower()
            name = (m["name"] or "").lower()
            eng = (m["english_name"] or "").lower()
            if sym.startswith(q):
                scored.append((0, m))
            elif q in sym or q in name or q in eng:
                scored.append((1, m))
        scored.sort(key=lambda x: (x[0], -(ticker.get(x[1]["symbol"], {}).get("value_24h", 0))))
        for _, m in scored[:20]:
            info = price_info(m["symbol"])
            results.append({"symbol": m["symbol"], "name": m["name"], "english_name": m["english_name"], **(info or {})})
    return jsonify({"q": q, "count": len(results), "results": results})


# ---------------------------------------------------------------- PWA shell

@app.get("/")
def home():
    return send_from_directory(BASE_DIR, "index.html", mimetype="text/html")


@app.get("/index.html")
def index_html():
    return send_from_directory(BASE_DIR, "index.html", mimetype="text/html")


@app.get("/manifest.json")
def manifest():
    resp = send_from_directory(BASE_DIR, "manifest.json", mimetype="application/manifest+json")
    resp.headers["Cache-Control"] = "no-cache"
    return resp


@app.get("/sw.js")
def sw():
    resp = send_from_directory(BASE_DIR, "sw.js", mimetype="application/javascript")
    resp.headers["Cache-Control"] = "no-cache"
    resp.headers["Service-Worker-Allowed"] = "/"
    return resp


@app.get("/icon-192.png")
def icon_192():
    return send_from_directory(BASE_DIR, "icon-192.png", mimetype="image/png")


@app.get("/icon-512.png")
def icon_512():
    return send_from_directory(BASE_DIR, "icon-512.png", mimetype="image/png")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "5000")))
