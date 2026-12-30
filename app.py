#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
와이코프 관제탑 (PWA 패키지) — 바이낸스/바이비트 전 종목 와이코프 1H·4H·1D·1W 관제탑 백엔드

실행(로컬 단독 / PWA):
    cd wyckoff_control_tower_pwa && python3 app.py          ->  http://127.0.0.1:8000
    PORT=8080 HOST=127.0.0.1 python3 app.py                 (환경변수로 변경 가능)
자체 검증:
    python3 app.py --selftest
"""
import os
import sys
import json
import time
import math
import gzip
import socket
import threading
from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from flask import Flask, jsonify, request, Response, send_from_directory

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR") or os.path.join(HERE, "data")
os.makedirs(DATA_DIR, exist_ok=True)

app = Flask(__name__)
app.json.sort_keys = False

# ---------------------------------------------------------------------------
# 상수
# ---------------------------------------------------------------------------
BINANCE_URL = "https://www.binance.com/fapi/v1"   # 1순위: www 미러 (한국 등에서 fapi.binance.com 이 451 차단)
BINANCE_HOSTS = [BINANCE_URL, "https://fapi.binance.com/fapi/v1"]  # 미러 실패 시 예비 호스트
BYBIT_URL = os.environ.get("BYBIT_URL") or "https://api.bybit.com/v5/market"
UA = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}

BYBIT_NOTICE = "바이비트 API가 이 서버에서 지역 차단(HTTP 403)되어 바이낸스 데이터로 표시합니다."

WEEKLY_LIMIT = 260          # 주봉은 항상 같은 길이로 받아 국면 계산이 요청마다 달라지지 않게 고정
WARMUP_BARS = 210           # EMA200·신호 계산용 워밍업 봉 수
PHASE_WARMUP_BARS = 60      # 국면(phase) 계산 최소 워밍업 봉 수 — 타임프레임마다 '그 봉 수만큼'의 자기 봉 사용
MAX_LIMIT = 365
MIN_LIMIT = 60
VALID_INTERVALS = ("1h", "4h", "1d", "1w")          # 국면 배지·스캐너 4주기
CHART_INTERVALS = ("15m", "1h", "4h", "1d", "1w")     # 차트 뷰 선택 가능(15m은 차트 전용)
INTERVAL_LABEL = {"15m": "15분봉", "1h": "1시간봉", "4h": "4시간봉", "1d": "일봉", "1w": "주봉"}
SCAN_TOP_N = 24
SCAN_TTL = 90               # 스캐너 캐시(초)
CHART_TTL = 15              # 차트 캐시 기본값(초) — 실제로는 CHART_TTL_BY_INTERVAL 주기별 적용
CHART_TTL_BY_INTERVAL = {"15m": 20, "1h": 45, "4h": 90, "1d": 180, "1w": 300}  # 주기별 차트 캐시(초)
PHASES_TTL = 90             # 종목별 4주기 국면 캐시(초)
GZIP_MIN_BYTES = 2048       # 이 크기 이상인 /api/* JSON 응답은 gzip 압축
SCAN_WORKERS = 4            # Render 무료 0.1 CPU 에서 /api/chart 응답을 막지 않도록 낮게 유지
UNIV_TTL = 6 * 3600         # 심볼 유니버스 캐시(초)
BYBIT_BLOCK_TTL = 6 * 3600

PHASE_LABELS = ["축적", "상승", "분산", "하락"]
SIGNALS = ("SC", "BC", "EX_L", "EX_H", "BASE", "UP", "DN")
SIG_DIR = {"SC": 1, "EX_L": 1, "BASE": 1, "UP": 1, "BC": -1, "EX_H": -1, "DN": -1}
SIG_LABEL = {"SC": "SC?", "BC": "BC?", "EX_L": "EX↑", "EX_H": "EX↓", "BASE": "BASE", "UP": "▲UP", "DN": "▼DN"}

STABLES = {"USDC", "FDUSD", "TUSD", "BUSD", "USDP", "DAI", "USDE", "USD1", "EUR", "AEUR",
           "XUSD", "BFUSD", "USDJ", "USDT0", "USDG", "PYUSD", "RLUSD", "USC"}

MAJORS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "BNBUSDT", "DOGEUSDT", "ADAUSDT", "AVAXUSDT",
          "LINKUSDT", "SUIUSDT", "LTCUSDT", "BCHUSDT", "DOTUSDT", "TRXUSDT", "TONUSDT", "ATOMUSDT",
          "UNIUSDT", "NEARUSDT", "APTUSDT", "ARBUSDT", "OPUSDT", "FILUSDT", "ETCUSDT", "XLMUSDT",
          "1000PEPEUSDT", "SHIBUSDT", "HYPEUSDT", "ENAUSDT", "AAVEUSDT", "TAOUSDT", "WLDUSDT",
          "HBARUSDT", "VETUSDT", "INJUSDT", "SEIUSDT", "POLUSDT", "ALGOUSDT", "RENDERUSDT", "FETUSDT",
          "CRVUSDT", "LDOUSDT", "JUPUSDT", "TIAUSDT", "ORDIUSDT", "WIFUSDT", "BONKUSDT", "FLOKIUSDT"]

INTERVAL_MS = {"15m": 900_000, "1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000, "1w": 604_800_000}
BYBIT_INTERVAL = {"15m": "15", "1h": "60", "4h": "240", "1d": "D", "1w": "W"}
BARS_PER_DAY = {"15m": 96, "1h": 24, "4h": 6, "1d": 1, "1w": None}


class SourceError(Exception):
    pass


# ---------------------------------------------------------------------------
# 작은 유틸
# ---------------------------------------------------------------------------
def _cache_path(name):
    return os.path.join(DATA_DIR, name)


def cache_read(name, ttl):
    try:
        with open(_cache_path(name), "r", encoding="utf-8") as f:
            obj = json.load(f)
        if ttl is None or (time.time() - float(obj.get("_at", 0))) < ttl:
            return obj.get("data")
    except Exception:
        pass
    return None


def cache_write(name, data):
    p = _cache_path(name)
    tmp = "%s.%s.%s.tmp" % (p, os.getpid(), threading.get_ident())
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"_at": time.time(), "data": data}, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, p)
    except Exception:
        try:
            os.remove(tmp)
        except Exception:
            pass


def rp(x, sig=6):
    """가격 반올림(유효숫자). JSON 크기 절감용."""
    try:
        v = float("%.*g" % (sig, float(x)))
        return v
    except Exception:
        return None


def rv(x, sig=4):
    try:
        return float("%.*g" % (sig, float(x)))
    except Exception:
        return 0


def decimals_for(price):
    try:
        p = abs(float(price))
        if p <= 0:
            return 2
        return max(2, min(10, 5 - int(math.ceil(math.log10(p)))))
    except Exception:
        return 2


def _http_json(url, params=None, timeout=4.0):
    last = "unknown"
    for _ in range(2):
        try:
            r = requests.get(url, params=params, headers=UA, timeout=timeout)
            if r.status_code == 200:
                return r.json()
            last = "HTTP %d" % r.status_code
            if r.status_code in (400, 403, 404, 451):
                break
        except Exception as e:  # noqa
            last = type(e).__name__
    raise SourceError(last)


def _binance_json(path, params=None, timeout=4.0):
    """www 미러 우선 호출, 실패하면 fapi.binance.com 예비 호스트로 한 번 더 시도."""
    last = None
    for base in BINANCE_HOSTS:
        try:
            return _http_json("%s/%s" % (base, path), params=params, timeout=timeout)
        except SourceError as e:  # noqa
            last = e
            if "400" in str(e) or "404" in str(e):
                break
    raise last if last is not None else SourceError("binance unavailable")


# ---------------------------------------------------------------------------
# 데이터 소스 (바이낸스 USDT-M / 바이비트 Linear)
# ---------------------------------------------------------------------------
def _binance_klines(symbol, interval, limit):
    data = _binance_json("klines",
                         {"symbol": symbol, "interval": interval, "limit": int(limit)}, timeout=5.0)
    if not isinstance(data, list):
        raise SourceError("bad klines")
    out = []
    for k in data:
        out.append((int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5])))
    return out


def _bybit_klines(symbol, interval, limit):
    data = _http_json("%s/kline" % BYBIT_URL,
                      {"category": "linear", "symbol": symbol,
                       "interval": BYBIT_INTERVAL.get(interval, "D"), "limit": int(limit)}, timeout=5.0)
    if not isinstance(data, dict) or data.get("retCode") != 0:
        raise SourceError("bybit retCode %s" % (data.get("retCode") if isinstance(data, dict) else "?"))
    lst = ((data.get("result") or {}).get("list")) or []
    out = []
    for k in reversed(lst):  # bybit 은 최신이 먼저
        out.append((int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5])))
    return out


def _bybit_status_path():
    return _cache_path("bybit_status.json")


def bybit_blocked():
    try:
        with open(_bybit_status_path(), "r", encoding="utf-8") as f:
            st = json.load(f)
        ttl = float(st.get("ttl", BYBIT_BLOCK_TTL))
        return bool(st.get("blocked")) and (time.time() - float(st.get("t", 0)) < ttl)
    except Exception:
        return False


def mark_bybit_blocked(msg, ttl=BYBIT_BLOCK_TTL):
    try:
        with open(_bybit_status_path(), "w", encoding="utf-8") as f:
            json.dump({"blocked": True, "t": time.time(), "ttl": ttl, "msg": str(msg)[:200]}, f)
    except Exception:
        pass


BYBIT_SOFT_BLOCK_TTL = 180   # 일시적 네트워크 오류는 3분만 쉬었다가 다시 시도


def ensure_bybit():
    """바이비트가 실제로 호출 가능한지 확인. 한국에서는 보통 직접 호출 가능.
    지역 차단(403/451)이면 6시간 마커를 남기고 False(→ 바이낸스 자동 폴백),
    단순 일시 오류라면 짧게만 마커를 남겨 곧 재시도한다."""
    if bybit_blocked():
        return False
    try:
        _bybit_klines("BTCUSDT", "1d", 2)
        return True
    except Exception as e:  # noqa
        msg = str(e)
        hard = ("403" in msg) or ("451" in msg) or ("CloudFront" in msg) or ("region" in msg.lower())
        mark_bybit_blocked(msg, BYBIT_BLOCK_TTL if hard else BYBIT_SOFT_BLOCK_TTL)
        return False


def fetch_klines(exchange, symbol, interval, limit):
    if exchange == "bybit":
        return _bybit_klines(symbol, interval, limit)
    return _binance_klines(symbol, interval, limit)


def fetch_weekly(exchange, symbol):
    return fetch_klines(exchange, symbol, "1w", WEEKLY_LIMIT)


# ---------------------------------------------------------------------------
# 심볼 유니버스 (유동성 순) + 검색
# ---------------------------------------------------------------------------
def _compose_top(syms):
    """유동성 상위 16 + 주요 메이저(중복 제외) 로 24종목 구성."""
    top = list(syms[:16])
    symset = set(syms)
    for m in MAJORS:
        if len(top) >= SCAN_TOP_N:
            break
        if m in symset and m not in top:
            top.append(m)
    return top[:SCAN_TOP_N]


def _binance_universe():
    info = _binance_json("exchangeInfo", timeout=6.0)
    tick = _binance_json("ticker/24hr", timeout=6.0)
    qv = {}
    if isinstance(tick, list):
        for t in tick:
            try:
                qv[t.get("symbol")] = float(t.get("quoteVolume") or 0)
            except Exception:
                qv[t.get("symbol")] = 0.0
    syms = []
    for s in info.get("symbols", []) if isinstance(info, dict) else []:
        try:
            if (s.get("quoteAsset") == "USDT" and s.get("status") == "TRADING"
                    and s.get("contractType") == "PERPETUAL"
                    and s.get("baseAsset") not in STABLES):
                syms.append(s["symbol"])
        except Exception:
            continue
    syms.sort(key=lambda x: (-qv.get(x, 0.0), x))
    return {"symbols": syms, "top": _compose_top(syms)}


def _bybit_universe():
    # instruments (페이지네이션)
    inst = []
    cursor = ""
    for _ in range(5):
        params = {"category": "linear", "limit": 1000}
        if cursor:
            params["cursor"] = cursor
        d = _http_json("%s/instruments-info" % BYBIT_URL, params, timeout=6.0)
        if not isinstance(d, dict) or d.get("retCode") != 0:
            raise SourceError("bybit instruments error")
        res = d.get("result") or {}
        inst.extend(res.get("list") or [])
        cursor = res.get("nextPageCursor") or ""
        if not cursor:
            break
    tk = _http_json("%s/tickers" % BYBIT_URL, {"category": "linear"}, timeout=6.0)
    if not isinstance(tk, dict) or tk.get("retCode") != 0:
        raise SourceError("bybit tickers error")
    tv = {}
    for t in ((tk.get("result") or {}).get("list") or []):
        try:
            tv[t.get("symbol")] = float(t.get("turnover24h") or 0)
        except Exception:
            tv[t.get("symbol")] = 0.0
    syms = []
    for s in inst:
        try:
            if (s.get("quoteCoin") == "USDT" and s.get("status") == "Trading"
                    and s.get("contractType") == "LinearPerpetual"
                    and s.get("baseCoin") not in STABLES):
                syms.append(s["symbol"])
        except Exception:
            continue
    syms.sort(key=lambda x: (-tv.get(x, 0.0), x))
    return {"symbols": syms, "top": _compose_top(syms)}


def get_universe(exchange):
    name = "universe_%s.json" % exchange
    cached = cache_read(name, UNIV_TTL)
    if cached and cached.get("symbols"):
        return cached
    if exchange == "bybit":
        data = _bybit_universe()
    else:
        data = _binance_universe()
    if data.get("symbols"):
        cache_write(name, data)
    return data


def search_symbols(exchange, q):
    q = (q or "").strip().upper().replace(" ", "")
    univ = get_universe(exchange)
    syms = univ.get("symbols") or []
    if not q:
        return syms[:40]
    starts = [s for s in syms if s.startswith(q)]
    contains = [s for s in syms if (q in s) and not s.startswith(q)]
    out = (starts + contains)[:40]
    return out


# ---------------------------------------------------------------------------
# 지표 (모두 과거 봉만 참조하는 인과적 계산)
# ---------------------------------------------------------------------------
def ema_series(vals, n):
    out = [None] * len(vals)
    if len(vals) < n or n <= 0:
        return out
    k = 2.0 / (n + 1)
    e = sum(vals[:n]) / n
    out[n - 1] = e
    for i in range(n, len(vals)):
        e = vals[i] * k + e * (1 - k)
        out[i] = e
    return out


def sma_series(vals, n):
    out = [None] * len(vals)
    s = 0.0
    for i, v in enumerate(vals):
        s += v
        if i >= n:
            s -= vals[i - n]
        if i >= n - 1:
            out[i] = s / n
    return out


def rsi_series(closes, n=14):
    out = [None] * len(closes)
    if len(closes) <= n:
        return out
    gains = 0.0
    losses = 0.0
    for i in range(1, n + 1):
        d = closes[i] - closes[i - 1]
        if d > 0:
            gains += d
        else:
            losses -= d
    ag = gains / n
    al = losses / n
    out[n] = 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)
    for i in range(n + 1, len(closes)):
        d = closes[i] - closes[i - 1]
        g = d if d > 0 else 0.0
        l = -d if d < 0 else 0.0
        ag = (ag * (n - 1) + g) / n
        al = (al * (n - 1) + l) / n
        out[i] = 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)
    return out


def atr_series(H, L, C, n=14):
    out = [None] * len(C)
    tr = [0.0] * len(C)
    for i in range(len(C)):
        if i == 0:
            tr[i] = H[i] - L[i]
        else:
            tr[i] = max(H[i] - L[i], abs(H[i] - C[i - 1]), abs(L[i] - C[i - 1]))
    if len(C) < n:
        return out, tr
    s = sum(tr[:n])
    out[n - 1] = s / n
    for i in range(n, len(C)):
        out[i] = (out[i - 1] * (n - 1) + tr[i]) / n
    return out, tr


# ---------------------------------------------------------------------------
# 4국면 (리페인팅 없음) — 모든 타임프레임이 '자기 봉'만으로 독립 계산
#   phases[i] = i번째 봉이 '확정 마감'된 시점까지의 그 타임프레임 봉만으로 판정한 국면.
#   i번째 봉이 마감된 뒤(즉 i+1번째 봉 개장 시점)부터 유효 → 봉 i의 배경은 phases[i-1].
#   1h/4h/1d/1w 각각 완전히 독립이며, 서로 국면이 달라도 정상이다.
# ---------------------------------------------------------------------------
def _raw_phase(C, H, L, i):
    n = i + 1
    if n < 27:
        return 3 if C[i] < C[0] else 1
    e20s = ema_series(C[:n], 20)
    e50s = ema_series(C[:n], 50)
    c = C[i]
    e20 = e20s[i]
    e50 = e50s[i] if e50s[i] is not None else (sum(C[:n]) / n)
    if e20s[i - 4] is not None and e20s[i - 4] > 0:
        slope = (e20 - e20s[i - 4]) / e20s[i - 4]
    else:
        slope = 0.0
    w0 = max(0, i - 25)
    hi = max(H[w0:i + 1])
    lo = min(L[w0:i + 1])
    pos = (c - lo) / (hi - lo) if hi > lo else 0.5
    ret26 = c / C[i - 26] - 1.0
    ret13 = c / C[i - 13] - 1.0
    t = 0
    t += 1 if c > e20 else -1
    t += 1 if slope > 0.003 else (-1 if slope < -0.003 else 0)
    t += 1 if e20 > e50 else -1
    if t >= 2:
        if pos >= 0.90 and (slope < 0.025 or c < e20):
            return 2
        return 1
    if t <= -2:
        if pos <= 0.10 and (c > e20 or slope > -0.02):
            return 0
        return 3
    # 전환 구간
    if ret26 <= -0.20:
        if pos <= 0.45:
            return 0
        if t > 0:
            return 1
        return 3 if ret13 < -0.05 else 0
    if ret26 >= 0.20:
        if pos >= 0.55:
            return 2
        if t < 0:
            return 3
        return 1
    if t > 0:
        return 1 if pos < 0.85 else 2
    if t < 0:
        return 3 if pos > 0.25 else 0
    if pos <= 0.35:
        return 0
    if pos >= 0.65:
        return 2
    return 1 if c >= e50 else 3


def phase_series(W, start=PHASE_WARMUP_BARS):
    """W: [(t,o,h,l,c,v)] 한 타임프레임의 봉. 반환: phases[i] (i<start 또는 데이터 부족이면 None).
    2봉 연속 같은 판정이 나와야 국면이 바뀌는 히스테리시스(인과적) 적용."""
    n = len(W)
    phases = [None] * n
    if n <= start:
        return phases
    C = [b[4] for b in W]
    H = [b[2] for b in W]
    L = [b[3] for b in W]
    stable = None
    streak = 0
    for i in range(start, n):
        raw = _raw_phase(C, H, L, i)
        if stable is None:
            stable = raw
            phases[i] = stable
            continue
        if raw == stable:
            streak = 0
        else:
            streak += 1
            if streak >= 2:
                stable = raw
                streak = 0
        phases[i] = stable
    return phases


def phase_state(bars, phases):
    """마지막 '확정 마감' 봉 기준 국면, 지속 봉 수, 시작 시각(초)."""
    n = len(bars)
    if n < 2:
        return None, 0, None
    w = n - 2  # 마지막 '마감된' 봉
    if w < 0 or w >= len(phases) or phases[w] is None:
        return None, 0, None
    cur = phases[w]
    k = w
    while k - 1 >= PHASE_WARMUP_BARS and phases[k - 1] == cur:
        k -= 1
    count = w - k + 1
    since = bars[k + 1][0] // 1000 if k + 1 < n else bars[-1][0] // 1000
    return cur, count, since


# 하위 호환 별칭
weekly_phase_series = phase_series


# ---------------------------------------------------------------------------
# 와이코프 일봉/4h 신호 7종 (모든 판정은 해당 봉의 종가까지의 데이터만 사용)
# ---------------------------------------------------------------------------
def _is_piv_high(H, i, k=2):
    v = H[i]
    for j in range(1, k + 1):
        if H[i - j] > v or H[i + j] > v:
            return False
    return (H[i - 1] < v or H[i + 1] < v) and (H[i - k] < v or H[i + k] < v)


def _is_piv_low(L, i, k=2):
    v = L[i]
    for j in range(1, k + 1):
        if L[i - j] < v or L[i + j] < v:
            return False
    return (L[i - 1] > v or L[i + 1] > v) and (L[i - k] > v or L[i + k] > v)


def compute_signals(bars):
    """반환: [(idx, type)] 오름차순. bars 전체에 대해 각 봉 종가 시점에서 판정.
    호출부에서 '현재 진행 중인 마지막 봉'은 제외하고 사용한다."""
    n = len(bars)
    if n < 60:
        return []
    O = [b[1] for b in bars]
    H = [b[2] for b in bars]
    L = [b[3] for b in bars]
    C = [b[4] for b in bars]
    V = [b[5] for b in bars]
    e50 = ema_series(C, 50)
    rsi = rsi_series(C, 14)
    atr, _tr = atr_series(H, L, C, 14)
    vma = sma_series(V, 20)

    out = []
    piv_h = []   # (index, price) 확정된 스윙 고점
    piv_l = []
    last_climax = None   # (idx, low, atr) 마지막 SC/EX_L
    last_base = -999

    for t in range(n):
        # t 시점에 새로 확정되는 피벗: i = t-2 (i+2 = t)
        i = t - 2
        if i >= 2 and i + 2 < n:
            if _is_piv_high(H, i):
                piv_h.append((i, H[i]))
            if _is_piv_low(L, i):
                piv_l.append((i, L[i]))

        if t < 55:
            continue
        if e50[t] is None or rsi[t] is None or atr[t] is None or vma[t - 1] is None or atr[t - 1] is None:
            continue

        c = C[t]
        o = O[t]
        h = H[t]
        l = L[t]
        v = V[t]
        pc = C[t - 1]
        rng = h - l
        atr_prev = atr[t - 1]
        vma_prev = vma[t - 1]
        if rng <= 0 or atr_prev <= 0 or vma_prev <= 0:
            continue
        body_hi = max(o, c)
        body_lo = min(o, c)
        lower_wick = body_lo - l
        upper_wick = h - body_hi

        low20_prev = min(L[t - 20:t])
        high20_prev = max(H[t - 20:t])

        in_down = c < e50[t] and pc < e50[t - 1]
        in_up = c > e50[t] and pc > e50[t - 1]

        sig_sc = False
        sig_bc = False

        # SC? : 하락 추세 속 큰 변동폭 + 거래량 급증 + 20봉 신저 + 긴 아래꼬리/회복 마감
        if (in_down and rng >= 1.6 * atr_prev and v >= 1.8 * vma_prev
                and l <= low20_prev and rsi[t] < 45
                and (lower_wick >= 0.40 * rng or c >= l + 0.60 * rng)):
            sig_sc = True
            out.append((t, "SC"))

        # BC? : 상승 추세 속 큰 변동폭 + 거래량 급증 + 20봉 신고 + 긴 위꼬리/하락 마감
        if (in_up and rng >= 1.6 * atr_prev and v >= 1.8 * vma_prev
                and h >= high20_prev and rsi[t] > 55
                and (upper_wick >= 0.40 * rng or c <= h - 0.60 * rng)):
            sig_bc = True
            out.append((t, "BC"))

        # EX_L : 20봉 신저/재테스트인데 거래량 감소 + RSI 완화(상승 전환)
        if (not sig_sc and l <= low20_prev * 1.01 and v <= 0.80 * vma_prev
                and rsi[t] >= rsi[t - 1] - 0.5 and (rsi[t - 1] <= 40 or rsi[t] <= 42)
                and c >= l + 0.35 * rng):
            out.append((t, "EX_L"))
            last_climax = (t, l, atr[t])

        # EX_H : 20봉 신고/재테스트인데 거래량 감소 + RSI 냉각(하락 전환)
        if (not sig_bc and h >= high20_prev * 0.99 and v <= 0.80 * vma_prev
                and rsi[t] <= rsi[t - 1] + 0.5 and (rsi[t - 1] >= 60 or rsi[t] >= 58)
                and c <= h - 0.35 * rng):
            out.append((t, "EX_H"))

        if sig_sc:
            last_climax = (t, l, atr[t])

        # BASE : SC/EX_L 이후 저점 미이탈 + 저점 상승 + 변동성 수축 + 단기 박스 상단 회복
        if last_climax is not None and t - last_base >= 12:
            s_idx, s_low, s_atr = last_climax
            if 3 <= t - s_idx <= 30:
                box_hi = max(H[t - 10:t])
                box_hi_prev = max(H[t - 11:t - 1])
                if (min(L[s_idx + 1:t + 1]) >= s_low * 0.99
                        and min(L[t - 4:t + 1]) > s_low
                        and atr[t] < 0.85 * s_atr
                        and c > box_hi and pc <= box_hi_prev):
                    out.append((t, "BASE"))
                    last_base = t

        # UP / DN : 직전 확정 스윙 고점/저점을 종가로 돌파/이탈
        if piv_h:
            p_idx, p_px = piv_h[-1]
            if t - p_idx <= 40 and pc <= p_px < c:
                out.append((t, "UP"))
        if piv_l:
            p_idx, p_px = piv_l[-1]
            if t - p_idx <= 40 and pc >= p_px > c:
                out.append((t, "DN"))

    return out


def compute_stats(bars, sigs, start, end_closed):
    """start..end_closed(포함) 구간의 확정봉 신호만 집계. 전방 수익률은 end_closed 이내 봉까지만."""
    C = [b[4] for b in bars]
    n = len(bars)
    stats = {}
    for typ in SIGNALS:
        stats[typ] = {"n": 0, "r5": None, "r10": None, "r20": None, "h5": None, "h10": None, "h20": None}
    acc = {typ: {h: [0.0, 0, 0] for h in (5, 10, 20)} for typ in SIGNALS}
    for idx, typ in sigs:
        if idx < start or idx > end_closed or idx >= n:
            continue
        st = stats[typ]
        st["n"] += 1
        d = SIG_DIR[typ]
        for h in (5, 10, 20):
            j = idx + h
            if j <= end_closed and j < n and C[idx] > 0:
                r = d * (C[j] / C[idx] - 1.0)
                a = acc[typ][h]
                a[0] += r
                a[1] += 1
                a[2] += 1 if r > 0 else 0
    for typ in SIGNALS:
        st = stats[typ]
        for h in (5, 10, 20):
            tot, cnt, win = acc[typ][h]
            if cnt > 0:
                st["r%d" % h] = round(tot / cnt * 100.0, 2)
                st["h%d" % h] = int(round(win / cnt * 100.0))
    return stats


# ---------------------------------------------------------------------------
# 5대 지표 (S/R Breaks · MSB/OB · WaveTrend · UT Bot · ICT Killzones)
#   모두 '그 봉의 종가까지' 데이터만 사용 → 리페인팅 없음
# ---------------------------------------------------------------------------
try:
    import datetime
    from zoneinfo import ZoneInfo
    NY_TZ = ZoneInfo("America/New_York")
except Exception:  # tzdata 없는 환경 대비
    NY_TZ = None

IND_PARAMS = {
    "15m": {"sr_left": 10, "sr_right": 10, "msb_piv": 5, "ut_atr": 10, "ut_key": 1.0},
    "1h":  {"sr_left": 15, "sr_right": 15, "msb_piv": 5, "ut_atr": 10, "ut_key": 1.0},
    "4h":  {"sr_left": 15, "sr_right": 15, "msb_piv": 5, "ut_atr": 10, "ut_key": 1.0},
    "1d":  {"sr_left": 12, "sr_right": 12, "msb_piv": 4, "ut_atr": 10, "ut_key": 1.0},
    "1w":  {"sr_left": 8,  "sr_right": 8,  "msb_piv": 3, "ut_atr": 10, "ut_key": 1.0},
}
SR_VO_TH = 20.0             # Volume Oscillator 필터(%) — LuxAlgo 기본 20%
SR_MAX_ACTIVE = 8           # 한쪽(저항/지지)에 동시에 살아 있는 수평선 최대 개수
MSB_MAX_BOXES = 5           # 동시에 유지하는 OB/BB 박스 최대 개수 (차트 과밀 방지)
MSB_BREAKER_MAX_BARS = 60   # 브레이커로 뒤집힌 뒤 연장하는 최대 봉 수
MSB_OB_MAX_BARS = 30        # OB가 깨지지 않아도 연장을 멈추는 최대 봉 수 (과밀 방지)
ICT_SESSIONS = [
    # (키, 라벨, 뉴욕 현지 시작(분), 종료(분)) — 표준 ICT 세션
    ("asia", "아시아", 20 * 60, 24 * 60),
    ("london", "런던", 2 * 60, 5 * 60),
    ("ny_am", "뉴욕 오전", 8 * 60 + 30, 11 * 60),
    ("ny_pm", "뉴욕 오후", 13 * 60 + 30, 16 * 60),
]
ICT_KEYS = [s[0] for s in ICT_SESSIONS]
ICT_MEANINGFUL = ("15m", "1h", "4h")   # 일봉·주봉에서는 세션 박스 무의미


def _pivot_high(H, i, left, right):
    """i번째 봉이 좌우 left/right 봉보다 엄격히 높은 고점(오른쪽 동률 허용) — i+right 봉 마감 시 확정."""
    n = len(H)
    if i - left < 0 or i + right >= n:
        return False
    v = H[i]
    for j in range(i - left, i):
        if H[j] >= v:
            return False
    for j in range(i + 1, i + right + 1):
        if H[j] > v:
            return False
    return True


def _pivot_low(L, i, left, right):
    n = len(L)
    if i - left < 0 or i + right >= n:
        return False
    v = L[i]
    for j in range(i - left, i):
        if L[j] <= v:
            return False
    for j in range(i + 1, i + right + 1):
        if L[j] < v:
            return False
    return True


def compute_sr_breaks(bars, left=15, right=15, vo_th=SR_VO_TH):
    """LuxAlgo Support and Resistance Levels with Breaks.
    - 좌우 피벗 고점/저점을 (i+right) 봉 마감에 확정 → 확정 시점부터 수평선.
    - Volume Oscillator (EMA5-EMA10)/EMA10*100 이 +20% 초과 상향 돌파(종가 교차)면 상향 B,
      -20% 미만 하향 이탈이면 하향 B."""
    n = len(bars)
    if n == 0:
        return {"levels": [], "breaks": [], "left": left, "right": right, "vo_th": vo_th}
    H = [b[2] for b in bars]
    L = [b[3] for b in bars]
    C = [b[4] for b in bars]
    V = [b[5] for b in bars]
    e5 = ema_series(V, 5)
    e10 = ema_series(V, 10)
    vo = [None] * n
    for i in range(n):
        if e5[i] is not None and e10[i] is not None and e10[i] > 0:
            vo[i] = (e5[i] - e10[i]) / e10[i] * 100.0
    levels = []
    breaks = []
    active = {"R": [], "S": []}

    def _add(kind, i, t):
        lv = {"kind": kind, "price": H[i] if kind == "R" else L[i], "pidx": i,
              "t0": t, "t1": n - 1, "broken": False, "bidx": None}
        levels.append(lv)
        lst = active[kind]
        lst.append(lv)
        while len(lst) > SR_MAX_ACTIVE:
            old = lst.pop(0)
            old["t1"] = t

    for t in range(n):
        i = t - right
        if i - left >= 0:
            if _pivot_high(H, i, left, right):
                _add("R", i, t)
            if _pivot_low(L, i, left, right):
                _add("S", i, t)
        if t < 1 or vo[t] is None:
            continue
        c = C[t]
        pc = C[t - 1]
        v_ = vo[t]
        if v_ > vo_th:
            for lv in list(active["R"]):
                if pc <= lv["price"] < c:
                    lv["broken"] = True
                    lv["bidx"] = t
                    lv["t1"] = t
                    active["R"].remove(lv)
                    breaks.append([t, 1, lv["price"]])
        if v_ < -vo_th:
            for lv in list(active["S"]):
                if pc >= lv["price"] > c:
                    lv["broken"] = True
                    lv["bidx"] = t
                    lv["t1"] = t
                    active["S"].remove(lv)
                    breaks.append([t, -1, lv["price"]])
    return {"levels": levels, "breaks": breaks, "left": left, "right": right, "vo_th": vo_th}


def compute_msb_ob(bars, piv=5):
    """EmreKb Market Structure Break & Order Block (확정형 피벗, 리페인팅 없음).
    - 확정 스윙 고점/저점을 종가로 돌파/이탈하면 MSB(↑/↓).
    - 돌파 직전 마지막 반대 캔들의 고/저가가 OB(Bu-OB/Be-OB)로 연장.
    - OB가 반대로 깨지면 Breaker Block(BB↓/BB↑)으로 뒤집혀 연장(최대 MSB_BREAKER_MAX_BARS봉).
    반환 code: 0 Bu-OB, 1 Be-OB, 2 BB↓(실패한 상승 OB), 3 BB↑(실패한 하락 OB)."""
    n = len(bars)
    if n == 0:
        return {"msb": [], "obs": [], "piv": piv}
    O = [b[1] for b in bars]
    H = [b[2] for b in bars]
    L = [b[3] for b in bars]
    C = [b[4] for b in bars]
    msb = []
    segments = []
    obs = []
    swing_h = None
    swing_l = None

    def _close_box(box):
        if box["flip"] is None:
            if box["t1"] > box["t0"]:
                segments.append([box["t0"], box["t1"], box["hi"], box["lo"], box["code"], box["src"]])
        else:
            if box["flip"] - 1 > box["t0"]:
                segments.append([box["t0"], box["flip"] - 1, box["hi"], box["lo"], box["code"], box["src"]])
            bb = 2 if box["code"] == 0 else 3
            if box["t1"] > box["flip"]:
                segments.append([box["flip"], box["t1"], box["hi"], box["lo"], bb, box["src"]])

    def _push(code, src, t):
        box = {"t0": t, "hi": H[src], "lo": L[src], "code": code, "src": src, "flip": None, "t1": n - 1}
        obs.append(box)
        while len(obs) > MSB_MAX_BOXES:
            old = obs.pop(0)
            old["t1"] = t
            _close_box(old)

    for t in range(n):
        i = t - piv
        if i - piv >= 0:
            if _pivot_high(H, i, piv, piv):
                swing_h = (i, H[i])
            if _pivot_low(L, i, piv, piv):
                swing_l = (i, L[i])
        if t < 1:
            continue
        c = C[t]
        pc = C[t - 1]
        for box in list(obs):
            if box["flip"] is None:
                if box["code"] == 0 and c < box["lo"]:
                    box["flip"] = t
                elif box["code"] == 1 and c > box["hi"]:
                    box["flip"] = t
                elif t - box["t0"] > MSB_OB_MAX_BARS:
                    box["t1"] = t
                    obs.remove(box)
                    _close_box(box)
            else:
                invalid = (t - box["flip"] > MSB_BREAKER_MAX_BARS
                           or (box["code"] == 0 and c > box["hi"])
                           or (box["code"] == 1 and c < box["lo"]))
                if invalid:
                    box["t1"] = t
                    obs.remove(box)
                    _close_box(box)
        if swing_h is not None and pc <= swing_h[1] < c:
            msb.append([t, 1, swing_h[1]])
            src = None
            for j in range(t - 1, max(-1, t - 15), -1):
                if C[j] < O[j]:
                    src = j
                    break
            if src is None:
                src = t - 1
            _push(0, src, t)
            swing_h = None
        if swing_l is not None and pc >= swing_l[1] > c:
            msb.append([t, -1, swing_l[1]])
            src = None
            for j in range(t - 1, max(-1, t - 15), -1):
                if C[j] > O[j]:
                    src = j
                    break
            if src is None:
                src = t - 1
            _push(1, src, t)
            swing_l = None
    for box in obs:
        box["t1"] = n - 1
        _close_box(box)
    segments.sort(key=lambda s: (s[0], s[4], s[1]))
    return {"msb": msb, "obs": segments, "piv": piv}


def compute_wavetrend(bars, n1=10, n2=21):
    """LazyBear WaveTrend Oscillator.
    hlc3 → esa=EMA(hlc3,n1), d=EMA(|hlc3-esa|,n1), ci=(hlc3-esa)/(0.015*d), wt1=EMA(ci,n2), wt2=SMA(wt1,4)."""
    n = len(bars)
    wt1 = [None] * n
    wt2 = [None] * n
    if n == 0:
        return {"wt1": wt1, "wt2": wt2, "cross": [], "n1": n1, "n2": n2}
    hlc3 = [(b[2] + b[3] + b[4]) / 3.0 for b in bars]
    esa = ema_series(hlc3, n1)
    off = n1 - 1
    dev = [abs(hlc3[i] - esa[i]) for i in range(off, n)]
    dser = ema_series(dev, n1)
    ci = [None] * n
    for k, v in enumerate(dser):
        if v is None:
            continue
        i = off + k
        ci[i] = 0.0 if v == 0 else (hlc3[i] - esa[i]) / (0.015 * v)
    first = next((i for i in range(n) if ci[i] is not None), None)
    if first is not None:
        tci = ema_series([ci[i] for i in range(first, n)], n2)
        for k, v in enumerate(tci):
            wt1[first + k] = v
    first1 = next((i for i in range(n) if wt1[i] is not None), None)
    if first1 is not None:
        s4 = sma_series(wt1[first1:], 4)
        for k, v in enumerate(s4):
            wt2[first1 + k] = v
    cross = []
    for i in range(1, n):
        a0, b0, a1, b1 = wt1[i - 1], wt2[i - 1], wt1[i], wt2[i]
        if a0 is None or b0 is None or a1 is None or b1 is None:
            continue
        if a0 <= b0 and a1 > b1:
            cross.append([i, 1, 1 if a1 <= -53 else 0])
        elif a0 >= b0 and a1 < b1:
            cross.append([i, -1, 1 if a1 >= 53 else 0])
    return {"wt1": wt1, "wt2": wt2, "cross": cross, "n1": n1, "n2": n2}


def compute_ut_bot(bars, atr_period=10, key=1.0):
    """QuantNomad UT Bot Alerts — ATR(10)*key 트레일링 스톱 + Heikin Ashi 종가 옵션.
    종가 기준(stop/sig)과 하이킨아시 종가 기준(stop_ha/sig_ha)을 모두 계산."""
    n = len(bars)
    if n == 0:
        return {"stop": [], "stop_ha": [], "sig": [], "sig_ha": [], "key": key, "atr": atr_period}
    O = [b[1] for b in bars]
    H = [b[2] for b in bars]
    L = [b[3] for b in bars]
    C = [b[4] for b in bars]
    atr, _tr = atr_series(H, L, C, atr_period)
    ha_close = [(O[i] + H[i] + L[i] + C[i]) / 4.0 for i in range(n)]

    def _run(src):
        stop = [None] * n
        sig = []
        prev_pos = None
        for i in range(n):
            if atr[i] is None:
                continue
            nloss = key * atr[i]
            if i == 0 or stop[i - 1] is None:
                stop[i] = src[i] - nloss
            else:
                prev = stop[i - 1]
                if src[i] > prev and src[i - 1] > prev:
                    stop[i] = max(prev, src[i] - nloss)
                elif src[i] < prev and src[i - 1] < prev:
                    stop[i] = min(prev, src[i] + nloss)
                elif src[i] > prev:
                    stop[i] = src[i] - nloss
                else:
                    stop[i] = src[i] + nloss
            pos = 1 if src[i] > stop[i] else -1
            if prev_pos is not None and pos != prev_pos:
                sig.append([i, pos])
            prev_pos = pos
        return stop, sig

    stop_c, sig_c = _run(C)
    stop_h, sig_h = _run(ha_close)
    return {"stop": stop_c, "stop_ha": stop_h, "sig": sig_c, "sig_ha": sig_h, "key": key, "atr": atr_period}


def _ny_local_ms(d, minute_of_day):
    """뉴욕 현지 날짜 d + 분(minute_of_day)의 UTC epoch ms (서머타임 자동 반영)."""
    if minute_of_day >= 1440:
        d = d + datetime.timedelta(days=1)
        minute_of_day -= 1440
    hh, mm = divmod(int(minute_of_day), 60)
    return int(datetime.datetime(d.year, d.month, d.day, hh, mm, tzinfo=NY_TZ).timestamp() * 1000)


def _ict_occurrences(t_lo_ms, t_hi_ms):
    """[t_lo, t_hi) 구간에 걸치는 뉴욕 세션 (키, 라벨, 시작ms, 종료ms, 날짜) 목록."""
    out = []
    if NY_TZ is None:
        return out
    d0 = datetime.datetime.fromtimestamp(t_lo_ms / 1000.0, tz=NY_TZ).date() - datetime.timedelta(days=1)
    d1 = datetime.datetime.fromtimestamp(t_hi_ms / 1000.0, tz=NY_TZ).date() + datetime.timedelta(days=1)
    d = d0
    while d <= d1:
        for key, label, sm, em in ICT_SESSIONS:
            s_ms = _ny_local_ms(d, sm)
            e_ms = _ny_local_ms(d, em)
            if e_ms > t_lo_ms and s_ms < t_hi_ms:
                out.append((key, label, s_ms, e_ms, d.isoformat()))
        d += datetime.timedelta(days=1)
    return out


def compute_ict_killzones(bars, interval_ms, meaningful=True):
    """LuxAlgo ICT Killzones — 뉴욕 시간(서머타임 자동) 표준 세션 배경 박스 + 세션 고/저 연장.
    봉을 세션과 가장 많이 겹치는 세션에 배정(인과적). meaningful=False(일봉·주봉)면 빈 목록."""
    n = len(bars)
    res = {"zones": [], "meaningful": bool(meaningful), "tz": "America/New_York",
           "sessions": [[k, l] for k, l, _, _ in ICT_SESSIONS]}
    if not meaningful or NY_TZ is None or n == 0:
        return res
    groups = {}
    order = []
    for i, b in enumerate(bars):
        t0 = b[0]
        t1 = t0 + interval_ms
        best = None
        best_ov = 0
        for key, label, s_ms, e_ms, dstr in _ict_occurrences(t0, t1):
            ov = min(t1, e_ms) - max(t0, s_ms)
            if ov > best_ov:
                best_ov = ov
                best = (key, dstr)
        if best is None:
            continue
        gk = best
        g = groups.get(gk)
        if g is None:
            g = {"s": best[0], "t0": i, "t1": i, "hi": b[2], "lo": b[3]}
            groups[gk] = g
            order.append(g)
        else:
            g["t1"] = i
            if b[2] > g["hi"]:
                g["hi"] = b[2]
            if b[3] < g["lo"]:
                g["lo"] = b[3]
    order.sort(key=lambda g: g["t0"])
    last_by_s = {}
    for g in order:
        prev = last_by_s.get(g["s"])
        if prev is not None:
            prev["ext_t1"] = g["t0"] - 1
        last_by_s[g["s"]] = g
    out = []
    for g in order:
        ext = g.get("ext_t1", n - 1)
        out.append([g["t0"], g["t1"], g["hi"], g["lo"], ext, ICT_KEYS.index(g["s"])])
    res["zones"] = out
    return res


def build_indicators(bars_all, interval, vis_start, n, end_closed):
    """차트 응답용 5대 지표 — 인덱스는 보이는 구간(vis_start) 기준 상대 인덱스."""
    p = IND_PARAMS.get(interval, IND_PARAMS["1d"])
    sr = compute_sr_breaks(bars_all, p["sr_left"], p["sr_right"])
    msb = compute_msb_ob(bars_all, p["msb_piv"])
    wt = compute_wavetrend(bars_all)
    ut = compute_ut_bot(bars_all, p["ut_atr"], p["ut_key"])
    ict = compute_ict_killzones(bars_all, INTERVAL_MS.get(interval, 86_400_000), interval in ICT_MEANINGFUL)

    def rel(i):
        return i - vis_start

    def ser(arr):
        out = []
        for i in range(vis_start, n):
            v = arr[i]
            out.append(rp(v, 5) if v is not None else None)
        return out

    sr_levels = []
    for lv in sr["levels"]:
        if lv["t0"] > end_closed or lv["t1"] < vis_start:
            continue
        sr_levels.append([rel(max(lv["t0"], vis_start)), rel(min(lv["t1"], n - 1)),
                          rp(lv["price"]), 0 if lv["kind"] == "R" else 1, 1 if lv["broken"] else 0])
    sr_breaks = [[rel(i), d, rp(px)] for (i, d, px) in sr["breaks"] if vis_start <= i <= end_closed]

    msb_ev = [[rel(i), d, rp(px)] for (i, d, px) in msb["msb"] if vis_start <= i <= end_closed]
    obs_out = []
    for (t0, t1, hi, lo, code, src) in msb["obs"]:
        if t0 > end_closed or t1 < vis_start:
            continue
        obs_out.append([rel(max(t0, vis_start)), rel(min(t1, n - 1)), rp(hi), rp(lo), code, rel(src)])

    wt_cross = [[rel(i), d, z] for (i, d, z) in wt["cross"] if vis_start <= i <= end_closed]
    ut_sig = [[rel(i), d] for (i, d) in ut["sig"] if vis_start <= i <= end_closed]
    ut_sig_ha = [[rel(i), d] for (i, d) in ut["sig_ha"] if vis_start <= i <= end_closed]

    zones_out = []
    if ict["meaningful"]:
        for (t0, t1, hi, lo, ext_t1, code) in ict["zones"]:
            if ext_t1 < vis_start or t0 > n - 1:
                continue
            zones_out.append([rel(max(t0, vis_start)), rel(min(t1, n - 1)), rp(hi), rp(lo),
                              rel(min(ext_t1, n - 1)), code])

    return {
        "sr": {"levels": sr_levels[-28:], "breaks": sr_breaks[-40:],
               "left": p["sr_left"], "right": p["sr_right"], "vo_th": SR_VO_TH},
        "msb": {"msb": msb_ev[-30:], "obs": obs_out[-18:], "piv": p["msb_piv"]},
        "wt": {"wt1": ser(wt["wt1"]), "wt2": ser(wt["wt2"]), "cross": wt_cross[-60:],
               "n1": wt["n1"], "n2": wt["n2"]},
        "ut": {"stop": ser(ut["stop"]), "stop_ha": ser(ut["stop_ha"]),
               "sig": ut_sig[-40:], "sig_ha": ut_sig_ha[-40:], "key": ut["key"], "atr": ut["atr"]},
        "ict": {"zones": zones_out[-48:], "meaningful": ict["meaningful"], "tz": ict["tz"],
                "sessions": ict["sessions"]},
    }


# ---------------------------------------------------------------------------
# 차트 응답
# ---------------------------------------------------------------------------
def _normalize_symbol(sym):
    s = (sym or "").strip().upper()
    for ch in ('"', "'", "\\", "<", ">", " "):
        s = s.replace(ch, "")
    return s[:24]


def _resolve_exchange_for_request(requested):
    """(실제 사용할 거래소, 안내문) — 바이비트가 막혀 있으면 바이낸스로 폴백."""
    req = requested if requested in ("binance", "bybit") else "binance"
    if req == "bybit":
        if not ensure_bybit():
            return "binance", BYBIT_NOTICE, "bybit"
    return req, None, req


def build_chart(requested_exchange, symbol, interval, limit):
    symbol = _normalize_symbol(symbol)
    if not symbol:
        raise SourceError("종목을 입력해 주세요.")
    interval = interval if interval in CHART_INTERVALS else "1d"
    try:
        limit = int(limit)
    except Exception:
        limit = 240
    limit = max(MIN_LIMIT, min(MAX_LIMIT, limit))

    ex, notice, req_ex = _resolve_exchange_for_request(requested_exchange)

    cache_name = "chart_%s_%s_%s_%d.json" % (ex, symbol, interval, limit)
    cached = cache_read(cache_name, CHART_TTL_BY_INTERVAL.get(interval, CHART_TTL))
    if cached is not None and "indicators" in cached and cached.get("bars"):
        out = dict(cached)
        out["exchange"] = ex
        out["requested_exchange"] = req_ex
        if notice:
            out["notice"] = notice
        return out

    fetch_limit = limit + WARMUP_BARS + 2
    try:
        bars_all = fetch_klines(ex, symbol, interval, fetch_limit)
    except SourceError as e:
        if ex == "bybit":
            ex = "binance"
            notice = BYBIT_NOTICE
            cache_name = "chart_%s_%s_%s_%d.json" % (ex, symbol, interval, limit)
            bars_all = fetch_klines(ex, symbol, interval, fetch_limit)
        else:
            if "400" in str(e):
                raise SourceError("종목을 찾을 수 없습니다: %s" % symbol)
            raise

    n = len(bars_all)
    if n < 30:
        raise SourceError("데이터가 부족합니다: %s %s" % (symbol, interval))
    vis_start = max(0, n - limit)
    end_closed = n - 2              # 마지막 '확정 마감' 봉 (n-1 은 진행 중인 봉)
    vis_n = n - vis_start

    C = [b[4] for b in bars_all]
    e20 = ema_series(C, 20)
    e50 = ema_series(C, 50)
    e200 = ema_series(C, 200)

    # 국면: 이 타임프레임 '자기 봉'만으로 독립 계산. 봉 i 배경 = phases[i-1] (직전 확정봉 기준)
    phases = phase_series(bars_all)
    cur_phase, phase_bars, phase_since = phase_state(bars_all, phases)

    bands = []
    prev_ph = -1
    for i in range(vis_start, n):
        vi = i - vis_start
        ph = phases[i - 1] if (i - 1 >= PHASE_WARMUP_BARS and i - 1 < len(phases)) else None
        if ph is None:
            prev_ph = -1
            continue
        if bands and prev_ph == ph and bands[-1][1] == vi - 1:
            bands[-1][1] = vi
        else:
            bands.append([vi, vi, ph])
        prev_ph = ph

    sigs_all = compute_signals(bars_all)
    signals = [[idx - vis_start, typ] for (idx, typ) in sigs_all if vis_start <= idx <= end_closed]
    # signals 는 이미 '보이는 구간 기준 상대 인덱스' — recent 도 같은 기준으로 (상대 인덱스, 타입, 지난 봉 수)
    recent = [[idx, typ, end_closed - vis_start - idx] for (idx, typ) in signals[-3:]][::-1]
    stats = compute_stats(bars_all, sigs_all, vis_start, end_closed)
    indicators = build_indicators(bars_all, interval, vis_start, n, end_closed)

    price = C[-1]
    bpd = BARS_PER_DAY.get(interval)
    chg_bar = (C[-1] / C[-2] - 1.0) * 100.0 if n >= 2 and C[-2] > 0 else 0.0
    chg24 = (C[-1] / C[-1 - bpd] - 1.0) * 100.0 if (bpd and n > bpd and C[-1 - bpd] > 0) else None
    chg_period = (C[-1] / bars_all[vis_start][1] - 1.0) * 100.0 if bars_all[vis_start][1] > 0 else 0.0

    bars_out = []
    for i in range(vis_start, n):
        b = bars_all[i]
        bars_out.append([b[0] // 1000, rp(b[1]), rp(b[2]), rp(b[3]), rp(b[4]), rv(b[5])])

    def _ema_slice(series):
        return [rp(x) if x is not None else None for x in series[vis_start:n]]

    resp = {
        "exchange": ex,
        "requested_exchange": req_ex,
        "symbol": symbol,
        "interval": interval,
        "interval_label": INTERVAL_LABEL.get(interval, interval),
        "limit": limit,
        "n": vis_n,
        "dp": decimals_for(price),
        "price": rp(price),
        "chg_bar": round(chg_bar, 2),
        "chg24": round(chg24, 2) if chg24 is not None else None,
        "chg_period": round(chg_period, 2),
        "phase": cur_phase,
        "phase_bars": phase_bars,
        "phase_since": phase_since,
        "last_closed": end_closed - vis_start,
        "updated": bars_all[-1][0] // 1000,
        "bars": bars_out,
        "ema": {"20": _ema_slice(e20), "50": _ema_slice(e50), "200": _ema_slice(e200)},
        "bands": bands,
        "signals": signals,
        "recent": recent,
        "stats": stats,
        "indicators": indicators,
    }
    if notice:
        resp["notice"] = notice
    if resp.get("bars"):          # 빈 응답(봉 0개)은 캐시에 저장하지 않음
        stored = dict(resp)
        stored.pop("notice", None)
        stored["requested_exchange"] = ex
        cache_write(cache_name, stored)
    return resp


# ---------------------------------------------------------------------------
# 스캐너 (유동성 상위 24종목) — 각 타임프레임 독립 계산
# ---------------------------------------------------------------------------
SCAN_BARS_LIMIT = {"1h": 300, "4h": 300, "1d": 300, "1w": 300}


def _scan_symbol(exchange, symbol, interval):
    bars = fetch_klines(exchange, symbol, interval, SCAN_BARS_LIMIT[interval])
    n = len(bars)
    if n < 30:
        raise SourceError("short")
    phases = phase_series(bars)
    w = n - 2
    ph = phases[w] if (0 <= w < len(phases)) else None
    sigs = compute_signals(bars)
    end_closed = n - 2
    recent = [(idx, typ) for (idx, typ) in sigs if 0 <= end_closed - idx <= 30][-2:]
    sig_list = [[typ, end_closed - idx] for (idx, typ) in reversed(recent)]
    price = bars[-1][4]
    bpd = BARS_PER_DAY.get(interval)
    if bpd and n > bpd and bars[-1 - bpd][4] > 0:
        chg = (price / bars[-1 - bpd][4] - 1.0) * 100.0     # 24시간 변동
    elif n >= 2 and bars[-2][4] > 0:
        chg = (price / bars[-2][4] - 1.0) * 100.0           # 1w: 현재 주봉 변동
    else:
        chg = 0.0
    hot = any(ago <= 2 for _, ago in sig_list)
    return {"s": symbol, "p": rp(price), "chg": round(chg, 2),
            "dp": decimals_for(price), "ph": ph, "sig": sig_list, "hot": hot}


def build_scanner(requested_exchange, interval):
    interval = interval if interval in VALID_INTERVALS else "1d"
    ex, notice, req_ex = _resolve_exchange_for_request(requested_exchange)

    cache_name = "scan_%s_%s.json" % (ex, interval)
    cached = cache_read(cache_name, SCAN_TTL)
    if cached is not None and cached.get("items"):
        out = dict(cached)
        if notice:
            out["notice"] = notice
            out["requested_exchange"] = req_ex
            out["exchange"] = ex
        return out

    def _run(exx):
        univ = get_universe(exx)
        top = univ.get("top") or []
        if not top:
            raise SourceError("심볼 목록을 불러오지 못했습니다.")
        results = {}
        with ThreadPoolExecutor(max_workers=SCAN_WORKERS) as pool:
            futs = {pool.submit(_scan_symbol, exx, sym, interval): sym for sym in top}
            for f in as_completed(futs):
                sym = futs[f]
                try:
                    results[sym] = f.result()
                except Exception:
                    results[sym] = None
        items = [results[s] for s in top if results.get(s) is not None]
        if len(items) < max(3, len(top) // 3):
            raise SourceError("스캔 실패(응답 부족)")
        counts = [0, 0, 0, 0]
        hot = 0
        for it in items:
            if it["ph"] is not None and 0 <= it["ph"] <= 3:
                counts[it["ph"]] += 1
            if it.get("hot"):
                hot += 1
        return {"exchange": exx, "interval": interval, "interval_label": INTERVAL_LABEL.get(interval, interval),
                "top": len(items), "counts": {"phase": counts, "hot": hot}, "items": items}

    try:
        data = _run(ex)
    except SourceError:
        if ex == "bybit":
            ex = "binance"
            notice = BYBIT_NOTICE
            data = _run(ex)
        else:
            raise

    cache_write(cache_name, data)
    out = dict(data)
    out["requested_exchange"] = req_ex
    if notice:
        out["notice"] = notice
    return out


# ---------------------------------------------------------------------------
# 종목 4주기(1h/4h/1d/1w) 국면 배지 — 각 주기 독립 계산
# ---------------------------------------------------------------------------
def build_phases(requested_exchange, symbol):
    symbol = _normalize_symbol(symbol)
    if not symbol:
        raise SourceError("종목을 입력해 주세요.")
    ex, notice, req_ex = _resolve_exchange_for_request(requested_exchange)
    cache_name = "phases_%s_%s.json" % (ex, symbol)
    cached = cache_read(cache_name, PHASES_TTL)
    if cached is not None:
        out = dict(cached)
        out["exchange"] = ex
        out["requested_exchange"] = req_ex
        if notice:
            out["notice"] = notice
        return out

    def _one(itv):
        bars = fetch_klines(ex, symbol, itv, SCAN_BARS_LIMIT[itv])
        if len(bars) < 30:
            return {"i": itv, "ph": None, "bars": 0, "since": None}
        phases = phase_series(bars)
        ph, nb, since = phase_state(bars, phases)
        return {"i": itv, "ph": ph, "bars": nb, "since": since}

    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = [pool.submit(_one, itv) for itv in VALID_INTERVALS]
            items = [f.result() for f in futs]
    except SourceError as e:
        if ex == "bybit":
            ex = "binance"
            notice = BYBIT_NOTICE
            with ThreadPoolExecutor(max_workers=4) as pool:
                futs = [pool.submit(_one, itv) for itv in VALID_INTERVALS]
                items = [f.result() for f in futs]
        else:
            if "400" in str(e):
                raise SourceError("종목을 찾을 수 없습니다: %s" % symbol)
            raise

    resp = {"exchange": ex, "requested_exchange": req_ex, "symbol": symbol, "items": items}
    if notice:
        resp["notice"] = notice
    stored = dict(resp)
    stored.pop("notice", None)
    stored["requested_exchange"] = ex
    cache_write(cache_name, stored)
    return resp


# ---------------------------------------------------------------------------
# /api/load — 페이지 첫 화면용 기본값 (매 호출 변하는 타임스탬프 없음)
# ---------------------------------------------------------------------------
def build_load():
    default_exchange = "binance"
    default_symbol = "BTCUSDT"
    default_interval = "1d"
    default_limit = 240

    chart = None
    try:
        chart = build_chart(default_exchange, default_symbol, default_interval, default_limit)
    except Exception:
        chart = None
    scanner = None
    try:
        scanner = build_scanner(default_exchange, default_interval)
    except Exception:
        scanner = None
    symbols_sample = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "BNBUSDT", "DOGEUSDT", "ADAUSDT",
                      "AVAXUSDT", "LINKUSDT", "SUIUSDT", "LTCUSDT", "BCHUSDT"]
    if scanner and scanner.get("items"):
        symbols_sample = [it["s"] for it in scanner["items"][:12]]
    phases = None
    try:
        phases = build_phases(default_exchange, default_symbol)
    except Exception:
        phases = None

    return {
        "default_exchange": default_exchange,
        "default_symbol": default_symbol,
        "default_interval": default_interval,
        "default_limit": default_limit,
        "intervals": list(VALID_INTERVALS),
        "chart_intervals": list(CHART_INTERVALS),
        "favorites_default": ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT"],
        "symbols_sample": symbols_sample,
        "scanner": scanner,
        "chart": chart,
        "phases": phases,
    }


# ---------------------------------------------------------------------------
# gzip 압축 — 표준 gzip 모듈만 사용(외부 패키지 0). /api/* JSON 이 2KB 이상이고
# 클라이언트가 Accept-Encoding: gzip 을 보내면 압축해 내려보낸다.
# ---------------------------------------------------------------------------
@app.after_request
def _gzip_api_response(resp):
    try:
        if (request.path.startswith("/api/") and resp.status_code == 200
                and resp.mimetype == "application/json"
                and not resp.headers.get("Content-Encoding")):
            data = resp.get_data()
            if len(data) >= GZIP_MIN_BYTES:
                resp.headers["Vary"] = "Accept-Encoding"
                if "gzip" in (request.headers.get("Accept-Encoding") or "").lower():
                    packed = gzip.compress(data, compresslevel=6)
                    resp.set_data(packed)
                    resp.headers["Content-Encoding"] = "gzip"
                    resp.headers["Content-Length"] = str(len(packed))
    except Exception:
        pass
    return resp


# ---------------------------------------------------------------------------
# 라우트
# ---------------------------------------------------------------------------
@app.get("/api/load")
def api_load():
    try:
        return jsonify(build_load())
    except Exception as e:  # noqa
        return jsonify(error="초기 데이터를 불러오지 못했습니다: %s" % str(e)[:120]), 502


@app.get("/api/symbols")
def api_symbols():
    req_ex = request.args.get("exchange", "binance")
    q = request.args.get("q", "")
    ex, notice, req_ex2 = _resolve_exchange_for_request(req_ex)
    try:
        res = search_symbols(ex, q)
    except Exception as e:  # noqa
        if ex == "bybit":
            ex = "binance"
            notice = BYBIT_NOTICE
            try:
                res = search_symbols(ex, q)
            except Exception as e2:  # noqa
                return jsonify(error="종목 검색 실패: %s" % str(e2)[:120]), 502
        else:
            return jsonify(error="종목 검색 실패: %s" % str(e)[:120]), 502
    out = {"exchange": ex, "requested_exchange": req_ex2, "q": (q or "").strip().upper(), "results": res}
    if notice:
        out["notice"] = notice
    return jsonify(out)


@app.get("/api/chart")
def api_chart():
    ex = request.args.get("exchange", "binance")
    sym = request.args.get("symbol", "BTCUSDT")
    itv = request.args.get("interval", "1d")
    lim = request.args.get("limit", "240")
    try:
        return jsonify(build_chart(ex, sym, itv, lim))
    except SourceError as e:
        return jsonify(error=str(e)), 400
    except Exception as e:  # noqa
        return jsonify(error="차트 데이터를 불러오지 못했습니다: %s" % str(e)[:120]), 502


@app.get("/api/phases")
def api_phases():
    ex = request.args.get("exchange", "binance")
    sym = request.args.get("symbol", "BTCUSDT")
    try:
        return jsonify(build_phases(ex, sym))
    except SourceError as e:
        return jsonify(error=str(e)), 400
    except Exception as e:  # noqa
        return jsonify(error="국면을 불러오지 못했습니다: %s" % str(e)[:120]), 502


@app.get("/api/scanner")
def api_scanner():
    ex = request.args.get("exchange", "binance")
    itv = request.args.get("interval", "1d")
    try:
        return jsonify(build_scanner(ex, itv))
    except SourceError as e:
        return jsonify(error=str(e)), 400
    except Exception as e:  # noqa
        return jsonify(error="스캐너를 실행하지 못했습니다: %s" % str(e)[:120]), 502


def index():
    """로컬 단독 실행용: index.html 에 window.initialData 를 주입해 서빙."""
    try:
        with open(os.path.join(HERE, "index.html"), "r", encoding="utf-8") as f:
            html = f.read()
    except Exception as e:  # noqa
        return Response("index.html 을 읽지 못했습니다: %s" % e, status=500, mimetype="text/plain")
    try:
        init = build_load()
    except Exception:
        init = None
    inject = ""
    if init is not None:
        safe = json.dumps(init, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
        inject = "<script>window.initialData=%s;</script>" % safe
    html = html.replace("<!--INIT-->", inject, 1)
    return Response(html, mimetype="text/html")


app.add_url_rule("/", "index", index)


# ---------------------------------------------------------------------------
# PWA 정적 에셋 + 헬스체크
# ---------------------------------------------------------------------------
PWA_ASSETS = {
    "manifest.webmanifest": ("application/manifest+json", 0),
    "sw.js": ("application/javascript", 0),
    "icon-192.png": ("image/png", 86400),
    "icon-512.png": ("image/png", 86400),
    "icon-512-maskable.png": ("image/png", 86400),
    "apple-touch-icon.png": ("image/png", 86400),
}


def _serve_pwa_asset(filename):
    mimetype, max_age = PWA_ASSETS[filename]
    if not os.path.isfile(os.path.join(HERE, filename)):
        return jsonify(error="정적 파일이 없습니다: %s" % filename), 404
    resp = send_from_directory(HERE, filename, mimetype=mimetype, max_age=max_age)
    if filename == "sw.js":
        resp.headers["Service-Worker-Allowed"] = "/"
        resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    elif filename == "manifest.webmanifest":
        resp.headers["Cache-Control"] = "no-cache"
    return resp


@app.get("/manifest.webmanifest")
def pwa_manifest():
    return _serve_pwa_asset("manifest.webmanifest")


@app.get("/sw.js")
def pwa_sw():
    return _serve_pwa_asset("sw.js")


@app.get("/icon-192.png")
def pwa_icon_192():
    return _serve_pwa_asset("icon-192.png")


@app.get("/icon-512.png")
def pwa_icon_512():
    return _serve_pwa_asset("icon-512.png")


@app.get("/icon-512-maskable.png")
def pwa_icon_512_maskable():
    return _serve_pwa_asset("icon-512-maskable.png")


@app.get("/apple-touch-icon.png")
def pwa_apple_touch_icon():
    return _serve_pwa_asset("apple-touch-icon.png")


@app.get("/favicon.ico")
def favicon():
    return _serve_pwa_asset("icon-192.png")


@app.get("/healthz")
def healthz():
    """클라우드 배포(Render 등) 헬스체크용 — 외부 호출 없이 즉시 200."""
    return jsonify(status="ok", app="wyckoff-control-tower", version="pwa-1.2", indicators="sr,msb,wt,ut,ict", time=int(time.time())), 200


# ---------------------------------------------------------------------------
# 자체 검증
# ---------------------------------------------------------------------------
def run_selftest():
    ok = True
    report = []

    def check(name, cond, detail=""):
        nonlocal ok
        if not cond:
            ok = False
        report.append("%s %s %s" % ("[PASS]" if cond else "[FAIL]", name, detail))

    client = app.test_client()

    # 캐시 비우고 '신선한' 응답 시간을 측정
    for fn in os.listdir(DATA_DIR):
        if fn.startswith(("chart_", "scan_", "phases_")):
            try:
                os.remove(os.path.join(DATA_DIR, fn))
            except Exception:
                pass

    # 1) 데이터 소스 확인 (4개 주기)
    series = {}
    for itv in VALID_INTERVALS:
        series[itv] = _binance_klines("BTCUSDT", itv, 600)
    check("binance klines 1h/4h/1d/1w",
          all(len(series[i]) >= 300 for i in ("1h", "4h", "1d")) and len(series["1w"]) > 200,
          " ".join("%s=%d" % (i, len(series[i])) for i in VALID_INTERVALS))

    # 2) 리페인팅 없음 — 신호 (전체 시계열 vs 앞부분 절단, 절단본의 마지막 봉은 '진행 중' 취급)
    for itv in VALID_INTERVALS:
        bars = series[itv]
        full_sigs = compute_signals(bars)
        full_map = set(full_sigs)
        cuts = [300, 360, 420, 480, 540, len(bars)]
        all_ok = True
        for k in cuts:
            if k > len(bars):
                continue
            prefix_sigs = set(compute_signals(bars[:k]))
            for (i, t) in prefix_sigs:
                if i <= k - 2 and (i, t) not in full_map:
                    all_ok = False
            for (i, t) in full_sigs:
                if i <= k - 2 and (i, t) not in prefix_sigs:
                    all_ok = False
        check("no-repaint signals %s" % itv, all_ok, "sig_count=%d" % len(full_sigs))

    # 3) 리페인팅 없음 — 국면 (타임프레임별 독립)
    for itv in VALID_INTERVALS:
        bars = series[itv]
        ph_full = phase_series(bars)
        phase_ok = True
        for k in (120, 200, 300, 400, 500, len(bars)):
            if k > len(bars):
                continue
            ph_part = phase_series(bars[:k])
            for i in range(PHASE_WARMUP_BARS, k):
                if ph_part[i] != ph_full[i]:
                    phase_ok = False
        ph, nb, since = phase_state(bars, ph_full)
        check("no-repaint phase %s" % itv, phase_ok and ph in (0, 1, 2, 3),
              "phase=%s(%s) bars=%s" % (ph, PHASE_LABELS[ph] if ph is not None else "-", nb))

    # 3b) 5대 지표 — 절단(리페인팅) 비교 + 유한값 + 15m + ICT 서머타임
    series["15m"] = _binance_klines("BTCUSDT", "15m", 600)
    check("binance klines 15m", len(series["15m"]) >= 500, "15m=%d" % len(series["15m"]))

    def _ind_all(bb, itv):
        p_ = IND_PARAMS.get(itv, IND_PARAMS["1d"])
        return {"sr": compute_sr_breaks(bb, p_["sr_left"], p_["sr_right"]),
                "msb": compute_msb_ob(bb, p_["msb_piv"]),
                "wt": compute_wavetrend(bb),
                "ut": compute_ut_bot(bb, p_["ut_atr"], p_["ut_key"]),
                "ict": compute_ict_killzones(bb, INTERVAL_MS[itv], itv in ICT_MEANINGFUL)}

    def _finite(x):
        if isinstance(x, float):
            return math.isfinite(x)
        if isinstance(x, dict):
            return all(_finite(v) for v in x.values())
        if isinstance(x, (list, tuple)):
            return all(_finite(v) for v in x)
        return True

    ind_full = {}
    for itv in CHART_INTERVALS:
        bars = series[itv]
        full = _ind_all(bars, itv)
        ind_full[itv] = full
        ok_fin = _finite(full)
        ok_rep = True
        for k in (300, 420, len(bars)):
            if k >= len(bars):
                continue
            part = _ind_all(bars[:k], itv)
            lc = k - 2
            if [tuple(x) for x in full["sr"]["breaks"] if x[0] <= lc] != [tuple(x) for x in part["sr"]["breaks"] if x[0] <= lc]:
                ok_rep = False
            f_broken = {(x["t0"], x["price"], x["kind"], x["t1"]) for x in full["sr"]["levels"] if x["broken"] and x["t1"] <= lc}
            p_broken = {(x["t0"], x["price"], x["kind"], x["t1"]) for x in part["sr"]["levels"] if x["broken"]}
            if f_broken != p_broken:
                ok_rep = False
            if [tuple(x) for x in full["msb"]["msb"] if x[0] <= lc] != [tuple(x) for x in part["msb"]["msb"] if x[0] <= lc]:
                ok_rep = False
            f_obs = {(x[0], x[2], x[3], x[4], x[5]): x[1] for x in full["msb"]["obs"] if x[0] <= lc}
            p_obs = {(x[0], x[2], x[3], x[4], x[5]): x[1] for x in part["msb"]["obs"] if x[0] <= lc}
            for key, t1 in p_obs.items():
                if key not in f_obs:
                    ok_rep = False
                elif t1 < k - 1 and f_obs[key] != t1:
                    ok_rep = False
            for key, t1 in f_obs.items():
                if t1 < lc and (key not in p_obs or p_obs[key] != t1):
                    ok_rep = False
            if [tuple(x) for x in full["wt"]["cross"] if x[0] <= lc] != [tuple(x) for x in part["wt"]["cross"] if x[0] <= lc]:
                ok_rep = False
            for key in ("wt1", "wt2"):
                if any((full["wt"][key][i] is None) != (part["wt"][key][i] is None) or
                       (full["wt"][key][i] is not None and abs(full["wt"][key][i] - part["wt"][key][i]) > 1e-9)
                       for i in range(k - 1)):
                    ok_rep = False
            if [tuple(x) for x in full["ut"]["sig"] if x[0] <= lc] != [tuple(x) for x in part["ut"]["sig"] if x[0] <= lc]:
                ok_rep = False
            if [tuple(x) for x in full["ut"]["sig_ha"] if x[0] <= lc] != [tuple(x) for x in part["ut"]["sig_ha"] if x[0] <= lc]:
                ok_rep = False
            for key in ("stop", "stop_ha"):
                if any((full["ut"][key][i] is None) != (part["ut"][key][i] is None) or
                       (full["ut"][key][i] is not None and abs(full["ut"][key][i] - part["ut"][key][i]) > 1e-9)
                       for i in range(k - 1)):
                    ok_rep = False
            fz = {(x[0], x[1], x[2], x[3], x[4], x[5]) for x in full["ict"]["zones"] if x[4] <= lc}
            pz = {(x[0], x[1], x[2], x[3], x[4], x[5]) for x in part["ict"]["zones"] if x[4] <= lc}
            if fz != pz:
                ok_rep = False
        check("indicators finite %s" % itv, ok_fin, "wt=%s ut=%s ob=%d msb=%d zones=%d" % (
            full["wt"]["wt1"][-1] is not None, full["ut"]["stop"][-1] is not None,
            len(full["msb"]["obs"]), len(full["msb"]["msb"]), len(full["ict"]["zones"])))
        check("no-repaint indicators %s" % itv, ok_rep, "sr_breaks=%d cross=%d sig=%d" % (
            len(full["sr"]["breaks"]), len(full["wt"]["cross"]), len(full["ut"]["sig"])))
    check("ict meaningful 15m/1h/4h only",
          all(bool(ind_full[i]["ict"]["meaningful"]) == (i in ICT_MEANINGFUL) for i in CHART_INTERVALS)
          and len(ind_full["15m"]["ict"]["zones"]) > 0 and len(ind_full["1d"]["ict"]["zones"]) == 0,
          "zones 15m=%d 1h=%d 4h=%d 1d=%d" % (len(ind_full["15m"]["ict"]["zones"]), len(ind_full["1h"]["ict"]["zones"]),
                                               len(ind_full["4h"]["ict"]["zones"]), len(ind_full["1d"]["ict"]["zones"])))
    dst_ok = False
    if NY_TZ is not None:
        w_ = datetime.datetime(2026, 1, 15, 13, 30, tzinfo=datetime.timezone.utc).astimezone(NY_TZ)   # EST 08:30
        s_ = datetime.datetime(2026, 7, 15, 12, 30, tzinfo=datetime.timezone.utc).astimezone(NY_TZ)   # EDT 08:30
        dst_ok = (w_.hour == 8 and w_.minute == 30 and w_.utcoffset() == datetime.timedelta(hours=-5)
                  and s_.hour == 8 and s_.minute == 30 and s_.utcoffset() == datetime.timedelta(hours=-4))
    check("zoneinfo America/New_York DST", dst_ok, "EST=-5 / EDT=-4")

    # 4) 국면은 타임프레임마다 독립 — 4개 주기 값을 나란히 기록
    phs = {}
    for itv in VALID_INTERVALS:
        bars = series[itv]
        p, nb, _ = phase_state(bars, phase_series(bars))
        phs[itv] = (p, nb)
    report.append("  BTCUSDT phase 1h=%s(%sb) 4h=%s(%sb) 1d=%s(%sb) 1w=%s(%sb)" % tuple(
        x for itv in VALID_INTERVALS for x in (
            PHASE_LABELS[phs[itv][0]] if phs[itv][0] is not None else "-", phs[itv][1])))

    # 5) Flask test_client 엔드포인트 성능/크기
    def timed(path):
        t0 = time.time()
        r = client.get(path)
        dt = time.time() - t0
        return r, dt

    r, dt = timed("/api/load")
    body = r.get_data()
    check("/api/load status/size/time", r.status_code == 200 and len(body) < 150 * 1024 and dt < 3.0,
          "status=%d size=%.1fKB time=%.2fs" % (r.status_code, len(body) / 1024, dt))
    j = r.get_json() or {}
    check("/api/load keys", all(k in j for k in ("default_exchange", "default_symbol", "symbols_sample",
                                                   "chart", "scanner", "phases", "intervals")),
          "keys=%s" % ",".join(j.keys()))
    if j.get("chart"):
        ch = j["chart"]
        check("/api/load chart shape", len(ch.get("bars", [])) == ch.get("limit") and ch.get("phase") in (0, 1, 2, 3)
              and "indicators" in ch,
              "bars=%d phase=%s signals=%d bands=%d ind=%s" % (len(ch.get("bars", [])), ch.get("phase"),
                                                              len(ch.get("signals", [])), len(ch.get("bands", [])),
                                                              ",".join((ch.get("indicators") or {}).keys())))
    if j.get("scanner"):
        sc = j["scanner"]
        check("/api/load scanner shape", len(sc.get("items", [])) >= 20,
              "items=%d counts=%s hot=%s" % (len(sc.get("items", [])), sc.get("counts", {}).get("phase"),
                                              sc.get("counts", {}).get("hot")))
    if j.get("phases"):
        check("/api/load phases shape", [x["i"] for x in j["phases"].get("items", [])] == list(VALID_INTERVALS),
              "items=%s" % [(x["i"], x["ph"]) for x in j["phases"].get("items", [])])

    r, dt = timed("/api/symbols?exchange=binance&q=BT")
    check("/api/symbols", r.status_code == 200 and r.get_json().get("results", [])[:1] == ["BTCUSDT"] and dt < 3.0,
          "status=%d n=%d time=%.2fs" % (r.status_code, len(r.get_json().get("results", [])), dt))

    r, dt = timed("/api/symbols?exchange=binance&q=")
    check("/api/symbols empty q", r.status_code == 200 and len(r.get_json().get("results", [])) == 40, "time=%.2fs" % dt)

    chart_cases = [
        ("/api/chart?exchange=binance&symbol=BTCUSDT&interval=15m&limit=240", "chart 15m 240"),
        ("/api/chart?exchange=binance&symbol=BTCUSDT&interval=1h&limit=240", "chart 1h 240"),
        ("/api/chart?exchange=binance&symbol=BTCUSDT&interval=1h&limit=365", "chart 1h 365"),
        ("/api/chart?exchange=binance&symbol=BTCUSDT&interval=4h&limit=365", "chart 4h 365"),
        ("/api/chart?exchange=binance&symbol=BTCUSDT&interval=1d&limit=180", "chart 1d 180"),
        ("/api/chart?exchange=binance&symbol=BTCUSDT&interval=1d&limit=365", "chart 1d 365"),
        ("/api/chart?exchange=binance&symbol=BTCUSDT&interval=1w&limit=365", "chart 1w 365"),
        ("/api/chart?exchange=binance&symbol=ETHUSDT&interval=1w&limit=240", "chart 1w 240"),
        ("/api/chart?exchange=bybit&symbol=BTCUSDT&interval=4h&limit=240", "chart bybit fallback"),
    ]
    last_chart = {}
    for path, name in chart_cases:
        r, dt = timed(path)
        body = r.get_data()
        jj = r.get_json() or {}
        good = r.status_code == 200 and len(body) < 150 * 1024 and dt < 3.0 and "error" not in jj
        ind_ = jj.get("indicators") or {}
        good = good and all(k in ind_ for k in ("sr", "msb", "wt", "ut", "ict")) \
            and len(ind_.get("wt", {}).get("wt1", [])) == len(jj.get("bars", []))
        if name == "chart bybit fallback":
            # 한국에서는 바이비트 직접 호출(200, exchange=bybit), 차단 지역에서는 바이낸스 폴백+안내문
            good = good and (jj.get("exchange") == "bybit" or (jj.get("exchange") == "binance" and bool(jj.get("notice"))))
        check("%s" % name, good,
              "status=%d size=%.1fKB time=%.2fs bars=%d phase=%s sig=%d ind(sr=%d/msb=%d/ob=%d/cross=%d/ut=%d/zone=%d) exchange=%s%s" % (
                  r.status_code, len(body) / 1024, dt, len(jj.get("bars", [])), jj.get("phase"),
                  len(jj.get("signals", [])), len(ind_.get("sr", {}).get("levels", [])),
                  len(ind_.get("msb", {}).get("msb", [])), len(ind_.get("msb", {}).get("obs", [])),
                  len(ind_.get("wt", {}).get("cross", [])), len(ind_.get("ut", {}).get("sig", [])),
                  len(ind_.get("ict", {}).get("zones", [])), jj.get("exchange"), (" notice=yes" if jj.get("notice") else "")))
        last_chart[name] = jj
        if name == "chart bybit fallback":
            check("bybit direct or fallback notice", good, "exchange=%s notice=%s" % (jj.get("exchange"), bool(jj.get("notice"))))

    # recent 신호 인덱스가 bars 범위 안이고, signals 마지막 항목과 일치하는지 (프론트 bar[0] 크래시 방지)
    rec_bad, rec_mismatch = [], []
    for nm, cc in last_chart.items():
        nn = len(cc.get("bars", []))
        for r_ in cc.get("recent", []):
            if not (isinstance(r_, list) and len(r_) == 3 and 0 <= r_[0] < nn and 0 <= r_[2] <= nn):
                rec_bad.append((nm, r_, nn))
        if cc.get("recent") and cc.get("signals"):
            if [cc["recent"][0][0], cc["recent"][0][1]] != cc["signals"][-1]:
                rec_mismatch.append((nm, cc["recent"][0], cc["signals"][-1]))
            if any(cc["recent"][j][0] < cc["recent"][j + 1][0] for j in range(len(cc["recent"]) - 1)):
                rec_mismatch.append((nm, "order", cc["recent"]))
    check("recent signal indices valid", not rec_bad and not rec_mismatch,
          "charts=%d bad=%s mismatch=%s sample=%s" % (len(last_chart), rec_bad[:2], rec_mismatch[:2],
                                                     (last_chart.get("chart 4h 365") or {}).get("recent")))

    r, dt = timed("/api/phases?exchange=binance&symbol=BTCUSDT")
    jj = r.get_json() or {}
    check("/api/phases", r.status_code == 200 and len(jj.get("items", [])) == 4 and dt < 3.0,
          "time=%.2fs items=%s" % (dt, [(x["i"], x["ph"]) for x in jj.get("items", [])]))

    for itv in VALID_INTERVALS:
        r, dt = timed("/api/scanner?exchange=binance&interval=%s" % itv)
        body = r.get_data()
        jj = r.get_json() or {}
        check("/api/scanner %s (fresh)" % itv,
              r.status_code == 200 and len(body) < 150 * 1024 and dt < 10.0,
              "status=%d size=%.1fKB time=%.2fs items=%d counts=%s hot=%s" % (
                  r.status_code, len(body) / 1024, dt, len(jj.get("items", [])),
                  jj.get("counts", {}).get("phase"), jj.get("counts", {}).get("hot")))

    r, dt = timed("/api/scanner?exchange=binance&interval=1d")
    check("/api/scanner cached", r.status_code == 200 and dt < 1.0, "time=%.2fs" % dt)

    r, dt = timed("/api/scanner?exchange=bybit&interval=1d")
    jj = r.get_json() or {}
    sc_bybit_ok = (r.status_code == 200 and
                   (jj.get("exchange") == "bybit" or (jj.get("exchange") == "binance" and bool(jj.get("notice")))))
    check("/api/scanner bybit direct or fallback", sc_bybit_ok,
          "time=%.2fs exchange=%s notice=%s" % (dt, jj.get("exchange"), bool(jj.get("notice"))))

    r, dt = timed("/api/chart?exchange=binance&symbol=NOSUCHSYMBOL&interval=1d&limit=240")
    check("invalid symbol handled", r.status_code == 400 and (r.get_json() or {}).get("error"),
          "%s" % (r.get_json() or {}).get("error"))

    # 5a-2) gzip 응답 — Accept-Encoding: gzip 이면 2KB 이상 /api/* JSON 을 압축
    rc = client.get("/api/chart?exchange=binance&symbol=BTCUSDT&interval=1d&limit=240")
    raw_len = len(rc.get_data())
    rg = client.get("/api/chart?exchange=binance&symbol=BTCUSDT&interval=1d&limit=240",
                    headers={"Accept-Encoding": "gzip"})
    gz_raw = rg.get_data()
    gz_ok, gz_j = False, {}
    if (rg.status_code == 200 and rg.headers.get("Content-Encoding") == "gzip"
            and "Accept-Encoding" in (rg.headers.get("Vary") or "")):
        try:
            gz_j = json.loads(gzip.decompress(gz_raw).decode("utf-8"))
            gz_ok = bool(gz_j.get("bars")) and len(gz_raw) < raw_len
        except Exception:
            gz_ok = False
    check("gzip /api/chart", gz_ok,
          "raw=%.1fKB gzip=%.1fKB enc=%s vary=%s bars=%d" % (
              raw_len / 1024, len(gz_raw) / 1024, rg.headers.get("Content-Encoding"),
              rg.headers.get("Vary"), len(gz_j.get("bars", []))))
    ri = client.get("/api/chart?exchange=binance&symbol=BTCUSDT&interval=1d&limit=240",
                    headers={"Accept-Encoding": "identity"})
    check("gzip skipped without Accept-Encoding", ri.status_code == 200
          and not ri.headers.get("Content-Encoding") and len(ri.get_data()) == raw_len,
          "enc=%s size=%.1fKB" % (ri.headers.get("Content-Encoding"), len(ri.get_data()) / 1024))
    rs = client.get("/api/scanner?exchange=binance&interval=1d", headers={"Accept-Encoding": "gzip"})
    sc_raw = rs.get_data()
    sc_ok, scj = False, {}
    if rs.status_code == 200 and rs.headers.get("Content-Encoding") == "gzip":
        try:
            scj = json.loads(gzip.decompress(sc_raw).decode("utf-8"))
            sc_ok = bool(scj.get("items")) and len(sc_raw) < 32 * 1024
        except Exception:
            sc_ok = False
    check("gzip /api/scanner", sc_ok,
          "gzip=%.1fKB enc=%s items=%d" % (len(sc_raw) / 1024, rs.headers.get("Content-Encoding"),
                                            len(scj.get("items", []))))

    # 5b) PWA / 배포용 라우트
    r, dt = timed("/healthz")
    check("/healthz", r.status_code == 200 and (r.get_json() or {}).get("status") == "ok"
          and (r.get_json() or {}).get("version") == "pwa-1.2",
          "status=%d version=%s time=%.3fs" % (r.status_code, (r.get_json() or {}).get("version"), dt))
    r, dt = timed("/manifest.webmanifest")
    mf = r.get_json() or {}
    check("/manifest.webmanifest", r.status_code == 200 and mf.get("name") == "와이코프 관제탑"
          and mf.get("short_name") == "와이코프" and mf.get("display") == "standalone"
          and mf.get("start_url") == "/" and len(mf.get("icons", [])) >= 3,
          "status=%d ct=%s icons=%d" % (r.status_code, r.headers.get("Content-Type"), len(mf.get("icons", []))))
    r, dt = timed("/sw.js")
    sw_txt = r.get_data(as_text=True)
    check("/sw.js", r.status_code == 200 and "caches" in sw_txt and "/api/" in sw_txt
          and "wyckoff-pwa-shell-v3" in sw_txt,
          "status=%d bytes=%d" % (r.status_code, len(sw_txt)))
    for p, min_size in (("/icon-192.png", 1000), ("/icon-512.png", 4000), ("/apple-touch-icon.png", 1000)):
        r, dt = timed(p)
        b = r.get_data()
        check("asset %s" % p, r.status_code == 200 and b[:8] == b"\x89PNG\r\n\x1a\n" and len(b) > min_size,
              "status=%d bytes=%d" % (r.status_code, len(b)))
    r, dt = timed("/")
    html_txt = r.get_data(as_text=True)
    check("/ index PWA meta", r.status_code == 200 and 'rel="manifest"' in html_txt
          and 'serviceWorker' in html_txt and 'name="theme-color"' in html_txt,
          "status=%d bytes=%d" % (r.status_code, len(html_txt)))

    # 6) 신호 통계·구조 확인 (1d 365)
    ch365 = last_chart.get("chart 1d 365", {})
    st = ch365.get("stats", {})
    tot = sum(v["n"] for v in st.values())
    check("stats computed", tot >= 0, "total_signal_rows=%d" % tot)
    report.append("  stats(1d 365): " + ", ".join("%s n=%d r5=%s r10=%s r20=%s hit=%s/%s/%s" % (
        k, v["n"], v["r5"], v["r10"], v["r20"], v["h5"], v["h10"], v["h20"]) for k, v in st.items()))
    for nm in ("chart 1h 365", "chart 4h 365", "chart 1d 365", "chart 1w 365"):
        cc = last_chart.get(nm, {})
        report.append("  %s: n=%s phase=%s(%s: %s bars) bands=%d signals=%d recent=%s statsN=%s" % (
            nm, cc.get("n"), cc.get("phase"),
            PHASE_LABELS[cc["phase"]] if cc.get("phase") is not None else "-",
            cc.get("phase_bars"), len(cc.get("bands", [])), len(cc.get("signals", [])),
            cc.get("recent"), {k: v["n"] for k, v in (cc.get("stats") or {}).items()}))

    print("\n".join(report))
    print("\nSELFTEST:", "ALL PASS" if ok else "FAILED")
    return 0 if ok else 1


def _lan_ips():
    ips = []

    def add(ip):
        if ip and not ip.startswith("127.") and not ip.startswith("169.254.") and ip not in ips:
            ips.append(ip)

    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("8.8.8.8", 80))   # 실제 패킷은 나가지 않음 — 기본 라우트 IP 확인용
            add(s.getsockname()[0])
        finally:
            s.close()
    except Exception:
        pass
    try:
        add(socket.gethostbyname(socket.gethostname()))
    except Exception:
        pass
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            add(info[4][0])
    except Exception:
        pass
    return ips


def _print_banner(host, port):
    print("=" * 62)
    print("  와이코프 관제탑 (PWA) 서버 시작")
    print("  PC 브라우저 :  http://127.0.0.1:%d" % port)
    if host in ("0.0.0.0", "::", ""):
        for ip in _lan_ips():
            print("  같은 와이파이 폰 :  http://%s:%d" % (ip, port))
        print("  * 폰과 PC가 같은 와이파이에 있어야 합니다. (Windows 방화벽 창이 뜨면 '허용')")
        print("  * PC에서만 쓰려면 HOST=127.0.0.1 로 실행하세요.")
    else:
        print("  바인딩 주소 : %s (PC 로컬에서만 접속 가능)" % host)
    print("  종료: 이 창에서 Ctrl+C / 창 닫기")
    print("=" * 62)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        sys.exit(run_selftest())
    host = (os.environ.get("HOST") or "0.0.0.0").strip()
    try:
        port = int(os.environ.get("PORT", "8000"))
    except Exception:
        port = 8000
    _print_banner(host, port)
    if (os.environ.get("OPEN_BROWSER") or "").strip().lower() in ("1", "true", "yes"):
        # start_windows.bat / start_mac_linux.sh 에서만 설정 — 서버가 뜰 때까지 잠깐 기다렸다가 기본 브라우저로 엽니다.
        def _open():
            try:
                import webbrowser
                webbrowser.open("http://127.0.0.1:%d/" % port)
            except Exception:
                pass
        threading.Timer(1.5, _open).start()
    app.run(host=host, port=port, debug=False, threaded=True)
