"""
시발 SOXL 왜 올라요? — 백엔드
- 시세: 야후 spark(인증 불필요, 20종목/요청) → 실패 시 야후 quote(crumb 인증)
- 장 마감 중 주간거래(뉴욕 20:00~04:00)가 열려 있으면 야후 quote 의 overnight 가격 사용
- 프리장 / 정규장 / 애프터장 / 장 마감을 야후 거래 달력으로 판정,
  등락률은 모든 세션에서 직전 정규장 종가 대비로 직접 계산
- 비중: iShares 공식 보유내역 CSV → stockanalysis → 내장 스냅샷
- /api/data    → 유효하면 캐시 즉시, 만료됐으면 그 자리에서 갱신
- /api/soxl-now → 장 마감·주간거래 중 SOXL 추정가 (24시간 선물 기준, 없으면 price=null)
- /api/refresh → 즉시 재수집 (수동 새로고침 버튼용) — 동시 요청은 하나로 합침
- 백그라운드 워커: 10초 단위 체크 (장중 60초 / 마감 5분 주기 자동갱신)

의존성: pip install flask yfinance requests
"""

import csv
import io
import time
import threading
import re
import requests
from flask import Flask, jsonify, send_from_directory

app = Flask(__name__, static_folder="static")

# ── 티커 → 한글 종목명 ───────────────────────────────────────────
# iShares CSV 는 영문명만 주므로 여기서 한글로 바꾼다.
# 여기에 없는 티커(신규 편입)는 CSV 의 영문명을 그대로 쓴다.
NAME_MAP = {
    "NVDA": "엔비디아",       "MU":   "마이크론",         "AMD":  "AMD",
    "AVGO": "브로드컴",       "INTC": "인텔",             "TSM":  "TSMC",
    "MRVL": "마벨테크",       "AMAT": "어플라이드머티리얼즈",
    "LRCX": "램리서치",       "KLAC": "KLA",              "ADI":  "아날로그디바이스",
    "TXN":  "텍사스인스트루먼트", "MPWR": "모노리식파워",  "NXPI": "NXP세미컨덕터",
    "QCOM": "퀄컴",           "TER":  "테라다인",         "ASML": "ASML",
    "ALAB": "Astera Labs",    "MCHP": "마이크로칩테크",   "ON":   "온세미컨덕터",
    "CRDO": "Credo Technology", "ASX": "ASE Technology",  "ENTG": "앤테그리스",
    "MTSI": "MACOM Technology", "UMC": "UMC",             "ARM":  "ARM홀딩스",
    "STM":  "ST마이크로",     "NVMI": "노바",             "SWKS": "스카이웍스",
    "RMBS": "램버스",         "QRVO": "Qorvo",            "WOLF": "울프스피드",
    "AMKR": "Amkor",          "SKHY": "SK하이닉스",       "TSEM": "타워세미컨덕터",
    "CBRS": "세레브라스",
}

# ── 최후의 보루: 모든 외부 조회가 실패했을 때 쓰는 비중 스냅샷 ──
# (iShares 공식 보유내역 2026-09-03 기준)
FALLBACK_HOLDINGS = [
    {"ticker": "NVDA", "weight": 9.93}, {"ticker": "MU",   "weight": 9.05},
    {"ticker": "AMD",  "weight": 8.11}, {"ticker": "AVGO", "weight": 7.33},
    {"ticker": "INTC", "weight": 5.30}, {"ticker": "TSM",  "weight": 4.75},
    {"ticker": "MRVL", "weight": 4.67}, {"ticker": "AMAT", "weight": 4.44},
    {"ticker": "LRCX", "weight": 4.22}, {"ticker": "KLAC", "weight": 4.13},
    {"ticker": "ADI",  "weight": 3.95}, {"ticker": "TXN",  "weight": 3.81},
    {"ticker": "MPWR", "weight": 3.28}, {"ticker": "NXPI", "weight": 3.21},
    {"ticker": "QCOM", "weight": 3.08}, {"ticker": "TER",  "weight": 3.01},
    {"ticker": "ASML", "weight": 2.43}, {"ticker": "ALAB", "weight": 2.26},
    {"ticker": "MCHP", "weight": 2.22}, {"ticker": "ON",   "weight": 1.64},
    {"ticker": "CRDO", "weight": 1.55}, {"ticker": "ASX",  "weight": 1.29},
    {"ticker": "ENTG", "weight": 1.13}, {"ticker": "MTSI", "weight": 1.02},
    {"ticker": "UMC",  "weight": 0.95}, {"ticker": "ARM",  "weight": 0.69},
    {"ticker": "STM",  "weight": 0.69}, {"ticker": "NVMI", "weight": 0.64},
    {"ticker": "SWKS", "weight": 0.61}, {"ticker": "RMBS", "weight": 0.52},
]
for _h in FALLBACK_HOLDINGS:
    _h["name"] = NAME_MAP.get(_h["ticker"], _h["ticker"])

# ── 캐시 ─────────────────────────────────────────────────────────
CACHE      = {"data": None}
CACHE_LOCK = threading.Lock()

TTL_OPEN   = 60    # 프리/정규/애프터장: 1분마다 자동갱신
TTL_CLOSED = 300   # 장 마감: 5분마다
TTL_WAIT   = 20    # 프리장이 열렸는데 SOXL 첫 체결이 아직 없을 때: 추정가에서 실제 가격으로 빨리 넘어가도록
OVERNIGHT_KEEP = 600  # 주간거래 조회가 실패해도 이 시간(초)까지는 직전 값을 유지
MIN_REFRESH_GAP = 3   # 수동 새로고침 최소 간격(초) — 이보다 빠르면 캐시 반환

_refresh_lock = threading.Lock()   # 동시 수동 새로고침을 하나로 합치기 위한 락

_weight_cache = {"holdings": None, "updated_at": 0, "fetching": False}
WEIGHT_TTL    = 86400  # 비중은 하루 1회


# ── 비중 조회 ────────────────────────────────────────────────────
# 1순위: iShares(운용사) 공식 보유내역 CSV — 30종목 전체, 비중 합 99.9%
# 2순위: stockanalysis.com 스크래핑 — 상위 25종목만 실림 (합 96.8%)
# 3순위: 위 FALLBACK_HOLDINGS 스냅샷
ISHARES_CSV = ("https://www.ishares.com/us/products/239705/"
               "ishares-phlx-semiconductor-etf/latest-holdings.csv")


def fetch_weights_ishares():
    """iShares 공식 CSV. 현금·선물·MMF 행은 제외하고 주식만 추린다."""
    try:
        r = requests.get(ISHARES_CSV, headers={"User-Agent": "Mozilla/5.0"}, timeout=15)
        r.raise_for_status()
        lines = r.content.decode("utf-8-sig", errors="replace").splitlines()

        hdr = next((i for i, l in enumerate(lines) if l.lstrip('"').startswith("Ticker")), None)
        if hdr is None:
            raise ValueError("Ticker 헤더 행 없음")

        holdings = []
        for row in csv.DictReader(io.StringIO("\n".join(lines[hdr:]))):
            ticker = (row.get("Ticker") or "").strip().upper()
            if not ticker or ticker == "-":
                continue
            if (row.get("Asset Class") or "").strip() != "Equity":
                continue          # 현금(USD) · 선물(IXTU6) · MMF(XTSLA) 제외
            try:
                weight = float((row.get("Weight (%)") or "0").replace(",", ""))
            except ValueError:
                continue
            if weight <= 0:
                continue
            eng = (row.get("Name") or "").strip().title()
            holdings.append({
                "ticker": ticker,
                "name":   NAME_MAP.get(ticker) or eng or ticker,
                "weight": round(weight, 4),
            })

        if len(holdings) < 20:
            raise ValueError(f"종목 수 부족: {len(holdings)}")

        holdings.sort(key=lambda x: x["weight"], reverse=True)
        total = sum(h["weight"] for h in holdings)
        asof  = next((l.split(",", 1)[1].strip(' "') for l in lines[:hdr]
                      if l.startswith("Fund Holdings as of")), "?")
        print(f"[{time.strftime('%H:%M:%S')}] 비중 {len(holdings)}개 갱신 "
              f"(iShares 공식, 합 {total:.2f}%, 기준일 {asof})")
        return holdings
    except Exception as e:
        print(f"[WARN] iShares CSV 실패: {e}")
        return None


def fetch_weights_stockanalysis():
    try:
        r = requests.get(
            "https://stockanalysis.com/etf/soxx/holdings/",
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=10,
        )
        r.raise_for_status()
        tbody = re.search(r"<tbody[^>]*>(.*?)</tbody>", r.text, re.S)
        if not tbody:
            raise ValueError("tbody not found")
        holdings = []
        for row in re.findall(r"<tr[^>]*>(.*?)</tr>", tbody.group(1), re.S):
            cells = re.findall(r"<td[^>]*>(.*?)</td>", row, re.S)
            if len(cells) < 4:
                continue
            ticker = re.sub(r"<[^>]+>", "", cells[1]).strip().upper()
            if not ticker or ticker == "SYMBOL":
                continue
            w_raw = re.sub(r"<[^>]+>", "", cells[3]).strip().replace("%", "").replace(",", "")
            try:
                weight = float(w_raw)
            except ValueError:
                continue
            if weight <= 0:
                continue
            holdings.append({"ticker": ticker, "name": NAME_MAP.get(ticker, ticker), "weight": round(weight, 4)})
        if len(holdings) < 10:
            raise ValueError(f"종목 수 부족: {len(holdings)}")
        holdings.sort(key=lambda x: x["weight"], reverse=True)
        print(f"[{time.strftime('%H:%M:%S')}] 비중 {len(holdings)}개 갱신 (stockanalysis)")
        return holdings
    except Exception as e:
        print(f"[WARN] stockanalysis 스크래핑 실패: {e}")
        return None


def fetch_weights():
    return fetch_weights_ishares() or fetch_weights_stockanalysis()


def _refresh_weights():
    try:
        result = fetch_weights()
        if result:
            _weight_cache["holdings"]   = result
            _weight_cache["updated_at"] = time.time()
        else:
            # 실패해도 재시도 폭주를 막기 위해 30분간은 다시 시도하지 않음
            _weight_cache["updated_at"] = time.time() - WEIGHT_TTL + 1800
    finally:
        _weight_cache["fetching"] = False


def get_holdings():
    """첫 호출은 실제 비중을 기다려 받고(약 0.6초), 이후엔 하루 지났을 때만 백그라운드 갱신.

    첫 호출까지 백그라운드로 돌리면 서버 기동 직후 첫 수집이 옛 스냅샷으로 끝나,
    다음 갱신 주기(최대 5분)까지 SOXX 에 없는 종목이 보인다.
    """
    if _weight_cache["holdings"] is None:
        _refresh_weights()
        if _weight_cache["holdings"] is None:
            _weight_cache["holdings"] = FALLBACK_HOLDINGS
    elif (time.time() - _weight_cache["updated_at"] > WEIGHT_TTL
          and not _weight_cache["fetching"]):
        _weight_cache["fetching"] = True
        threading.Thread(target=_refresh_weights, daemon=True).start()

    return _weight_cache["holdings"]


# ── 야후 시세 조회 ───────────────────────────────────────────────
# 1순위 spark: 쿠키/crumb 인증이 필요 없어 클라우드 서버(Render 등)에서도 동작한다.
#             요청당 20종목까지 → 32종목이면 2회.
# 2순위 quote: crumb 인증이 필요하다. 데이터센터 IP 에서는 이 인증이 막히기 쉽다.
#
# 등락률은 야후가 준 % 를 쓰지 않고 가격으로 직접 계산한다. 야후의
# postMarketChangePercent 는 '그날 정규장 종가' 기준이라, 애프터장에 하루 낙폭 대신
# 애프터장 변동분만 나온다. 기준가는 모든 세션에서 직전 정규장 종가로 통일한다.
SPARK_URL   = "https://query1.finance.yahoo.com/v7/finance/spark"
SPARK_CHUNK = 20
QUOTE_URL   = "https://query2.finance.yahoo.com/v7/finance/quote"
QUOTE_FIELDS = ",".join([
    "symbol", "marketState", "gmtOffSetMilliseconds",
    "regularMarketPrice", "regularMarketPreviousClose", "regularMarketTime",
    "preMarketPrice", "preMarketTime", "postMarketPrice", "postMarketTime",
])
HTTP_TIMEOUT = 8   # gunicorn 기본 타임아웃(30초) 안에 두 소스를 모두 시도할 수 있게

_http = requests.Session()
_http.headers["User-Agent"] = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                               "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0 Safari/537.36")

try:
    from yfinance.data import YfData    # quote 의 crumb 인증 처리용
    _yfdata = YfData()
except Exception as _e:
    print(f"[WARN] YfData 사용 불가 — spark 만 사용합니다: {_e}")
    _yfdata = None


def _f(v):
    """None / 문자열 / dict(raw) 무엇이 와도 float 로."""
    if isinstance(v, dict):
        v = v.get("raw")
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def _is_today_at(ts, gmt_offset_sec):
    """거래소 현지 기준으로 ts 가 '오늘'인지.

    야후는 preMarketPrice / postMarketPrice 를 세션이 끝난 뒤에도 계속 들고 있다
    (정규장 15시에 조회해도 그날 09:29 프리장 가격이 그대로 남아있음).
    따라서 오늘 아직 체결이 없는 종목은 '어제 프리장 가격'이 내려올 수 있어,
    타임스탬프로 이번 세션 체결인지 확인해야 한다. 월요일 새벽이면 금요일 값.
    """
    if not ts:
        return False
    a = time.gmtime(ts + gmt_offset_sec)
    b = time.gmtime(time.time() + gmt_offset_sec)
    return (a.tm_year, a.tm_mon, a.tm_mday) == (b.tm_year, b.tm_mon, b.tm_mday)


def price_and_change(session, reg, prev, ext, ext_ok):
    """세션별 표시 가격과 등락률. 기준가는 직전 정규장 종가.

    reg    : 정규장 가격 (장중이면 현재가, 그 외엔 마지막 종가)
    prev   : reg 직전 거래일의 정규장 종가
    ext    : 프리/애프터 최근 체결가,  ext_ok: 그 체결이 이번 세션 것인지
    """
    if not reg:
        return {"price": 0, "changePercent": 0, "quoted": False}
    if session in ("pre", "overnight"):
        # 오늘 정규장이 아직 없으니 reg 가 곧 어제 종가 = 기준가
        if not (ext and ext_ok):
            return {"price": round(reg, 2), "changePercent": 0, "quoted": False}
        price, base = ext, reg
    else:
        # 애프터장도 어제 종가와 비교 → 16시에 등락률이 뚝 끊기지 않는다
        price = ext if (session == "after" and ext and ext_ok) else reg
        base  = prev or reg
    return {
        "price":         round(price, 2),
        "changePercent": round((price - base) / base * 100, 4) if base else 0,
        "quoted":        True,
    }


def _session_now(meta):
    """currentTradingPeriod 로 지금 세션과 그 시작 시각. 휴장일·조기폐장도 야후 달력을 따른다."""
    now = time.time()
    periods = meta.get("currentTradingPeriod") or {}
    for key, name in (("pre", "pre"), ("regular", "regular"), ("post", "after")):
        p = periods.get(key) or {}
        if p.get("start", 0) <= now < p.get("end", 0):
            return name, p["start"]
    return "closed", None


def _spark_chunk(symbols):
    r = _http.get(SPARK_URL, timeout=HTTP_TIMEOUT, params={
        "symbols": ",".join(symbols), "range": "1d", "interval": "15m", "includePrePost": "true",
        # 야후 CDN 이 spark 응답을 5분간 캐시한다(max-age=300) — 주소를 매번 달리해 캐시를 비켜간다
        "_": time.time_ns(),
    })
    r.raise_for_status()
    out = {}
    for item in (r.json().get("spark") or {}).get("result") or []:
        resp = (item.get("response") or [None])[0]
        if not resp:
            continue
        ts     = resp.get("timestamp") or []
        closes = (((resp.get("indicators") or {}).get("quote") or [{}])[0].get("close")) or []
        # 가장 최근 체결 봉 (프리·정규·애프터 포함)
        last_t, last_p = next(((t, c) for t, c in zip(reversed(ts), reversed(closes))
                               if c is not None), (None, None))
        out[item["symbol"]] = (resp.get("meta") or {}, last_t, last_p)
    return out


def fetch_quotes_spark(tickers):
    raw = {}
    for i in range(0, len(tickers), SPARK_CHUNK):
        raw.update(_spark_chunk(tickers[i:i + SPARK_CHUNK]))
    ref = raw.get("SOXX") or next(iter(raw.values()), None)
    if ref is None:
        raise ValueError("spark 응답이 비어 있음")
    session, started = _session_now(ref[0])

    out = {}
    for sym, (meta, last_t, last_p) in raw.items():
        ext_ok = started is not None and last_t is not None and last_t >= started
        q = price_and_change(session, _f(meta.get("regularMarketPrice")),
                             _f(meta.get("previousClose") or meta.get("chartPreviousClose")),
                             _f(last_p), ext_ok)
        out[sym] = {**q, "marketState": session,
                    "regularTime": int(_f(meta.get("regularMarketTime")))}
    return out


def fetch_quotes_v7(tickers):
    if _yfdata is None:
        raise RuntimeError("YfData 없음")
    r = _yfdata.get_raw_json(QUOTE_URL, timeout=HTTP_TIMEOUT,
                             params={"symbols": ",".join(tickers), "fields": QUOTE_FIELDS})
    out = {}
    for q in r.get("quoteResponse", {}).get("result", []):
        state   = (q.get("marketState") or "").upper()
        session = {"PRE": "pre", "REGULAR": "regular", "POST": "after"}.get(state, "closed")
        ext, ext_t = {"pre":   (q.get("preMarketPrice"),  q.get("preMarketTime")),
                      "after": (q.get("postMarketPrice"), q.get("postMarketTime"))
                      }.get(session, (None, None))
        ext_ok = _is_today_at(ext_t, _f(q.get("gmtOffSetMilliseconds")) / 1000.0)
        q_out  = price_and_change(session, _f(q.get("regularMarketPrice")),
                                  _f(q.get("regularMarketPreviousClose")), _f(ext), ext_ok)
        if q.get("symbol"):
            out[q["symbol"]] = {**q_out, "marketState": session,
                                "regularTime": int(_f(q.get("regularMarketTime")))}
    return out


def fetch_quotes_overnight(tickers):
    """주간거래(뉴욕 20:00~04:00) 시세. 지금 열려 있지 않거나 아직 체결이 없으면 None.

    overnightPrice 는 야후 공식 문서에 없는 옵션이라 언제든 막힐 수 있다 — 실패하면 장 마감 화면으로 돌아간다.
    SOXL 은 야후가 주간거래 가격을 주지 않아 quoted=False 로 남는다 (2026-12-14 확인).
    """
    if _yfdata is None:
        return None
    r = _yfdata.get_raw_json(QUOTE_URL, timeout=HTTP_TIMEOUT,
                             params={"symbols": ",".join(tickers), "overnightPrice": "true"})
    out = {}
    for q in r.get("quoteResponse", {}).get("result", []):
        if not q.get("symbol"):
            continue
        reg_t, t = _f(q.get("regularMarketTime")), _f(q.get("overnightMarketTime"))
        # 정규장보다 뒤에 체결된 것만 이번 주간거래 가격이다 (지난밤 값이 남아 있을 수 있다)
        is_open = (q.get("marketState") or "").upper() == "OVERNIGHT"
        q_out = price_and_change("overnight", _f(q.get("regularMarketPrice")), 0,
                                 _f(q.get("overnightMarketPrice")), is_open and t > reg_t > 0)
        out[q["symbol"]] = {**q_out, "marketState": "overnight", "regularTime": int(reg_t),
                            "tradeTime": int(t) if q_out["quoted"] else 0}
    if not out.get("SOXX", {}).get("quoted"):
        return None
    return out


QUOTE_SOURCES = (("spark", fetch_quotes_spark), ("quote", fetch_quotes_v7))


def soxl_waiting(market_status, soxl):
    """장은 열렸지만 SOXL 실제 가격이 없는 상태인지 — 프리장 첫 체결 전 (이때 price 는 직전 종가).
    주간거래 중 SOXL 카드는 지난 정규장 값이라 quoted=True 로 온다."""
    return market_status in ("pre", "overnight") and not soxl["quoted"]


def next_refresh(now, market_status, soxl_waiting):
    if market_status not in ("closed", "overnight"):
        return now + (TTL_WAIT if soxl_waiting else TTL_OPEN)
    # 프리장은 뉴욕 04:00 = 서머타임이면 08:00, 아니면 09:00 UTC 에 열린다.
    # 주간거래는 뉴욕 20:00 = 00:00 또는 01:00 UTC — 첫 체결까지 잠깐 걸리므로 1분 반 뒤에도 확인한다.
    # 주기를 그대로 기다리면 장이 바뀐 뒤에도 옛 상태로 남으므로 이 시각들에 맞춰 한 번 더 확인한다.
    midnight = now - now % 86400
    opens = [midnight + s for s in (90, 3602, 3690, 8 * 3600 + 2, 9 * 3600 + 2, 86402)]
    ttl = TTL_CLOSED if market_status == "closed" else TTL_OPEN
    return min([now + ttl] + [t for t in opens if t > now])


# ── 전체 데이터 수집 ─────────────────────────────────────────────
def collect_data():
    t0          = time.time()
    holdings    = get_holdings()
    all_tickers = ["SOXX", "SOXL"] + [h["ticker"] for h in holdings]

    results, source = None, None
    for name, fetch in QUOTE_SOURCES:
        try:
            got = fetch(all_tickers)
            if len(got) >= len(all_tickers) // 2:
                results, source = got, name
                break
            print(f"[WARN] {name} 응답 종목 부족: {len(got)}/{len(all_tickers)}")
        except Exception as e:
            print(f"[WARN] {name} 시세 조회 실패: {e}")
    if results is None:
        # 0 이나 틀린 숫자로 채우지 않는다 — 캐시에 있던 직전 데이터가 그대로 유지된다
        raise RuntimeError("시세 조회 실패 (spark, quote 모두)")

    market_status = results.get("SOXX", {}).get("marketState", "closed")
    day = results   # 주간거래로 바뀌어도 SOXX·SOXL 카드는 이 값(지난 정규장 하루 변동)을 쓴다
    if market_status == "closed":
        try:
            night = fetch_quotes_overnight(all_tickers)
        except Exception as e:
            print(f"[WARN] 주간거래 시세 조회 실패: {e}")
            with CACHE_LOCK:
                old = CACHE["data"]
            # 잠깐 실패한 정도면 직전 주간거래 데이터를 유지한다 — 화면이 장 마감으로 오락가락하지 않게
            if old and old["market_status"] == "overnight" and time.time() - old["updated_at"] < OVERNIGHT_KEEP:
                raise
            night = None
        if night and len(night) >= len(all_tickers) // 2:
            results, source, market_status = night, "overnight", "overnight"

    def etf(tk):
        d = day.get(tk, {})
        return {"price": d.get("price", 0), "changePercent": d.get("changePercent", 0),
                "quoted": d.get("quoted", False)}

    holding_data = []
    for h in holdings:
        q   = results.get(h["ticker"], {})
        chg = q.get("changePercent", 0)
        holding_data.append({
            **h,
            "price":         q.get("price", 0),
            "changePercent": chg,
            "quoted":        q.get("quoted", False),
            "trade_time":    q.get("tradeTime", 0),     # 주간거래 때만 — 오래된 체결인지 표시용
            "contribution":  round(chg * h["weight"] / 100, 5),
        })
    holding_data.sort(key=lambda x: abs(x["contribution"]), reverse=True)

    # 주간거래 중에도 SOXX·SOXL 은 지난 정규장 하루 변동을 그대로 보여준다.
    # SOXL 은 주간거래 가격이 없어 SOXX 만 바꾸면 두 카드가 다른 시점이 되고, SOXL 지금 가격은 추정가 카드가 맡는다.
    soxx = etf("SOXX")
    soxl = etf("SOXL")
    now  = int(time.time())
    took = time.time() - t0

    print(
        f"[{time.strftime('%H:%M:%S')}] 갱신 완료 ✓  "
        f"[{market_status}/{source}]  "
        f"SOXX {soxx['changePercent']:+.2f}%  "
        f"SOXL {soxl['changePercent']:+.2f}%  "
        f"({len(holding_data)}종목, {took:.2f}s)"
    )

    return {
        "soxx":              soxx,
        "soxl":              soxl,
        "holdings":          holding_data,
        "updated_at":        now,
        "next_refresh_at":   next_refresh(now, market_status, soxl_waiting(market_status, soxl)),
        "weight_updated_at": int(_weight_cache["updated_at"]),
        "market_status":     market_status,
        # 마지막 정규장 체결 시각 — 화면에 "며칠 자 종가"인지 표시하는 데 쓴다 (모르면 0)
        "regular_time":      results.get("SOXX", {}).get("regularTime", 0),
    }


FAIL_BACKOFF = 15            # 조회 실패 후 이 시간 동안은 야후를 다시 두드리지 않는다
LOCK_WAIT    = 20            # 다른 수집이 끝나길 기다리는 한도 — gunicorn 타임아웃(30초)보다 짧게
_last_fail   = {"at": 0.0}


def refresh_cache(tag="자동"):
    """수집 후 캐시에 저장. 동시 호출은 락으로 묶어 실제 수집은 한 번만."""
    if not _refresh_lock.acquire(timeout=LOCK_WAIT):
        with CACHE_LOCK:
            cached = CACHE["data"]
        if cached:
            return cached
        raise RuntimeError("시세 수집이 아직 끝나지 않음")
    try:
        with CACHE_LOCK:
            cached = CACHE["data"]
        now = time.time()
        # 방금 다른 요청이 갱신했으면 그 결과를 재사용
        if cached and now - cached.get("updated_at", 0) < MIN_REFRESH_GAP:
            return cached
        # 방금 실패했으면 요청마다 타임아웃을 기다리게 하지 않고 직전 데이터를 준다
        if now - _last_fail["at"] < FAIL_BACKOFF:
            if cached:
                return cached
            raise RuntimeError("시세 조회 재시도 대기 중")
        print(f"[{time.strftime('%H:%M:%S')}] [{tag}] 주가 갱신 시작...")
        try:
            data = collect_data()
        except Exception:
            _last_fail["at"] = time.time()
            raise
        with CACHE_LOCK:
            CACHE["data"] = data
        return data
    finally:
        _refresh_lock.release()


# ── 백그라운드 워커 ───────────────────────────────────────────────
# 10초마다 깨어나 "갱신 시각이 됐는지" 체크 → 절전/탭비활성 누락 방지
def background_worker():
    while True:
        time.sleep(10)
        with CACHE_LOCK:
            data = CACHE["data"]
        if data is None:
            try:
                refresh_cache("초기")
            except Exception as e:
                print(f"[ERROR] 초기 수집 실패: {e}")
            continue
        if time.time() >= data.get("next_refresh_at", 0):
            try:
                refresh_cache("자동")
            except Exception as e:
                print(f"[ERROR] 자동갱신 실패: {e}")


def first_fetch():
    try:
        refresh_cache("시작")
    except Exception as e:
        print(f"[ERROR] 첫 수집 실패: {e}")


# import 시점에 스레드를 띄우면 안 된다. Render 는 gunicorn 을 --preload 로 실행해
# 마스터가 이 파일을 import 한 뒤 워커를 fork 하는데, 그 순간 수집 스레드가 _refresh_lock 을
# 쥐고 있으면 워커에는 '영원히 안 풀리는 잠금'만 복제돼 첫 /api/data 가 30초 뒤 500 으로 죽는다.
# (스레드는 fork 로 복제되지 않아 워커에서는 자동갱신도 돌지 않는다.)
# 그래서 워커가 첫 요청을 받을 때 그 프로세스 안에서 시작한다.
_bg_started = False


@app.before_request
def start_background():
    global _bg_started
    if _bg_started:
        return
    _bg_started = True
    threading.Thread(target=first_fetch, daemon=True).start()
    threading.Thread(target=background_worker, daemon=True).start()


# ── 장 마감·주간거래 중 SOXL 추정가 ────────────────────────────────────────
# 야후는 SOXL 의 주간거래(한국 낮 시간) 가격만 주지 않고, 증권사 API 는 약관상 시세를 제3자에게 보여줄 수 없다.
# 그래서 SOXL 을 따라 24시간 거래되는 무기한 선물(Hyperliquid, xyz:SOXL)의 가격을 '추정가'로 쓴다.
# 실제 체결가가 아니므로 정규장 데이터(CACHE)와 절대 섞지 않고 따로 내려준다.
PERP_URL     = "https://api.hyperliquid.xyz/info"
PERP_COIN    = "xyz:SOXL"
PERP_TTL     = 20     # 이 시간 안의 요청은 캐시로 답한다
PERP_BACKOFF = 15     # 실패 후 재시도 간격
PERP_MAX_AGE = 180    # 이보다 오래된 값은 '지금' 가격으로 보여주지 않는다
PERP_MAX_CHG = 50     # 종가와 이만큼(%) 넘게 벌어지면 주식 분할 등 비정상으로 보고 숨긴다

_perp      = {"price": 0.0, "at": 0.0, "tried": 0.0}
_perp_lock = threading.Lock()


def fetch_perp_price():
    r = requests.post(PERP_URL, json={"type": "metaAndAssetCtxs", "dex": "xyz"}, timeout=5)
    r.raise_for_status()
    meta, ctxs = r.json()
    for u, ctx in zip(meta["universe"], ctxs):
        if u.get("name") == PERP_COIN and not u.get("isDelisted"):
            price = _f(ctx.get("markPx"))
            if price > 0:
                return price
    raise ValueError(f"{PERP_COIN} 가격 없음")


def soxl_perp():
    """(가격, 조회 시각). 쓸 만한 값이 없으면 (None, None)."""
    with _perp_lock:
        now = time.time()
        if now - _perp["at"] >= PERP_TTL and now - _perp["tried"] >= PERP_BACKOFF:
            _perp["tried"] = now
            try:
                _perp["price"], _perp["at"] = fetch_perp_price(), time.time()
            except Exception as e:
                print(f"[WARN] SOXL 추정가 조회 실패: {e}")
        if time.time() - _perp["at"] > PERP_MAX_AGE:
            return None, None
        return _perp["price"], int(_perp["at"])


# ── Flask 라우트 ─────────────────────────────────────────────────
def _json(data):
    resp = jsonify(data)
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.route("/api/data")
def api_data():
    """자동갱신·첫 로딩용 — 유효하면 캐시를 즉시, 만료됐으면 그 자리에서 갱신해 반환.

    워커는 10초마다 깨어나므로 만료 직후 0~10초는 옛 데이터가 남아 있다.
    그걸 그대로 주면 클라이언트 카운트다운이 0에 머물러 1초마다 재요청한다.
    """
    with CACHE_LOCK:
        data = CACHE["data"]
    if data is None or time.time() >= data.get("next_refresh_at", 0):
        try:
            data = refresh_cache("요청")
        except Exception as e:
            if data is None:
                return jsonify({"error": f"데이터 준비 중입니다. 잠시 후 다시 시도해주세요. ({e})"}), 503
            print(f"[ERROR] 갱신 실패, 이전 데이터 반환: {e}")
    return _json(data)


@app.route("/api/soxl-now")
def api_soxl_now():
    """장 마감·주간거래 중과 프리장 첫 체결 전에만 SOXL 추정가를 준다. 등락률은 직전 정규장 종가 대비."""
    none = {"price": None}
    with CACHE_LOCK:
        data = CACHE["data"]
    if not data or not data["soxl"]["price"]:
        return _json(none)
    if data["market_status"] not in ("closed", "overnight") and not soxl_waiting(data["market_status"], data["soxl"]):
        return _json(none)      # 실제 가격이 나오는 시간
    price, at = soxl_perp()
    if price is None:
        return _json(none)
    base = data["soxl"]["price"]
    chg  = (price - base) / base * 100
    if abs(chg) > PERP_MAX_CHG:
        print(f"[WARN] SOXL 추정가가 종가와 너무 다름: {price} vs {base}")
        return _json(none)
    return _json({"price": round(price, 2), "changePercent": round(chg, 2), "at": at})


@app.route("/api/refresh", methods=["POST"])
def api_refresh():
    """수동 새로고침 버튼용 — 즉시 재수집 후 반환"""
    try:
        return _json(refresh_cache("수동"))
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/")
def index():
    return send_from_directory("static", "index.html")


# ── 검색엔진용 파일 (사이트 루트에 있어야 인식된다) ───────────────
@app.route("/robots.txt")
def robots():
    return send_from_directory("static", "robots.txt")


@app.route("/sitemap.xml")
def sitemap():
    return send_from_directory("static", "sitemap.xml")


# 구글 서치콘솔 소유 확인 파일 — 지우면 소유 확인이 풀린다
@app.route("/google81daf0a0229355b4.html")
def google_verification():
    return send_from_directory("static", "google81daf0a0229355b4.html")


# IndexNow(네이버·Bing 색인 요청) 소유 확인 키 — 공개용이라 비밀값이 아니다
@app.route("/ccfe0cc5e1e985a7f8fc5917e6f40108.txt")
def indexnow_key():
    return send_from_directory("static", "indexnow.txt")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000, debug=False, threaded=True)
