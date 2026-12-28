# -*- coding: utf-8 -*-
"""
INTERS 국장 트렌드 템플릿 트래커: 매일 스캔 (GitHub Actions가 국장 마감 뒤 실행)

마크 미너비니의 트렌드 템플릿 8개 조건을 코스피·코스닥 보통주에 적용합니다. 조건과 계산식은 미장 사이트
(trend-tracker 저장소의 trend_scan.py)와 같고, 시세·시가총액·업종은 네이버 금융에서 받습니다. 코스피·코스닥 지수가 200일선 위인지도 함께 저장합니다.

    python kr_scan.py state      # state/trend.json 저장
"""

import datetime as dt
import html
import json
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests

LIST = "https://m.stock.naver.com/api/stocks"
STOCK = "https://m.stock.naver.com/api/stock"
NEWS = "https://m.stock.naver.com/api/news/stock"
PRICE = "https://api.finance.naver.com/siseJson.naver"
TD_MONTH = 21            # 한 달을 21거래일로 셈
LOW_GAIN, HIGH_WITHIN = 0.30, 0.25
BASE_RS, BASE_MONTHS = 70, 1
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"}
SEOUL = ZoneInfo("Asia/Seoul")
WORKERS = 6
CALENDAR_DAYS = 800      # 200일선 상승 기간을 1년 넘게 셀 수 있는 만큼
CLOSE_READY = dt.time(15, 45)   # 이 시각 전에 돌면 그날 장중 시세는 쓰지 않음
CHART_WEEKS = 52         # 화면에 그리는 주봉 개수
AFTER_MARKET_END = dt.time(20, 0)   # 애프터마켓(16~20시)이 끝나야 네이버의 그날 종가가 더 바뀌지 않음
MIN_OK = 0.95            # 시세를 이만큼도 못 받으면 실패로 처리해 지난 결과를 그대로 둠
TIERS = [(10e12, "10조 원 이상"), (1e12, "1조~10조 원"), (3e11, "3천억~1조 원"), (1e11, "1천억~3천억 원"), (0, "1천억 원 미만")]
NEWS_DAYS, NEWS_PER_STOCK = 14, 5
OLD_NEWS_DAYS, OLD_NEWS_PER_STOCK = 90, 3   # 14일 안에 없을 때만 씀
# 영문자를 한글로 읽은 이름(삼성에스디에스)은 기사 제목에 삼성SDS로 나오므로 되돌릴 때 씀. 긴 것부터 찾음
LETTERS = {"더블유": "W", "에이치": "H", "에이": "A", "에프": "F", "아이": "I", "제이": "J", "케이": "K", "에스": "S", "브이": "V",
           "엑스": "X", "와이": "Y", "제트": "Z", "비": "B", "씨": "C", "디": "D", "이": "E", "지": "G", "엘": "L", "엠": "M", "엔": "N",
           "오": "O", "피": "P", "큐": "Q", "알": "R", "티": "T", "유": "U"}
# 공시는 회사 사정이 바뀌는 것만 씀 (주주명부 폐쇄, 소수계좌 거래 같은 절차성 공시는 뺌)
NOTICE = re.compile(r"공급계약|무상증자|유상증자|자기주식|주식 ?소각 결정|배당 ?결정|잠정|영업실적|매출액또는손익|시설투자|주식 및 출자증권|주식및출자증권"
                    r"|합병|분할|최대주주 ?변경|전환사채|신주인수권부사채|투자경고종목 ?지정$|투자위험종목 ?지정$|매매거래정지|품목허가|임상|특허|소송|횡령|배임|거래중단")
# 제목에 든 낱말로 나눔. 부정적인 낱말이 하나라도 있으면 호재로 표시하지 않음
GOOD = re.compile(r"수주|공급 ?계약|계약 ?체결|흑자 ?전환|역대 최대|사상 최대|최대 ?실적|목표(주)?가.*(상향|↑)|무상증자|(자사주|자기주식) ?(취득|매입|소각)"
                  r"|주식 ?소각|품목허가|허가$|허가 ?(획득|취득)|특허|국책과제|임상.*성공|배당 ?(확대|결정)|주주환원|시험 통과")
BAD = re.compile(r"취소|해지|철회|무산|실패|불허|반려|소송|횡령|배임|급락|하락|적자|손실|우려|부진|둔화|처분|중단|하향|경고|위험|정지|유상증자|논란|제재|과징금|침해|↓|안갯속|과제는|미확정|\?")
WARN = re.compile(r"투자경고|투자위험|거래정지|유상증자|횡령|배임|거래중단|계약 ?해지|불성실|적자 ?전환|급락")
# 주가와 관계가 적은 사회공헌·판촉·인사 기사는 뺌
NOISE = re.compile(r"\[인사\]|\[부고\]|기부|봉사|연탄|나눔|후원금|장학금|프로모션|할인전|캠페인|구독자|실버버튼|챌린지")
_local = threading.local()


def log(msg):
    print(msg, flush=True)


def write_json(obj, path):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    os.replace(path + ".tmp", path)


def get(url, **params):
    if not hasattr(_local, "s"):
        _local.s = requests.Session()
        _local.s.headers.update(HEADERS)
    for attempt in range(4):
        try:
            r = _local.s.get(url, params=params, timeout=30)
            r.raise_for_status()
            return r
        except requests.RequestException:
            if attempt == 3:
                raise
            time.sleep(2 * 2 ** attempt)


def pages(url):
    """목록을 끝까지 받음. 시가총액순이라 받는 사이 순서가 바뀌면 빠지는 종목이 생기므로, 전체 개수가 찰 때까지 다시 훑음."""
    found = {}
    for _ in range(5):
        page, total = 1, 0
        while True:
            js = get(url, page=page, pageSize=100).json()
            found.update((x["itemCode"], x) for x in js["stocks"])
            total = js.get("totalCount", 0)
            if page * 100 >= total or not js["stocks"]:
                break
            page += 1
        if len(found) >= total:
            return list(found.values())
    log(f"  목록이 {total:,}개 중 {len(found):,}개만 모였습니다: {url}")
    return list(found.values())


def universe():
    """코스피·코스닥 보통주. ETF·ETN과 우선주(코드 끝이 0이 아님), 스팩은 뺌."""
    rows = []
    for market, name in (("KOSPI", "코스피"), ("KOSDAQ", "코스닥")):
        found = [x for x in pages(f"{LIST}/marketValue/{market}")
                 if x["stockEndType"] == "stock" and x["itemCode"].endswith("0") and "스팩" not in x["stockName"]]
        if len(found) < 500:
            raise RuntimeError(f"{name} 종목 목록이 {len(found)}개뿐입니다")
        rows += [(x["itemCode"], x["stockName"], name, float(x["marketValue"].replace(",", "")) * 1e8) for x in found]
    return pd.DataFrame(rows, columns=["code", "name", "market", "mcap"]).drop_duplicates("code")


def industries():
    """{종목 코드: 네이버 업종}. 보조 정보라서 못 받은 업종은 '미분류'로 둠."""
    out = {}
    try:
        groups = get(f"{LIST}/industry", page=1, pageSize=100).json()["groups"]
    except Exception as e:
        log(f"  업종 목록 실패({type(e).__name__})")
        return out
    for g in groups:
        try:
            out.update({x["itemCode"]: g["name"] for x in pages(f"{LIST}/industry/{g['no']}")})
        except Exception as e:
            log(f"  업종 '{g['name']}' 실패({type(e).__name__})")
    return out


def latin_name(name):
    """영문자를 한글로 읽은 부분이 두 글자 이상 이어지면 영문으로 바꾼 이름, 없으면 원래 이름."""
    unit = "|".join(LETTERS)
    return re.sub(f"(?:{unit}){{2,}}", lambda m: re.sub(unit, lambda k: LETTERS[k.group()], m.group()), name)


def mentions(title, names, longer):
    """제목이 이 종목을 말하는지. 'DB하이텍' 기사가 'DB'에 붙지 않도록 더 긴 다른 종목 이름은 먼저 지움."""
    text = title.replace(" ", "").upper()
    for other in longer:
        text = text.replace(other, "|")
    return any(re.search(rf"(?<![가-힣A-Z0-9]){re.escape(n)}(?![A-Z0-9])", text) for n in names)


def label(title):
    if WARN.search(title):
        return "주의"
    return "호재" if GOOD.search(title) and not BAD.search(title) else ""


def stock_news(code, name, all_names, today):
    """최근 기사와 공시 [종목 코드, 날짜, 출처, 제목, 주소, 구분]. 보조 정보라서 못 받으면 비워 둠."""
    plain = name.replace(" ", "").upper()
    names = {plain, latin_name(plain)}
    longer = sorted({n for n in all_names if n not in names and any(k in n for k in names)}, key=len, reverse=True)
    out, since = [], today - dt.timedelta(days=OLD_NEWS_DAYS)
    try:
        for group in get(f"{NEWS}/{code}", page=1, pageSize=20).json():
            x = group["items"][0]
            title, day = html.unescape(x["titleFull"]).strip(), dt.datetime.strptime(x["datetime"][:8], "%Y%m%d").date()
            if day >= since and not NOISE.search(title) and mentions(title, names, longer):
                out.append([code, str(day), x["officeName"], title, x["mobileNewsUrl"], label(title)])
        for x in get(f"{STOCK}/{code}/disclosure", page=1, pageSize=20).json():
            title, day = x["title"], dt.date.fromisoformat(x["datetime"][:10])
            title = re.sub(r"^(주식회사 .+?|.+? 주식회사|\(주\) ?.+?|.+?\(주\)) (?=\S)", "", title).strip()
            if day >= since and NOTICE.search(title) and not re.search(r"정정|예고|투자주의|해제", title):
                out.append([code, str(day), "공시", title, f"https://m.stock.naver.com/domestic/stock/{code}/notice/{x['disclosureId']}", label(title)])
    except Exception as e:
        log(f"  {name} 뉴스 실패({type(e).__name__})")
    seen, unique = set(), []
    for x in sorted(out, key=lambda x: x[1], reverse=True):
        if x[3] not in seen:
            seen.add(x[3])
            unique.append(x)
    recent = [x for x in unique if x[1] >= str(today - dt.timedelta(days=NEWS_DAYS))]
    if not recent:
        return unique[:OLD_NEWS_PER_STOCK]
    # 구분이 붙은 것부터 고르고, 화면에는 최신순으로 둠
    return sorted(sorted(recent, key=lambda x: not x[5])[:NEWS_PER_STOCK], key=lambda x: x[1], reverse=True)


def last_day(now):
    """시세를 쓸 마지막 날짜. 장이 끝나기 전에 돌면 어제까지만 씀."""
    return now.date() if now.time() >= CLOSE_READY else now.date() - dt.timedelta(days=1)


def prices(symbol, end):
    start = end - dt.timedelta(days=CALENDAR_DAYS)
    text = get(PRICE, symbol=symbol, requestType=1, timeframe="day",
               startTime=start.strftime("%Y%m%d"), endTime=end.strftime("%Y%m%d")).text
    rows = re.findall(r'\["(\d{8})",\s*([\d.]+),\s*([\d.]+),\s*([\d.]+),\s*([\d.]+),\s*([\d.]+)', text)
    d = pd.DataFrame(rows, columns=["Date", "Open", "High", "Low", "Close", "Volume"])
    d.index = pd.to_datetime(d.pop("Date"))
    d = d.astype(float)
    d = d[(d["Close"] > 0) & (d.index <= pd.Timestamp(end))]
    # 거래정지일은 시가·고가·저가가 0으로 오므로 종가로 채움
    for col in ("Open", "High", "Low"):
        d[col] = d[col].where(d[col] > 0, d["Close"])
    return d


def metrics(d):
    d = d.dropna(subset=["Close"])
    c = d["Close"].to_numpy(dtype=float)
    if len(c) < 253 or c[-1] <= 0:
        return None
    s = pd.Series(c)
    m50, m150, m200 = (s.rolling(w).mean().to_numpy() for w in (50, 150, 200))
    p, a, b, e = c[-1], m50[-1], m150[-1], m200[-1]
    if np.isnan([a, b, e]).any():
        return None
    with np.errstate(invalid="ignore"):
        rising = m200[TD_MONTH:] > m200[:-TD_MONTH]
    falls = np.flatnonzero(~rising)
    streak = len(rising) - (falls[-1] + 1) if len(falls) else len(rising)
    trend_days = streak + TD_MONTH if streak > 0 else 0
    hi = np.nanmax(d["High"].to_numpy(dtype=float)[-252:])
    lo = np.nanmin(d["Low"].to_numpy(dtype=float)[-252:])
    if not (hi > 0 and lo > 0):
        return None

    def ret(k):
        return c[-1] / c[-1 - k] - 1

    return {
        "price": p, "from_high": p / hi - 1, "from_low": p / lo - 1, "trend_days": int(trend_days),
        "rs_raw": 0.4 * ret(63) + 0.2 * ret(126) + 0.2 * ret(189) + 0.2 * ret(252),
        "c1": p > b and p > e, "c2": b > e, "c4": a > b and a > e, "c5": p > a,
        "c6": p >= lo * (1 + LOW_GAIN), "c7": p >= hi * (1 - HIGH_WITHIN),
    }


def whole(values):
    return [None if np.isnan(v) else int(round(v)) for v in values]


def weekly_chart(d):
    """최근 52주 주봉 [시가, 고가, 저가, 종가]와 매주 마지막 거래일의 50·150·200일선."""
    c = d["Close"]
    t = d.assign(**{f"m{w}": c.rolling(w).mean() for w in (50, 150, 200)})
    how = {"Open": "first", "High": "max", "Low": "min", "Close": "last", "m50": "last", "m150": "last", "m200": "last"}
    g = t.groupby(t.index.to_period("W")).agg(how).iloc[-CHART_WEEKS:]
    return [whole(g[k]) for k in how]


def index_info(symbol, name, end):
    c = prices(symbol, end)["Close"]
    year = c.index[-252:]
    ma = c.rolling(200).mean()
    above = (c > ma)[ma.notna()].to_numpy()
    changed = np.flatnonzero(above != above[-1])
    return {"name": name, "date": c.index[-1].strftime("%Y-%m-%d"), "close": round(float(c.iloc[-1]), 2),
            "ma200": round(float(ma.iloc[-1]), 2), "above": bool(above[-1]),
            "days": int(len(above) - 1 - changed[-1]) if len(changed) else int(len(above)),
            "days_capped": not len(changed), "chg": round(float(c.iloc[-1] / c.iloc[-2] - 1), 5),
            "from": year[0].strftime("%Y-%m-%d"), "line": [round(float(v), 1) for v in c[year]],
            "line200": [round(float(v), 1) for v in ma[year]]}


def scan_one(code, end, day):
    """(상태, 지표). 마지막 거래일에 거래가 없던 종목(거래정지 등)은 뺌."""
    try:
        d = prices(code, end)
    except requests.RequestException:
        return code, "fail", None
    if not len(d) or d.index[-1] != day or d["Volume"].iloc[-1] <= 0:
        return code, "halt", None
    m = metrics(d)
    if not m:
        return code, "new", None
    m["value"] = float((d["Close"] * d["Volume"]).iloc[-20:].mean())
    m["chg"] = float(d["Close"].iloc[-1] / d["Close"].iloc[-2] - 1)
    m["chart"] = weekly_chart(d)
    return code, "ok", m


def tier(cap):
    return next(name for floor, name in TIERS if cap >= floor)


def main():
    started = time.time()
    state = sys.argv[1] if len(sys.argv) > 1 else "state"
    now = dt.datetime.now(SEOUL)
    end = last_day(now)
    index = [index_info("KOSPI", "코스피", end), index_info("KOSDAQ", "코스닥", end)]
    day = pd.Timestamp(index[0]["date"])
    uni = universe()
    log(f"국장 종목 {len(uni):,}개, 기준일 {index[0]['date']}")

    with ThreadPoolExecutor(WORKERS) as ex:
        done = list(ex.map(lambda c: scan_one(c, end, day), uni["code"]))
    counts = pd.Series([s for _, s, _ in done]).value_counts().to_dict()
    log(f"시세: 계산 {counts.get('ok', 0):,}개, 상장 1년 미만 {counts.get('new', 0):,}개, "
        f"거래 없음 {counts.get('halt', 0):,}개, 실패 {counts.get('fail', 0):,}개")
    if counts.get("fail", 0) > len(uni) * (1 - MIN_OK) or counts.get("ok", 0) < 1000:
        raise RuntimeError("네이버 시세를 충분히 받지 못했습니다")

    df = uni.merge(pd.DataFrame.from_dict({c: m for c, s, m in done if s == "ok"}, orient="index"),
                   left_on="code", right_index=True).reset_index(drop=True)
    df["rs"] = np.clip(np.ceil(df["rs_raw"].rank(pct=True) * 99), 1, 99).astype(int)
    df["score"] = (df[["c1", "c2", "c4", "c5", "c6", "c7"]].sum(axis=1)
                   + (df["trend_days"] >= BASE_MONTHS * TD_MONTH) + (df["rs"] >= BASE_RS))
    keep = df[df["score"] >= 7].sort_values(["score", "rs"], ascending=False)
    ind = industries()
    names = {n.replace(" ", "").upper() for n in uni["name"]}
    with ThreadPoolExecutor(WORKERS) as ex:
        news = [x for xs in ex.map(lambda x: stock_news(x[0], x[1], names, now.date()), zip(keep["code"], keep["name"])) for x in xs]
    news.sort(key=lambda x: x[1], reverse=True)
    log(f"뉴스와 공시 {len(news)}건")

    def r(x, n=5):
        return float(f"{float(x):.{n}g}")

    cols = ["t", "name", "market", "mcap", "tier", "sector", "price", "value", "rs", "from_high", "from_low",
            "trend_days", "c1", "c2", "c4", "c5", "c6", "c7", "chg", "chart"]
    rows = [[x.code, x.name, x.market, x.mcap, tier(x.mcap), ind.get(x.code, "미분류"), x.price, r(x.value, 4), int(x.rs),
             r(x.from_high), r(x.from_low), int(x.trend_days), int(x.c1), int(x.c2), int(x.c4), int(x.c5), int(x.c6), int(x.c7), r(x.chg), x.chart]
            for x in keep.itertuples(index=False)]
    meta = {"time_kst": now.strftime("%Y-%m-%d %H:%M"), "timestamp": now.timestamp(), "price_date": index[0]["date"],
            "final": not (day.date() == now.date() and now.time() < AFTER_MARKET_END),
            "source": "naver", "universe": int(len(uni)), "evaluated": int(len(df)),
            "passed": int((keep["score"] == 8).sum()), "near": int((keep["score"] == 7).sum()), "index": index}
    write_json({"meta": meta, "cols": cols, "rows": rows, "news": news}, os.path.join(state, "trend.json"))
    log(f"완료: 8개 충족 {meta['passed']}개, 7개 충족 {meta['near']}개, {(time.time() - started) / 60:.1f}분")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        log(f"국장 스캔 실패: {type(e).__name__}: {e}")
        sys.exit(1)
