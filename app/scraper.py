"""抓取 TWSE（上市）& TPEx（上櫃）每日收盤行情，並以 PostgreSQL Upsert 寫入"""
from __future__ import annotations

import logging
import re
import threading
import time
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Callable
from zoneinfo import ZoneInfo

import requests
from requests.adapters import HTTPAdapter
from sqlalchemy import func
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session
from urllib3.util.retry import Retry

from app.database import session_scope
from app.models import CrawlLog, DailyQuote

logger = logging.getLogger("scraper")

TZ = ZoneInfo("Asia/Taipei")

TWSE_URL = "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX"
TPEX_URL = "https://www.tpex.org.tw/www/zh-tw/afterTrading/otc"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/130.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
}

# 證交所有頻率限制，連續請求之間保持間隔
REQUEST_INTERVAL = 3.0

_TAG_RE = re.compile(r"<[^>]+>")

# 同一時間只允許一個抓取工作（排程與手動觸發共用）
crawl_lock = threading.Lock()


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------
def _build_session() -> requests.Session:
    s = requests.Session()
    s.headers.update(HEADERS)
    retry = Retry(
        total=3,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    return s


_http = _build_session()


def _get_json(url: str, params: dict[str, str]) -> dict[str, Any]:
    resp = _http.get(url, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


# ---------------------------------------------------------------------------
# 解析工具
# ---------------------------------------------------------------------------
def _clean(text: Any) -> str:
    return _TAG_RE.sub("", str(text or "")).replace(" ", "").replace("　", "").strip()


def _dec(value: Any) -> Decimal | None:
    """'1,234.50' -> Decimal('1234.50')；'--'、'---'、空字串等 -> None"""
    s = _clean(value).replace(",", "")
    if not s:
        return None
    try:
        return Decimal(s)
    except InvalidOperation:
        return None


def _int(value: Any) -> int | None:
    d = _dec(value)
    return int(d) if d is not None else None


def _col(fields: list[str], *names: str) -> int:
    """依欄位名稱找出 index（忽略空白與 HTML），避免來源調整欄位順序時抓錯"""
    cleaned = [_clean(f) for f in fields]
    for n in names:
        if n in cleaned:
            return cleaned.index(n)
    raise ValueError(f"找不到欄位 {names}，目前欄位：{cleaned}")


def _change_pct(close: Decimal | None, change: Decimal | None) -> Decimal | None:
    if close is None or change is None:
        return None
    prev = close - change
    if prev == 0:
        return None
    return (change / prev * 100).quantize(Decimal("0.01"))


# ---------------------------------------------------------------------------
# TWSE 上市
# ---------------------------------------------------------------------------
def fetch_twse(d: date) -> list[dict[str, Any]]:
    js = _get_json(
        TWSE_URL,
        {"date": d.strftime("%Y%m%d"), "type": "ALLBUT0999", "response": "json"},
    )
    # 非交易日 stat 會是「很抱歉，沒有符合條件的資料!」
    if js.get("stat") != "OK" or js.get("date") != d.strftime("%Y%m%d"):
        return []

    table = next(
        (t for t in js.get("tables", []) if "證券代號" in [_clean(f) for f in t.get("fields") or []]),
        None,
    )
    if not table:
        return []

    f = table["fields"]
    i_code, i_name = _col(f, "證券代號"), _col(f, "證券名稱")
    i_vol, i_txn, i_val = _col(f, "成交股數"), _col(f, "成交筆數"), _col(f, "成交金額")
    i_open, i_high, i_low, i_close = (
        _col(f, "開盤價"), _col(f, "最高價"), _col(f, "最低價"), _col(f, "收盤價"),
    )
    i_sign, i_diff = _col(f, "漲跌(+/-)"), _col(f, "漲跌價差")

    rows: list[dict[str, Any]] = []
    for r in table.get("data", []):
        close = _dec(r[i_close])
        diff = _dec(r[i_diff])
        sign = _clean(r[i_sign])  # '+', '-', '', 'X'(不比價)
        if diff is None or close is None:  # 當日無成交不計漲跌
            change = None
        elif sign == "-":
            change = -diff
        elif sign == "+" or diff == 0:
            change = diff
        else:
            change = None

        rows.append(
            {
                "trade_date": d,
                "market": "TWSE",
                "code": _clean(r[i_code]),
                "name": _clean(r[i_name]),
                "open": _dec(r[i_open]),
                "high": _dec(r[i_high]),
                "low": _dec(r[i_low]),
                "close": close,
                "change": change,
                "change_pct": _change_pct(close, change),
                "volume": _int(r[i_vol]),
                "turnover": _int(r[i_val]),
                "transactions": _int(r[i_txn]),
            }
        )
    return rows


# ---------------------------------------------------------------------------
# TPEx 上櫃
# ---------------------------------------------------------------------------
def fetch_tpex(d: date) -> list[dict[str, Any]]:
    js = _get_json(
        TPEX_URL,
        {"date": d.strftime("%Y/%m/%d"), "type": "EW", "response": "json"},
    )
    if str(js.get("stat", "")).lower() != "ok" or js.get("date") != d.strftime("%Y%m%d"):
        return []

    tables = js.get("tables") or []
    if not tables or not tables[0].get("data"):
        return []
    table = tables[0]

    f = table["fields"]
    i_code, i_name = _col(f, "代號"), _col(f, "名稱")
    i_close, i_chg = _col(f, "收盤"), _col(f, "漲跌")
    i_open, i_high, i_low = _col(f, "開盤"), _col(f, "最高"), _col(f, "最低")
    i_vol, i_val, i_txn = _col(f, "成交股數"), _col(f, "成交金額(元)"), _col(f, "成交筆數")

    rows: list[dict[str, Any]] = []
    for r in table["data"]:
        close = _dec(r[i_close])
        change = _dec(r[i_chg])  # '+0.11' / '-0.11' / '0.00' / '除息' 等
        rows.append(
            {
                "trade_date": d,
                "market": "TPEx",
                "code": _clean(r[i_code]),
                "name": _clean(r[i_name]),
                "open": _dec(r[i_open]),
                "high": _dec(r[i_high]),
                "low": _dec(r[i_low]),
                "close": close,
                "change": change,
                "change_pct": _change_pct(close, change),
                "volume": _int(r[i_vol]),
                "turnover": _int(r[i_val]),
                "transactions": _int(r[i_txn]),
            }
        )
    return rows


FETCHERS: dict[str, Callable[[date], list[dict[str, Any]]]] = {
    "TWSE": fetch_twse,
    "TPEx": fetch_tpex,
}


# ---------------------------------------------------------------------------
# PostgreSQL Upsert
# ---------------------------------------------------------------------------
_UPDATE_COLS = (
    "name", "open", "high", "low", "close", "change", "change_pct",
    "volume", "turnover", "transactions",
)


def upsert_quotes(db: Session, rows: list[dict[str, Any]], chunk_size: int = 1000) -> int:
    """INSERT ... ON CONFLICT (trade_date, market, code) DO UPDATE"""
    if not rows:
        return 0
    # 同批資料若有重複代號，保留最後一筆，避免 ON CONFLICT 同一列更新兩次而報錯
    dedup = {(r["trade_date"], r["market"], r["code"]): r for r in rows if r["code"]}
    data = list(dedup.values())

    for i in range(0, len(data), chunk_size):
        stmt = pg_insert(DailyQuote).values(data[i : i + chunk_size])
        stmt = stmt.on_conflict_do_update(
            constraint="uq_quote_date_market_code",
            set_={**{c: stmt.excluded[c] for c in _UPDATE_COLS}, "updated_at": func.now()},
        )
        db.execute(stmt)
    return len(data)


# ---------------------------------------------------------------------------
# 抓取流程
# ---------------------------------------------------------------------------
def crawl_market(d: date, market: str, trigger: str = "schedule") -> dict[str, Any]:
    started = datetime.now(TZ)
    status, count, message = "error", 0, None
    try:
        rows = FETCHERS[market](d)
        if not rows:
            status, message = "no_data", "查無資料（非交易日或資料尚未公布）"
        else:
            with session_scope() as db:
                count = upsert_quotes(db, rows)
            status = "success"
    except Exception as exc:  # noqa: BLE001  記錄所有錯誤，不讓排程中斷
        logger.exception("抓取 %s %s 失敗", market, d)
        message = f"{type(exc).__name__}: {exc}"[:1000]

    try:
        with session_scope() as db:
            db.add(
                CrawlLog(
                    trade_date=d, market=market, status=status, rows=count,
                    message=message, trigger=trigger,
                    started_at=started, finished_at=datetime.now(TZ),
                )
            )
    except Exception:  # noqa: BLE001
        logger.exception("寫入 CrawlLog 失敗")

    logger.info("[%s] %s %s -> %s (%d 筆)", trigger, d, market, status, count)
    return {"date": d.isoformat(), "market": market, "status": status, "rows": count, "message": message}


def crawl_date(d: date, trigger: str = "schedule") -> list[dict[str, Any]]:
    results = []
    for idx, market in enumerate(FETCHERS):
        if idx:
            time.sleep(REQUEST_INTERVAL)
        results.append(crawl_market(d, market, trigger))
    return results


def run_daily(trigger: str = "schedule") -> list[dict[str, Any]] | None:
    """排程進入點：抓今天（台北時間）；若已有其他工作在跑就略過"""
    if not crawl_lock.acquire(blocking=False):
        logger.warning("已有抓取工作執行中，略過本次")
        return None
    try:
        return crawl_date(datetime.now(TZ).date(), trigger)
    finally:
        crawl_lock.release()


def run_range(start: date, end: date, trigger: str = "manual") -> list[dict[str, Any]]:
    """回補區間資料（自動略過週末）。呼叫前需自行取得 crawl_lock。"""
    results: list[dict[str, Any]] = []
    d = start
    while d <= end:
        if d.weekday() < 5:
            if results:
                time.sleep(REQUEST_INTERVAL)
            results.extend(crawl_date(d, trigger))
        d += timedelta(days=1)
    return results
