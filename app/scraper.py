"""抓取 TWSE（上市）& TPEx（上櫃）每日收盤行情，並以 PostgreSQL Upsert 寫入"""
from __future__ import annotations

import logging
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Callable
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import requests
from requests.adapters import HTTPAdapter
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session
from urllib3.util.retry import Retry

from app.database import session_scope
from app.models import CrawlLog, DailyQuote

logger = logging.getLogger("scraper")

TZ = ZoneInfo("Asia/Taipei")

TWSE_URL = "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX"
TPEX_URL = "https://www.tpex.org.tw/www/zh-tw/afterTrading/otc"
HOLIDAY_URL = "https://www.twse.com.tw/rwd/zh/holidaySchedule/holidaySchedule"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/130.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
}

# 頻率限制
REQUEST_INTERVAL = 3.0
# 抓去失敗次數
MAX_CONSECUTIVE_ERRORS = 3
# 等待秒數
LOCK_WAIT_SECONDS = 30 * 60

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


class _HostClient:
    """單一主機專用的 Session，並保證對該主機的請求一次一個、間隔 REQUEST_INTERVAL"""

    def __init__(self) -> None:
        self.session = _build_session()
        self.lock = threading.Lock()
        self.last = float("-inf")

    def get_json(self, url: str, params: dict[str, str]) -> dict[str, Any]:
        with self.lock:
            wait = self.last + REQUEST_INTERVAL - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            try:
                resp = self.session.get(url, params=params, timeout=30)
            finally:
                self.last = time.monotonic()
        resp.raise_for_status()
        return resp.json()


_clients: dict[str, _HostClient] = {}
_clients_lock = threading.Lock()


def _get_json(url: str, params: dict[str, str]) -> dict[str, Any]:
    host = urlsplit(url).netloc
    with _clients_lock:
        client = _clients.get(host)
        if client is None:
            client = _clients[host] = _HostClient()
    return client.get_json(url, params)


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
# 休市日（證交所公告，上櫃市場與上市同步休市）
# ---------------------------------------------------------------------------
_holiday_cache: dict[int, frozenset[date]] = {}
_holiday_lock = threading.Lock()


def holidays(year: int) -> frozenset[date]:
    """取得該年度休市日。取得失敗時回傳空集合（退回只略過週末），且不快取，下次重試。"""
    with _holiday_lock:
        if year in _holiday_cache:
            return _holiday_cache[year]
        try:
            js = _get_json(HOLIDAY_URL, {"date": f"{year}0101", "response": "json"})
            if str(js.get("stat", "")).lower() != "ok":
                raise ValueError(f"stat={js.get('stat')}")
            f = js.get("fields") or []
            i_date, i_name = _col(f, "日期"), _col(f, "名稱")
            days = frozenset(
                d
                for r in js.get("data") or []
                # 「國曆新年開始交易日」「農曆春節前最後交易日」等也列在表上，但當天照常交易
                if not _clean(r[i_name]).endswith("交易日")
                and (d := date.fromisoformat(_clean(r[i_date]))).year == year
            )
        except Exception:  # noqa: BLE001
            logger.warning("取得 %d 年休市日失敗，改為只略過週末", year, exc_info=True)
            return frozenset()
        if days:  # 尚未公告的年度回傳空表，不快取
            _holiday_cache[year] = days
        return days


def is_trading_day(d: date) -> bool:
    return d.weekday() < 5 and d not in holidays(d.year)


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
def _write_log(
    d: date, market: str, status: str, message: str | None, trigger: str,
    started: datetime | None = None, rows: int = 0,
) -> None:
    try:
        with session_scope() as db:
            db.add(
                CrawlLog(
                    trade_date=d, market=market, status=status, rows=rows,
                    message=message, trigger=trigger,
                    started_at=started or datetime.now(TZ), finished_at=datetime.now(TZ),
                )
            )
    except Exception:  # noqa: BLE001
        logger.exception("寫入 CrawlLog 失敗")


def _log_result(d: date, market: str, status: str, message: str | None, trigger: str) -> dict[str, Any]:
    _write_log(d, market, status, message, trigger)
    return {"date": d.isoformat(), "market": market, "status": status, "rows": 0, "message": message}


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

    _write_log(d, market, status, message, trigger, started=started, rows=count)
    logger.info("[%s] %s %s -> %s (%d 筆)", trigger, d, market, status, count)
    return {"date": d.isoformat(), "market": market, "status": status, "rows": count, "message": message}


def _succeeded_dates(market: str, days: list[date]) -> set[date]:
    """crawl_logs 中已成功抓取過的日期"""
    if not days:
        return set()
    with session_scope() as db:
        return set(
            db.scalars(
                select(CrawlLog.trade_date)
                .where(CrawlLog.market == market, CrawlLog.status == "success", CrawlLog.trade_date.in_(days))
                .distinct()
            )
        )


def _crawl_market_days(market: str, days: list[date], trigger: str, force: bool) -> list[dict[str, Any]]:
    """依序抓取單一市場的多個日期；連續失敗 MAX_CONSECUTIVE_ERRORS 次即中止"""
    if force:
        pending = days
    else:
        done = _succeeded_dates(market, days)
        pending = [d for d in days if d not in done]
        if done:
            logger.info("[%s] %s 已成功 %d 天，略過", trigger, market, len(done))

    results: list[dict[str, Any]] = []
    errors = 0
    for i, d in enumerate(pending):
        r = crawl_market(d, market, trigger)
        results.append(r)
        errors = errors + 1 if r["status"] == "error" else 0
        if errors >= MAX_CONSECUTIVE_ERRORS:
            rest = len(pending) - i - 1
            msg = f"連續 {errors} 次失敗，中止抓取（可能被來源限流），剩餘 {rest} 天未抓"
            logger.error("[%s] %s %s", trigger, market, msg)
            results.append(_log_result(d, market, "aborted", msg, trigger))
            break
    return results


def run_range(start: date, end: date, trigger: str = "manual", force: bool = False) -> list[dict[str, Any]]:
    """回補區間資料。呼叫前需自行取得 crawl_lock。

    - 略過週末與證交所公告的休市日
    - force=False 時略過 crawl_logs 已成功的（日期, 市場）
    - 上市、上櫃為不同主機，各用一個 thread 同時抓取，各自遵守請求間隔
    """
    days: list[date] = []
    d = start
    while d <= end:
        if is_trading_day(d):
            days.append(d)
        d += timedelta(days=1)
    if not days:
        return []

    with ThreadPoolExecutor(max_workers=len(FETCHERS), thread_name_prefix="crawl") as ex:
        futures = [ex.submit(_crawl_market_days, m, days, trigger, force) for m in FETCHERS]
        return [r for f in futures for r in f.result()]


def crawl_date(d: date, trigger: str = "schedule", force: bool = True) -> list[dict[str, Any]]:
    """抓取單日。休市日不發送請求，直接記錄 no_data。呼叫前需自行取得 crawl_lock。"""
    if not is_trading_day(d):
        return [_log_result(d, m, "no_data", "休市日（週末或證交所公告休市），未發送請求", trigger) for m in FETCHERS]
    return run_range(d, d, trigger, force)


def run_daily(trigger: str = "schedule") -> list[dict[str, Any]] | None:
    """排程進入點：抓今天（台北時間），已成功的市場會略過。

    若有其他抓取工作（如回補）執行中，最多等待 LOCK_WAIT_SECONDS；
    仍等不到就記錄 skipped，避免當天資料默默漏掉。
    """
    today = datetime.now(TZ).date()
    if not crawl_lock.acquire(timeout=LOCK_WAIT_SECONDS):
        msg = f"等待 {LOCK_WAIT_SECONDS // 60} 分鐘仍有其他抓取工作執行中，略過本次排程"
        logger.warning(msg)
        return [_log_result(today, m, "skipped", msg, trigger) for m in FETCHERS]
    try:
        return crawl_date(today, trigger, force=False)
    finally:
        crawl_lock.release()
