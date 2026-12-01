"""FastAPI 路由與 APScheduler 排程整合

啟動方式（於專案根目錄）：
    uvicorn app.main:app --host 0.0.0.0 --port 8000

注意：請勿使用多個 worker 或 --reload 搭配排程，否則排程會被啟動多次。
開發時若要 --reload，可設定環境變數 ENABLE_SCHEDULER=0。
"""
from __future__ import annotations

import logging
import os
import threading
from contextlib import asynccontextmanager
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy import asc, desc, func, nulls_last, or_, select
from sqlalchemy.orm import Session

from app import scraper
from app.database import get_db, init_db
from app.models import CrawlLog, DailyQuote

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("app")

BASE_DIR = Path(__file__).resolve().parent.parent
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))

SCHEDULE_TIMES = [(15, 30), (18, 0)]
scheduler = BackgroundScheduler(timezone=scraper.TZ)


# ---------------------------------------------------------------------------
# Lifespan：建表 + 啟動排程
# ---------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    if os.getenv("ENABLE_SCHEDULER", "1") == "1":
        for hour, minute in SCHEDULE_TIMES:
            scheduler.add_job(
                scraper.run_daily,
                CronTrigger(day_of_week="mon-fri", hour=hour, minute=minute, timezone=scraper.TZ),
                id=f"daily_{hour:02d}{minute:02d}",
                replace_existing=True,
                coalesce=True,
                max_instances=1,
                misfire_grace_time=3600,
            )
        scheduler.start()
        logger.info("排程已啟動：%s", [j.id for j in scheduler.get_jobs()])
    yield
    if scheduler.running:
        scheduler.shutdown(wait=False)


app = FastAPI(title="台股每日行情收集系統", version="1.0.0", lifespan=lifespan)


# ---------------------------------------------------------------------------
# 工具
# ---------------------------------------------------------------------------
def _f(v: Decimal | None) -> float | None:
    return float(v) if v is not None else None


def quote_to_dict(q: DailyQuote) -> dict[str, Any]:
    return {
        "trade_date": q.trade_date.isoformat(),
        "market": q.market,
        "code": q.code,
        "name": q.name,
        "open": _f(q.open),
        "high": _f(q.high),
        "low": _f(q.low),
        "close": _f(q.close),
        "change": _f(q.change),
        "change_pct": _f(q.change_pct),
        "volume": q.volume,
        "turnover": q.turnover,
        "transactions": q.transactions,
    }


def _latest_date(db: Session) -> date | None:
    return db.scalar(select(func.max(DailyQuote.trade_date)))


def _resolve_date(db: Session, d: date | None) -> date:
    d = d or _latest_date(db)
    if d is None:
        raise HTTPException(404, "資料庫尚無資料，請先執行抓取")
    return d


MarketParam = Literal["ALL", "TWSE", "TPEx"]

SORT_COLUMNS = {
    "code": DailyQuote.code,
    "close": DailyQuote.close,
    "change": DailyQuote.change,
    "change_pct": DailyQuote.change_pct,
    "volume": DailyQuote.volume,
    "turnover": DailyQuote.turnover,
    "transactions": DailyQuote.transactions,
}


def _run_in_background(target, *args) -> None:
    """取得鎖後於背景執行緒執行抓取，避免阻塞 API"""
    if not scraper.crawl_lock.acquire(blocking=False):
        raise HTTPException(409, "已有抓取工作執行中，請稍後再試")

    def worker():
        try:
            target(*args)
        finally:
            scraper.crawl_lock.release()

    threading.Thread(target=worker, daemon=True).start()


# ---------------------------------------------------------------------------
# 頁面
# ---------------------------------------------------------------------------
@app.get("/", response_class=HTMLResponse)
def index(request: Request):
    return templates.TemplateResponse(request, "index.html")


# ---------------------------------------------------------------------------
# 查詢 API
# ---------------------------------------------------------------------------
@app.get("/api/dates")
def list_dates(limit: int = Query(60, ge=1, le=500), db: Session = Depends(get_db)):
    rows = db.execute(
        select(DailyQuote.trade_date, func.count())
        .group_by(DailyQuote.trade_date)
        .order_by(DailyQuote.trade_date.desc())
        .limit(limit)
    ).all()
    return [{"date": d.isoformat(), "count": c} for d, c in rows]


@app.get("/api/quotes")
def list_quotes(
    trade_date: date | None = Query(None, alias="date"),
    market: MarketParam = "ALL",
    q: str | None = Query(None, max_length=32, description="代號或名稱關鍵字"),
    sort: str = Query("code"),
    order: Literal["asc", "desc"] = "asc",
    page: int = Query(1, ge=1),
    size: int = Query(50, ge=1, le=200),
    db: Session = Depends(get_db),
):
    d = _resolve_date(db, trade_date)
    if sort not in SORT_COLUMNS:
        raise HTTPException(400, f"sort 僅支援：{', '.join(SORT_COLUMNS)}")

    cond = [DailyQuote.trade_date == d]
    if market != "ALL":
        cond.append(DailyQuote.market == market)
    if q:
        kw = q.strip()
        cond.append(or_(DailyQuote.code.startswith(kw), DailyQuote.name.contains(kw)))

    total = db.scalar(select(func.count()).select_from(DailyQuote).where(*cond)) or 0
    col = SORT_COLUMNS[sort]
    ordering = nulls_last(desc(col)) if order == "desc" else nulls_last(asc(col))
    items = db.scalars(
        select(DailyQuote)
        .where(*cond)
        .order_by(ordering, DailyQuote.code)
        .offset((page - 1) * size)
        .limit(size)
    ).all()

    return {
        "date": d.isoformat(),
        "total": total,
        "page": page,
        "size": size,
        "items": [quote_to_dict(x) for x in items],
    }


@app.get("/api/summary")
def summary(
    trade_date: date | None = Query(None, alias="date"),
    market: MarketParam = "ALL",
    top: int = Query(10, ge=1, le=50),
    db: Session = Depends(get_db),
):
    d = _resolve_date(db, trade_date)
    cond = [DailyQuote.trade_date == d]
    if market != "ALL":
        cond.append(DailyQuote.market == market)

    stats = db.execute(
        select(
            func.count(),
            func.count().filter(DailyQuote.change > 0),
            func.count().filter(DailyQuote.change < 0),
            func.count().filter(DailyQuote.change == 0),
            func.coalesce(func.sum(DailyQuote.turnover), 0),
            func.coalesce(func.sum(DailyQuote.volume), 0),
        ).where(*cond)
    ).one()

    traded = [*cond, DailyQuote.volume > 0, DailyQuote.change_pct.is_not(None)]

    def top_by(*order_by):
        return [quote_to_dict(x) for x in db.scalars(select(DailyQuote).where(*traded).order_by(*order_by).limit(top))]

    return {
        "date": d.isoformat(),
        "market": market,
        "total": stats[0],
        "up": stats[1],
        "down": stats[2],
        "flat": stats[3],
        "turnover": int(stats[4]),
        "volume": int(stats[5]),
        "gainers": top_by(DailyQuote.change_pct.desc()),
        "losers": top_by(DailyQuote.change_pct.asc()),
        "most_active": top_by(DailyQuote.turnover.desc()),
    }


@app.get("/api/stocks/{code}")
def stock_history(code: str, days: int = Query(120, ge=1, le=2000), db: Session = Depends(get_db)):
    rows = db.scalars(
        select(DailyQuote)
        .where(DailyQuote.code == code)
        .order_by(DailyQuote.trade_date.desc())
        .limit(days)
    ).all()
    if not rows:
        raise HTTPException(404, f"查無代號 {code}")
    history = [quote_to_dict(x) for x in reversed(rows)]
    return {"code": code, "name": rows[0].name, "market": rows[0].market, "latest": history[-1], "history": history}


# ---------------------------------------------------------------------------
# 抓取 / 排程管理 API
# ---------------------------------------------------------------------------
@app.post("/api/crawl", status_code=202)
def trigger_crawl(trade_date: date | None = Query(None, alias="date")):
    """手動抓取指定日期（預設今天），背景執行"""
    d = trade_date or date.today()
    _run_in_background(scraper.crawl_date, d, "manual")
    return {"message": f"已開始抓取 {d.isoformat()}"}


@app.post("/api/backfill", status_code=202)
def trigger_backfill(start: date, end: date, force: bool = False):
    """回補區間資料（最多 92 天，略過週末與休市日）。

    預設略過已成功抓取的日期；force=true 時全部重抓。
    """
    if start > end:
        raise HTTPException(400, "start 不可晚於 end")
    if (end - start) > timedelta(days=92):
        raise HTTPException(400, "回補區間最多 92 天")
    _run_in_background(scraper.run_range, start, end, "backfill", force)
    note = "全部重抓" if force else "已成功的日期會略過"
    return {"message": f"已開始回補 {start} ~ {end}（{note}）"}


@app.get("/api/status")
def status(db: Session = Depends(get_db)):
    jobs = [
        {"id": j.id, "next_run": j.next_run_time.isoformat() if j.next_run_time else None}
        for j in scheduler.get_jobs()
    ] if scheduler.running else []
    latest = _latest_date(db)
    return {
        "scheduler_running": scheduler.running,
        "crawling": scraper.crawl_lock.locked(),
        "jobs": jobs,
        "latest_date": latest.isoformat() if latest else None,
    }


@app.get("/api/logs")
def crawl_logs(limit: int = Query(20, ge=1, le=200), db: Session = Depends(get_db)):
    logs = db.scalars(select(CrawlLog).order_by(CrawlLog.id.desc()).limit(limit)).all()
    return [
        {
            "id": x.id,
            "trade_date": x.trade_date.isoformat(),
            "market": x.market,
            "status": x.status,
            "rows": x.rows,
            "message": x.message,
            "trigger": x.trigger,
            "started_at": x.started_at.isoformat(),
            "finished_at": x.finished_at.isoformat() if x.finished_at else None,
        }
        for x in logs
    ]


@app.get("/health")
def health():
    return {"ok": True}
