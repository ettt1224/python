"""SQLAlchemy 資料表定義"""
from datetime import date, datetime
from decimal import Decimal

from sqlalchemy import (
    BigInteger,
    Date,
    DateTime,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


class DailyQuote(Base):
    """每日收盤行情（上市 TWSE + 上櫃 TPEx）"""

    __tablename__ = "daily_quotes"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    market: Mapped[str] = mapped_column(String(8), nullable=False)  # TWSE / TPEx
    code: Mapped[str] = mapped_column(String(16), nullable=False)
    name: Mapped[str] = mapped_column(String(64), nullable=False)

    open: Mapped[Decimal | None] = mapped_column(Numeric(12, 2))
    high: Mapped[Decimal | None] = mapped_column(Numeric(12, 2))
    low: Mapped[Decimal | None] = mapped_column(Numeric(12, 2))
    close: Mapped[Decimal | None] = mapped_column(Numeric(12, 2))
    change: Mapped[Decimal | None] = mapped_column(Numeric(12, 2))      # 漲跌價差
    change_pct: Mapped[Decimal | None] = mapped_column(Numeric(8, 2))   # 漲跌幅 %

    volume: Mapped[int | None] = mapped_column(BigInteger)        # 成交股數
    turnover: Mapped[int | None] = mapped_column(BigInteger)      # 成交金額（元）
    transactions: Mapped[int | None] = mapped_column(Integer)     # 成交筆數

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )

    __table_args__ = (
        # Upsert 依據：同一天、同市場、同代號只會有一筆
        UniqueConstraint("trade_date", "market", "code", name="uq_quote_date_market_code"),
        Index("ix_quote_code_date", "code", "trade_date"),
    )


class CrawlLog(Base):
    """抓取紀錄，方便追蹤排程是否正常"""

    __tablename__ = "crawl_logs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    market: Mapped[str] = mapped_column(String(8), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)  # success / no_data / error
    rows: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    message: Mapped[str | None] = mapped_column(Text)
    trigger: Mapped[str] = mapped_column(String(16), default="schedule", nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
