# 系統架構

專案介紹與安裝方式請見 [README.md](README.md)。

## 架構總覽

```
            ┌──────────────── 單一 Python process（uvicorn） ────────────────┐
            │                                                               │
 瀏覽器 ───▶│  FastAPI (app/main.py)                                        │
 index.html │   ├─ 頁面：GET /                                              │
            │   ├─ 查詢 API：/api/dates /api/quotes /api/summary /api/stocks │──┐
            │   └─ 管理 API：/api/crawl /api/backfill /api/status /api/logs  │  │
            │              │ 背景 thread                                     │  │
            │              ▼                                                │  │ SQLAlchemy
            │  APScheduler ──▶ scraper (app/scraper.py)                     │  │
            │  週一至五 15:30、18:00   │  crawl_lock：同時只跑一個抓取工作   │  │
            └──────────────────────────┼────────────────────────────────────┘  │
                                       │ HTTPS（間隔 3 秒）                     ▼
                     ┌─────────────────┴───────────┐                  ┌──────────────┐
                     ▼                             ▼                  │ PostgreSQL   │
            證交所 MI_INDEX（上市）     櫃買中心 afterTrading/otc（上櫃）  │ daily_quotes │
                                                                      │ crawl_logs   │
                                                                      └──────────────┘
```

Web 伺服器、排程與抓取程式都跑在同一個 process 內，不需要另外的 worker、佇列或 cron。

## 目錄結構

| 路徑 | 職責 |
|---|---|
| [app/main.py](app/main.py) | FastAPI 路由、APScheduler 排程註冊、背景抓取觸發 |
| [app/scraper.py](app/scraper.py) | 呼叫 TWSE / TPEx API、解析欄位、Upsert 入庫、寫抓取紀錄 |
| [app/models.py](app/models.py) | 資料表定義（`DailyQuote`、`CrawlLog`） |
| [app/database.py](app/database.py) | 連線池、Session 管理、建表；未設定 `DATABASE_URL` 時啟動即報錯 |
| [templates/index.html](templates/index.html) | 單頁前端（原生 JS + Chart.js），無建置流程 |
| `.env` | 連線字串與排程開關（不進版控，範本見 `.env.example`） |

## 資料流程

1. **觸發**：排程（週一至五 15:30、18:00，台北時間）、手動抓取（`POST /api/crawl`）或區間回補（`POST /api/backfill`，最多 92 天，自動略過週末）。
2. **鎖**：所有抓取共用 `crawl_lock`，已有工作執行中時手動觸發回 `409`，排程則略過該次。
3. **抓取**：依序呼叫 TWSE、TPEx，請求之間間隔 3 秒以避免觸發來源的頻率限制；HTTP 5xx / 429 自動重試 3 次。
4. **解析**：以欄位名稱定位欄位（來源調整欄位順序不會抓錯），清除 HTML、千分位與 `--` 等符號；漲跌幅由 `漲跌 ÷ (收盤 − 漲跌)` 計算。
5. **寫入**：`INSERT ... ON CONFLICT (trade_date, market, code) DO UPDATE`，每 1,000 筆一批，可重複執行。
6. **紀錄**：每個（日期, 市場）寫一筆 `crawl_logs`，狀態為 `success` / `no_data` / `error`。

## 資料表

**daily_quotes**：每日行情，唯一鍵 `(trade_date, market, code)`

| 欄位 | 說明 |
|---|---|
| `trade_date`, `market`, `code`, `name` | 交易日、`TWSE`/`TPEx`、代號、名稱 |
| `open`, `high`, `low`, `close` | 開高低收（無成交為 NULL） |
| `change`, `change_pct` | 漲跌價差、漲跌幅 %（不比價、除權息等為 NULL） |
| `volume`, `turnover`, `transactions` | 成交股數（非張數）、成交金額（元）、成交筆數 |

索引：`(code, trade_date)` 供個股歷史查詢。

**crawl_logs**：抓取紀錄（日期、市場、狀態、筆數、錯誤訊息、觸發來源、起訖時間）。

## API

| 方法 | 路徑 | 說明 |
|---|---|---|
| GET | `/api/dates` | 有資料的交易日與檔數 |
| GET | `/api/quotes` | 個股行情列表；參數 `date`, `market`, `q`, `sort`, `order`, `page`, `size` |
| GET | `/api/summary` | 漲跌家數、總成交量值、漲幅／跌幅／成交金額排行 |
| GET | `/api/stocks/{code}` | 個股近 N 日歷史（`days`，預設 120） |
| POST | `/api/crawl?date=` | 背景抓取單日（預設今天） |
| POST | `/api/backfill?start=&end=` | 背景回補區間 |
| GET | `/api/status` | 排程狀態、下次執行時間、是否抓取中 |
| GET | `/api/logs` | 最近抓取紀錄 |
| GET | `/health` | 健康檢查 |

互動式文件：啟動後開 `/docs`。

## 設計取捨

- **單一 process**：排程與 `crawl_lock` 都在 process 內，部署簡單；代價是不能開多個 worker，也不能搭配 `--reload`（會重複排程，開發時請設 `ENABLE_SCHEDULER=0`）。
- **資料來源**：證交所 OpenAPI（`openapi.twse.com.tw`）只提供最新一個交易日、無法指定日期，因此使用可指定日期的 `twse.com.tw/rwd` 與 `tpex.org.tw` 端點，才能回補歷史。
- **Upsert 可重複執行**：同一天重抓會覆蓋舊資料，所以 18:00 補抓、重複回補都不會產生重複資料。
- **假日判斷**：只略過週末，國定假日由來源回傳無資料，記為 `no_data`。
