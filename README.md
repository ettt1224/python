# 台股每日行情收集系統

目前只寫在本地啟動

每個交易日盤後自動抓取 **上市（TWSE）** 與 **上櫃（TPEx）** 全部個股的收盤行情，存入 PostgreSQL，並提供網頁查詢介面。

系統架構、資料流程、資料表與 API 說明請見 [ARCHITECTURE.md](ARCHITECTURE.md)。

## 功能

- **自動收集**：週一至週五 15:30 抓取當日行情，18:00 再補抓一次；上市約 1,400 檔、上櫃約 1,000 檔
- **手動抓取與回補**：可指定單日抓取，或一次回補最多 92 天的歷史資料
- **行情總覽**：漲跌家數、總成交量值，以及漲幅、跌幅、成交金額前 10 名
- **個股列表**：依上市／上櫃篩選、以代號或名稱搜尋、依收盤價、漲跌幅、成交量等欄位排序
- **個股走勢**：點選個股可看近 60／120／250 日收盤價與成交量圖
- **抓取紀錄**：每次抓取的結果、筆數與錯誤訊息都會留下紀錄

## 技術

Python 3、FastAPI、SQLAlchemy 2、APScheduler、PostgreSQL；前端為單一 HTML 檔（原生 JavaScript + Chart.js），不需要建置。

## 快速開始

**1. 安裝套件**

```powershell
python -m venv .venv
.venv\Scripts\pip install -r requirements.txt
```

**2. 建立資料庫並設定連線**

先在 PostgreSQL 建立資料庫：

```sql
CREATE DATABASE twstock ENCODING 'UTF8' TEMPLATE template0;
```

複製設定檔範本，填入資料庫密碼與 port：

```powershell
copy .env.example .env
```

| 變數 | 說明 |
|---|---|
| `DATABASE_URL` | （必填） |
| `ENABLE_SCHEDULER` | `1` 啟用每日排程，`0` 關閉 |

**3. 啟動**

```powershell
.venv\Scripts\uvicorn app.main:app --host 127.0.0.1 --port 8000
```

資料表會在啟動時自動建立。開啟 http://127.0.0.1:8000，第一次使用請展開頁面下方的「抓取管理與紀錄」回補資料。

## 注意事項

- **只在本機執行**：抓取與回補的 API 沒有驗證，請綁 `127.0.0.1`。過量請求可能導致證交所封鎖本機 IP。
- **只能跑單一 process**：不要開多個 worker；開發時要用 `--reload` 請設 `ENABLE_SCHEDULER=0`，否則排程會重複執行。
- **國定假日**：回補只略過週末，國定假日會顯示「無資料」，屬正常現象。
- **`.env` 不要提交**：裡面有資料庫密碼，已列在 `.gitignore`。
