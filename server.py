"""
台指期 1 分 K：歷史下載 → 合併 → 即時服務（單一程式）

流程：
  1. 登入永豐金 Shioaji（只登入一次）
  2. 歷史資料：依月份下載 1 分 K，每月一個 CSV；全部月份完成後合併成一個 CSV
     - 已完成的月份會跳過；本月每次都會重抓
     - 流量超過 STOP_MB 或資料為空時會停止，隔天再執行會接著抓
     - 尚未全部完成時，不會啟動服務
  3. 載入合併後的歷史資料，啟動 Flask 服務
     /kbars 回傳「歷史 + 即時」合併後的 1 分 K（同一時間以即時資料為準）

環境變數（金鑰不要寫進程式或網頁）：
  SINOPAC_API_KEY       API Key（未設定時啟動會提示輸入，輸入時不顯示）
  SINOPAC_SECRET_KEY    Secret Key（同上）
  SINOPAC_SIMULATION    1 = 模擬環境（預設），0 = 正式環境
  CONTRACT              期貨合約代碼，預設 TXFR1（近月連續合約）
  ALLOW_ORIGIN          允許讀取的網頁來源，預設 https://sunlin870420.github.io
  PORT                  服務埠號，預設 8000
  SKIP_DOWNLOAD         1 = 不檢查歷史下載，直接使用已存在的合併檔

安裝：
  pip install shioaji flask pandas

啟動：
  python taifex_server.py

網頁端的 REAL_API.url 設為 https://你的網址/kbars
"""
import datetime as dt
import getpass
import glob
import os
import threading
import time

import pandas as pd
import shioaji as sj
from flask import Flask, jsonify, request

# ====== 設定 ======
SIMULATION = os.environ.get("SINOPAC_SIMULATION", "1") == "1"
CONTRACT_NAME = os.environ.get("CONTRACT", "TXFR1")
ALLOW_ORIGIN = os.environ.get("ALLOW_ORIGIN", "https://sunlin870420.github.io")
PORT = int(os.environ.get("PORT", "8000"))
SKIP_DOWNLOAD = os.environ.get("SKIP_DOWNLOAD", "0") == "1"

START = "2020-03-01"        # 歷史資料起始日（台指期最早到 2020/03/02）
STOP_MB = 400               # 今天流量用到這裡就先停，明天再接著抓
FOLDER = "台指期1分K"        # 每個月一個 CSV
MERGED_FILE = "台指期1分K_全部.csv"
CACHE_SECONDS = 5           # 即時資料快取秒數
# ==================

app = Flask(__name__)
API = None                  # Shioaji 物件（登入後設定）
HIST = None                 # 歷史 1 分 K（DataFrame：t, o, h, l, c, v；t 為毫秒）
_live_lock = threading.Lock()
_cache = {"t": 0.0, "days": None, "data": None}


# ---------- 登入 ----------
def login():
    key = os.environ.get("SINOPAC_API_KEY") or getpass.getpass("請輸入 API Key（輸入時不會顯示）: ")
    secret = os.environ.get("SINOPAC_SECRET_KEY") or getpass.getpass("請輸入 Secret Key（輸入時不會顯示）: ")
    api = sj.Shioaji(simulation=SIMULATION)
    api.login(api_key=key, secret_key=secret)   # 只登入一次，失敗就停，不要一直重試
    print("登入成功")
    return api


# ---------- 歷史下載 ----------
def download_history(api):
    """依月份下載 1 分 K。回傳 True 表示全部月份都已完成，False 表示流量用完或資料為空。"""
    os.makedirs(FOLDER, exist_ok=True)
    contract = getattr(api.Contracts.Futures.TXF, CONTRACT_NAME)

    def used_mb():
        return api.usage().bytes / 1024 / 1024

    today = pd.Timestamp.today().normalize()
    month = pd.Timestamp(START).replace(day=1)
    print("開始檢查歷史資料，今天已用流量", round(used_mb(), 1), "MB")

    while month <= today:
        name = f"{FOLDER}/{month:%Y-%m}.csv"
        this_month = (month.year, month.month) == (today.year, today.month)
        if os.path.exists(name) and not this_month:
            month += pd.offsets.MonthBegin(1)
            continue
        mb = used_mb()
        if mb > STOP_MB:
            print(f"今天流量已用 {mb:.0f} MB，先停在這裡。明天再執行，會從 {month:%Y-%m} 接著抓。")
            return False
        end = min(month + pd.offsets.MonthEnd(0), today)
        kbars = api.kbars(contract=contract, start=f"{month:%Y-%m-%d}", end=f"{end:%Y-%m-%d}")
        df = pd.DataFrame({**kbars})
        if len(df) == 0:
            print(f"{month:%Y-%m}：拿到空的資料（流量可能用完了），先停在這裡，明天再試。")
            return False
        df = df.sort_values("ts")
        out = pd.DataFrame({
            "時間": pd.to_datetime(df["ts"], unit="ns"),
            "開盤": df["Open"].astype(float),
            "最高": df["High"].astype(float),
            "最低": df["Low"].astype(float),
            "收盤": df["Close"].astype(float),
            "成交量": df["Volume"].astype(int),
        })
        out.to_csv(name, index=False, encoding="utf-8-sig")
        print(f"{month:%Y-%m}：{len(out):,} 根 K 棒，存好了")
        time.sleep(1)                       # 每抓一個月休息 1 秒，不要查太快
        month += pd.offsets.MonthBegin(1)

    print("歷史資料全部下載完成。今天已用流量", round(used_mb(), 1), "MB")
    return True


def merge_history():
    """把所有月檔合併成一個 CSV，依時間排序並移除重複 K 棒。"""
    files = sorted(glob.glob(os.path.join(FOLDER, "*.csv")))
    frames = [pd.read_csv(f, encoding="utf-8-sig", parse_dates=["時間"]) for f in files]
    df = pd.concat(frames, ignore_index=True)
    before = len(df)
    df = df.drop_duplicates(subset=["時間"], keep="last").sort_values("時間").reset_index(drop=True)
    df.to_csv(MERGED_FILE, index=False, encoding="utf-8-sig")
    print(f"合併 {len(files)} 個月檔，移除重複 {before - len(df):,} 根，共 {len(df):,} 根 → {MERGED_FILE}")


def load_history():
    """讀取合併檔，轉成網頁使用的欄位（t 為毫秒時間戳記，UTC）。"""
    df = pd.read_csv(MERGED_FILE, encoding="utf-8-sig", parse_dates=["時間"])
    ms = (df["時間"] - pd.Timestamp("1970-01-01")) // pd.Timedelta(milliseconds=1)
    out = pd.DataFrame({
        "t": ms.astype("int64"),
        "o": df["開盤"].astype(float),
        "h": df["最高"].astype(float),
        "l": df["最低"].astype(float),
        "c": df["收盤"].astype(float),
        "v": df["成交量"].astype(int),
    })
    return out.drop_duplicates("t", keep="last").sort_values("t").reset_index(drop=True)


# ---------- 即時資料 ----------
def fetch_live(days):
    """向永豐金取得近 days 天的 1 分 K（t 為毫秒）。"""
    today = dt.date.today()
    start = today - dt.timedelta(days=days)
    end = today + dt.timedelta(days=1)
    contract = getattr(API.Contracts.Futures.TXF, CONTRACT_NAME)
    kb = API.kbars(contract, start=start.isoformat(), end=end.isoformat())
    df = pd.DataFrame({**kb})
    cols = ["t", "o", "h", "l", "c", "v"]
    if df.empty:
        return pd.DataFrame(columns=cols)
    return pd.DataFrame({
        "t": df["ts"].astype("int64") // 1_000_000,   # 奈秒 → 毫秒
        "o": df["Open"].astype(float),
        "h": df["High"].astype(float),
        "l": df["Low"].astype(float),
        "c": df["Close"].astype(float),
        "v": df["Volume"].astype(int),
    })[cols]


def get_live(days):
    """即時資料加上短時間快取，避免網頁每秒請求時重複呼叫永豐金。"""
    with _live_lock:
        now = time.time()
        fresh = now - _cache["t"] < CACHE_SECONDS and _cache["days"] == days
        if not fresh:
            _cache.update(t=now, days=days, data=fetch_live(days))
        return _cache["data"]


# ---------- Flask ----------
@app.after_request
def add_cors(resp):
    resp.headers["Access-Control-Allow-Origin"] = ALLOW_ORIGIN
    resp.headers["Access-Control-Allow-Methods"] = "GET"
    return resp


@app.route("/kbars")
def kbars_route():
    try:
        days = min(max(int(request.args.get("days", 3)), 1), 10)
    except ValueError:
        return jsonify({"error": "days 必須是數字"}), 400
    try:
        live = get_live(days)
    except Exception as e:      # 即時資料取得失敗時回傳錯誤，網頁會顯示讀取失敗並自動重試
        return jsonify({"error": str(e)}), 502

    cut = int(time.time() * 1000) - days * 86400000
    hist = HIST[HIST["t"] >= cut]
    merged = pd.concat([hist, live], ignore_index=True)
    merged = merged.drop_duplicates("t", keep="last").sort_values("t")   # 同一分鐘以即時資料為準
    return jsonify({"bars": merged.to_dict(orient="records")})


@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "contract": CONTRACT_NAME,
        "simulation": SIMULATION,
        "history_rows": 0 if HIST is None else int(len(HIST)),
    })


# ---------- 主流程 ----------
def main():
    global API, HIST
    API = login()

    if SKIP_DOWNLOAD and os.path.exists(MERGED_FILE):
        print("SKIP_DOWNLOAD=1，使用既有的合併檔")
    else:
        done = download_history(API)
        if not done:
            print("歷史資料尚未全部下載，暫不啟動服務。請明天再執行本程式，會接著下載。")
            API.logout()
            return
        merge_history()

    HIST = load_history()
    print(f"歷史資料載入完成，共 {len(HIST):,} 根 1 分 K")
    print(f"即時服務啟動於 port {PORT}，網頁請使用 https://你的網址/kbars")
    app.run(host="0.0.0.0", port=PORT, threaded=True)


if __name__ == "__main__":
    main()
