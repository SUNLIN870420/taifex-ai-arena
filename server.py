"""
台指期 1 分 K：歷史下載 → 合併 → 即時服務（含個股／指數歷史下載）

流程：
  1. 登入永豐金 Shioaji（只登入一次，個股下載與台指期服務共用同一次登入）
  2. 台指期歷史資料：依月份下載 1 分 K，每月一個 CSV；全部月份完成後合併成一個 CSV
     - 已完成的月份會跳過；本月每次都會重抓
     - 流量超過 STOP_MB 或資料為空時會停止，隔天再執行會接著抓
     - 尚未全部完成時，即時服務不會啟動（但下方的個股下載仍可使用）
  3. 台指期歷史資料齊全後，即時服務會在「背景執行緒」啟動
     /kbars 回傳「歷史 + 即時」合併後的 1 分 K（同一時間以即時資料為準）
  4. 主執行緒會進入個股／指數互動下載：輸入代號或名稱即可下載歷史 1 分 K，
     下載完成會自動合併成一個 CSV，可直接到「台股歷史交易回測」頁面載入
     - 輸入 exit 結束輸入：若即時服務正在背景運作，程式會繼續保持運作
       （按 Ctrl+C 才會結束程式並登出）；若即時服務沒有啟動，則直接登出並結束
     - 若偵測到非互動環境（例如用排程或 nohup 背景執行，沒有終端機可輸入），
       會自動略過個股下載，直接進入「只提供台指期即時服務」模式

環境變數（金鑰不要寫進程式或網頁）：
  SINOPAC_API_KEY       API Key（未設定時啟動會提示輸入，輸入時不顯示）
  SINOPAC_SECRET_KEY    Secret Key（同上）
  SINOPAC_SIMULATION    1 = 模擬環境（預設），0 = 正式環境
                         ⚠️ 若要下載個股／指數歷史資料，模擬環境通常沒有完整歷史，
                            建議設為 0（正式環境，僅用於查詢歷史資料與報價，不會下單）
  CONTRACT              期貨合約代碼，預設 TXFR1（近月連續合約）
  ALLOW_ORIGIN          允許讀取的網頁來源，預設 https://sunlin870420.github.io
  PORT                  服務埠號，預設 8000
  SKIP_DOWNLOAD         1 = 不檢查台指期歷史下載，直接使用已存在的合併檔
  ENABLE_STOCK_DOWNLOAD 1 = 啟用個股／指數互動下載（預設 1，非互動環境會自動停用）

安裝：
  pip install shioaji flask pandas

啟動：
  python server.py

網頁端的 REAL_API.url 設為 https://你的網址/kbars
"""
import datetime as dt
import getpass
import glob
import os
import sys
import threading
import time

import pandas as pd
import shioaji as sj
from flask import Flask, jsonify, request

# ====== 台指期設定 ======
SIMULATION = os.environ.get("SINOPAC_SIMULATION", "1") == "1"
CONTRACT_NAME = os.environ.get("CONTRACT", "TXFR1")
ALLOW_ORIGIN = os.environ.get("ALLOW_ORIGIN", "https://sunlin870420.github.io")
PORT = int(os.environ.get("PORT", "8000"))
SKIP_DOWNLOAD = os.environ.get("SKIP_DOWNLOAD", "0") == "1"

START = "2020-03-01"        # 台指期歷史資料起始日（最早到 2020/03/02）
STOP_MB = 400               # 今天流量用到這裡就先停，明天再接著抓
FOLDER = "台指期1分K"        # 每個月一個 CSV
MERGED_FILE = "台指期1分K_全部.csv"
CACHE_SECONDS = 5           # 即時資料快取秒數

# ====== 個股／指數下載設定 ======
ENABLE_STOCK_DOWNLOAD = os.environ.get("ENABLE_STOCK_DOWNLOAD", "1") == "1"
STOCK_FOLDER = "1分K資料"            # 每檔一個資料夾，一個月存一個檔，完成後再合併成一個檔
START_STOCK = "2018-12-07"          # 個股最早可抓日期
START_INDEX = "2019-01-23"          # 指數最早可抓日期
# ========================

app = Flask(__name__)
API = None                  # Shioaji 物件（登入後設定，台指期服務與個股下載共用）
HIST = None                 # 台指期歷史 1 分 K（DataFrame：t, o, h, l, c, v；t 為毫秒）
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


def used_mb(api):
    return api.usage().bytes / 1024 / 1024


# ---------- 台指期：歷史下載 ----------
def download_history(api):
    """依月份下載台指期 1 分 K。回傳 True 表示全部月份都已完成，False 表示流量用完或資料為空。"""
    os.makedirs(FOLDER, exist_ok=True)
    contract = getattr(api.Contracts.Futures.TXF, CONTRACT_NAME)

    today = pd.Timestamp.today().normalize()
    month = pd.Timestamp(START).replace(day=1)
    print("開始檢查台指期歷史資料，今天已用流量", round(used_mb(api), 1), "MB")

    while month <= today:
        name = f"{FOLDER}/{month:%Y-%m}.csv"
        this_month = (month.year, month.month) == (today.year, today.month)
        if os.path.exists(name) and not this_month:
            month += pd.offsets.MonthBegin(1)
            continue
        mb = used_mb(api)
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

    print("台指期歷史資料全部下載完成。今天已用流量", round(used_mb(api), 1), "MB")
    return True


def merge_history():
    """把台指期所有月檔合併成一個 CSV，依時間排序並移除重複 K 棒。"""
    files = sorted(glob.glob(os.path.join(FOLDER, "*.csv")))
    frames = [pd.read_csv(f, encoding="utf-8-sig", parse_dates=["時間"]) for f in files]
    df = pd.concat(frames, ignore_index=True)
    before = len(df)
    df = df.drop_duplicates(subset=["時間"], keep="last").sort_values("時間").reset_index(drop=True)
    df.to_csv(MERGED_FILE, index=False, encoding="utf-8-sig")
    print(f"合併 {len(files)} 個月檔，移除重複 {before - len(df):,} 根，共 {len(df):,} 根 → {MERGED_FILE}")


def load_history():
    """讀取台指期合併檔，轉成網頁使用的欄位（t 為毫秒時間戳記，UTC）。"""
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


# ---------- 台指期：即時資料 ----------
def fetch_live(days):
    """向永豐金取得近 days 天的台指期 1 分 K（t 為毫秒）。"""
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


# ---------- Flask（台指期即時服務） ----------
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


def run_flask():
    app.run(host="0.0.0.0", port=PORT, threaded=True, use_reloader=False)


# ---------- 個股／指數：建立查詢表 ----------
def _is_contract(x):
    """判斷是否為真正的合約物件（有字串型態的 code）。Shioaji 的分類容器查不到屬性時會丟 KeyError，所以一律包例外。"""
    try:
        return isinstance(getattr(x, "code"), str)
    except Exception:
        return False


def _iter_contracts(group, depth=0):
    """遞迴走訪 Shioaji 的合約容器（Stocks → 上市／上櫃 → 個別合約），只回傳真正的合約。"""
    if depth > 4:
        return
    try:
        items = list(group)
    except Exception:
        return
    for c in items:
        if isinstance(c, str):                  # 走訪到的是鍵值（例如交易所名稱或代號），改用鍵取值
            try:
                c = group[c]
            except Exception:
                continue
        if _is_contract(c):
            yield c
        else:
            yield from _iter_contracts(c, depth + 1)


def _lookup_code(group, code, depth=0):
    """在合約容器中用代號取合約；容器本身查不到時，往下一層分類（上市、上櫃等）逐一嘗試。"""
    if depth > 3:
        return None
    try:
        c = group[code]
        if _is_contract(c):
            return c
    except Exception:
        pass
    try:
        children = list(group)
    except Exception:
        return None
    for child in children:
        if isinstance(child, str):
            try:
                child = group[child]
            except Exception:
                continue
        if _is_contract(child):
            continue
        found = _lookup_code(child, code, depth + 1)
        if found is not None:
            return found
    return None


def build_lookup(api):
    """掃描個股與指數合約，建立代號、名稱對照表。回傳 (by_code, by_name_list)。
    by_code: {代號: (contract, is_index)}
    by_name_list: [(名稱, 代號, is_index), ...]，名稱比對用（支援部分比對）。
    """
    by_code = {}
    by_name_list = []

    def collect(label, getter, is_index):
        n = 0
        try:
            group = getter()
            for c in _iter_contracts(group):
                code = getattr(c, "code", None)
                try:
                    name = getattr(c, "name", None)
                except Exception:
                    name = None
                if not code:
                    continue
                by_code[code] = (c, is_index)
                if isinstance(name, str) and name:
                    by_name_list.append((name, code, is_index))
                n += 1
        except Exception as e:
            print(f"建立{label}查詢表時發生問題：{e!r}")
        print(f"  {label}：{n:,} 檔")

    collect("個股", lambda: api.Contracts.Stocks, False)
    collect("指數", lambda: api.Contracts.Indexs, True)
    print(f"已建立查詢表：個股／指數合約共 {len(by_code):,} 檔")
    return by_code, by_name_list


def resolve(query, by_code, by_name_list, api=None):
    """用代號或名稱找合約。回傳 (contract, name, is_index) 或 None（找不到時）。"""
    query = query.strip()
    if not query:
        return None
    if query in by_code:
        c, is_index = by_code[query]
        try:
            name = getattr(c, "name", None) or query
        except Exception:
            name = query
        return c, name, is_index

    # 名稱完全相符優先；否則用部分比對，找到多筆時列出讓使用者選
    exact = [x for x in by_name_list if x[0] == query]
    if len(exact) == 1:
        name, code, is_index = exact[0]
        return by_code[code][0], name, is_index

    partial = [x for x in by_name_list if query in x[0]]
    if len(partial) == 1:
        name, code, is_index = partial[0]
        return by_code[code][0], name, is_index
    if len(partial) > 1:
        print(f"找到 {len(partial)} 筆符合「{query}」的名稱，請輸入正確代號：")
        for name, code, is_index in partial[:20]:
            print(f"  {code}　{name}{'（指數）' if is_index else ''}")
        if len(partial) > 20:
            print(f"  ……還有 {len(partial) - 20} 筆未顯示，請輸入更精確的名稱")
        return None

    # 備援：查詢表找不到時，直接用 Shioaji 的代號查詢（先查個股、再查指數；每個容器也會往下一層分類逐一嘗試）
    if api is not None:
        for label, getter, is_index in (("個股", lambda: api.Contracts.Stocks, False),
                                        ("指數", lambda: api.Contracts.Indexs, True)):
            try:
                c = _lookup_code(getter(), query)
            except Exception:
                c = None
            if c is not None:
                try:
                    name = getattr(c, "name", None) or query
                except Exception:
                    name = query
                return c, name, is_index
        try:
            c = api.contracts.get(query)
            if c is not None and _is_contract(c):
                return c, getattr(c, "name", query), query.upper().startswith("IX")
        except Exception:
            pass

    print(f"找不到「{query}」，請確認代號或名稱是否正確")
    return None


# ---------- 個股／指數：下載與合併 ----------
def fetch_one_stock(api, code, name, contract, is_index):
    """抓一檔個股／指數的歷史 1 分 K，依月份存檔。全部抓完回傳 True；流量用完要停就回傳 False。"""
    start_date = START_INDEX if is_index else START_STOCK
    today = pd.Timestamp.today().normalize()
    folder = f"{STOCK_FOLDER}/{code}_{name}"
    os.makedirs(folder, exist_ok=True)
    month = pd.Timestamp(start_date).replace(day=1)

    while month <= today:
        path = f"{folder}/{month:%Y-%m}.csv"
        this_month = (month.year, month.month) == (today.year, today.month)
        if os.path.exists(path) and not this_month:   # 抓過的月份跳過（本月每次都重抓）
            month += pd.offsets.MonthBegin(1)
            continue
        if used_mb(api) > STOP_MB:
            print(f"今天流量快用完了，先停在 {name} {month:%Y-%m}，明天再執行一次會從這裡接著抓。")
            return False
        end = min(month + pd.offsets.MonthEnd(0), today)
        try:
            kbars = api.kbars(contract=contract, start=f"{month:%Y-%m-%d}", end=f"{end:%Y-%m-%d}")
            df = pd.DataFrame({**kbars})
        except Exception as e:
            # 月份早於該檔掛牌日時，部分版本的 shioaji 會回空值或丟錯誤，這裡略過該月繼續下一月
            print(f"{name} {month:%Y-%m}：讀取失敗（{e}），可能早於掛牌日，略過")
            month += pd.offsets.MonthBegin(1)
            continue
        if len(df) > 0:
            df["ts"] = pd.to_datetime(df["ts"])
            df = df[["ts", "Open", "High", "Low", "Close", "Volume"]]
            df.columns = ["時間", "開盤", "最高", "最低", "收盤", "成交量"]
            df.to_csv(path, index=False, encoding="utf-8-sig")
        print(f"{name} {month:%Y-%m}：{len(df):,} 根")
        time.sleep(1)   # 每抓一次休息 1 秒，不要查太快
        month += pd.offsets.MonthBegin(1)

    return True


def merge_one_stock(code, name):
    """把這一檔所有月檔合併成一個 CSV，供「台股歷史交易回測」頁面載入。"""
    folder = f"{STOCK_FOLDER}/{code}_{name}"
    files = sorted(glob.glob(os.path.join(folder, "*.csv")))
    if not files:
        print(f"{name}：目前沒有任何月檔可以合併")
        return
    frames = [pd.read_csv(f, encoding="utf-8-sig", parse_dates=["時間"]) for f in files]
    df = pd.concat(frames, ignore_index=True)
    before = len(df)
    df = df.drop_duplicates(subset=["時間"], keep="last").sort_values("時間").reset_index(drop=True)
    merged_path = f"{STOCK_FOLDER}/{code}_{name}_全部.csv"
    df.to_csv(merged_path, index=False, encoding="utf-8-sig")
    print(f"已合併 {len(files)} 個月檔（移除重複 {before - len(df):,} 根），共 {len(df):,} 根 K 棒")
    print(f"→ {merged_path}")
    print("  這個檔案可以直接到「台股歷史交易回測」頁面用「選擇檔案」載入。")


def stock_download_loop(api):
    """個股／指數互動下載：輸入代號或名稱即可下載，輸入 exit 結束。"""
    by_code, by_name_list = build_lookup(api)
    print()
    print("輸入股票代號或名稱開始下載（例如 2330 或 台積電），輸入 exit 結束")
    while True:
        try:
            query = input("\n股票代號或名稱：").strip()
        except EOFError:
            break
        if query.lower() in ("exit", "quit", "q", ""):
            break
        found = resolve(query, by_code, by_name_list, api)
        if not found:
            continue
        contract, name, is_index = found
        code = contract.code
        print(f"開始下載 {code} {name}{'（指數）' if is_index else ''} ……")
        done = fetch_one_stock(api, code, name, contract, is_index)
        if done:
            merge_one_stock(code, name)
            print(f"{name} 全部下載完成！")
        else:
            print(f"{name} 今天先到這裡，明天再輸入同一個代號會接著抓，不會重複下載已有的月份。")
        print("今天已用流量", round(used_mb(api), 1), "MB")


# ---------- 主流程 ----------
def main():
    global API, HIST
    API = login()

    flask_thread = None
    try:
        # 1) 台指期歷史資料：齊全才啟動即時服務（在背景執行緒，不佔用主執行緒）
        if SKIP_DOWNLOAD and os.path.exists(MERGED_FILE):
            print("SKIP_DOWNLOAD=1，使用既有的台指期合併檔")
            ready = True
        else:
            ready = download_history(API)
            if ready:
                merge_history()
            else:
                print("台指期歷史資料尚未全部下載，暫不啟動即時服務。請明天再執行本程式，會接著下載。")

        if ready:
            HIST = load_history()
            print(f"台指期歷史資料載入完成，共 {len(HIST):,} 根 1 分 K")
            print(f"即時服務啟動於 port {PORT}（背景執行緒），網頁請使用 https://你的網址/kbars")
            flask_thread = threading.Thread(target=run_flask, daemon=True)
            flask_thread.start()

        # 2) 個股／指數互動下載（與台指期服務共用同一次登入）
        if ENABLE_STOCK_DOWNLOAD and sys.stdin.isatty():
            stock_download_loop(API)
        elif ENABLE_STOCK_DOWNLOAD:
            print("偵測到非互動環境（無終端機可輸入），略過個股下載，僅提供台指期即時服務。")

        if flask_thread is not None:
            print("個股下載已結束／略過。台指期即時服務持續運作中，按 Ctrl+C 結束程式。")
            flask_thread.join()
        else:
            print("程式結束")
    except KeyboardInterrupt:
        print("\n收到中斷，準備結束程式……")
    finally:
        # 無論即時服務是否還在背景運作，結束程式前都嘗試登出一次
        # （即時服務執行緒為常駐執行緒，程式結束時會隨主程式一併關閉）
        try:
            API.logout()
        except Exception:
            pass


if __name__ == "__main__":
    main()
    input("按 Enter 關閉視窗")
