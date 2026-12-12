"""
永豐金 Shioaji 後端：提供台指期 1 分 K 給網頁（index.html）使用。

環境變數（金鑰不要寫進程式或網頁）：
  SINOPAC_API_KEY       必填，API Key
  SINOPAC_SECRET_KEY    必填，Secret Key
  SINOPAC_SIMULATION    1 = 模擬環境（預設），0 = 正式環境
  CONTRACT              期貨合約代碼，預設 TXFR1（近月連續合約，請依官方文件確認）
  ALLOW_ORIGIN          允許讀取的網頁來源，預設 https://sunlin870420.github.io
  PORT                  服務埠號，預設 8000

安裝：
  pip install shioaji flask pandas

啟動：
  export SINOPAC_API_KEY=...
  export SINOPAC_SECRET_KEY=...
  python server.py

網頁端的 REAL_API.url 設為 http://你的主機:8000/kbars
"""
import datetime as dt
import os
import time

import pandas as pd
import shioaji as sj
from flask import Flask, jsonify, request

ALLOW_ORIGIN = os.environ.get("ALLOW_ORIGIN", "https://sunlin870420.github.io")
CONTRACT_NAME = os.environ.get("CONTRACT", "TXFR1")
SIMULATION = os.environ.get("SINOPAC_SIMULATION", "1") == "1"
CACHE_SECONDS = 10

app = Flask(__name__)

# 登入永豐金 API（金鑰從環境變數讀取）
api = sj.Shioaji(simulation=SIMULATION)
api.login(
    api_key=os.environ["SINOPAC_API_KEY"],
    secret_key=os.environ["SINOPAC_SECRET_KEY"],
)
CONTRACT = getattr(api.Contracts.Futures.TXF, CONTRACT_NAME)

_cache = {"t": 0.0, "days": None, "data": None}


def fetch_bars(days: int):
    """取得近 days 天的 1 分 K，回傳 [{t,o,h,l,c,v}]，t 為毫秒時間戳記。"""
    today = dt.date.today()
    start = today - dt.timedelta(days=days)
    end = today + dt.timedelta(days=1)
    kb = api.kbars(CONTRACT, start=start.isoformat(), end=end.isoformat())
    df = pd.DataFrame({**kb})
    if df.empty:
        return []
    df = df.sort_values("ts")
    bars = []
    for ts, o, h, l, c, v in zip(
        df["ts"], df["Open"], df["High"], df["Low"], df["Close"], df["Volume"]
    ):
        bars.append({
            "t": int(ts) // 1_000_000,  # 奈秒 → 毫秒
            "o": float(o),
            "h": float(h),
            "l": float(l),
            "c": float(c),
            "v": int(v),
        })
    return bars


@app.after_request
def add_cors(resp):
    resp.headers["Access-Control-Allow-Origin"] = ALLOW_ORIGIN
    resp.headers["Access-Control-Allow-Methods"] = "GET"
    return resp


@app.route("/kbars")
def kbars():
    try:
        days = min(max(int(request.args.get("days", 3)), 1), 10)
    except ValueError:
        return jsonify({"error": "days 必須是數字"}), 400

    now = time.time()
    fresh = now - _cache["t"] < CACHE_SECONDS and _cache["days"] == days
    if not fresh:
        try:
            _cache.update(t=now, days=days, data=fetch_bars(days))
        except Exception as e:  # 連線或權限問題時回傳錯誤，網頁會退回模擬行情
            return jsonify({"error": str(e)}), 502
    return jsonify({"bars": _cache["data"]})


@app.route("/health")
def health():
    return jsonify({"ok": True, "contract": CONTRACT_NAME, "simulation": SIMULATION})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
