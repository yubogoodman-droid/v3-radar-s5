#!/usr/bin/env python3
"""
SOXSUSDT 5m「創 4 小時高點後 + 同時跌破 MA25 & MA30」起跌點狙擊與回測腳本 (雙觸發穩健版)
========================================================================================
專注單一標的：SOXSUSDT (Binance 3倍做空半導體永續合約，不加 3 日線濾網、規則極簡)

核心策略邏輯（雙觸發結構）：
  1. 【模式 A｜正盤急拉 (`正盤急拉`)】：
     - 美股現金正盤 (美東 ET 09:30 ~ 16:00，自動處理夏/冬令時，排除 NYSE 休市日、半天市 13:00 ET 收盤)
     - 過去 15 根 5m K (75 分鐘) 內創 4 小時新高，且高點距離綠線 MA(60) >= 5.0 倍 5m ATR(14)
     - 實體下跌黑 K 同時收盤跌破 MA(25) 與 MA(30)（前一根仍在至少一條之上），且短線 MA(7) 下彎
     - 若破線當下 6 條均線仍呈完美多頭排列 (MA7>14>25>30>60>99)，要求高點離 MA(25) >= 3.5 倍去極值 ATR(14)
  2. 【模式 B｜高檔 M 頭右肩破線 (`高檔M頭`)】：
     - 涵蓋美股盤前校正至正盤 (美東 ET 04:00 ~ 16:00，排除 NYSE 休市日、半天市 13:00 ET 收盤)
     - 過去 24 根 5m K (2 小時) 內左峰創 4H 新高，離綠線 MA(60) >= 3.8 倍 ATR(14)
     - M 頭結構確認：左峰後回檔谷底 >= 2.0 倍 ATR，接著反彈打出右肩 (反彈 >= 1.5 倍 ATR、右肩高點 < 左峰且收盤站回 MA25 & MA30)
     - 右肩出現後 6 根 (30 分鐘) 內出現實體黑 K (實體 >= 0.8 ATR)，由前一根收盤同時在 MA25/30 之上一次貫穿跌破雙線
     - 短均已死叉 (MA7 < MA14 且 MA7 下彎)，且整體仍處於多頭高檔位階 (收盤與 MA60 皆在 MA200 之上)
  3. 【實盤化進場】：訊號 K 收盤確認後，以「下一根 K 開盤價」市價進場 (預設；可用 --entry close 切回舊版)。
  4. 【純結構前高停損 + 50/50 動態 ATR 止盈】：
     - 初始停損：直接設在剛創下的 4H 前高上方一點點 (4H前高 + 0.2*ATR)，不被進場小反抽洗出場
     - 前 50% 倉位 (TP1)：順向跌達 2.5 倍 ATR 立刻落袋，次根 K 起將尾倉防守移至進場價 (真正保本)
     - 後 50% 尾倉 (TP2)：TP1 達標後，只要收盤站回青線 MA(14) 立即鎖利，或達 6.0 倍 ATR 止盈 (最長持倉 4H)
     - 若 K 棒開盤直接跳空越過停損，以開盤價成交；同時納入歷史資金費率與雙邊 Taker 手續費 (預設 0.10%)

資料完整性與快取：
  - 歷史整月優先抓 Binance Vision 月包，當月/缺失月份抓日包並快取至 .cache/，冷啟動僅數秒、熱重跑 < 1 秒
  - 尚未出日包的當日已收盤 5m K，先試 Binance Futures REST API (fapi.binance.com)，受限時自動改由 BingX (`NCSKSOXS12USD-USDT`) 補齊（不寫入快取）
  - 可用 `--source bingx` 直接純跑 BingX 5m 永續合約歷史 (保留約 45 天滾動歷史)
  - 支援上市首日 (2026-07-16，179 根 5m K) 暖機；中間任一天缺漏或時間不連續皆報錯中止

使用方式：
  python3 soxs_sniper.py                                  # 預設 2026-07-23 ~ 今天 UTC (Binance Vision + 當日即時補齊)
  python3 soxs_sniper.py --source bingx                   # 純用 BingX SOXS-USDT 永續合約 5m 資料回測
  python3 soxs_sniper.py --max-risk-pct 3.5               # 啟用「以損定倉」：單筆最大停損風險壓在 3.5%
  python3 soxs_sniper.py --fee-rt 0.25                    # 高滑價壓力測試
  python3 soxs_sniper.py --no-cache                       # 略過本地快取強制重新下載
  python3 soxs_sniper.py --entry close                    # 舊版：訊號 K 收盤價直接成交 (較理想化)
  python3 soxs_sniper.py --export-json soxs_trades.json
"""

import argparse
import csv
import io
import json
import sys
import time
import urllib.error
import urllib.request
import zipfile
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

SYMBOL = "SOXSUSDT"
BINGX_SYMBOL = "NCSKSOXS12USD-USDT"
TZ_TPE = timezone(timedelta(hours=8))
BARS_PER_DAY = 288        # 5m K 完整一天 288 根
LISTING_DATE = "2026-07-16"
LISTING_BARS = 179        # SOXSUSDT 上市首日 09:05~23:55 UTC 共 179 根
CACHE_DIR = Path(__file__).resolve().parent / ".cache"

CONFIG = {
    "lookback_after_high": 15,          # 模式 A：創 4H 高點後 15 根 5m K 內 (75 分鐘內)
    "min_surge_atr": 5.0,               # 模式 A：4H 高點離綠線 MA(60) >= 5.0 倍 ATR(14)
    "min_parabolic_over_ma25_atr": 3.5, # 模式 A：若 6 條均線仍呈完美多頭排列 (MA7>14>25>30>60>99)，要求高點離 MA25 >= 3.5 倍去極值 ATR(14)
    "mtop_et_open_hm": 400,             # 模式 B (高檔 M 頭)：涵蓋美股盤前校正至正盤 (04:00 ~ 16:00 ET)
    "mtop_lookback": 24,                # 模式 B：左峰在過去 24 根 5m K 內 (2 小時內)
    "mtop_min_surge_atr": 3.8,          # 模式 B：左峰離綠線 MA(60) >= 3.8 倍 ATR(14)
    "mtop_min_drop_atr": 2.0,           # 模式 B：左峰回檔至中間谷底 >= 2.0 倍 ATR(14)
    "mtop_min_bounce_atr": 1.5,         # 模式 B：谷底反彈至右肩 >= 1.5 倍 ATR(14)（且右肩 < 左峰並站回 MA25/30）
    "mtop_max_bars_after_p2": 6,        # 模式 B：右肩確認後 6 根 K (30 分鐘) 內同時跌破 MA25 & MA30
    "mtop_min_body_atr": 0.8,           # 模式 B：破線黑 K 實體長度 >= 0.8 倍 ATR(14)
    "peak_stop_buf_atr": 0.2,           # 純結構前高停損：4H 前高 + 0.2 倍 ATR
    "tp1_atr": 2.5,                     # 前 50% 倉位止盈目標：2.5 倍 ATR（達標後尾倉移至保本價，且站回 MA14 即鎖利）
    "tp2_atr": 6.0,                     # 後 50% 尾倉止盈目標：6.0 倍 ATR
    "max_hold_bars": 48,                # 最長持倉 48 根 5m K (4 小時)
    "us_open_hm": 930,                  # 美股正盤開盤 09:30 ET
    "us_close_hm": 1600,                # 美股正盤收盤 16:00 ET (訊號 K 開盤時間須 < 收盤時間)
    "entry_mode": "next_open",          # next_open = 訊號 K 收盤確認後，下一根開盤市價進場；close = 舊版訊號 K 收盤價成交
    "ref_max_risk_pct": 3.5,            # 參考「以損定倉」單筆最大停損風險上限 % (供倉位權重建議與報表對照)
}

# NYSE 官方休市日與半天市 (13:00 ET 收盤)，來源：NYSE Group 2026/2027 Holiday & Early Closings Calendar
NYSE_HOLIDAYS = {
    # 2026
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25",
    "2026-06-19", "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
    # 2027
    "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31",
    "2027-06-18", "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24",
}
NYSE_EARLY_CLOSE = {
    "2026-11-27": 1300,
    "2026-12-24": 1300,
    "2027-11-26": 1300,
}
NYSE_CALENDAR_YEARS = {2026, 2027}


def is_us_dst(dt_utc: datetime) -> bool:
    """標準美東夏令時間判斷：3 月第二個週日 07:00 UTC 至 11 月第一個週日 06:00 UTC"""
    y = dt_utc.year
    mar1 = datetime(y, 3, 1, tzinfo=timezone.utc)
    days_to_sun_mar = (6 - mar1.weekday()) % 7
    dst_start = datetime(y, 3, 1 + days_to_sun_mar + 7, 7, 0, tzinfo=timezone.utc)

    nov1 = datetime(y, 11, 1, tzinfo=timezone.utc)
    days_to_sun_nov = (6 - nov1.weekday()) % 7
    dst_end = datetime(y, 11, 1 + days_to_sun_nov, 6, 0, tzinfo=timezone.utc)
    return dst_start <= dt_utc < dst_end


def _fetch_url_bytes(url: str, retries: int = 5):
    """下載二進位檔案並自動重試；回傳 (status, raw_bytes, err_msg)"""
    last_err = ""
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(url, timeout=20) as resp:
                return ("ok", resp.read(), "")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return ("not_found", b"", "HTTP 404 (尚未發布或不存在)")
            last_err = f"HTTP {e.code}"
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"
        time.sleep(min(8.0, 0.8 * (2 ** attempt)))
    return ("error", b"", last_err)


def _expected_bars(ymd: str) -> int:
    return LISTING_BARS if ymd == LISTING_DATE else BARS_PER_DAY


def _parse_kline_zip(raw: bytes):
    z = zipfile.ZipFile(io.BytesIO(raw))
    rows = []
    for name in z.namelist():
        with z.open(name) as f:
            reader = csv.reader(io.TextIOWrapper(f))
            for r in reader:
                if not r or r[0] == "open_time" or not r[0].isdigit():
                    continue
                ts = int(r[0]) // 1000
                dt_str = datetime.fromtimestamp(ts, TZ_TPE).strftime("%Y-%m-%d %H:%M")
                rows.append({
                    "ts": ts,
                    "dt": dt_str,
                    "open": float(r[1]),
                    "high": float(r[2]),
                    "low": float(r[3]),
                    "close": float(r[4]),
                    "vol": float(r[5]),
                })
    return rows


def _fetch_fapi_unarchived_5m(start_day_ymd: str, end_day_ymd: str, last_verified_ts: int = None):
    """嘗試從 Binance Futures 官方 REST API (fapi.binance.com) 補齊尚未出日包的當日已收盤 5m K (不寫入快取)"""
    start_ms = int(datetime.strptime(start_day_ymd, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)
    now_ms = int(time.time() * 1000)
    end_day_end_ms = int((datetime.strptime(end_day_ymd, "%Y-%m-%d") + timedelta(days=1))
                         .replace(tzinfo=timezone.utc).timestamp() * 1000) - 1
    end_ms = min(end_day_end_ms, now_ms)
    if start_ms > end_ms:
        return ([], "尚未到該日開盤時間")

    by_ts = {}
    cur_ms = start_ms
    while cur_ms <= end_ms:
        url = (f"https://fapi.binance.com/fapi/v1/klines?symbol={SYMBOL}&interval=5m"
               f"&startTime={cur_ms}&endTime={end_ms}&limit=1500")
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw_json = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            return ([], f"HTTP {e.code}" + (" (地區受限)" if e.code == 451 else ""))
        except Exception as e:
            return ([], f"{type(e).__name__}: {e}")

        if not isinstance(raw_json, list) or not raw_json:
            break

        for k in raw_json:
            open_ms = int(k[0])
            close_ms = int(k[6])
            if close_ms >= now_ms or open_ms < start_ms or open_ms > end_ms:
                continue
            ts = open_ms // 1000
            by_ts[ts] = {
                "ts": ts,
                "dt": datetime.fromtimestamp(ts, TZ_TPE).strftime("%Y-%m-%d %H:%M"),
                "open": float(k[1]),
                "high": float(k[2]),
                "low": float(k[3]),
                "close": float(k[4]),
                "vol": float(k[5]),
            }

        if len(raw_json) < 1500:
            break
        next_ms = int(raw_json[-1][0]) + 300_000
        if next_ms <= cur_ms:
            break
        cur_ms = next_ms

    tail_rows = [by_ts[t] for t in sorted(by_ts)]
    if not tail_rows:
        return ([], "尚無已收盤 5m K 資料")
    if last_verified_ts is not None and tail_rows[0]["ts"] - last_verified_ts != 300:
        return ([], "與歷史最後一根 K 不連續")
    for idx in range(1, len(tail_rows)):
        if tail_rows[idx]["ts"] - tail_rows[idx - 1]["ts"] != 300:
            return ([], "fapi 回傳 K 棒時間不連續")
    return (tail_rows, "")


def _fetch_bingx_klines_range(start_ms: int, end_ms: int, retries: int = 4):
    """分頁抓取 BingX 永續合約 (BINGX_SYMBOL) 區間內已收盤 5m K 線；回傳 (rows, err_msg)"""
    now_ms = int(time.time() * 1000)
    end_ms = min(end_ms, now_ms)
    if start_ms > end_ms:
        return ([], "尚未到該時間區間")

    by_ts = {}
    chunk_end_ms = end_ms
    step_ms = 900 * 300_000  # BingX 單次 limit=1000，每次往回推進 900 根確保不漏 K 棒
    while chunk_end_ms >= start_ms:
        chunk_start_ms = max(start_ms, chunk_end_ms - step_ms)
        url = (
            f"https://open-api.bingx.com/openApi/swap/v3/quote/klines"
            f"?symbol={BINGX_SYMBOL}&interval=5m&startTime={chunk_start_ms}&endTime={chunk_end_ms}&limit=1000"
        )
        raw_json = None
        last_err = ""
        for attempt in range(retries):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
                with urllib.request.urlopen(req, timeout=12) as resp:
                    parsed = json.loads(resp.read().decode("utf-8"))
                if parsed.get("code", -1) == 100410:
                    last_err = f"BingX code=100410 {parsed.get('msg', '')}".strip()
                else:
                    raw_json = parsed
                    break
            except urllib.error.HTTPError as e:
                last_err = f"HTTP {e.code}"
            except Exception as e:
                last_err = f"{type(e).__name__}: {e}"
            time.sleep(min(5.0, 0.8 * (2 ** attempt)))

        if raw_json is None:
            return ([], last_err)
        if raw_json.get("code", -1) != 0:
            return ([], f"BingX code={raw_json.get('code')} {raw_json.get('msg', '')}".strip())

        arr = raw_json.get("data") or []
        if not arr and by_ts:
            break

        for b in arr:
            open_ms = int(b["time"])
            if open_ms + 300_000 > now_ms or open_ms < start_ms or open_ms > end_ms:
                continue
            ts = open_ms // 1000
            by_ts[ts] = {
                "ts": ts,
                "dt": datetime.fromtimestamp(ts, TZ_TPE).strftime("%Y-%m-%d %H:%M"),
                "open": float(b["open"]),
                "high": float(b["high"]),
                "low": float(b["low"]),
                "close": float(b["close"]),
                "vol": float(b["volume"]),
            }

        chunk_end_ms = chunk_start_ms - 1
        time.sleep(0.08)

    rows = [by_ts[t] for t in sorted(by_ts)]
    if not rows:
        return ([], "BingX 尚無已收盤 5m K 資料")
    for idx in range(1, len(rows)):
        if rows[idx]["ts"] - rows[idx - 1]["ts"] != 300:
            return ([], f"BingX 回傳 K 棒時間不連續 ({rows[idx - 1]['dt']} -> {rows[idx]['dt']})")
    return (rows, "")


def _fetch_bingx_unarchived_5m(start_day_ymd: str, end_day_ymd: str, last_verified_ts: int = None):
    """嘗試從 BingX 公開永續合約 API 補齊尚未出日包的當日已收盤 5m K (不寫入快取)"""
    start_ms = int(datetime.strptime(start_day_ymd, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)
    end_day_end_ms = int((datetime.strptime(end_day_ymd, "%Y-%m-%d") + timedelta(days=1))
                         .replace(tzinfo=timezone.utc).timestamp() * 1000) - 1
    tail_rows, err = _fetch_bingx_klines_range(start_ms, end_day_end_ms)
    if err:
        return ([], err)
    if last_verified_ts is not None and tail_rows[0]["ts"] - last_verified_ts != 300:
        return ([], "BingX 與歷史最後一根 K 不連續")
    return (tail_rows, "")


def download_bingx_full_5m(start_ymd: str, end_ymd: str):
    """從 BingX 公開永續合約 API 下載完整可得區間之 SOXS-USDT 5m K 線"""
    start_ms = int(datetime.strptime(start_ymd, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)
    end_day_end_ms = int((datetime.strptime(end_ymd, "%Y-%m-%d") + timedelta(days=1))
                         .replace(tzinfo=timezone.utc).timestamp() * 1000) - 1
    rows, err = _fetch_bingx_klines_range(start_ms, end_day_end_ms)
    if err:
        raise SystemExit(f"[資料錯誤] BingX {BINGX_SYMBOL} 5m 下載失敗：{err}")
    if rows[0]["ts"] * 1000 > start_ms + 300_000:
        print(
            f"[提示] BingX {BINGX_SYMBOL} 5m 滾動歷史最早保留至 {rows[0]['dt']} TPE，起點自動對齊實際可得資料",
            file=sys.stderr,
        )
    gaps = [(rows[i - 1]["dt"], rows[i]["dt"]) for i in range(1, len(rows)) if rows[i]["ts"] - rows[i - 1]["ts"] != 300]
    if gaps:
        raise SystemExit(f"[資料錯誤] BingX K 棒時間不連續 ({len(gaps)} 處)，例如：{gaps[:3]}")
    return rows


def download_soxs_5m(start_ymd: str, end_ymd: str, retries: int = 5, use_cache: bool = True, source: str = "auto"):
    """下載 SOXS 5m 永續合約 K 線 (source='auto': Binance Vision + fapi/BingX 當日補齊；'bingx': 純 BingX)

    資料完整性保證：
      - 已結束月份優先抓取月包並快取至 .cache/，當月或尚未出月包則併行抓取日包
      - 自動辨識上市首日 (2026-07-16 共 179 根)，暖機日期若早於上市日會自動對齊
      - 結尾若有「尚未發布」(HTTP 404) 的日期 → 先試 fapi.binance.com，auto 模式受限時改由 BingX 補齊已收盤 5m K (不寫快取)
      - 中間任何一天缺資料、根數不對、或 K 棒時間不連續 → 直接報錯中止 (絕不默默拼接)
    """
    if source == "bingx":
        return download_bingx_full_5m(start_ymd, end_ymd)

    if end_ymd < LISTING_DATE:
        raise SystemExit(f"[資料錯誤] {SYMBOL} 於 {LISTING_DATE} 上市，{start_ymd} ~ {end_ymd} 無資料")
    if start_ymd < LISTING_DATE:
        print(f"[提示] {SYMBOL} 於 {LISTING_DATE} 上市，暖機起點自動對齊 {LISTING_DATE}", file=sys.stderr)
        start_ymd = LISTING_DATE

    start_dt = datetime.strptime(start_ymd, "%Y-%m-%d")
    end_dt = datetime.strptime(end_ymd, "%Y-%m-%d")
    dates = []
    cur = start_dt
    while cur <= end_dt:
        dates.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)

    if use_cache:
        CACHE_DIR.mkdir(parents=True, exist_ok=True)

    current_utc_ym = datetime.now(timezone.utc).strftime("%Y-%m")
    by_ym = defaultdict(list)
    for d in dates:
        by_ym[d[:7]].append(d)

    verified_days = {}
    daily_dates = []

    def verify_month_bytes(raw: bytes, ym: str, m_dates: list):
        parsed = _parse_kline_zip(raw)
        by_day = defaultdict(list)
        for row in parsed:
            utc_d = datetime.fromtimestamp(row["ts"], timezone.utc).strftime("%Y-%m-%d")
            by_day[utc_d].append(row)
        for ud, urows in by_day.items():
            if ud[:7] == ym and ud >= LISTING_DATE and len(urows) != _expected_bars(ud):
                return None
        for d in m_dates:
            if len(by_day.get(d, [])) != _expected_bars(d):
                return None
        return by_day

    for ym in sorted(by_ym):
        m_dates = by_ym[ym]
        if ym < current_utc_ym:
            cache_file = CACHE_DIR / f"{SYMBOL}-5m-{ym}.zip"
            resolved = False
            if use_cache and cache_file.exists():
                try:
                    by_day = verify_month_bytes(cache_file.read_bytes(), ym, m_dates)
                    if by_day is not None:
                        for d in m_dates:
                            verified_days[d] = by_day[d]
                        resolved = True
                    else:
                        cache_file.unlink(missing_ok=True)
                except Exception:
                    cache_file.unlink(missing_ok=True)
            if resolved:
                continue

            url = f"https://data.binance.vision/data/futures/um/monthly/klines/{SYMBOL}/5m/{SYMBOL}-5m-{ym}.zip"
            status, raw, _ = _fetch_url_bytes(url, retries=min(retries, 3))
            if status == "ok":
                try:
                    by_day = verify_month_bytes(raw, ym, m_dates)
                    if by_day is not None:
                        if use_cache:
                            cache_file.write_bytes(raw)
                        for d in m_dates:
                            verified_days[d] = by_day[d]
                        resolved = True
                except Exception:
                    pass
            if not resolved:
                daily_dates.extend(m_dates)
        else:
            daily_dates.extend(m_dates)

    daily_dates.sort()
    tail_rows = []

    def fetch_day(d):
        exp = _expected_bars(d)
        cache_file = CACHE_DIR / f"{SYMBOL}-5m-{d}.zip"
        if use_cache and cache_file.exists():
            try:
                day_rows = _parse_kline_zip(cache_file.read_bytes())
                if len(day_rows) == exp:
                    return ("ok", day_rows, "")
                cache_file.unlink(missing_ok=True)
            except Exception:
                cache_file.unlink(missing_ok=True)

        url = f"https://data.binance.vision/data/futures/um/daily/klines/{SYMBOL}/5m/{SYMBOL}-5m-{d}.zip"
        status, raw, err = _fetch_url_bytes(url, retries=retries)
        if status != "ok":
            return (status, [], err)
        try:
            day_rows = _parse_kline_zip(raw)
        except Exception as e:
            return ("error", [], f"{type(e).__name__}: {e}")
        if len(day_rows) != exp:
            return ("error", [], f"只有 {len(day_rows)} 根 (應為 {exp})")
        if use_cache:
            cache_file.write_bytes(raw)
        return ("ok", day_rows, "")

    if daily_dates:
        with ThreadPoolExecutor(max_workers=8) as ex:
            results = list(ex.map(fetch_day, daily_dates))

        last_ok = len(daily_dates) - 1
        while last_ok >= 0 and results[last_ok][0] == "not_found":
            last_ok -= 1

        problems = []
        for d, (status, day_rows, err) in zip(daily_dates[:last_ok + 1], results[:last_ok + 1]):
            if status != "ok":
                problems.append(f"{d}: {err}")
            else:
                verified_days[d] = day_rows
        if problems:
            raise SystemExit("[資料錯誤] 以下日期下載失敗或不完整，為避免均線/ATR 被錯誤拼接，回測中止：\n  "
                             + "\n  ".join(problems) + "\n請稍後重跑。")

        if last_ok < len(daily_dates) - 1:
            tail_start = daily_dates[last_ok + 1]
            tail_end = daily_dates[-1]
            last_verified_ts = max(
                (r["ts"] for day_rows in verified_days.values() for r in day_rows),
                default=None,
            )
            tail_rows, tail_err = _fetch_fapi_unarchived_5m(tail_start, tail_end, last_verified_ts=last_verified_ts)
            if tail_rows:
                print(
                    f"[提示] {tail_start} ~ {tail_end} 尚未出 Binance Vision 日包，已改由 fapi.binance.com 補齊 "
                    f"{len(tail_rows)} 根已收盤 5m K (至 {tail_rows[-1]['dt']} TPE，不寫入快取)",
                    file=sys.stderr,
                )
            elif source == "auto":
                bx_rows, bx_err = _fetch_bingx_unarchived_5m(tail_start, tail_end, last_verified_ts=last_verified_ts)
                if bx_rows:
                    tail_rows = bx_rows
                    print(
                        f"[提示] {tail_start} ~ {tail_end} 尚未出 Binance Vision 日包且 fapi 受限 ({tail_err})，"
                        f"已改由 BingX ({BINGX_SYMBOL}) 即時補齊 {len(tail_rows)} 根已收盤 5m K (至 {tail_rows[-1]['dt']} TPE，不寫入快取)",
                        file=sys.stderr,
                    )
                else:
                    tail_err = f"{tail_err}; BingX: {bx_err}"

            if not tail_rows:
                if not verified_days:
                    raise SystemExit(f"[資料錯誤] {start_ymd} ~ {end_ymd} 完全沒有可用的 {SYMBOL} 5m 資料 ({tail_err})")
                cutoff_day = daily_dates[last_ok] if last_ok >= 0 else max(verified_days)
                print(
                    f"[提示] {tail_start} ~ {tail_end} 的資料 Binance Vision 尚未發布，且即時備援無法取得 "
                    f"({tail_err})，回測自動截止於 {cutoff_day}",
                    file=sys.stderr,
                )

    rows = [r for d in sorted(verified_days) for r in verified_days[d]]
    rows.extend(tail_rows)
    rows.sort(key=lambda x: x["ts"])
    if not rows:
        raise SystemExit(f"[資料錯誤] {start_ymd} ~ {end_ymd} 完全沒有可用的 {SYMBOL} 5m 資料")
    gaps = [(rows[i - 1]["dt"], rows[i]["dt"]) for i in range(1, len(rows)) if rows[i]["ts"] - rows[i - 1]["ts"] != 300]
    if gaps:
        raise SystemExit(f"[資料錯誤] K 棒時間不連續 ({len(gaps)} 處)，例如：{gaps[:3]}")
    return rows


def download_soxs_funding(start_ymd: str, end_ymd: str, retries: int = 4, use_cache: bool = True) -> dict:
    """下載 Binance Vision 月度資金費率紀錄；回傳 {結算分鐘級UTC_ts: fundingRate百分比}"""
    if use_cache:
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
    current_utc_ym = datetime.now(timezone.utc).strftime("%Y-%m")
    y, m = int(start_ymd[:4]), int(start_ymd[5:7])
    ey, em = int(end_ymd[:4]), int(end_ymd[5:7])
    months = []
    while (y, m) <= (ey, em):
        months.append(f"{y:04d}-{m:02d}")
        m += 1
        if m == 13:
            y += 1
            m = 1

    fund_map = {}
    for ym in months:
        cache_file = CACHE_DIR / f"{SYMBOL}-fundingRate-{ym}.zip"
        raw = None
        if use_cache and ym < current_utc_ym and cache_file.exists():
            raw = cache_file.read_bytes()
        else:
            url = f"https://data.binance.vision/data/futures/um/monthly/fundingRate/{SYMBOL}/{SYMBOL}-fundingRate-{ym}.zip"
            status, dl_raw, err = _fetch_url_bytes(url, retries=retries)
            if status == "not_found":
                continue  # 當月尚未出月包屬正常現象
            if status != "ok":
                print(f"[警告] {ym} 資金費率下載失敗 ({err})，該月資金費率暫以 0 計", file=sys.stderr)
                continue
            raw = dl_raw
            if use_cache and ym < current_utc_ym:
                try:
                    zipfile.ZipFile(io.BytesIO(raw)).testzip()
                    cache_file.write_bytes(raw)
                except Exception:
                    pass
        try:
            z = zipfile.ZipFile(io.BytesIO(raw))
            for name in z.namelist():
                with z.open(name) as f:
                    for r in csv.reader(io.TextIOWrapper(f)):
                        if not r or not r[0].isdigit() or len(r) < 3:
                            continue
                        fts = round(int(r[0]) / 1000 / 60) * 60
                        fund_map[fts] = float(r[2]) * 100.0
        except Exception as e:
            if cache_file.exists():
                cache_file.unlink(missing_ok=True)
            print(f"[警告] {ym} 資金費率解析失敗 ({e})，該月資金費率暫以 0 計", file=sys.stderr)
    return fund_map


def compute_indicators(rows):
    """計算 MA(7/14/25/30/60/99/200)、ATR(14)、去極值 ATR(14)、4H 新高與美東盤中時間"""
    n = len(rows)
    closes = [r["close"] for r in rows]
    highs = [r["high"] for r in rows]

    ps = [0.0] * (n + 1)
    for i in range(n):
        ps[i + 1] = ps[i] + closes[i]

    trs = [0.0] * n
    tr_ps = [0.0] * (n + 1)
    for i in range(n):
        r = rows[i]
        if i == 0:
            tr = r["high"] - r["low"]
        else:
            prev_c = closes[i - 1]
            tr = max(r["high"] - r["low"], abs(r["high"] - prev_c), abs(r["low"] - prev_c))
        trs[i] = tr
        tr_ps[i + 1] = tr_ps[i] + tr

    for i in range(n):
        r = rows[i]
        r["ma7"] = (ps[i + 1] - ps[i + 1 - 7]) / 7.0 if i >= 6 else None
        r["ma14"] = (ps[i + 1] - ps[i + 1 - 14]) / 14.0 if i >= 13 else None
        r["ma25"] = (ps[i + 1] - ps[i + 1 - 25]) / 25.0 if i >= 24 else None
        r["ma30"] = (ps[i + 1] - ps[i + 1 - 30]) / 30.0 if i >= 29 else None
        r["ma60"] = (ps[i + 1] - ps[i + 1 - 60]) / 60.0 if i >= 59 else None
        r["ma99"] = (ps[i + 1] - ps[i + 1 - 99]) / 99.0 if i >= 98 else None
        r["ma200"] = (ps[i + 1] - ps[i + 1 - 200]) / 200.0 if i >= 199 else None
        r["atr14"] = (tr_ps[i + 1] - tr_ps[i + 1 - 14]) / 14.0 if i >= 13 else None
        if i >= 14:
            r["atr14_trim"] = sum(sorted(trs[i - 13:i + 1])[:12]) / 12.0
        else:
            r["atr14_trim"] = r["atr14"]
        r["atr_pct"] = (r["atr14"] / r["close"] * 100.0) if r["atr14"] else None
        r["high_4h"] = max(highs[i - 47:i + 1]) if i >= 47 else None
        r["is_new_4h_high"] = (i >= 47 and r["high"] >= max(highs[i - 47:i]))

        dt_utc = datetime.fromtimestamp(r["ts"], timezone.utc)
        offset_h = -4 if is_us_dst(dt_utc) else -5
        dt_et = dt_utc + timedelta(hours=offset_h)
        r["et_wd"] = dt_et.weekday()
        r["et_hm"] = dt_et.hour * 100 + dt_et.minute
        r["et_date"] = dt_et.strftime("%Y-%m-%d")


def find_mtop_right_shoulder(rows: list, p_idx: int, i: int, p_atr: float, cfg: dict):
    """在左峰 p_idx 與破線 K 棒 i 之間，檢查是否形成左高右低的高檔 M 頭結構；回傳 (v_idx, v_low, p2_idx, p2_high) 或 None"""
    p_h = rows[p_idx]["high"]
    p2_lo = max(p_idx + 4, i - cfg["mtop_max_bars_after_p2"])
    if p2_lo >= i:
        return None
    best = None
    for p2 in range(p2_lo, i):
        p2h = rows[p2]["high"]
        if p2h >= p_h:
            continue
        if not (rows[p2]["close"] >= rows[p2]["ma25"] and rows[p2]["close"] >= rows[p2]["ma30"]):
            continue
        v_candidates = range(p_idx + 2, p2 - 1)
        if not v_candidates:
            continue
        v = min(v_candidates, key=lambda k: rows[k]["low"])
        vl = rows[v]["low"]
        if (p_h - vl) / p_atr >= cfg["mtop_min_drop_atr"] and (p2h - vl) / p_atr >= cfg["mtop_min_bounce_atr"]:
            if best is None or p2h > best[3]:
                best = (v, vl, p2, p2h)
    return best


def backtest_soxs(rows: list, backtest_start_dt: str = "2026-07-23 00:00", fee_rt_pct: float = 0.10,
                  fund_map: dict = None, max_risk_pct: float = 0.0):
    """執行 SOXSUSDT 雙觸發穩健回測（正盤急拉 + 盤前/正盤高檔 M 頭、純結構前高停損、零重疊持倉、含資金費率）"""
    cfg = CONFIG
    trades = []
    last_used_peak_idx = -1
    busy_until_idx = -1
    max_hold = cfg["max_hold_bars"]
    next_open = cfg.get("entry_mode", "next_open") == "next_open"
    fmap = fund_map or {}

    years = {int(r["et_date"][:4]) for r in rows if r["dt"] >= backtest_start_dt}
    unknown_years = sorted(years - NYSE_CALENDAR_YEARS)
    if unknown_years:
        print(f"[警告] NYSE 假日表未涵蓋 {unknown_years} 年，這些年份的休市日/半天市不會被過濾，請更新 NYSE_HOLIDAYS",
              file=sys.stderr)

    for i in range(200, len(rows) - 1):
        if i <= busy_until_idx:
            continue
        r = rows[i]
        prev = rows[i - 1]
        if r["dt"] < backtest_start_dt:
            continue

        # 1. 美股工作日濾網（週一～週五，排除 NYSE 休市日，半天市 13:00 ET 收盤）
        if r["et_wd"] > 4 or r["et_date"] in NYSE_HOLIDAYS:
            continue
        close_hm = NYSE_EARLY_CLOSE.get(r["et_date"], cfg["us_close_hm"])

        # 2. 共同破線基礎：實體黑 K 同時收盤跌破 MA25 & MA30 + 短線 MA7 下彎
        below_both_now = (r["close"] < r["ma25"]) and (r["close"] < r["ma30"])
        if not below_both_now:
            continue
        if not (r["close"] < r["open"] and r["ma7"] < prev["ma7"]):
            continue

        atr = r["atr14"]
        if not atr or atr <= 0:
            continue

        triggered = False
        peak_idx = None
        peak_high = -1.0
        surge_in_atr = 0.0
        mode_tag = ""
        m2_idx = -1
        m2_high = None
        m2_dt = ""

        # 3A. 模式 A（正盤急拉）：美股正盤 09:30 ~ close_hm ET，15 根內創 4H 高點離 MA60 >= 5.0 ATR
        above_prev_any = (prev["close"] >= prev["ma25"]) or (prev["close"] >= prev["ma30"])
        if cfg["us_open_hm"] <= r["et_hm"] < close_hm and above_prev_any:
            win_start = max(48, i - cfg["lookback_after_high"])
            p_idx = None
            p_high = -1.0
            for j in range(win_start, i + 1):
                if rows[j]["is_new_4h_high"] and rows[j]["high"] >= p_high:
                    p_high = rows[j]["high"]
                    p_idx = j

            if p_idx is not None and p_idx != last_used_peak_idx and p_high >= max(x["high"] for x in rows[p_idx:i + 1]):
                peak_row = rows[p_idx]
                peak_atr = peak_row["atr14"] or atr
                srg = (p_high - peak_row["ma60"]) / peak_atr
                if srg >= cfg["min_surge_atr"]:
                    # 避開「多頭排列得太漂亮（6線全多頭且高點未急拉脫離MA25）」的緩步推升通道
                    is_full_bull_stack = (r["ma7"] > r["ma14"] > r["ma25"] > r["ma30"] > r["ma60"] > r["ma99"])
                    peak_atr_trim = peak_row["atr14_trim"] or peak_atr
                    peak_over_ma25_atr = (p_high - peak_row["ma25"]) / peak_atr_trim
                    if is_full_bull_stack and peak_over_ma25_atr < cfg["min_parabolic_over_ma25_atr"]:
                        last_used_peak_idx = p_idx
                    else:
                        triggered = True
                        peak_idx, peak_high, surge_in_atr = p_idx, p_high, srg
                        mode_tag = "正盤急拉"

        # 3B. 模式 B（高檔 M 頭）：美股盤前至正盤 04:00 ~ close_hm ET，24 根內左峰創 4H 高點 + M 頭右肩破線
        if not triggered and (cfg["mtop_et_open_hm"] <= r["et_hm"] < close_hm):
            above_prev_both = (prev["close"] >= prev["ma25"]) and (prev["close"] >= prev["ma30"])
            body_atr = (r["open"] - r["close"]) / atr
            high_above_200 = (r["close"] > r["ma200"]) and (r["ma60"] > r["ma200"])
            if above_prev_both and (r["ma7"] < r["ma14"]) and (body_atr >= cfg["mtop_min_body_atr"]) and high_above_200:
                win_start = max(48, i - cfg["mtop_lookback"])
                p_idx = None
                p_high = -1.0
                for j in range(win_start, i - 4):
                    if rows[j]["is_new_4h_high"] and rows[j]["high"] >= p_high:
                        p_high = rows[j]["high"]
                        p_idx = j

                if p_idx is not None and p_idx != last_used_peak_idx and p_high >= max(x["high"] for x in rows[p_idx:i + 1]):
                    peak_row = rows[p_idx]
                    peak_atr = peak_row["atr14"] or atr
                    srg = (p_high - peak_row["ma60"]) / peak_atr
                    if srg >= cfg["mtop_min_surge_atr"]:
                        m_info = find_mtop_right_shoulder(rows, p_idx, i, peak_atr, cfg)
                        if m_info is not None:
                            _, _, m2_idx, m2_high = m_info
                            m2_dt = rows[m2_idx]["dt"]
                            triggered = True
                            peak_idx, peak_high, surge_in_atr = p_idx, p_high, srg
                            mode_tag = "高檔M頭"

        if not triggered:
            continue

        peak_row = rows[peak_idx]

        # 4. 純結構前高停損 + 50/50 動態 ATR 分批出場
        last_used_peak_idx = peak_idx
        orig_stop = peak_high + cfg["peak_stop_buf_atr"] * atr
        if next_open:
            # 實盤：訊號 K 收盤確認後才下單 → 以下一根 K 的開盤價成交，下一根 K 本身也納入出場判斷
            entry_idx = i + 1
            entry_p = rows[entry_idx]["open"]
            first_k = entry_idx
            if entry_p >= orig_stop:
                continue  # 開盤已跳空越過停損，放棄這筆
        else:
            entry_idx = i
            entry_p = r["close"]
            first_k = i + 1
        tp1_p = entry_p - cfg["tp1_atr"] * atr
        tp2_p = entry_p - cfg["tp2_atr"] * atr

        stop1 = orig_stop
        stop2 = orig_stop
        tp1_done = False
        ret1 = None
        ret2 = None
        tp1_idx = -1
        end_k = min(len(rows) - 1, i + max_hold)
        truncated = (i + max_hold >= len(rows))
        exit_idx = end_k
        exit_p = rows[end_k]["close"]
        d1 = ""
        d2 = ""

        for k in range(first_k, end_k + 1):
            rk = rows[k]
            just_hit_tp1 = False
            if not tp1_done:
                if rk["high"] >= stop1:
                    fill1 = max(stop1, rk["open"])  # 跳空越過停損 → 開盤價成交
                    ret1 = (entry_p - fill1) / entry_p * 100.0
                    tp1_done = True
                    d1 = f"停損({ret1:+.1f}%)"
                elif rk["low"] <= tp1_p:
                    ret1 = (entry_p - tp1_p) / entry_p * 100.0
                    tp1_done = True
                    tp1_idx = k
                    just_hit_tp1 = True
                    d1 = f"半倉TP1({ret1:+.1f}%)"

            if ret2 is None:
                if rk["high"] >= stop2:
                    fill2 = max(stop2, rk["open"])  # 跳空越過停損 → 開盤價成交
                    ret2 = (entry_p - fill2) / entry_p * 100.0
                    exit_idx = k
                    exit_p = fill2
                    d2 = f"尾倉保本({ret2:+.1f}%)" if stop2 < orig_stop else f"尾倉停損({ret2:+.1f}%)"
                elif rk["low"] <= tp2_p:
                    ret2 = (entry_p - tp2_p) / entry_p * 100.0
                    exit_idx = k
                    exit_p = tp2_p
                    d2 = f"尾倉TP2({ret2:+.1f}%)"
                elif tp1_done and (not just_hit_tp1) and rk["close"] > rk["ma14"]:
                    ret2 = (entry_p - rk["close"]) / entry_p * 100.0
                    exit_idx = k
                    exit_p = rk["close"]
                    d2 = f"尾倉MA14({ret2:+.1f}%)"

            if just_hit_tp1:
                stop2 = min(stop2, entry_p)  # TP1 達標後次根起將尾倉防守移至真正保本價

            if tp1_done and ret2 is not None:
                break

        end_tag = "未平倉" if truncated else "4h"
        end_ret = (entry_p - rows[end_k]["close"]) / entry_p * 100.0
        if ret1 is None:
            ret1 = end_ret
            d1 = f"{end_tag}({ret1:+.1f}%)"
        if ret2 is None:
            ret2 = end_ret
            d2 = f"{end_tag}({ret2:+.1f}%)"

        busy_until_idx = exit_idx
        funding_pct = sum(fmap.get(x["ts"], 0.0) for x in rows[entry_idx + 1:exit_idx + 1] if (x["ts"] % (8 * 3600)) == 0)
        raw_net_ret = 0.5 * ret1 + 0.5 * ret2 - fee_rt_pct + funding_pct
        stop_dist_pct = (orig_stop - entry_p) / entry_p * 100.0
        rec_wt = min(1.0, cfg["ref_max_risk_pct"] / stop_dist_pct)
        pos_wt = min(1.0, max_risk_pct / stop_dist_pct) if max_risk_pct > 0 else 1.0
        net_ret = raw_net_ret * pos_wt

        f4h_low = min(x["low"] for x in rows[entry_idx:min(len(rows), i + 49)])
        drop_4h = (entry_p - f4h_low) / entry_p * 100.0

        trades.append({
            "symbol": SYMBOL,
            "mode": mode_tag,
            "peak_dt": peak_row["dt"],
            "peak_high": round(peak_high, 2),
            "m2_dt": m2_dt,
            "m2_high": round(m2_high, 2) if m2_high is not None else None,
            "surge_atr": round(surge_in_atr, 1),
            "atr": round(atr, 4),
            "atr_pct": round(r["atr_pct"], 2),
            "signal_dt": r["dt"],
            "entry_dt": rows[entry_idx]["dt"],
            "entry_mode": "next_open" if next_open else "close",
            "entry_p": round(entry_p, 2),
            "stop_p": round(orig_stop, 2),
            "stop_dist_pct": round(stop_dist_pct, 2),
            "tp1_p": round(tp1_p, 2),
            "tp2_p": round(tp2_p, 2),
            "tp1_hit": tp1_idx >= 0,
            "sl_hit": ("停損" in d1),
            "fee_rt_pct": round(fee_rt_pct, 3),
            "funding_pct": round(funding_pct, 3),
            "pos_weight": round(pos_wt, 2),
            "rec_weight": round(rec_wt, 2),
            "raw_net_ret_pct": round(raw_net_ret, 2),
            "sized_net_ret_pct": round(raw_net_ret * rec_wt, 2),
            "drop_4h_pct": round(drop_4h, 2),
            "exit_dt": rows[exit_idx]["dt"],
            "exit_p": round(exit_p, 2),
            "net_ret_pct": round(net_ret, 2),
            "reason": f"{d1} + {d2}",
            # 供儀表板繪圖用的 K 棒索引 (對應 rows)
            "peak_idx": peak_idx,
            "m2_idx": m2_idx,
            "signal_idx": i,
            "entry_idx": entry_idx,
            "tp1_idx": tp1_idx,
            "exit_idx": exit_idx,
        })

    return trades


def print_report(trades: list, title: str):
    n = len(trades)
    if n == 0:
        print(f"【{title}】無符合條件之交易。")
        return

    wins = [t for t in trades if t["net_ret_pct"] > 0]
    losses = [t for t in trades if t["net_ret_pct"] <= 0]
    tot = sum(t["net_ret_pct"] for t in trades)
    avg_w = sum(t["net_ret_pct"] for t in wins) / len(wins) if wins else 0.0
    avg_l = sum(t["net_ret_pct"] for t in losses) / len(losses) if losses else 0.0
    pf = (sum(t["net_ret_pct"] for t in wins) / abs(sum(t["net_ret_pct"] for t in losses))) if losses else 99.9
    payoff = (avg_w / abs(avg_l)) if avg_l < 0 else 99.9
    tot_fund = sum(t.get("funding_pct", 0.0) * t.get("pos_weight", 1.0) for t in trades)
    worst_pot = max((t.get("stop_dist_pct", 0.0) + t.get("fee_rt_pct", 0.10)) * t.get("pos_weight", 1.0) for t in trades)

    eq = 0.0
    peak_eq = 0.0
    mdd = 0.0
    max_cl = 0
    cur_cl = 0
    for t in trades:
        eq += t["net_ret_pct"]
        if eq > peak_eq:
            peak_eq = eq
        if peak_eq - eq > mdd:
            mdd = peak_eq - eq
        if t["net_ret_pct"] <= 0:
            cur_cl += 1
            max_cl = max(max_cl, cur_cl)
        else:
            cur_cl = 0

    sz_vals = [t.get("sized_net_ret_pct", t["net_ret_pct"]) for t in trades]
    sz_tot = sum(sz_vals)
    sz_gp = sum(v for v in sz_vals if v > 0)
    sz_gl = abs(sum(v for v in sz_vals if v <= 0))
    sz_pf = (sz_gp / sz_gl) if sz_gl > 0 else 99.9
    sz_eq = sz_pk = sz_mdd = 0.0
    for v in sz_vals:
        sz_eq += v
        sz_pk = max(sz_pk, sz_eq)
        sz_mdd = max(sz_mdd, sz_pk - sz_eq)

    print("=" * 135)
    print(f"【{title}】")
    print(f"  總出手：{n} 筆 ｜ 實戰勝率：{len(wins)}/{n} ({len(wins)/n*100:.1f}%) ｜ 獲利因子 (PF)：{pf:.2f} ｜ 盈虧比：{payoff:.2f}（均賺 {avg_w:+.2f}% / 均賠 {avg_l:+.2f}%）")
    print(f"  累計淨報酬：{tot:+.2f}% ｜ 最大回撤 (MDD)：-{mdd:.2f}% ｜ 最大連虧：{max_cl} 筆 ｜ 最慘單筆潛在停損：-{worst_pot:.2f}% ｜ 資金費率：{tot_fund:+.3f}%")
    print(f"  以損定倉參考 (單筆停損上限 {CONFIG['ref_max_risk_pct']:.1f}%)：累計 {sz_tot:+.2f}% ｜ PF {sz_pf:.2f} ｜ MDD -{sz_mdd:.2f}% ｜ 最慘停損幅 -{CONFIG['ref_max_risk_pct']:.2f}%")
    print("-" * 135)
    print("  逐月表現：")
    by_m = {}
    for t in trades:
        by_m.setdefault(t["entry_dt"][:7], []).append(t)
    for ym in sorted(by_m):
        arr = by_m[ym]
        w = sum(1 for x in arr if x["net_ret_pct"] > 0)
        print(f"    {ym} | {len(arr):>2} 筆 | 勝率 {w:>2}/{len(arr):<2} ({w/len(arr)*100:5.1f}%) | 月淨利 {sum(x['net_ret_pct'] for x in arr):>+6.2f}%")
    print("-" * 135)
    print(f"{'#':>2} | {'模式':<4} | {'進場時間 (TPE)':<16} | {'進場價':>6} | {'4H高點':>6} | {'前高停損':>6} | {'停損幅':>7} | {'乖離':>6} | {'4H最大跌':>7} | {'淨損益':>7} | {'動態分批出場明細'}")
    print("-" * 135)
    for idx, t in enumerate(trades, 1):
        sig_dt = t.get("signal_dt", t["entry_dt"])
        ent_dt = t["entry_dt"]
        star = ""
        if sig_dt.startswith("2026-10-31 03:"):
            star = " ★10/31截圖"
        elif sig_dt.startswith("2026-12-11 17:1") or ent_dt.startswith("2026-12-11 17:2"):
            star = " ★12/11截圖"
        mode_lbl = "M頭 " if t.get("mode") == "高檔M頭" else "正盤"
        print(
            f"{idx:>2} | {mode_lbl} | {t['entry_dt']:<16} | {t['entry_p']:>6.2f} | "
            f"{t['peak_high']:>6.2f} | {t['stop_p']:>6.2f} | -{t['stop_dist_pct']:>5.2f}% | {t['surge_atr']:>4.1f}AT | "
            f"-{t['drop_4h_pct']:>5.2f}% | {t['net_ret_pct']:>+6.2f}% | {t['reason']}{star}"
        )
    print("=" * 135)


def run_backtest(start: str, end: str, fee_rt: float = 0.10, entry_mode: str = "next_open",
                 use_cache: bool = True, max_risk_pct: float = 0.0, source: str = "auto"):
    """下載 K 線 + 資金費率 + 計算指標 + 回測，回傳 (rows, trades, 實際資料最後日期 YYYY-MM-DD)"""
    CONFIG["entry_mode"] = entry_mode
    warmup_start = (datetime.strptime(start, "%Y-%m-%d") - timedelta(days=3)).strftime("%Y-%m-%d")
    src_label = f"BingX {BINGX_SYMBOL}" if source == "bingx" else SYMBOL
    print(f"正在載入 {src_label} 5m K 線" + ("" if source == "bingx" else "與資金費率") + f" ({warmup_start} ~ {end})...")
    rows = download_soxs_5m(warmup_start, end, use_cache=use_cache, source=source)
    last_day = datetime.fromtimestamp(rows[-1]["ts"], timezone.utc).strftime("%Y-%m-%d")
    fund_map = {} if source == "bingx" else download_soxs_funding(start, last_day, use_cache=use_cache)
    compute_indicators(rows)
    effective_start = max(start, rows[200]["dt"][:10]) if source == "bingx" and len(rows) > 200 else start
    trades = backtest_soxs(rows, backtest_start_dt=f"{effective_start} 00:00", fee_rt_pct=fee_rt,
                           fund_map=fund_map, max_risk_pct=max_risk_pct)
    return rows, trades, last_day


def main():
    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    parser = argparse.ArgumentParser(description="SOXSUSDT 5m 起跌點狙擊 (正盤急拉 + 高檔M頭雙觸發穩健版)")
    parser.add_argument("--start", default="2026-07-23", help="正式回測起始日 (YYYY-MM-DD)")
    parser.add_argument("--end", default=today_utc, help="正式回測結束日 (YYYY-MM-DD，預設 = 今天 UTC，未出日包自動即時補齊)")
    parser.add_argument("--source", choices=["auto", "binance", "bingx"], default="auto",
                        help="資料來源：auto = Binance Vision + fapi/BingX 即時補齊 (預設)；binance = 僅 Binance；bingx = 純 BingX")
    parser.add_argument("--fee-rt", type=float, default=0.10, help="來回手續費+滑價總成本 %% (預設 0.10%%)")
    parser.add_argument("--max-risk-pct", type=float, default=0.0,
                        help="若 > 0，啟用以損定倉：單筆部位 = min(1x, max_risk_pct / 停損距離%%)")
    parser.add_argument("--entry", choices=["next_open", "close"], default="next_open",
                        help="進場方式：next_open = 訊號 K 收盤後下一根開盤進場 (預設，實盤可行)；close = 訊號 K 收盤價成交 (舊版，較理想化)")
    parser.add_argument("--no-cache", action="store_true", help="略過本地 .cache/ 強制重新從 Binance Vision 下載")
    parser.add_argument("--export-json", default="", help="匯出交易明細 JSON 路徑")
    args = parser.parse_args()

    rows, trades, last_day = run_backtest(
        args.start, args.end, args.fee_rt, args.entry,
        use_cache=not args.no_cache, max_risk_pct=args.max_risk_pct, source=args.source,
    )
    entry_label = "次根開盤進場" if args.entry == "next_open" else "訊號K收盤進場"
    size_label = f"以損定倉≤{args.max_risk_pct:.1f}%" if args.max_risk_pct > 0 else "1x固定名義"
    report_start = max(args.start, rows[200]["dt"][:10]) if args.source == "bingx" and len(rows) > 200 else args.start
    title_sym = f"BingX SOXS-USDT 5m 起跌點狙擊" if args.source == "bingx" else "SOXSUSDT 5m 起跌點狙擊"
    cost_label = f"成本 {args.fee_rt:.2f}%" if args.source == "bingx" else f"成本 {args.fee_rt:.2f}%+費率"
    print_report(trades, f"{title_sym} ({report_start} ~ {last_day}｜{entry_label}｜{size_label}｜{cost_label})")

    if args.export_json:
        with open(args.export_json, "w", encoding="utf-8") as f:
            json.dump(trades, f, ensure_ascii=False, indent=2)
        print(f"已匯出 {len(trades)} 筆交易明細至 {args.export_json}")


if __name__ == "__main__":
    main()
