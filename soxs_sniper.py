#!/usr/bin/env python3
"""
SOXSUSDT 5m「創 4 小時高點後 + 同時跌破 MA25 & MA30」起跌點狙擊與回測腳本 (極簡穩健版)
======================================================================================
專注單一標的：SOXSUSDT (Binance 3倍做空半導體永續合約，不加 3 日線濾網、規則極簡)

核心策略邏輯：
  1. 【美股正盤時段】：嚴格限定美股現金正盤 (美東 ET 09:30 ~ 16:00，自動處理夏/冬令時)，
     徹底過濾亞洲盤與週末缺乏現貨報價的無量假破線。
     另外排除 NYSE 休市日 (感恩節、勞動節…)，半天市 (如感恩節隔天) 只在 13:00 ET 收盤前找訊號。
  2. 【起跌觸發條件】：過去 15 根 5m K (75 分鐘) 內創下 4 小時新高，且高點距離綠線 MA(60) >= 5.0 倍
     5m ATR(14)；接著出現實體下跌黑 K 同時收盤跌破 MA(25) 與 MA(30)，且短線 MA(7) 下彎。
  3. 【實盤化進場】：訊號 K 收盤確認後，以「下一根 K 開盤價」市價進場 (預設；可用 --entry close 切回舊版)。
  4. 【純結構前高停損 + 50/50 動態 ATR 止盈】：
     - 初始停損：直接設在剛創下的 4H 高點上方一點點 (4H前高 + 0.2*ATR)，不被進場小反抽洗出場
     - 前 50% 倉位 (TP1)：順向跌達 2.5 倍 ATR 立刻落袋，次根 K 起將尾倉防守移至進場價 + 0.2*ATR
     - 後 50% 尾倉 (TP2)：順向跌達 3.75 倍 ATR 後收盤站回青線 MA(14) 鎖利，或達 6.0 倍 ATR 止盈 (最長持倉 4H)
     - 若 K 棒開盤直接跳空越過停損，以開盤價成交 (不再假設剛好成交在停損價)

資料完整性：
  每天的 zip 下載失敗會自動重試；中間任何一天缺資料或 K 棒時間不連續會直接報錯中止，
  不會再默默跳過 (舊版會因此每次跑出不同結果)。結尾尚未發布的日期會提示並自動截掉。

使用方式：
  python3 soxs_sniper.py                                  # 預設 2026-07-23 ~ 最新已發布日期
  python3 soxs_sniper.py --start 2026-07-23 --end 2026-11-21 --fee-rt 0.08
  python3 soxs_sniper.py --fee-rt 0.25                    # 3 倍高滑價壓力測試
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
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

SYMBOL = "SOXSUSDT"
TZ_TPE = timezone(timedelta(hours=8))
BARS_PER_DAY = 288  # 5m K 一天 288 根

CONFIG = {
    "lookback_after_high": 15,          # 創 4H 高點後 15 根 5m K 內 (75 分鐘內)
    "min_surge_atr": 5.0,               # 4H 高點離綠線 MA(60) >= 5.0 倍 ATR(14)
    "min_parabolic_over_ma25_pct": 2.8, # 若進場時 6 條均線仍呈完美多頭排列 (MA7>14>25>30>60>99)，要求高點離 MA25 至少急拉 >= 2.8%，否則視為「緩步推升的漂亮多頭排列」不逆勢空！
    "peak_stop_buf_atr": 0.2,           # 純結構前高停損：4H 前高 + 0.2 倍 ATR
    "tp1_atr": 2.5,                     # 前 50% 倉位止盈目標：2.5 倍 ATR
    "tp2_atr": 6.0,                     # 後 50% 尾倉止盈目標：6.0 倍 ATR
    "runner_be_buf_atr": 0.2,           # TP1 觸發後，尾倉防守移至進場價 + 0.2 倍 ATR
    "runner_ma14_atr": 3.75,            # 順向跌達 3.75 倍 ATR 後，站回 MA14 移動停利
    "max_hold_bars": 48,                # 最長持倉 48 根 5m K (4 小時)
    "us_open_hm": 930,                  # 美股正盤開盤 09:30 ET
    "us_close_hm": 1600,                # 美股正盤收盤 16:00 ET (訊號 K 的開盤時間須 < 收盤時間)
    "entry_mode": "next_open",          # next_open = 訊號 K 收盤確認後，下一根開盤市價進場；close = 舊版訊號 K 收盤價成交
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


def download_soxs_5m(start_ymd: str, end_ymd: str, retries: int = 5):
    """從 Binance Vision 官方歷史資料庫並行下載 SOXSUSDT 5m 永續合約 K 線

    資料完整性保證：
      - 每天的 zip 遇到逾時/連線錯誤會自動重試 (指數退避)
      - 結尾若有「尚未發布」(HTTP 404) 的日期 → 提示並截掉
      - 中間任何一天缺資料、根數不對、或 K 棒時間不連續 → 直接報錯中止 (絕不默默拼接)
    """
    start_dt = datetime.strptime(start_ymd, "%Y-%m-%d")
    end_dt = datetime.strptime(end_ymd, "%Y-%m-%d")
    dates = []
    cur = start_dt
    while cur <= end_dt:
        dates.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)

    def parse_zip(raw: bytes):
        z = zipfile.ZipFile(io.BytesIO(raw))
        day_rows = []
        for name in z.namelist():
            with z.open(name) as f:
                reader = csv.reader(io.TextIOWrapper(f))
                for r in reader:
                    if not r or r[0] == "open_time" or not r[0].isdigit():
                        continue
                    ts = int(r[0]) // 1000
                    dt_str = datetime.fromtimestamp(ts, TZ_TPE).strftime("%Y-%m-%d %H:%M")
                    day_rows.append({
                        "ts": ts,
                        "dt": dt_str,
                        "open": float(r[1]),
                        "high": float(r[2]),
                        "low": float(r[3]),
                        "close": float(r[4]),
                        "vol": float(r[5]),
                    })
        return day_rows

    def fetch_day(d):
        """回傳 (狀態, rows, 錯誤訊息)；狀態 = ok / not_found / error"""
        url = f"https://data.binance.vision/data/futures/um/daily/klines/{SYMBOL}/5m/{SYMBOL}-5m-{d}.zip"
        last_err = ""
        for attempt in range(retries):
            try:
                with urllib.request.urlopen(url, timeout=20) as resp:
                    raw = resp.read()
                return ("ok", parse_zip(raw), "")
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    return ("not_found", [], "HTTP 404 (尚未發布或不存在)")
                last_err = f"HTTP {e.code}"
            except Exception as e:  # 逾時、連線中斷、zip 損毀…
                last_err = f"{type(e).__name__}: {e}"
            time.sleep(min(8.0, 0.8 * (2 ** attempt)))
        return ("error", [], last_err)

    with ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(fetch_day, dates))

    # 結尾連續 404 的日期 = Binance 還沒發布 → 截掉並提示
    last_ok = len(dates) - 1
    while last_ok >= 0 and results[last_ok][0] == "not_found":
        last_ok -= 1
    if last_ok < 0:
        raise SystemExit(f"[資料錯誤] {start_ymd} ~ {end_ymd} 完全沒有可用的 {SYMBOL} 5m 資料")
    if last_ok < len(dates) - 1:
        print(f"[提示] {dates[last_ok + 1]} ~ {dates[-1]} 的資料 Binance 尚未發布，回測自動截止於 {dates[last_ok]}",
              file=sys.stderr)

    problems = []
    for d, (status, day_rows, err) in zip(dates[:last_ok + 1], results[:last_ok + 1]):
        if status != "ok":
            problems.append(f"{d}: {err}")
        elif len(day_rows) != BARS_PER_DAY:
            problems.append(f"{d}: 只有 {len(day_rows)} 根 (應為 {BARS_PER_DAY})")
    if problems:
        raise SystemExit("[資料錯誤] 以下日期下載失敗或不完整，為避免均線/ATR 被錯誤拼接，回測中止：\n  "
                         + "\n  ".join(problems) + "\n請稍後重跑。")

    rows = [r for _, day_rows, _ in results[:last_ok + 1] for r in day_rows]
    rows.sort(key=lambda x: x["ts"])
    gaps = [(rows[i - 1]["dt"], rows[i]["dt"]) for i in range(1, len(rows)) if rows[i]["ts"] - rows[i - 1]["ts"] != 300]
    if gaps:
        raise SystemExit(f"[資料錯誤] K 棒時間不連續 ({len(gaps)} 處)，例如：{gaps[:3]}")
    return rows


def compute_indicators(rows):
    """計算 MA(7/14/25/30/60/99/200)、ATR(14)、4H 新高與美東盤中時間"""
    n = len(rows)
    closes = [r["close"] for r in rows]
    highs = [r["high"] for r in rows]

    ps = [0.0] * (n + 1)
    for i in range(n):
        ps[i + 1] = ps[i] + closes[i]

    tr_ps = [0.0] * (n + 1)
    for i in range(n):
        r = rows[i]
        if i == 0:
            tr = r["high"] - r["low"]
        else:
            prev_c = closes[i - 1]
            tr = max(r["high"] - r["low"], abs(r["high"] - prev_c), abs(r["low"] - prev_c))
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
        r["atr_pct"] = (r["atr14"] / r["close"] * 100.0) if r["atr14"] else None
        r["high_4h"] = max(highs[i - 47:i + 1]) if i >= 47 else None
        r["is_new_4h_high"] = (i >= 47 and r["high"] >= max(highs[i - 47:i]))

        dt_utc = datetime.fromtimestamp(r["ts"], timezone.utc)
        offset_h = -4 if is_us_dst(dt_utc) else -5
        dt_et = dt_utc + timedelta(hours=offset_h)
        r["et_wd"] = dt_et.weekday()
        r["et_hm"] = dt_et.hour * 100 + dt_et.minute
        r["et_date"] = dt_et.strftime("%Y-%m-%d")


def backtest_soxs(rows: list, backtest_start_dt: str = "2026-07-23 00:00", fee_rt_pct: float = 0.08):
    """執行 SOXSUSDT 極簡穩健回測（無 3 日線濾網、純結構前高停損、零重疊持倉）"""
    cfg = CONFIG
    trades = []
    last_used_peak_idx = -1
    busy_until_idx = -1
    max_hold = cfg["max_hold_bars"]
    next_open = cfg.get("entry_mode", "next_open") == "next_open"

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

        # 1. 美股正盤時段濾網（週一～週五 美東 09:30 ~ 16:00；排除 NYSE 休市日，半天市 13:00 收盤）
        if r["et_wd"] > 4 or r["et_date"] in NYSE_HOLIDAYS:
            continue
        close_hm = NYSE_EARLY_CLOSE.get(r["et_date"], cfg["us_close_hm"])
        if not (cfg["us_open_hm"] <= r["et_hm"] < close_hm):
            continue

        # 2. 核心觸發：收盤同時跌破 MA25 & MA30（前一根還在之上）+ 實體黑K + MA7 下彎
        below_both_now = (r["close"] < r["ma25"]) and (r["close"] < r["ma30"])
        above_prev = (prev["close"] >= prev["ma25"]) or (prev["close"] >= prev["ma30"])
        if not (below_both_now and above_prev):
            continue
        if not (r["close"] < r["open"] and r["ma7"] < prev["ma7"]):
            continue

        atr = r["atr14"]
        if not atr or atr <= 0:
            continue

        # 3. 過去 15 根 K 棒內剛創 4H 新高，且高點離綠線 MA60 >= 5.0 倍 ATR
        win_start = max(48, i - cfg["lookback_after_high"])
        peak_idx = None
        peak_high = -1.0
        for j in range(win_start, i + 1):
            if rows[j]["is_new_4h_high"] and rows[j]["high"] >= peak_high:
                peak_high = rows[j]["high"]
                peak_idx = j

        if peak_idx is None or peak_idx == last_used_peak_idx:
            continue
        if peak_high < max(x["high"] for x in rows[peak_idx:i + 1]):
            continue

        peak_row = rows[peak_idx]
        peak_atr = peak_row["atr14"] or atr
        surge_in_atr = (peak_high - peak_row["ma60"]) / peak_atr
        if surge_in_atr < cfg["min_surge_atr"]:
            continue

        # 4. 避開「多頭排列得太漂亮（6線全多頭且高點未急拉脫離MA25）」的緩步推升通道 (如原 #7 與 #9)
        is_full_bull_stack = (r["ma7"] > r["ma14"] > r["ma25"] > r["ma30"] > r["ma60"] > r["ma99"])
        peak_over_ma25_pct = (peak_high - peak_row["ma25"]) / peak_row["ma25"] * 100.0
        if is_full_bull_stack and peak_over_ma25_pct < cfg["min_parabolic_over_ma25_pct"]:
            last_used_peak_idx = peak_idx
            continue

        # 5. 純結構前高停損 + 50/50 動態 ATR 分批出場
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
        exit_idx = end_k
        exit_p = rows[end_k]["close"]
        mfe_atr = 0.0
        d1 = ""
        d2 = ""

        for k in range(first_k, end_k + 1):
            rk = rows[k]
            fav_atr = (entry_p - rk["low"]) / atr
            if fav_atr > mfe_atr:
                mfe_atr = fav_atr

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
                    d2 = f"尾倉防線({ret2:+.1f}%)" if stop2 < orig_stop else f"尾倉停損({ret2:+.1f}%)"
                elif rk["low"] <= tp2_p:
                    ret2 = (entry_p - tp2_p) / entry_p * 100.0
                    exit_idx = k
                    exit_p = tp2_p
                    d2 = f"尾倉TP2({ret2:+.1f}%)"
                elif mfe_atr >= cfg["runner_ma14_atr"] and rk["close"] > rk["ma14"]:
                    ret2 = (entry_p - rk["close"]) / entry_p * 100.0
                    exit_idx = k
                    exit_p = rk["close"]
                    d2 = f"尾倉MA14({ret2:+.1f}%)"

            if just_hit_tp1:
                stop2 = min(stop2, entry_p + cfg["runner_be_buf_atr"] * atr)

            if tp1_done and ret2 is not None:
                break

        end_ret = (entry_p - rows[end_k]["close"]) / entry_p * 100.0
        if ret1 is None:
            ret1 = end_ret
            d1 = f"4h({ret1:+.1f}%)"
        if ret2 is None:
            ret2 = end_ret
            d2 = f"4h({ret2:+.1f}%)"

        busy_until_idx = exit_idx
        net_ret = 0.5 * ret1 + 0.5 * ret2 - fee_rt_pct
        f4h_low = min(x["low"] for x in rows[entry_idx:min(len(rows), i + 49)])
        drop_4h = (entry_p - f4h_low) / entry_p * 100.0

        trades.append({
            "symbol": SYMBOL,
            "peak_dt": peak_row["dt"],
            "peak_high": round(peak_high, 2),
            "surge_atr": round(surge_in_atr, 1),
            "atr": round(atr, 4),
            "atr_pct": round(r["atr_pct"], 2),
            "signal_dt": r["dt"],
            "entry_dt": rows[entry_idx]["dt"],
            "entry_mode": "next_open" if next_open else "close",
            "entry_p": round(entry_p, 2),
            "stop_p": round(orig_stop, 2),
            "tp1_p": round(tp1_p, 2),
            "tp2_p": round(tp2_p, 2),
            "tp1_hit": tp1_idx >= 0,
            "drop_4h_pct": round(drop_4h, 2),
            "exit_dt": rows[exit_idx]["dt"],
            "exit_p": round(exit_p, 2),
            "net_ret_pct": round(net_ret, 2),
            "reason": f"{d1} + {d2}",
            # 供儀表板繪圖用的 K 棒索引 (對應 rows)
            "peak_idx": peak_idx,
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

    print("=" * 118)
    print(f"【{title}】")
    print(f"  總出手：{n} 筆 ｜ 實戰勝率：{len(wins)}/{n} ({len(wins)/n*100:.1f}%) ｜ 獲利因子 (PF)：{pf:.2f} ｜ 盈虧比：{payoff:.2f}（均賺 {avg_w:+.2f}% / 均賠 {avg_l:+.2f}%）")
    print(f"  累計淨報酬（1x 無槓桿單利）：{tot:+.2f}%（3x 槓桿估算 {tot*3:+.1f}%） ｜ 最大回撤 (MDD)：-{mdd:.2f}% ｜ 最大連虧：{max_cl} 筆")
    print("-" * 118)
    print("  逐月表現：")
    by_m = {}
    for t in trades:
        by_m.setdefault(t["entry_dt"][:7], []).append(t)
    for ym in sorted(by_m):
        arr = by_m[ym]
        w = sum(1 for x in arr if x["net_ret_pct"] > 0)
        print(f"    {ym} | {len(arr):>2} 筆 | 勝率 {w:>2}/{len(arr):<2} ({w/len(arr)*100:5.1f}%) | 月淨利 {sum(x['net_ret_pct'] for x in arr):>+6.2f}%")
    print("-" * 118)
    print(f"{'#':>2} | {'進場時間 (TPE)':<16} | {'進場價':>6} | {'4H高點':>6} | {'前高停損':>6} | {'乖離':>6} | {'4H最大跌':>7} | {'淨損益':>7} | {'動態分批出場明細'}")
    print("-" * 118)
    for idx, t in enumerate(trades, 1):
        star = " ★10/31截圖" if t.get("signal_dt", t["entry_dt"]).startswith("2026-10-31 03:") else ""
        print(
            f"{idx:>2} | {t['entry_dt']:<16} | {t['entry_p']:>6.2f} | "
            f"{t['peak_high']:>6.2f} | {t['stop_p']:>6.2f} | {t['surge_atr']:>4.1f}AT | "
            f"-{t['drop_4h_pct']:>5.2f}% | {t['net_ret_pct']:>+6.2f}% | {t['reason']}{star}"
        )
    print("=" * 118)


def run_backtest(start: str, end: str, fee_rt: float = 0.08, entry_mode: str = "next_open"):
    """下載 + 計算指標 + 回測，回傳 (rows, trades, 實際資料最後日期 YYYY-MM-DD)"""
    CONFIG["entry_mode"] = entry_mode
    warmup_start = (datetime.strptime(start, "%Y-%m-%d") - timedelta(days=3)).strftime("%Y-%m-%d")
    print(f"正在從 Binance 下載 {SYMBOL} 5m 歷史 K 線 ({warmup_start} ~ {end})...")
    rows = download_soxs_5m(warmup_start, end)
    compute_indicators(rows)
    trades = backtest_soxs(rows, backtest_start_dt=f"{start} 00:00", fee_rt_pct=fee_rt)
    last_day = datetime.fromtimestamp(rows[-1]["ts"], timezone.utc).strftime("%Y-%m-%d")
    return rows, trades, last_day


def main():
    yesterday_utc = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
    parser = argparse.ArgumentParser(description="SOXSUSDT 5m 起跌點狙擊 (無 3 日線極簡穩健版)")
    parser.add_argument("--start", default="2026-07-23", help="正式回測起始日 (YYYY-MM-DD)")
    parser.add_argument("--end", default=yesterday_utc, help="正式回測結束日 (YYYY-MM-DD，預設 = 昨天 UTC，未發布的日期自動截掉)")
    parser.add_argument("--fee-rt", type=float, default=0.08, help="來回手續費+滑價總成本 %% (預設 0.08%%)")
    parser.add_argument("--entry", choices=["next_open", "close"], default="next_open",
                        help="進場方式：next_open = 訊號 K 收盤後下一根開盤進場 (預設，實盤可行)；close = 訊號 K 收盤價成交 (舊版，較理想化)")
    parser.add_argument("--export-json", default="", help="匯出交易明細 JSON 路徑")
    args = parser.parse_args()

    rows, trades, last_day = run_backtest(args.start, args.end, args.fee_rt, args.entry)
    entry_label = "次根開盤進場" if args.entry == "next_open" else "訊號K收盤進場"
    print_report(trades, f"SOXSUSDT 5m 起跌點狙擊 (無 3 日線極簡穩健版｜{args.start} ~ {last_day}｜{entry_label}｜成本 {args.fee_rt:.2f}%)")

    if args.export_json:
        with open(args.export_json, "w", encoding="utf-8") as f:
            json.dump(trades, f, ensure_ascii=False, indent=2)
        print(f"已匯出 {len(trades)} 筆交易明細至 {args.export_json}")


if __name__ == "__main__":
    main()
