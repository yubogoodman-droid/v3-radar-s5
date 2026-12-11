#!/usr/bin/env python3
"""
重新產生 soxs-sniper.html 的交易資料 (window.SOXS_TRADES / window.SOXS_META)。

儀表板上的 KPI、逐月表、滑價壓力測試、篩選按鈕數字全部由前端 JS 依這份資料即時計算，
所以只要重跑這支腳本，網頁就會跟 soxs_sniper.py 的回測結果完全一致，不會再有手動抄錯的數字。

使用方式：
  python3 build_dashboard.py                     # 2026-07-23 ~ 最新已發布日期，次根開盤進場
  python3 build_dashboard.py --end 2026-11-21
"""

import argparse
import json
import re
from datetime import datetime, timedelta, timezone

import soxs_sniper as S

HTML_PATH = "soxs-sniper.html"
IN_SAMPLE_END = "2026-11-21"  # 參數最後一次調整時所用資料的截止日；之後的交易 = 真正樣本外


def pack_bar(r):
    def rnd(v):
        return None if v is None else round(v, 2)
    return [r["dt"][5:], round(r["open"], 2), round(r["high"], 2), round(r["low"], 2), round(r["close"], 2),
            rnd(r["ma7"]), rnd(r["ma14"]), rnd(r["ma25"]), rnd(r["ma30"]), rnd(r["ma60"]), rnd(r["ma99"]), rnd(r["ma200"])]


def pack_trades(rows, trades):
    out = []
    eq = 0.0
    for no, t in enumerate(trades, 1):
        eq += t["net_ret_pct"]
        lo = max(0, min(t["peak_idx"] - 6, t["entry_idx"] - 24))
        hi = min(len(rows) - 1, max(t["exit_idx"] + 12, t["entry_idx"] + 38))
        bars = [pack_bar(rows[k]) for k in range(lo, hi + 1)]
        out.append({
            "no": no,
            "mode": t.get("mode", "正盤急拉"),
            "p_dt": t["peak_dt"][5:],
            "p_h": t["peak_high"],
            "m2_h": t.get("m2_high"),
            "srg": t["surge_atr"],
            "atr": round(t["atr"], 2),
            "s_dt": t["signal_dt"][5:],
            "e_dt": t["entry_dt"][5:],
            "e_full": t["entry_dt"],
            "e_p": t["entry_p"],
            "sl_p": t["stop_p"],
            "sl_pct": t["stop_dist_pct"],
            "sl_hit": t["sl_hit"],
            "fund": t["funding_pct"],
            "wt": t["rec_weight"],
            "tp1_p": t["tp1_p"],
            "tp1_i": (t["tp1_idx"] - lo) if t["tp1_idx"] >= 0 else -1,
            "x_dt": t["exit_dt"][5:],
            "x_p": t["exit_p"],
            "net": t["net_ret_pct"],
            "s_net": t["sized_net_ret_pct"],
            "eq": round(eq, 2),
            "d4": t["drop_4h_pct"],
            "rsn": t["reason"],
            "oos": t["entry_dt"][:10] > IN_SAMPLE_END,
            "pi": t["peak_idx"] - lo,
            "m2_i": (t["m2_idx"] - lo) if t.get("m2_idx", -1) >= 0 else -1,
            "si": t["signal_idx"] - lo,
            "ei": t["entry_idx"] - lo,
            "xi": t["exit_idx"] - lo,
            "b": bars,
        })
    return out


def main():
    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    ap = argparse.ArgumentParser(description="重新產生 soxs-sniper.html 儀表板資料")
    ap.add_argument("--start", default="2026-07-23")
    ap.add_argument("--end", default=today_utc)
    ap.add_argument("--source", choices=["auto", "binance", "bingx"], default="auto")
    ap.add_argument("--fee-rt", type=float, default=0.10)
    ap.add_argument("--no-cache", action="store_true")
    args = ap.parse_args()

    rows, trades, last_day = S.run_backtest(
        args.start, args.end, args.fee_rt, "next_open", use_cache=not args.no_cache, source=args.source
    )
    eff_start = max(args.start, rows[200]["dt"][:10]) if args.source == "bingx" and len(rows) > 200 else args.start
    S.print_report(trades, f"儀表板資料｜{eff_start} ~ {last_day}｜次根開盤進場｜成本 {args.fee_rt:.2f}%+費率")

    packed = pack_trades(rows, trades)
    meta = {
        "start": eff_start,
        "end": last_day,
        "is_end": IN_SAMPLE_END,
        "fee": args.fee_rt,
        "entry": "next_open",
        "built": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
    }

    html = open(HTML_PATH, encoding="utf-8").read()
    new_block = (
        "window.SOXS_META = " + json.dumps(meta, ensure_ascii=False, separators=(",", ":")) + ";\n"
        "  window.SOXS_TRADES = " + json.dumps(packed, ensure_ascii=False, separators=(",", ":")) + ";\n"
    )
    html, n = re.subn(r"(?:window\.SOXS_META = .*?;\n\s*)?window\.SOXS_TRADES = \[.*?\];\n",
                      lambda _m: new_block, html, count=1, flags=re.S)
    if n != 1:
        raise SystemExit("找不到 soxs-sniper.html 裡的 window.SOXS_TRADES 區塊")
    open(HTML_PATH, "w", encoding="utf-8").write(html)
    print(f"已更新 {HTML_PATH}：{len(packed)} 筆交易，資料期間 {args.start} ~ {last_day}")


if __name__ == "__main__":
    main()
