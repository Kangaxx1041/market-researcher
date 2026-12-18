import json
import os
from datetime import datetime, timezone, timedelta
import yfinance as yf
import gspread
from google.oauth2.service_account import Credentials

# ============================================================================
# 官方一级核弹静态日历 (2026年末 – 2027全年 + 2028年1月过渡锚)
# 数据来源：Federal Reserve / BLS / BEA 官方发布计划，已按 2027 美东夏/冬令时折算为 UTC
#   - 2027 夏令时区间: 2027-03-14 至 2027-11-07 (数据 12:30Z / FOMC 18:00Z)
#   - 冬令时区间:      其余日期                 (数据 13:30Z / FOMC 19:00Z)
# ============================================================================
TIER1_EVENTS_UTC = [
    # --- 2026年12月收官 ---
    ("2026-12-23T13:30:00Z", "美国11月PCE物价指数"),

    # --- 2027年1月 ---
    ("2027-01-08T13:30:00Z", "美国12月非农就业(2026年12月)"),
    ("2027-01-13T13:30:00Z", "美国12月CPI(2026年12月)"),
    ("2027-01-27T19:00:00Z", "FOMC 1月议息决议"),
    ("2027-01-28T13:30:00Z", "美国12月PCE物价指数(2026年12月)"),

    # --- 2027年2月 ---
    ("2027-02-05T13:30:00Z", "美国1月非农就业"),
    ("2027-02-11T13:30:00Z", "美国1月CPI"),
    ("2027-02-25T13:30:00Z", "美国1月PCE物价指数"),

    # --- 2027年3月 (3月14日切入美国夏令时 EDT) ---
    ("2027-03-05T13:30:00Z", "美国2月非农就业"),
    ("2027-03-10T13:30:00Z", "美国2月CPI"),
    ("2027-03-17T18:00:00Z", "FOMC 3月议息决议(含SEP)"),
    ("2027-03-31T12:30:00Z", "美国2月PCE物价指数"),

    # --- 2027年4月 ---
    ("2027-04-02T12:30:00Z", "美国3月非农就业"),
    ("2027-04-13T12:30:00Z", "美国3月CPI"),
    ("2027-04-28T18:00:00Z", "FOMC 4月议息决议"),
    ("2027-04-29T12:30:00Z", "美国3月PCE物价指数"),

    # --- 2027年5月 ---
    ("2027-05-07T12:30:00Z", "美国4月非农就业"),
    ("2027-05-12T12:30:00Z", "美国4月CPI"),
    ("2027-05-27T12:30:00Z", "美国4月PCE物价指数"),

    # --- 2027年6月 ---
    ("2027-06-04T12:30:00Z", "美国5月非农就业"),
    ("2027-06-09T18:00:00Z", "FOMC 6月议息决议(含SEP)"),
    ("2027-06-10T12:30:00Z", "美国5月CPI"),
    ("2027-06-25T12:30:00Z", "美国5月PCE物价指数"),

    # --- 2027年7月 ---
    ("2027-07-02T12:30:00Z", "美国6月非农就业"),
    ("2027-07-14T12:30:00Z", "美国6月CPI"),
    ("2027-07-28T18:00:00Z", "FOMC 7月议息决议"),
    ("2027-07-29T12:30:00Z", "美国6月PCE物价指数"),

    # --- 2027年8月 ---
    ("2027-08-06T12:30:00Z", "美国7月非农就业"),
    ("2027-08-11T12:30:00Z", "美国7月CPI"),
    ("2027-08-25T12:30:00Z", "美国7月PCE物价指数"),

    # --- 2027年9月 ---
    ("2027-09-03T12:30:00Z", "美国8月非农就业"),
    ("2027-09-14T12:30:00Z", "美国8月CPI"),
    ("2027-09-15T18:00:00Z", "FOMC 9月议息决议"),
    ("2027-09-30T12:30:00Z", "美国8月PCE物价指数"),

    # --- 2027年10月 ---
    ("2027-10-08T12:30:00Z", "美国9月非农就业"),
    ("2027-10-14T12:30:00Z", "美国9月CPI"),
    ("2027-10-27T18:00:00Z", "FOMC 10月议息决议"),
    ("2027-10-28T12:30:00Z", "美国9月PCE物价指数"),

    # --- 2027年11月 (11月7日切回美国冬令时 EST) ---
    ("2027-11-05T12:30:00Z", "美国10月非农就业"),
    ("2027-11-10T13:30:00Z", "美国10月CPI"),
    ("2027-11-24T13:30:00Z", "美国10月PCE物价指数"),

    # --- 2027年12月 ---
    ("2027-12-03T13:30:00Z", "美国11月非农就业"),
    ("2027-12-08T19:00:00Z", "FOMC 12月议息决议"),
    ("2027-12-10T13:30:00Z", "美国11月CPI"),
    ("2027-12-22T13:30:00Z", "美国11月PCE物价指数"),

    # --- 2028年1月过渡锚 (避免2027年末断档) ---
    ("2028-01-26T19:00:00Z", "FOMC 2028年1月议息决议"),
]


def get_last_and_chg(ticker):
    try:
        hist = yf.Ticker(ticker).history(period="5d")
        if hist.empty or len(hist) < 2:
            return None, None, "暂无"
        last_close = float(hist["Close"].iloc[-1])
        prev_close = float(hist["Close"].iloc[-2])
        chg_pct = (last_close / prev_close - 1.0) * 100
        as_of = hist.index[-1].strftime("%Y-%m-%d")
        return round(last_close, 2), round(chg_pct, 2), as_of
    except Exception:
        return None, None, "拉取异常"


def calc_next_tier1():
    """
    优先级规则（专防背靠背双核弹遮蔽红灯）：
    1. 只要未来 48 小时内存在未落地核弹 (0 <= h <= 48)，优先返回该事件（触发硬闸 B 红灯）；
    2. 否则若过去 24 小时内有刚落地核弹 (-24 <= h < 0)，返回该事件（触发硬闸 B 黄灯首日消化）；
    3. 否则返回距离当前最近的下一颗未来核弹 (h > 48，硬闸 B 绿灯)。
    """
    now_utc = datetime.now(timezone.utc)
    future_48h = []
    past_24h = []
    future_later = []

    for ts_str, name in TIER1_EVENTS_UTC:
        dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
        hours_left = (dt - now_utc).total_seconds() / 3600.0
        item = (hours_left, name, ts_str[:10])
        if 0 <= hours_left <= 48:
            future_48h.append(item)
        elif -24 <= hours_left < 0:
            past_24h.append(item)
        elif hours_left > 48:
            future_later.append(item)

    if future_48h:
        future_48h.sort(key=lambda x: x[0])
        hrs, name, dt_str = future_48h[0]
        return f"{name} ({dt_str})", round(hrs, 1)

    if past_24h:
        past_24h.sort(key=lambda x: x[0], reverse=True)
        hrs, name, dt_str = past_24h[0]
        return f"{name} [已落地消化] ({dt_str})", round(hrs, 1)

    if future_later:
        future_later.sort(key=lambda x: x[0])
        hrs, name, dt_str = future_later[0]
        return f"{name} ({dt_str})", round(hrs, 1)

    return "待补充2028日历", 999


def main():
    vix, _, _ = get_last_and_chg("^VIX")
    vix3m, _, vix3m_d = get_last_and_chg("^VIX3M")
    vvix, _, vvix_d = get_last_and_chg("^VVIX")
    dxy, dxy_chg, dxy_d = get_last_and_chg("DX-Y.NYB")
    btc, btc_chg, btc_d = get_last_and_chg("BTC-USD")

    vix_ratio = round(vix / vix3m, 4) if (vix and vix3m) else "暂无"
    next_event, hours_to_event = calc_next_tier1()

    asia_chips = [
        ("TSM(ADR)", "TSM"),
        ("台积电", "2330.TW"),
        ("东京电子", "8035.T"),
        ("爱德万", "6857.T"),
        ("SK海力士", "000660.KS"),
    ]
    chip_summary = []
    for label, sym in asia_chips:
        px, chg, dt = get_last_and_chg(sym)
        if px is not None and chg is not None:
            chip_summary.append(f"{label}: {chg:+.2f}% ({dt})")

    bkk_now = datetime.now(timezone(timedelta(hours=7))).strftime("%Y-%m-%d %H:%M:%S")
    rows = [
        ["指标名称", "最新值", "单日涨跌幅(%)", "截至日期/说明"],
        ["VIX3M (3个月隐波)", vix3m if vix3m is not None else "暂无", "-", vix3m_d],
        ["VVIX (波动率的波动率)", vvix if vvix is not None else "暂无", "-", vvix_d],
        ["VIX / VIX3M 期限比值", vix_ratio, "-", ">1.05触发L4红灯"],
        ["美元指数 DXY 现货", dxy if dxy is not None else "暂无", dxy_chg if dxy_chg is not None else "-", dxy_d],
        ["BTC 现货 (USD)", btc if btc is not None else "暂无", btc_chg if btc_chg is not None else "-", btc_d],
        ["亚太半导体链快照", " | ".join(chip_summary) or "暂无", "-", "最新已收盘/盘中口径"],
        ["下一颗一级核弹(L6)", next_event, "-", "官方UTC日历锚定"],
        ["距一级核弹剩余小时数", hours_to_event, "-", "0至48小时触发硬闸B红灯"],
        ["未来48h二级常规事件", "待AI核查", "-", "PPI/零售/欧英日央行/四巫日"],
        ["脚本同步时间(曼谷)", bkk_now, "-", "GitHub Actions 自动写入"],
    ]

    creds_info = json.loads(os.environ["GCP_SA_JSON"])
    creds = Credentials.from_service_account_info(
        creds_info, scopes=["https://www.googleapis.com/auth/spreadsheets"]
    )
    gc = gspread.authorize(creds)
    sh = gc.open_by_key(os.environ["US_DASHBOARD_SHEET_ID"])
    ws = sh.worksheet("外部高频补丁")
    ws.clear()
    ws.update(range_name="A1", values=rows)


if __name__ == "__main__":
    main()
