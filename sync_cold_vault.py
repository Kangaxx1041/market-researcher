#!/usr/bin/env python3
"""
美股双引擎风控看板 — 10年历史冷库与三层解耦热区同步脚本 (`sync_cold_vault.py`)

三层解耦口径（每日风控看板!G16:I31）：
  - 3Y 历史分位 (H17:H21) : 近 3 年滚动 (TODAY()-1095)，锚定当下利率/波动率水温
  - 5Y 进攻赔率 (H28:H31) : 近 5 年滚动 (TODAY()-1825)，隔离 2016-2021 零利率 QE 乐观污染
  - 10Y 尾部压力 (H25:H27): 全量 10 年冷库，纳入 2018 Q4 缩表闪崩与 2020 Q1 跨资产抽血风暴

支持模式：
  1. 一次性 10 年全量回填 + 更新 G16:I31 三层解耦热区公式：
     python sync_cold_vault.py --mode backfill --years 10 --init-hotzone
  2. 每日收盘后增量追加 + 回填到期前瞻列(W:AA) + 自愈近 5 日 FRED 滞后值：
     python sync_cold_vault.py --mode daily
  3. 仅刷新 每日风控看板!G16:I31 热区公式（不动冷库数据）：
     python sync_cold_vault.py --mode init-hotzone
"""

import argparse
import io
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests
import yfinance as yf
from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build

# =============================================================================
# 1. 常量与表结构定义（严格对齐 27 列 A:AA 与热区 G16:I31）
# =============================================================================
VAULT_TAB = "历史冷库_静态"
DASHBOARD_TAB = "每日风控看板"

VAULT_HEADERS = [
    "Trade_Date_ET",   # A
    "SPX",             # B
    "QQQ",             # C
    "SMH",             # D
    "RSP",             # E
    "VIX",             # F
    "VIX3M",           # G
    "US10Y",           # H
    "DXY",             # I
    "HYG",             # J
    "IEF",             # K
    "OAS_bps",         # L
    "GLD",             # M
    "BTC_USD",         # N
    "HYG_IEF",         # O
    "RSP_SPX_Rel",     # P
    "QQQ_20MA",        # Q
    "QQQ_60D_DD",      # R
    "QQQ_14ATR_Pct",   # S
    "VIX_10MA",        # T
    "VIX_Bucket",      # U
    "Regime_Code",     # V
    "Fwd_5D_Min_Ret",  # W
    "Fwd_10D_MAE_ATR", # X
    "Fwd_20D_Ret",     # Y
    "Fwd_20D_MAE",     # Z
    "Fwd_60D_Ret",     # AA
]

YF_TICKERS = {
    "SPX": "^GSPC",
    "QQQ": "QQQ",
    "SMH": "SMH",
    "RSP": "RSP",
    "VIX": "^VIX",
    "VIX3M": "^VIX3M",
    "TNX": "^TNX",
    "DXY": "DX-Y.NYB",
    "HYG": "HYG",
    "IEF": "IEF",
    "GLD": "GLD",
    "BTC": "BTC-USD",
}

FRED_SERIES = {
    "DGS10": "DGS10",
    "OAS": "BAMLH0A0HYM2",
}

ET_TZ = ZoneInfo("America/New_York")


def build_hotzone_rows() -> List[List[str]]:
    """生成 每日风控看板!G16:I31（三层解耦：3Y分位 / 5Y进攻赔率 / 10Y尾部压力）。"""
    v = f"'{VAULT_TAB}'"
    dd_lo = 'IF(B31<=-0.15,-1,IF(B31<=-0.08,-0.15,IF(B31<=-0.05,-0.08,-0.05)))'
    dd_hi = 'IF(B31<=-0.15,-0.15,IF(B31<=-0.08,-0.08,IF(B31<=-0.05,-0.05,0.01)))'
    vix_b = 'IF(B8<15,"LOW(<15)",IF(B8<20,"NORM(15-20)",IF(B8<=25,"ELEV(20-25)","STRESS(>25)")))'

    return [
        # Row 16: 表头
        [
            "历史分位与基率热区 (3Y/5Y/10Y)",
            "精确统计值",
            f'=IFERROR("样本覆盖: "&TEXT(MIN({v}!$A$2:$A),"yyyy-mm-dd")&"~"&TEXT(MAX({v}!$A$2:$A),"yyyy-mm-dd")&" ("&COUNTA({v}!$A$2:$A)&"日)","冷库未初始化")',
        ],
        # Row 17-21: 第一层 —— 3Y 历史分位 (TODAY()-1095)
        [
            "VIX 3Y 历史分位",
            f'=IFERROR(COUNTIFS({v}!$A$2:$A,">="&(TODAY()-1095),{v}!$F$2:$F,"<="&B8,{v}!$F$2:$F,"<>")/COUNTIFS({v}!$A$2:$A,">="&(TODAY()-1095),{v}!$F$2:$F,"<>"),"-")',
            '=IF(ISNUMBER(H17),IF(H17>=0.8,"高波区(卖Put肥肉/禁追高)",IF(H17<=0.2,"低波过热(警惕变盘/宜买保护)","常态波动"))&" | 3Y分位","-")',
        ],
        [
            "10Y美债 3Y 历史分位",
            f'=IFERROR(COUNTIFS({v}!$A$2:$A,">="&(TODAY()-1095),{v}!$H$2:$H,"<="&B9,{v}!$H$2:$H,"<>")/COUNTIFS({v}!$A$2:$A,">="&(TODAY()-1095),{v}!$H$2:$H,"<>"),"-")',
            "L1长周期坐标；>85%强化50%折减，供Mode D剥离利率贝塔",
        ],
        [
            "高收益债 OAS 3Y 分位",
            f'=IFERROR(COUNTIFS({v}!$A$2:$A,">="&(TODAY()-1095),{v}!$L$2:$L,"<="&B22,{v}!$L$2:$L,"<>")/COUNTIFS({v}!$A$2:$A,">="&(TODAY()-1095),{v}!$L$2:$L,"<>"),"-")',
            "无派息漂移长周期信用锚；>80%警惕衰退重定价",
        ],
        [
            "美元 DXY 3Y 历史分位",
            f'=IF(ISNUMBER(\'外部高频补丁\'!B5),IFERROR(COUNTIFS({v}!$A$2:$A,">="&(TODAY()-1095),{v}!$I$2:$I,"<="&\'外部高频补丁\'!B5,{v}!$I$2:$I,"<>")/COUNTIFS({v}!$A$2:$A,">="&(TODAY()-1095),{v}!$I$2:$I,"<>"),"-"),"-")',
            "剔除UUP利差漂移；与10Y双>85%为高危紧缩共振",
        ],
        [
            "QQQ 14日ATR% 3Y 分位",
            f'=IFERROR(COUNTIFS({v}!$A$2:$A,">="&(TODAY()-1095),{v}!$S$2:$S,"<="&(B25/B4),{v}!$S$2:$S,"<>")/COUNTIFS({v}!$A$2:$A,">="&(TODAY()-1095),{v}!$S$2:$S,"<>"),"-")',
            '=IF(AND(ISNUMBER(H17),ISNUMBER(H21),H17-H21>=0.2),"⚠️ATR滞后失真(VIX领先"&TEXT(H17-H21,"0%")&")，红队切压力学费","ATR与VIX同步(口径有效)")',
        ],
        # Row 22-24: 中周期 60 日斜率与体制分布
        [
            "广度 RSP/SPX 60日斜率",
            f'=IFERROR((B7/B2*100)/INDEX({v}!$P$2:$P,MAX(1,COUNTA({v}!$A$2:$A)-60))-1,"-")',
            '=IF(ISNUMBER(H22),IF(H22<=-0.03,"广度失血(警惕权重抱团掩盖慢熊)",IF(H22>=0.02,"广度健康扩散","广度中性")),"-")',
        ],
        [
            "信用 HYG/IEF 60日斜率",
            f'=IFERROR(B15/INDEX({v}!$O$2:$O,MAX(1,COUNTA({v}!$A$2:$A)-60))-1,"-")',
            "捕捉20日短窗钝化下的慢熊信用阴跌；<-1.5%预警硬闸A1",
        ],
        [
            "近60日体制分布(去L6)",
            f'=IFERROR(LET(n,COUNTA({v}!$A$2:$A),rng,INDEX({v}!$V$2:$V,MAX(1,n-59)):INDEX({v}!$V$2:$V,n),tot,COUNTA(rng),"红"&TEXT(COUNTIF(rng,"HARD_RED")/tot,"0%")&"/左"&TEXT(COUNTIF(rng,"LEFT_WAIT")/tot,"0%")&"/过"&TEXT(COUNTIF(rng,"TRANSITION")/tot,"0%")&"/右"&TEXT(COUNTIF(rng,"RIGHT_GO")/tot,"0%")),"-")',
            "衡量过去一季市场真实所处体制占比，防短期行情体感偏差",
        ],
        # Row 25-27: 第三层 —— 10Y 全量尾部压力（含 2018 Q4 + 2020 Q1 极端风暴）
        [
            "同VIX桶 5日90%尾跌",
            f'=IFERROR(LET(b,{vix_b},PERCENTILE.INC(FILTER({v}!$W$2:$W,{v}!$U$2:$U=b,{v}!$W$2:$W<>""),0.1)),"-")',
            f'=IFERROR(LET(b,{vix_b},"10Y["&b&"] N="&COUNTIFS({v}!$U$2:$U,b,{v}!$W$2:$W,"<>")&"日 | 尾部止损幅"),"-")',
        ],
        [
            "压力口径0.75%学费上限",
            '=IFERROR(0.0075/ABS(H25),"-")',
            "10Y压力锚；对比H14取较小值，防极端跳空超额亏损",
        ],
        [
            "同桶10日穿1.5xATR概率",
            f'=IFERROR(LET(b,{vix_b},arr,IF(B4<B16,FILTER({v}!$X$2:$X,{v}!$U$2:$U=b,{v}!$C$2:$C<{v}!$Q$2:$Q,{v}!$X$2:$X<>""),FILTER({v}!$X$2:$X,{v}!$U$2:$U=b,{v}!$C$2:$C>={v}!$Q$2:$Q,{v}!$X$2:$X<>"")),SUMPRODUCT((arr>=1.5)*1)/COUNT(arr)),"-")',
            '=IF(B4<B16,"当前<20MA左侧环境","当前>=20MA右侧环境")&" | 10Y特赦/抄底10日扫损基率"',
        ],
        # Row 28-31: 第二层 —— 5Y 进攻赔率 (TODAY()-1825，严格隔离 2016-2021 QE 样本)
        [
            "同回撤档 20日胜率",
            f'=IFERROR(LET(lo,{dd_lo},hi,{dd_hi},cut,TODAY()-1825,COUNTIFS({v}!$A$2:$A,">="&cut,{v}!$R$2:$R,">"&lo,{v}!$R$2:$R,"<="&hi,{v}!$Y$2:$Y,">0")/COUNTIFS({v}!$A$2:$A,">="&cut,{v}!$R$2:$R,">"&lo,{v}!$R$2:$R,"<="&hi,{v}!$Y$2:$Y,"<>")),"-")',
            f'=IFERROR(LET(lo,{dd_lo},hi,{dd_hi},cut,TODAY()-1825,n,COUNTIFS({v}!$A$2:$A,">="&cut,{v}!$R$2:$R,">"&lo,{v}!$R$2:$R,"<="&hi,{v}!$Y$2:$Y,"<>"),"5Y "&IF(B31<=-0.15,"黄金坑(≤-15%)",IF(B31<=-0.08,"中度(-8~-15%)",IF(B31<=-0.05,"轻度(-5~-8%)","浅回撤(>-5%)")))&" | N="&n&"日"&IF(n<20,"(⚠️小样本)","")),"-")',
        ],
        [
            "同回撤档 20日中位收益",
            f'=IFERROR(LET(lo,{dd_lo},hi,{dd_hi},cut,TODAY()-1825,MEDIAN(FILTER({v}!$Y$2:$Y,{v}!$A$2:$A>=cut,{v}!$R$2:$R>lo,{v}!$R$2:$R<=hi,{v}!$Y$2:$Y<>""))),"-")',
            "PM投委会赔率报价：近5年未来20交易日中位数涨幅(隔离QE)",
        ],
        [
            "同回撤档 20日二次探底",
            f'=IFERROR(LET(lo,{dd_lo},hi,{dd_hi},cut,TODAY()-1825,MEDIAN(FILTER({v}!$Z$2:$Z,{v}!$A$2:$A>=cut,{v}!$R$2:$R>lo,{v}!$R$2:$R<=hi,{v}!$Z$2:$Z<>""))),"-")',
            "风控经理拆招报价：近5年未来20交易日中位数最大再回撤",
        ],
        [
            "同回撤档 60日中位收益",
            f'=IFERROR(LET(lo,{dd_lo},hi,{dd_hi},cut,TODAY()-1825,MEDIAN(FILTER({v}!$AA$2:$AA,{v}!$A$2:$A>=cut,{v}!$R$2:$R>lo,{v}!$R$2:$R<=hi,{v}!$AA$2:$AA<>""))),"-")',
            "中周期(一季)5Y赔率锚；供投委会与Mode D综合官交叉验证",
        ],
    ]


# =============================================================================
# 2. 数据拉取层（yfinance 单线程无锁 + FRED API/CSV/curl 三层容错）
# =============================================================================
def fetch_fred_csv(
    series_id: str,
    start_date: str,
    retries: int = 3,
    allow_empty: bool = False,
) -> pd.Series:
    api_key = os.getenv("FRED_API_KEY", "").strip()
    if api_key:
        api_url = (
            "https://api.stlouisfed.org/fred/series/observations"
            f"?series_id={series_id}&observation_start={start_date}"
            f"&api_key={api_key}&file_type=json"
        )
        for attempt in range(1, retries + 1):
            try:
                resp = requests.get(api_url, timeout=(15, 45))
                resp.raise_for_status()
                obs = resp.json().get("observations", [])
                if obs:
                    df_obs = pd.DataFrame(obs)
                    dates = pd.to_datetime(df_obs["date"], errors="coerce")
                    vals = pd.to_numeric(df_obs["value"], errors="coerce")
                    s = pd.Series(vals.values, index=dates, name=series_id).dropna()
                    s.index = s.index.normalize()
                    return s[~s.index.duplicated(keep="last")].sort_index()
            except Exception as exc:
                print(f"[WARN] FRED API attempt {attempt}/{retries} failed for {series_id}: {exc}")
                time.sleep(2 * attempt)

    csv_url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}&cosd={start_date}"
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
        "Accept": "text/csv,text/plain,*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "Connection": "close",
    }

    def _parse_csv_text(text: str) -> pd.Series:
        raw = pd.read_csv(io.StringIO(text))
        if raw.shape[1] < 2:
            raise ValueError(f"Unexpected FRED CSV shape for {series_id}: {raw.shape}")
        dates = pd.to_datetime(raw.iloc[:, 0], errors="coerce")
        vals = pd.to_numeric(raw.iloc[:, 1], errors="coerce")
        s = pd.Series(vals.values, index=dates, name=series_id).dropna()
        s.index = s.index.normalize()
        return s[~s.index.duplicated(keep="last")].sort_index()

    last_err: Optional[Exception] = None
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(csv_url, headers=headers, timeout=(15, 60))
            resp.raise_for_status()
            return _parse_csv_text(resp.text)
        except Exception as exc:
            last_err = exc
            print(f"[WARN] FRED CSV requests attempt {attempt}/{retries} failed for {series_id}: {exc}")
            time.sleep(3 * attempt)

    try:
        print(f"[DATA] Falling back to curl for FRED {series_id}...")
        proc = subprocess.run(
            [
                "curl", "-fsSL", "--retry", "2", "--connect-timeout", "15", "--max-time", "60",
                "-H", f"User-Agent: {headers['User-Agent']}",
                csv_url,
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        return _parse_csv_text(proc.stdout)
    except Exception as exc:
        last_err = exc

    if allow_empty:
        print(f"[WARN] FRED {series_id} unavailable after all fallbacks ({last_err}); continuing with fallback/blank.")
        return pd.Series(dtype=float, name=series_id)
    raise RuntimeError(f"Failed to fetch FRED series {series_id}: {last_err}")


def _extract_ticker_df(bulk: pd.DataFrame, ticker: str) -> pd.DataFrame:
    if bulk is None or bulk.empty:
        return pd.DataFrame()
    if isinstance(bulk.columns, pd.MultiIndex):
        lvl0 = bulk.columns.get_level_values(0)
        lvl1 = bulk.columns.get_level_values(1)
        if ticker in lvl0:
            sub = bulk[ticker].copy()
        elif ticker in lvl1:
            sub = bulk.xs(ticker, axis=1, level=1).copy()
        else:
            return pd.DataFrame()
    else:
        sub = bulk.copy()
    sub = sub.dropna(how="all")
    if not sub.empty:
        sub.index = pd.to_datetime(sub.index).tz_localize(None).normalize()
        sub = sub[~sub.index.duplicated(keep="last")].sort_index()
    return sub


def fetch_yf_ohlc(start_date: str, end_date: str) -> Dict[str, pd.DataFrame]:
    tickers = list(YF_TICKERS.values())
    print(f"[DATA] Downloading {len(tickers)} Yahoo Finance tickers from {start_date} to {end_date}...")
    bulk = yf.download(
        tickers=tickers,
        start=start_date,
        end=end_date,
        interval="1d",
        auto_adjust=False,
        group_by="ticker",
        progress=False,
        threads=False,  # 单线程下载，彻底消除 yfinance SQLite 缓存锁冲突
    )

    result: Dict[str, pd.DataFrame] = {}
    for alias, symbol in YF_TICKERS.items():
        sub = _extract_ticker_df(bulk, symbol)
        if sub.empty or "Close" not in sub.columns or sub["Close"].dropna().empty:
            print(f"[WARN] Bulk download missing {symbol}; retrying individually...")
            time.sleep(1.5)
            single = yf.download(
                tickers=symbol,
                start=start_date,
                end=end_date,
                interval="1d",
                auto_adjust=False,
                progress=False,
                threads=False,
            )
            sub = _extract_ticker_df(single, symbol)
        if sub.empty or "Close" not in sub.columns:
            raise RuntimeError(f"Failed to download valid OHLC data for {alias} ({symbol})")
        result[alias] = sub
    return result


# =============================================================================
# 3. 确定性指标计算、体制复现与无前视偏差前瞻结果
# =============================================================================
def calc_atr14_sma(df: pd.DataFrame) -> pd.Series:
    high = pd.to_numeric(df["High"], errors="coerce")
    low = pd.to_numeric(df["Low"], errors="coerce")
    close = pd.to_numeric(df["Close"], errors="coerce")
    prev_close = close.shift(1)
    tr = pd.concat(
        [(high - low).abs(), (high - prev_close).abs(), (low - prev_close).abs()],
        axis=1,
    ).max(axis=1)
    return tr.rolling(14, min_periods=14).mean()


def calc_consecutive_streak(cond: pd.Series) -> pd.Series:
    arr = cond.fillna(False).astype(bool).to_numpy()
    out = np.zeros(len(arr), dtype=int)
    run = 0
    for i, flag in enumerate(arr):
        run = run + 1 if flag else 0
        out[i] = run
    return pd.Series(out, index=cond.index)


def bucket_vix(val: float) -> str:
    if pd.isna(val):
        return ""
    if val < 15.0:
        return "LOW(<15)"
    if val < 20.0:
        return "NORM(15-20)"
    if val <= 25.0:
        return "ELEV(20-25)"
    return "STRESS(>25)"


def build_vault_dataframe(
    start_fetch_date: str,
    keep_from_date: Optional[str],
    allow_intraday: bool = False,
) -> pd.DataFrame:
    now_et = datetime.now(ET_TZ)
    end_fetch_date = (now_et.date() + timedelta(days=2)).isoformat()

    ohlc = fetch_yf_ohlc(start_fetch_date, end_fetch_date)
    dgs10 = fetch_fred_csv(FRED_SERIES["DGS10"], start_fetch_date, allow_empty=True)
    oas_pct = fetch_fred_csv(FRED_SERIES["OAS"], start_fetch_date, allow_empty=True)

    cal = ohlc["QQQ"]["Close"].dropna().index.intersection(ohlc["SPX"]["Close"].dropna().index)
    cal = cal.sort_values()

    if not allow_intraday and now_et.weekday() < 5:
        market_open = now_et.replace(hour=9, minute=30, second=0, microsecond=0)
        close_settled = now_et.replace(hour=16, minute=15, second=0, microsecond=0)
        if market_open <= now_et < close_settled:
            today_ts = pd.Timestamp(now_et.date())
            if today_ts in cal:
                print(f"[GUARD] US market intraday ({now_et.strftime('%H:%M ET')}); dropping unsettled bar {today_ts.date()}.")
                cal = cal[cal < today_ts]

    df = pd.DataFrame(index=cal)
    df.index.name = "Trade_Date_ET"

    for col in ("SPX", "QQQ", "SMH", "RSP", "VIX", "VIX3M", "DXY", "HYG", "IEF", "GLD"):
        s = pd.to_numeric(ohlc[col]["Close"], errors="coerce").reindex(cal)
        df[col] = s.ffill()

    df["BTC_USD"] = pd.to_numeric(ohlc["BTC"]["Close"], errors="coerce").reindex(cal).ffill()

    tnx_close = pd.to_numeric(ohlc["TNX"]["Close"], errors="coerce").reindex(cal).ffill()
    tnx_close = tnx_close.where(tnx_close <= 20.0, tnx_close / 10.0)
    dgs10_aligned = dgs10.reindex(cal)
    df["US10Y"] = dgs10_aligned.combine_first(tnx_close).ffill()

    # FRED 官方 BAMLH0A0HYM2 仅保留近 3 年滚动窗口；2024 年之前自然保持 NaN（写空字符串）
    df["OAS_bps"] = (oas_pct.reindex(cal).ffill() * 100.0).round(0)

    df["HYG_IEF"] = df["HYG"] / df["IEF"]
    df["RSP_SPX_Rel"] = (df["RSP"] / df["SPX"]) * 100.0
    df["QQQ_20MA"] = df["QQQ"].rolling(20, min_periods=20).mean()
    df["QQQ_60D_DD"] = df["QQQ"] / df["QQQ"].rolling(60, min_periods=60).max() - 1.0

    qqq_atr14 = calc_atr14_sma(ohlc["QQQ"]).reindex(cal)
    gld_atr14 = calc_atr14_sma(ohlc["GLD"]).reindex(cal)
    df["QQQ_14ATR_Pct"] = qqq_atr14 / df["QQQ"]
    df["VIX_10MA"] = df["VIX"].rolling(10, min_periods=10).mean()
    df["VIX_Bucket"] = df["VIX"].apply(bucket_vix)

    hyg_ief_min20 = df["HYG_IEF"].rolling(20, min_periods=20).min()
    l2_hard_red = (df["HYG_IEF"] <= hyg_ief_min20 + 1e-12) & (df["HYG"] < df["HYG"].shift(1))
    l3_hard_red = (df["US10Y"] < df["US10Y"].shift(1)) & (
        (df["GLD"] - df["GLD"].shift(1)) < (-2.0 * gld_atr14)
    )
    hard_red = (l2_hard_red | l3_hard_red).fillna(False)

    qqq_above_20 = df["QQQ"] >= df["QQQ_20MA"]
    qqq_streak = calc_consecutive_streak(qqq_above_20)
    vix_cool_streak = calc_consecutive_streak((df["VIX"] < 20.0) & (df["VIX"] < df["VIX_10MA"]))

    regime = np.where(
        hard_red,
        "HARD_RED",
        np.where(
            (qqq_streak >= 2) & (vix_cool_streak >= 2),
            "RIGHT_GO",
            np.where(qqq_above_20, "TRANSITION", "LEFT_WAIT"),
        ),
    )
    df["Regime_Code"] = regime

    qqq_close = df["QQQ"].to_numpy(dtype=float)
    qqq_low = pd.to_numeric(ohlc["QQQ"]["Low"], errors="coerce").reindex(cal).ffill().to_numpy(dtype=float)
    atr_arr = qqq_atr14.to_numpy(dtype=float)
    n = len(df)

    fwd_5d_min = np.full(n, np.nan)
    fwd_10d_mae_atr = np.full(n, np.nan)
    fwd_20d_ret = np.full(n, np.nan)
    fwd_20d_mae = np.full(n, np.nan)
    fwd_60d_ret = np.full(n, np.nan)

    for i in range(n):
        c0 = qqq_close[i]
        if np.isnan(c0) or c0 <= 0:
            continue
        if i + 5 < n:
            min_low_5 = np.nanmin(qqq_low[i + 1 : i + 6])
            fwd_5d_min[i] = min(0.0, min_low_5 / c0 - 1.0)
        if i + 10 < n and not np.isnan(atr_arr[i]) and atr_arr[i] > 0:
            min_low_10 = np.nanmin(qqq_low[i + 1 : i + 11])
            fwd_10d_mae_atr[i] = max(0.0, (c0 - min_low_10) / atr_arr[i])
        if i + 20 < n:
            fwd_20d_ret[i] = qqq_close[i + 20] / c0 - 1.0
            min_close_20 = np.nanmin(qqq_close[i + 1 : i + 21])
            fwd_20d_mae[i] = min(0.0, min_close_20 / c0 - 1.0)
        if i + 60 < n:
            fwd_60d_ret[i] = qqq_close[i + 60] / c0 - 1.0

    df["Fwd_5D_Min_Ret"] = fwd_5d_min
    df["Fwd_10D_MAE_ATR"] = fwd_10d_mae_atr
    df["Fwd_20D_Ret"] = fwd_20d_ret
    df["Fwd_20D_MAE"] = fwd_20d_mae
    df["Fwd_60D_Ret"] = fwd_60d_ret

    if keep_from_date:
        df = df[df.index >= pd.Timestamp(keep_from_date)]

    df = df.reset_index()
    return df[VAULT_HEADERS]


def format_row_for_sheets(row: pd.Series) -> List[Any]:
    precision_map = {
        "SPX": 2, "QQQ": 2, "SMH": 2, "RSP": 2, "VIX": 2, "VIX3M": 2,
        "US10Y": 2, "DXY": 2, "HYG": 2, "IEF": 2, "OAS_bps": 0, "GLD": 2, "BTC_USD": 0,
        "HYG_IEF": 4, "RSP_SPX_Rel": 4, "QQQ_20MA": 2, "QQQ_60D_DD": 4,
        "QQQ_14ATR_Pct": 4, "VIX_10MA": 2,
        "Fwd_5D_Min_Ret": 4, "Fwd_10D_MAE_ATR": 2, "Fwd_20D_Ret": 4,
        "Fwd_20D_MAE": 4, "Fwd_60D_Ret": 4,
    }
    out: List[Any] = []
    for col in VAULT_HEADERS:
        val = row[col]
        if col == "Trade_Date_ET":
            out.append(pd.Timestamp(val).strftime("%Y-%m-%d"))
        elif col in ("VIX_Bucket", "Regime_Code"):
            out.append("" if pd.isna(val) else str(val))
        elif pd.isna(val):
            out.append("")
        else:
            p = precision_map[col]
            out.append(int(round(float(val))) if p == 0 else round(float(val), p))
    return out


# =============================================================================
# 4. Google Sheets API 客户端（支持自动扩容网格、幂等写库与热区铺设）
# =============================================================================
class SheetsVaultClient:
    def __init__(self, spreadsheet_id: str, dry_run: bool = False):
        self.spreadsheet_id = spreadsheet_id
        self.dry_run = dry_run
        self.service = None if dry_run else self._build_service()

    @staticmethod
    def _build_service():
        scopes = ["https://www.googleapis.com/auth/spreadsheets"]
        sa_json = os.getenv("GCP_SA_KEY_JSON")
        sa_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
        if sa_json:
            creds = Credentials.from_service_account_info(json.loads(sa_json), scopes=scopes)
        elif sa_path and os.path.exists(sa_path):
            creds = Credentials.from_service_account_file(sa_path, scopes=scopes)
        else:
            raise EnvironmentError(
                "Missing credentials: set GCP_SA_KEY_JSON or GOOGLE_APPLICATION_CREDENTIALS."
            )
        return build("sheets", "v4", credentials=creds, cache_discovery=False)

    def get_sheet_meta(self) -> Dict[str, Dict[str, int]]:
        meta = (
            self.service.spreadsheets()
            .get(
                spreadsheetId=self.spreadsheet_id,
                fields="sheets(properties(sheetId,title,gridProperties(rowCount,columnCount)))",
            )
            .execute()
        )
        out: Dict[str, Dict[str, int]] = {}
        for s in meta["sheets"]:
            p = s["properties"]
            gp = p.get("gridProperties", {})
            out[p["title"]] = {
                "sheetId": p["sheetId"],
                "rowCount": gp.get("rowCount", 1000),
                "columnCount": gp.get("columnCount", 26),
            }
        return out

    def ensure_tab(self, title: str, rows: int = 3000, cols: int = 27) -> int:
        smeta = self.get_sheet_meta()
        if title in smeta:
            info = smeta[title]
            sid = info["sheetId"]
            if info["rowCount"] < rows or info["columnCount"] < cols:
                target_rows = max(info["rowCount"], rows)
                target_cols = max(info["columnCount"], cols)
                self.service.spreadsheets().batchUpdate(
                    spreadsheetId=self.spreadsheet_id,
                    body={
                        "requests": [
                            {
                                "updateSheetProperties": {
                                    "properties": {
                                        "sheetId": sid,
                                        "gridProperties": {
                                            "rowCount": target_rows,
                                            "columnCount": target_cols,
                                        },
                                    },
                                    "fields": "gridProperties.rowCount,gridProperties.columnCount",
                                }
                            }
                        ]
                    },
                ).execute()
                print(f"[SHEETS] Expanded tab '{title}' grid to {target_rows}x{target_cols}.")
            return sid

        resp = (
            self.service.spreadsheets()
            .batchUpdate(
                spreadsheetId=self.spreadsheet_id,
                body={
                    "requests": [
                        {
                            "addSheet": {
                                "properties": {
                                    "title": title,
                                    "gridProperties": {
                                        "rowCount": rows,
                                        "columnCount": cols,
                                        "frozenRowCount": 1,
                                    },
                                }
                            }
                        }
                    ]
                },
            )
            .execute()
        )
        sid = resp["replies"][0]["addSheet"]["properties"]["sheetId"]
        print(f"[SHEETS] Created tab '{title}' (sheetId={sid}).")
        return sid

    def format_vault_tab(self, sheet_id: int) -> None:
        fmt_specs = [
            (0, 1, "DATE", "yyyy-mm-dd"),          # A: Trade_Date_ET
            (1, 2, "NUMBER", "#,##0.00"),          # B: SPX
            (2, 11, "NUMBER", "0.00"),             # C:K
            (11, 12, "NUMBER", "0"),               # L: OAS_bps
            (12, 13, "NUMBER", "0.00"),            # M: GLD
            (13, 14, "NUMBER", "#,##0"),           # N: BTC_USD
            (14, 16, "NUMBER", "0.0000"),          # O:P
            (16, 17, "NUMBER", "0.00"),            # Q: QQQ_20MA
            (17, 19, "PERCENT", "0.00%"),          # R:S
            (19, 20, "NUMBER", "0.00"),            # T: VIX_10MA
            (22, 23, "PERCENT", "0.00%"),          # W: Fwd_5D_Min_Ret
            (23, 24, "NUMBER", "0.00"),            # X: Fwd_10D_MAE_ATR
            (24, 27, "PERCENT", "0.00%"),          # Y:AA
        ]
        requests_body: List[Dict[str, Any]] = [
            {
                "updateSheetProperties": {
                    "properties": {"sheetId": sheet_id, "gridProperties": {"frozenRowCount": 1}},
                    "fields": "gridProperties.frozenRowCount",
                }
            },
            {
                "repeatCell": {
                    "range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": 1, "startColumnIndex": 0, "endColumnIndex": 27},
                    "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
                    "fields": "userEnteredFormat.textFormat.bold",
                }
            },
        ]
        for c_start, c_end, ntype, pattern in fmt_specs:
            requests_body.append(
                {
                    "repeatCell": {
                        "range": {
                            "sheetId": sheet_id,
                            "startRowIndex": 1,
                            "startColumnIndex": c_start,
                            "endColumnIndex": c_end,
                        },
                        "cell": {"userEnteredFormat": {"numberFormat": {"type": ntype, "pattern": pattern}}},
                        "fields": "userEnteredFormat.numberFormat",
                    }
                }
            )
        self.service.spreadsheets().batchUpdate(
            spreadsheetId=self.spreadsheet_id, body={"requests": requests_body}
        ).execute()

    def write_backfill(self, df: pd.DataFrame) -> None:
        rows = [VAULT_HEADERS] + [format_row_for_sheets(r) for _, r in df.iterrows()]
        if self.dry_run:
            print(f"[DRY-RUN] Backfill ready: {len(df)} rows ({rows[1][0]} ~ {rows[-1][0]}).")
            return

        sheet_id = self.ensure_tab(VAULT_TAB, rows=max(3000, len(rows) + 300), cols=27)
        self.service.spreadsheets().values().clear(
            spreadsheetId=self.spreadsheet_id, range=f"'{VAULT_TAB}'!A:AA"
        ).execute()
        self.service.spreadsheets().values().update(
            spreadsheetId=self.spreadsheet_id,
            range=f"'{VAULT_TAB}'!A1",
            valueInputOption="USER_ENTERED",
            body={"values": rows},
        ).execute()
        self.format_vault_tab(sheet_id)
        print(f"[SHEETS] Backfill completed: {len(df)} rows written ({rows[1][0]} ~ {rows[-1][0]}).")

    def sync_daily_incremental(self, recent_df: pd.DataFrame) -> None:
        if self.dry_run:
            tail = recent_df.tail(3)
            print(f"[DRY-RUN] Daily incremental computed {len(recent_df)} window rows. Tail:")
            print(tail[["Trade_Date_ET", "QQQ", "VIX", "OAS_bps", "Regime_Code", "Fwd_5D_Min_Ret"]].to_string(index=False))
            return

        smeta = self.get_sheet_meta()
        if VAULT_TAB not in smeta:
            raise RuntimeError(f"Tab '{VAULT_TAB}' not found. Run `--mode backfill --years 10` first.")

        resp = (
            self.service.spreadsheets()
            .values()
            .get(spreadsheetId=self.spreadsheet_id, range=f"'{VAULT_TAB}'!A2:A")
            .execute()
        )
        raw_dates = [r[0].strip() for r in resp.get("values", []) if r and str(r[0]).strip()]
        if not raw_dates:
            raise RuntimeError(f"Tab '{VAULT_TAB}' is empty. Run `--mode backfill --years 10` first.")

        existing_row_by_date: Dict[str, int] = {
            pd.Timestamp(d).strftime("%Y-%m-%d"): idx + 2 for idx, d in enumerate(raw_dates)
        }
        max_existing_date = max(existing_row_by_date.keys())

        computed_by_date: Dict[str, List[Any]] = {
            pd.Timestamp(r["Trade_Date_ET"]).strftime("%Y-%m-%d"): format_row_for_sheets(r)
            for _, r in recent_df.iterrows()
        }

        batch_data: List[Dict[str, Any]] = []

        tail_5_dates = sorted(existing_row_by_date.keys())[-5:]
        healed_cnt = 0
        for dt_str in tail_5_dates:
            if dt_str in computed_by_date:
                row_num = existing_row_by_date[dt_str]
                batch_data.append(
                    {
                        "range": f"'{VAULT_TAB}'!B{row_num}:V{row_num}",
                        "values": [computed_by_date[dt_str][1:22]],
                    }
                )
                healed_cnt += 1

        tail_70_dates = sorted(existing_row_by_date.keys())[-70:]
        matured_cnt = 0
        for dt_str in tail_70_dates:
            if dt_str in computed_by_date:
                row_num = existing_row_by_date[dt_str]
                batch_data.append(
                    {
                        "range": f"'{VAULT_TAB}'!W{row_num}:AA{row_num}",
                        "values": [computed_by_date[dt_str][22:27]],
                    }
                )
                matured_cnt += 1

        if batch_data:
            self.service.spreadsheets().values().batchUpdate(
                spreadsheetId=self.spreadsheet_id,
                body={"valueInputOption": "USER_ENTERED", "data": batch_data},
            ).execute()

        new_dates = sorted(d for d in computed_by_date.keys() if d > max_existing_date)
        if new_dates:
            new_rows = [computed_by_date[d] for d in new_dates]
            self.service.spreadsheets().values().append(
                spreadsheetId=self.spreadsheet_id,
                range=f"'{VAULT_TAB}'!A1",
                valueInputOption="USER_ENTERED",
                insertDataOption="INSERT_ROWS",
                body={"values": new_rows},
            ).execute()
            print(
                f"[SHEETS] Daily sync done: appended {len(new_rows)} new row(s) ({new_dates[0]}~{new_dates[-1]}), "
                f"healed {healed_cnt} FRED tail row(s), refreshed W:AA for {matured_cnt} row(s)."
            )
        else:
            print(
                f"[SHEETS] No new US trading day after {max_existing_date} (weekend/holiday). "
                f"Healed {healed_cnt} FRED tail row(s), refreshed W:AA for {matured_cnt} row(s)."
            )

    def init_hotzone(self) -> None:
        rows = build_hotzone_rows()
        if self.dry_run:
            print(f"[DRY-RUN] Ready to write {len(rows)} rows to '{DASHBOARD_TAB}'!G16:I31.")
            return

        smeta = self.get_sheet_meta()
        if DASHBOARD_TAB not in smeta:
            raise RuntimeError(f"Dashboard tab '{DASHBOARD_TAB}' not found.")
        dash_id = smeta[DASHBOARD_TAB]["sheetId"]

        self.service.spreadsheets().values().update(
            spreadsheetId=self.spreadsheet_id,
            range=f"'{DASHBOARD_TAB}'!G16:I31",
            valueInputOption="USER_ENTERED",
            body={"values": rows},
        ).execute()

        fmt_reqs = [
            {
                "repeatCell": {
                    "range": {"sheetId": dash_id, "startRowIndex": 15, "endRowIndex": 16, "startColumnIndex": 6, "endColumnIndex": 9},
                    "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
                    "fields": "userEnteredFormat.textFormat.bold",
                }
            },
            {
                "repeatCell": {
                    "range": {"sheetId": dash_id, "startRowIndex": 16, "endRowIndex": 21, "startColumnIndex": 7, "endColumnIndex": 8},
                    "cell": {"userEnteredFormat": {"numberFormat": {"type": "PERCENT", "pattern": "0.0%"}}},
                    "fields": "userEnteredFormat.numberFormat",
                }
            },
            {
                "repeatCell": {
                    "range": {"sheetId": dash_id, "startRowIndex": 21, "endRowIndex": 23, "startColumnIndex": 7, "endColumnIndex": 8},
                    "cell": {"userEnteredFormat": {"numberFormat": {"type": "PERCENT", "pattern": "+0.00%;-0.00%;0.00%"}}},
                    "fields": "userEnteredFormat.numberFormat",
                }
            },
            {
                "repeatCell": {
                    "range": {"sheetId": dash_id, "startRowIndex": 24, "endRowIndex": 28, "startColumnIndex": 7, "endColumnIndex": 8},
                    "cell": {"userEnteredFormat": {"numberFormat": {"type": "PERCENT", "pattern": "0.0%"}}},
                    "fields": "userEnteredFormat.numberFormat",
                }
            },
            {
                "repeatCell": {
                    "range": {"sheetId": dash_id, "startRowIndex": 28, "endRowIndex": 31, "startColumnIndex": 7, "endColumnIndex": 8},
                    "cell": {"userEnteredFormat": {"numberFormat": {"type": "PERCENT", "pattern": "+0.0%;-0.0%;0.0%"}}},
                    "fields": "userEnteredFormat.numberFormat",
                }
            },
        ]
        self.service.spreadsheets().batchUpdate(
            spreadsheetId=self.spreadsheet_id, body={"requests": fmt_reqs}
        ).execute()
        print(f"[SHEETS] Hotzone '{DASHBOARD_TAB}'!G16:I31 initialized & formatted (3Y/5Y/10Y decoupled).")


# =============================================================================
# 5. CLI 入口
# =============================================================================
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="美股双引擎风控看板 — 10年冷库与三层解耦热区同步脚本")
    parser.add_argument(
        "--mode",
        choices=["backfill", "daily", "init-hotzone"],
        default="daily",
        help="backfill=全量回填; daily=每日增量+到期前瞻回填; init-hotzone=仅写热区公式",
    )
    parser.add_argument("--years", type=int, default=10, help="backfill 模式回填年数（默认 10 年）")
    parser.add_argument("--init-hotzone", action="store_true", help="在 backfill/daily 完成后同步更新 G16:I31 热区")
    parser.add_argument("--spreadsheet-id", default=os.getenv("DASHBOARD_SPREADSHEET_ID", ""), help="Google Sheet ID")
    parser.add_argument("--allow-intraday", action="store_true", help="允许写入美东盘中尚未收盘的当日 Bar")
    parser.add_argument("--dry-run", action="store_true", help="仅拉数计算并打印摘要，不写入 Google Sheets")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if not args.dry_run and not args.spreadsheet_id:
        sys.exit("ERROR: Provide --spreadsheet-id or set env DASHBOARD_SPREADSHEET_ID.")

    client = SheetsVaultClient(spreadsheet_id=args.spreadsheet_id, dry_run=args.dry_run)

    if args.mode == "init-hotzone":
        client.init_hotzone()
        return

    today_et = datetime.now(ET_TZ).date()

    if args.mode == "backfill":
        keep_from = (today_et - timedelta(days=int(args.years * 365.25))).isoformat()
        fetch_from = (today_et - timedelta(days=int(args.years * 365.25) + 140)).isoformat()
        df = build_vault_dataframe(fetch_from, keep_from, allow_intraday=args.allow_intraday)
        client.write_backfill(df)
        if args.init_hotzone:
            client.init_hotzone()
        return

    if args.mode == "daily":
        fetch_from = (today_et - timedelta(days=300)).isoformat()
        keep_from = (today_et - timedelta(days=150)).isoformat()
        recent_df = build_vault_dataframe(fetch_from, keep_from, allow_intraday=args.allow_intraday)
        client.sync_daily_incremental(recent_df)
        if args.init_hotzone:
            client.init_hotzone()


if __name__ == "__main__":
    main()
