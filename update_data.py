import json
import os
import time
from datetime import datetime
from zoneinfo import ZoneInfo
import pandas as pd
import requests
import yfinance as yf

ET = ZoneInfo("America/New_York")
DATA_DIR = "data"
OUTPUT_FILE = os.path.join(DATA_DIR, "market_data.json")
THEMES_FILE = "themes.csv"

INCLUDE_ALL_US_ABOVE_20M = True
MIN_AVG_DOLLAR_VOL_50D = 20_000_000  # $20 Million 50-day average daily dollar volume
PREFILTER_MIN_DOLLAR_VOL = 4_000_000  # Wide $4M single-day pre-filter so quiet days don't drop $20M+ avg stocks

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://www.nasdaq.com/",
}


def fetch_us_candidate_tickers(mapped_symbols: set):
    """Fetches active US common stocks & ADRs from NASDAQ screener for 50D dollar-volume verification."""
    if not INCLUDE_ALL_US_ABOVE_20M:
        return []

    url = "https://api.nasdaq.com/api/screener/stocks?tableonly=true&limit=25&offset=0&download=true"
    try:
        resp = requests.get(url, headers=HEADERS, timeout=25)
        if resp.status_code != 200:
            print(f"NASDAQ screener HTTP {resp.status_code}")
            return []

        rows = resp.json().get("data", {}).get("rows", [])
        candidates = []

        for r in rows:
            raw_sym = str(r.get("symbol", "")).strip().upper()
            if not raw_sym or "^" in raw_sym or "+" in raw_sym or "~" in raw_sym:
                continue

            sym = raw_sym.replace("/", "-").replace(".", "-")
            base_len = len(sym.split("-")[0])
            if base_len > 5 or sym in mapped_symbols:
                continue

            try:
                px_str = str(r.get("lastsale", "0")).replace("$", "").replace(",", "").strip()
                vol_str = str(r.get("volume", "0")).replace(",", "").strip()
                mcap_str = str(r.get("marketCap", "0")).replace("$", "").replace(",", "").strip()

                px = float(px_str) if px_str else 0.0
                vol = float(vol_str) if vol_str else 0.0
                mcap = float(mcap_str) if mcap_str else 0.0

                # Exclude ETFs/ETNs (marketCap == 0 in NASDAQ screener) and sub-$1 stocks
                if mcap <= 0 or px < 1.0:
                    continue

                dollar_vol = px * vol
                if dollar_vol >= PREFILTER_MIN_DOLLAR_VOL or mcap >= 500_000_000:
                    candidates.append((dollar_vol, sym))
            except Exception:
                continue

        candidates.sort(reverse=True)
        selected = [sym for _, sym in candidates]
        print(f"Pre-selected {len(selected)} US stock candidates to screen for >= $20M 50-day avg dollar volume")
        return selected
    except Exception as e:
        print(f"NASDAQ screener error: {e}")
        return []


def fetch_us_batch_metrics(symbols: list, mapped_symbols: set):
    """Downloads 7 months of daily OHLCV and enforces >= $20M 50-day average dollar volume."""
    metrics = {}
    dollar_vol_50d_map = {}
    latest_bar_date = None
    chunk_size = 150

    for i in range(0, len(symbols), chunk_size):
        chunk = symbols[i : i + chunk_size]
        try:
            df = yf.download(
                chunk,
                period="7mo",
                interval="1d",
                group_by="ticker",
                threads=True,
                progress=False,
                auto_adjust=True,
            )
            if df is None or df.empty:
                continue

            available_tickers = set(df.columns.get_level_values(0)) if len(chunk) > 1 else {chunk[0]}

            for sym in chunk:
                if sym not in available_tickers:
                    continue
                try:
                    sub = df[sym].dropna(subset=["Close"]) if len(chunk) > 1 else df.dropna(subset=["Close"])
                    if len(sub) < 2:
                        continue

                    if latest_bar_date is None:
                        latest_bar_date = sub.index[-1].strftime("%Y-%m-%d")

                    closes = sub["Close"].tolist()
                    vols = sub["Volume"].fillna(0).tolist()
                    px = float(closes[-1])
                    prev_px = float(closes[-2])
                    vol = int(vols[-1])

                    tail_50 = [
                        float(c) * float(v)
                        for c, v in zip(closes[-50:], vols[-50:])
                        if pd.notna(c) and pd.notna(v) and c > 0 and v > 0
                    ]
                    if not tail_50:
                        continue
                    avg_dv_50d = sum(tail_50) / len(tail_50)

                    if sym not in mapped_symbols and avg_dv_50d < MIN_AVG_DOLLAR_VOL_50D:
                        continue

                    dollar_vol_50d_map[sym] = avg_dv_50d

                    def ret_n(days_back):
                        idx = max(0, len(closes) - 1 - days_back)
                        base = float(closes[idx])
                        return round(((px - base) / base) * 100, 2) if base > 0 else 0.0

                    metrics[sym] = {
                        "symbol": sym,
                        "price": round(px, 2),
                        "volume": vol,
                        "avg_dv_50d_m": round(avg_dv_50d / 1e6, 1),
                        "r1d": round(((px - prev_px) / prev_px) * 100, 2) if prev_px > 0 else 0.0,
                        "r1w": ret_n(5),
                        "r1m": ret_n(21),
                        "r3m": ret_n(63),
                        "r6m": ret_n(126),
                    }
                except Exception:
                    continue
            time.sleep(0.45)
        except Exception as e:
            print(f"Batch download warning (chunk {i}): {e}")

    return metrics, dollar_vol_50d_map, latest_bar_date


def build_theme_block(theme_name: str, subtheme_pairs: list):
    subthemes_output = []
    theme_stocks_seen = {}

    for sub_name, stocks_list in subtheme_pairs:
        if not stocks_list:
            continue
        stocks_list = sorted(stocks_list, key=lambda x: x["r1d"], reverse=True)
        for st in stocks_list:
            theme_stocks_seen[st["symbol"]] = st
        n = len(stocks_list)
        subthemes_output.append(
            {
                "name": sub_name,
                "count": n,
                "r1d": round(sum(s["r1d"] for s in stocks_list) / n, 2),
                "r1w": round(sum(s["r1w"] for s in stocks_list) / n, 2),
                "r1m": round(sum(s["r1m"] for s in stocks_list) / n, 2),
                "r3m": round(sum(s["r3m"] for s in stocks_list) / n, 2),
                "r6m": round(sum(s["r6m"] for s in stocks_list) / n, 2),
                "advancers": sum(1 for s in stocks_list if s["r1d"] > 0),
                "decliners": sum(1 for s in stocks_list if s["r1d"] < 0),
                "leader": stocks_list[0]["symbol"],
                "stocks": stocks_list,
            }
        )

    if not theme_stocks_seen:
        return None

    all_t_stocks = list(theme_stocks_seen.values())
    tn = len(all_t_stocks)
    subthemes_output.sort(key=lambda x: x["r1d"], reverse=True)

    return {
        "name": theme_name,
        "subtheme_count": len(subthemes_output),
        "stock_count": tn,
        "r1d": round(sum(s["r1d"] for s in all_t_stocks) / tn, 2),
        "r1w": round(sum(s["r1w"] for s in all_t_stocks) / tn, 2),
        "r1m": round(sum(s["r1m"] for s in all_t_stocks) / tn, 2),
        "r3m": round(sum(s["r3m"] for s in all_t_stocks) / tn, 2),
        "r6m": round(sum(s["r6m"] for s in all_t_stocks) / tn, 2),
        "advancers": sum(1 for s in all_t_stocks if s["r1d"] > 0),
        "decliners": sum(1 for s in all_t_stocks if s["r1d"] < 0),
        "leader": max(all_t_stocks, key=lambda x: x["r1d"])["symbol"],
        "subthemes": subthemes_output,
    }


def build_dashboard_json():
    themes_df = pd.read_csv(THEMES_FILE)
    themes_df["Theme"] = themes_df["Theme"].str.strip()
    themes_df["SubTheme"] = themes_df["SubTheme"].str.strip()
    themes_df["Symbol"] = themes_df["Symbol"].str.strip().str.upper()

    mapped_symbols = set(themes_df["Symbol"].unique().tolist())
    candidate_symbols = fetch_us_candidate_tickers(mapped_symbols)
    all_symbols = sorted(list(mapped_symbols | set(candidate_symbols)))

    now_et = datetime.now(ET)
    is_market_hours = (
        now_et.weekday() < 5
        and ((now_et.hour == 9 and now_et.minute >= 30) or (10 <= now_et.hour < 16))
    )

    stock_metrics, dollar_vol_50d_map, latest_bar_date = fetch_us_batch_metrics(all_symbols, mapped_symbols)

    if is_market_hours:
        source_label = "10m Intraday • US Market Live ($20M+ 50D Vol)"
        market_status = "Live (NYSE/NASDAQ Open)"
    else:
        source_label = f"US Market EOD ({latest_bar_date or now_et.strftime('%Y-%m-%d')}) • $20M+ 50D Vol"
        market_status = "Closed (EOD)"

    themes_output = []
    all_unique_loaded = {}

    for theme_name, theme_group in themes_df.groupby("Theme", sort=False):
        pairs = []
        for sub_name, sub_group in theme_group.groupby("SubTheme", sort=False):
            st_list = []
            for sym in sub_group["Symbol"].unique():
                if sym in stock_metrics:
                    st_list.append(stock_metrics[sym])
                    all_unique_loaded[sym] = stock_metrics[sym]
            pairs.append((sub_name, st_list))

        block = build_theme_block(theme_name, pairs)
        if block:
            themes_output.append(block)

    if INCLUDE_ALL_US_ABOVE_20M:
        tier_100m = []
        tier_50m = []
        tier_20m = []

        for sym, m in stock_metrics.items():
            if sym in mapped_symbols:
                continue
            all_unique_loaded[sym] = m
            dv50 = dollar_vol_50d_map.get(sym, 0)
            if dv50 >= 100_000_000:
                tier_100m.append(m)
            elif dv50 >= 50_000_000:
                tier_50m.append(m)
            elif dv50 >= MIN_AVG_DOLLAR_VOL_50D:
                tier_20m.append(m)

        broader_block = build_theme_block(
            "Broader US Market (50D Avg Vol >= $20M)",
            [
                ("Mega-Flow Unmapped Leaders ($100M+ / day)", tier_100m),
                ("High-Liquidity Unmapped ($50M - $100M / day)", tier_50m),
                ("Active Swing Unmapped ($20M - $50M / day)", tier_20m),
            ],
        )
        if broader_block:
            themes_output.append(broader_block)

    themes_output.sort(key=lambda x: x["r1d"], reverse=True)

    total_adv = sum(1 for s in all_unique_loaded.values() if s["r1d"] > 0)
    total_dec = sum(1 for s in all_unique_loaded.values() if s["r1d"] < 0)

    payload = {
        "updated_at": now_et.strftime("%d %b %Y, %I:%M %p ET"),
        "source": source_label,
        "market_status": market_status,
        "summary": {
            "themes": len(themes_output),
            "subthemes": sum(t["subtheme_count"] for t in themes_output),
            "stocks": len(all_unique_loaded),
            "advancers": total_adv,
            "decliners": total_dec,
        },
        "themes": themes_output,
    }

    os.makedirs(DATA_DIR, exist_ok=True)
    with open(OUTPUT_FILE, "w") as f:
        json.dump(payload, f, indent=2)
    print(f"Successfully wrote {OUTPUT_FILE} ({len(themes_output)} themes, {len(all_unique_loaded)} stocks)")


if __name__ == "__main__":
    build_dashboard_json()
