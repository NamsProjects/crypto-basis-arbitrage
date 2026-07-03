"""
Live basis scanner — polls every 60 seconds.

For each tracked asset:
  - Fetches bid/ask (or last price if market closed) for spot and nearest futures
  - Computes entry basis = (futures_bid - spot_ask) / spot_ask
  - Alerts when entry basis >= ENTRY_THRESHOLD

Entry basis uses the conservative executable prices:
  - Spot: ask (you're buying)
  - Futures: bid (you're shorting)

When bid/ask are unavailable (e.g. futures market closed on weekends),
falls back to last-trade price and labels the basis as "MID" not "ENTRY".

Coinbase futures (CFE) trade Mon–Fri only. Run this weekdays.

Run: python live_scanner.py
"""

import sys
import threading
import time
import json
import os
from datetime import datetime, timezone

from coinbase_client import get


def compute_basis(fut_price: float, spot_price: float) -> float:
    """Basis %, unrounded: (fut_price - spot_price) / spot_price * 100."""
    return (fut_price - spot_price) / spot_price * 100

PEAKS_FILE = "basis_peaks.json"


def load_peaks() -> dict:
    if os.path.exists(PEAKS_FILE):
        with open(PEAKS_FILE) as f:
            content = f.read().strip().strip('\x00')
            if content:
                return json.loads(content)
    return {}


def save_peaks(peaks: dict):
    tmp_file = PEAKS_FILE + ".tmp"
    with open(tmp_file, "w") as f:
        json.dump(peaks, f, indent=2)
    os.replace(tmp_file, PEAKS_FILE)


_dist_last_sample: dict[str, float] = {}  # throttle_key -> monotonic time of last histogram sample


def _track_basis(side: dict, basis: float, today: str, ts: str, throttle_key: str | None = None) -> dict:
    """Track all-time peak, daily peak, rolling 7-day high/low, and histogram for one basis side."""
    side.setdefault("peak_basis", None)       # all-time highest (most positive)
    side.setdefault("peak_basis_time", None)
    side.setdefault("daily_peak_basis", None) # today's highest (resets at UTC midnight)
    side.setdefault("daily_peak_date", None)
    side.setdefault("daily_history", [])      # last 7 days: [{date, high, low}, ...]
    side.setdefault("dist_history", [])       # last 7 days: [{date, buckets}, ...]

    # Daily peak — reset when date rolls over
    if side["daily_peak_date"] != today:
        side["daily_peak_basis"] = None
        side["daily_peak_date"]  = today
    if side["daily_peak_basis"] is None or basis > side["daily_peak_basis"]:
        side["daily_peak_basis"] = round(basis, 3)

    # All-time peak basis — highest (most positive)
    if side["peak_basis"] is None or basis > side["peak_basis"]:
        side["peak_basis"] = round(basis, 3)
        side["peak_basis_time"] = ts

    # One "sample" per throttle_key at most every 5s (matching the basis ring
    # buffer's throttle), so a fast poll loop doesn't inflate high_count/
    # low_count/histogram-bucket counts with repeated observations of the
    # same basis. The 60s standalone CLI cadence is well above this window,
    # so it samples every tick as before. The high/low *values* themselves
    # always update immediately — only the counters are throttled.
    now_mono = time.monotonic()
    sampled = now_mono - _dist_last_sample.get(throttle_key, 0.0) >= 5.0
    if sampled:
        _dist_last_sample[throttle_key] = now_mono

    # Rolling 7-day history — high (max basis) and low (closest to 0) per UTC day
    history = side["daily_history"]
    if history and history[-1]["date"] == today:
        entry = history[-1]
        if basis > entry["high"]:
            entry["high"] = round(basis, 3)
            if sampled:
                entry["high_count"] = entry.get("high_count", 1) + 1
        if abs(basis) < abs(entry["low"]):
            entry["low"] = round(basis, 3)
            if sampled:
                entry["low_count"] = entry.get("low_count", 1) + 1
    else:
        history.append({"date": today, "high": round(basis, 3), "high_count": 1,
                        "low": round(basis, 3), "low_count": 1})
        side["daily_history"] = history[-7:]

    # Distribution histogram — 0.05% buckets, per day, last 7 days.
    if sampled:
        bucket = f"{round(round(basis / 0.005) * 0.005, 3):.3f}"
        dh = side["dist_history"]
        if dh and dh[-1]["date"] == today:
            dh[-1]["buckets"][bucket] = dh[-1]["buckets"].get(bucket, 0) + 1
        else:
            dh.append({"date": today, "buckets": {bucket: 1}})
            side["dist_history"] = dh[-7:]

    return side


def update_peaks(peaks: dict, asset: str, entry_basis: float, exit_basis: float, ts: str) -> dict:
    """
    Track basis history separately for the buy side (entry_basis: buy spot ask /
    short futures bid — what you'd lock in entering now) and the sell side
    (exit_basis: sell spot bid / buy back futures ask — what you'd lock in
    closing now). Each side gets its own peak, daily high/low, and histogram.
    """
    p = peaks.setdefault(asset, {})
    today = ts[:10]  # "YYYY-MM-DD" UTC
    _track_basis(p.setdefault("entry", {}), entry_basis, today, ts, throttle_key=f"{asset}:entry")
    _track_basis(p.setdefault("exit", {}),  exit_basis,  today, ts, throttle_key=f"{asset}:exit")
    return peaks

ENTRY_THRESHOLD     = 0.7    # % — alert threshold
POLL_INTERVAL       = 60     # seconds
FEES_ROUND_TRIP     = 0.20   # % — futures maker both legs (0.1% × 2)
DEFAULT_MARGIN_RATE = 0.50   # fraction of notional — conservative fallback when the API rate is unavailable

# Static per-asset config: spot product, futures ticker prefix, contract size
_ASSET_CONFIG = {
    "BTC":  ("BTC-USD",  "BIT",  0.01),
    "ETH":  ("ETH-USD",  "ET",   0.1),
    "AVAX": ("AVAX-USD", "AVA",  10),
    "ADA":  ("ADA-USD",  "ADA",  1000),
    "BCH":  ("BCH-USD",  "BCH",  1),
    "LTC":  ("LTC-USD",  "LC",   5),
    "DOT":  ("DOT-USD",  "DOT",  100),
    "SOL":  ("SOL-USD",  "SOL",  5),
    "XRP":  ("XRP-USD",  "XRP",  500),
    "DOGE": ("DOGE-USD", "DOG",  5000),
}


def resolve_targets() -> dict:
    """
    Query Coinbase for live expiring futures and return TARGETS with the
    nearest front-month contract for each asset. Falls back to the current
    TARGETS values if the API call fails.
    """
    from datetime import date
    import re

    MONTH_MAP = {
        "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
        "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
    }

    try:
        data = get("/api/v3/brokerage/products",
                   params=[("product_type", "FUTURE"),
                           ("contract_expiry_type", "EXPIRING")])
        all_ids = [p["product_id"] for p in data.get("products", [])]
    except Exception:
        return dict(TARGETS)  # keep existing on error

    today = date.today()
    result = {}
    for asset, (spot_id, prefix, size) in _ASSET_CONFIG.items():
        candidates = []
        for pid in all_ids:
            # match e.g. AVA-31JUL26-CDE
            m = re.match(rf"^{re.escape(prefix)}-(\d{{2}})([A-Z]{{3}})(\d{{2}})-CDE$", pid)
            if not m:
                continue
            day, mon, yr = int(m.group(1)), m.group(2), int(m.group(3))
            exp = date(2000 + yr, MONTH_MAP[mon], day)
            if exp >= today:
                candidates.append((exp, pid))
        if candidates:
            candidates.sort()
            result[asset] = (spot_id, candidates[0][1], size)
        elif asset in TARGETS:
            result[asset] = TARGETS[asset]  # keep last known on miss

    return result


_targets_lock = threading.Lock()


def refresh_targets_if_rolled() -> bool:
    """
    Re-resolve targets and update TARGETS in-place if any futures contract
    changed. Returns True if a roll occurred.

    Mutation is lock-guarded because this runs on the poll thread while
    other threads (e.g. the Flask request handlers in trade_server.py) may
    read TARGETS concurrently — use targets_snapshot() for those reads.
    """
    new = resolve_targets()
    with _targets_lock:
        rolled = any(new.get(a, (None, None))[1] != TARGETS.get(a, (None, None))[1] for a in new)
        if rolled:
            TARGETS.clear()
            TARGETS.update(new)
    return rolled


def targets_snapshot() -> dict:
    """Thread-safe shallow copy of TARGETS, for readers on threads other than the poller."""
    with _targets_lock:
        return dict(TARGETS)


# Initialise — auto-detect front-month contracts at startup
TARGETS: dict = {}
TARGETS.update(resolve_targets())


def fetch_margin_rates() -> dict[str, float]:
    """
    Fetch the overnight short margin rate for each futures contract from the API.
    Rate is the fraction of notional required as margin (e.g. 0.423 = 42.3%).
    Falls back to 0.50 if unavailable (conservative).
    """
    rates = {}
    for asset, (_, fut_id, _) in TARGETS.items():
        try:
            data = get(f"/api/v3/brokerage/market/products/{fut_id}")
            fd   = data.get("future_product_details", {})
            overnight = fd.get("overnight_margin_rate") or {}
            rate = overnight.get("short_margin_rate")
            rates[asset] = float(rate) if rate is not None else DEFAULT_MARGIN_RATE
        except Exception:
            rates[asset] = DEFAULT_MARGIN_RATE
        time.sleep(0.1)
    return rates


def fetch_prices(product_id: str) -> dict:
    """
    Return bid, ask, last price from the order book endpoint.
    Falls back to last-trade price if book is empty (genuine market close).
    """
    try:
        data      = get("/api/v3/brokerage/market/product_book",
                        params={"product_id": product_id, "limit": 1})
        pricebook = data.get("pricebook", {})
        bids      = pricebook.get("bids", [])
        asks      = pricebook.get("asks", [])
        last_str  = data.get("last")

        bid  = float(bids[0]["price"]) if bids else None
        ask  = float(asks[0]["price"]) if asks else None
        last = float(last_str) if last_str else None

        if bid is not None and ask is not None:
            return {"bid": bid, "ask": ask, "last": last, "live": True, "error": False}
        elif last is not None:
            # Empty book — market genuinely closed, use last trade
            return {"bid": last, "ask": last, "last": last, "live": False, "error": False}
        else:
            return {"error": True}
    except Exception as e:
        return {"error": True, "msg": str(e)}


def scan_once(peaks: dict, margin_rates: dict[str, float] | None = None) -> list[dict]:
    results = []
    for asset, (spot_id, fut_id, contract_size) in TARGETS.items():
        spot = fetch_prices(spot_id)
        time.sleep(0.1)
        fut  = fetch_prices(fut_id)
        time.sleep(0.1)

        if spot.get("error") or fut.get("error"):
            msg = spot.get("msg") or fut.get("msg") or "price unavailable"
            results.append({"asset": asset, "error": True, "msg": msg})
            continue

        # Conservative entry basis — what you actually lock in with limit orders
        entry_basis = compute_basis(fut["bid"], spot["ask"])
        # Conservative exit basis — what you'd lock in closing the position now
        exit_basis  = compute_basis(fut["ask"], spot["bid"])

        # Mid-mid basis for reference
        spot_mid  = (spot["bid"] + spot["ask"]) / 2
        fut_mid   = (fut["bid"]  + fut["ask"])  / 2
        mid_basis = compute_basis(fut_mid, spot_mid)

        net        = entry_basis - FEES_ROUND_TRIP
        notional   = spot["ask"] * contract_size
        margin_rate = (margin_rates or {}).get(asset, DEFAULT_MARGIN_RATE)
        min_cap    = round(notional * (1 + 2 * margin_rate), 2)
        live       = spot["live"] and fut["live"]  # True only if both markets open

        ts = datetime.now(tz=timezone.utc).isoformat()
        # Only feed live, executable prices into the historical peak/daily/
        # distribution trackers — when a market is closed, fetch_prices()
        # falls back to bid=ask=last, and baking that degenerate basis into
        # all-time peaks or the 7-day histogram would contaminate the stats
        # with non-executable values.
        if live:
            update_peaks(peaks, asset, entry_basis, exit_basis, ts)

        results.append({
            "asset":       asset,
            "spot_id":     spot_id,
            "fut_id":      fut_id,
            "spot_ask":    spot["ask"],
            "spot_bid":    spot["bid"],
            "fut_bid":     fut["bid"],
            "fut_ask":     fut["ask"],
            "entry_basis": round(entry_basis, 3),
            "mid_basis":   round(mid_basis, 3),
            "net_est":     round(net, 3),
            "notional":    round(notional, 2),
            "min_cap":     round(min_cap, 2),
            "live":        live,
            "signal":      live and entry_basis >= ENTRY_THRESHOLD,
            "error":       False,
        })
    return results


def print_peaks(peaks: dict):
    print(f"\n  {'--- HISTORICAL PEAKS (buy/entry side) ---':}")
    print(f"  {'Asset':<6}  {'All-time Peak':>14}  {'Daily Peak':>11}  {'7-Day High':>11}  {'7-Day Low':>10}")
    print(f"  {'-'*6}  {'-'*14}  {'-'*11}  {'-'*11}  {'-'*10}")
    for asset, full in sorted(peaks.items()):
        p = full.get("entry", {})
        peak_b   = f"{p['peak_basis']:.3f}%"       if p.get('peak_basis')      is not None else "—"
        daily_b  = f"{p['daily_peak_basis']:.3f}%"  if p.get('daily_peak_basis') is not None else "—"
        history  = p.get("daily_history", [])
        if history:
            week_high = max(e["high"] for e in history)
            week_low  = min((e["low"] for e in history), key=abs)
            h_str = f"{week_high:.3f}%"
            l_str = f"{week_low:.3f}%"
        else:
            h_str = "—"
            l_str = "—"
        print(f"  {asset:<6}  {peak_b:>14}  {daily_b:>11}  {h_str:>11}  {l_str:>10}")


def print_table(results: list[dict], ts: str, peaks: dict):
    print(f"\n{'-'*100}")
    print(f"  BASIS SCAN  {ts}   threshold={ENTRY_THRESHOLD}%  fees={FEES_ROUND_TRIP}%")
    print(f"{'-'*100}")
    print(f"  {'Asset':<6}  {'Spot Ask':>9}  {'Fut Bid':>9}  {'Basis Type':<11}  "
          f"{'Entry Basis':>12}  {'Net Est':>8}  {'Notional':>10}  {'Min Cap':>8}  {'Status'}")
    print(f"  {'-'*6}  {'-'*9}  {'-'*9}  {'-'*11}  {'-'*12}  {'-'*8}  {'-'*10}  {'-'*8}  {'-'*16}")

    any_signal = False
    for r in results:
        if r.get("error"):
            print(f"  {r['asset']:<6}  ERROR: {r.get('msg', 'unknown')}")
            continue

        basis_type  = "ENTRY(live)" if r["live"] else "MID(closed)"
        status      = "OPEN" if r["live"] else "mkt closed"
        signal_flag = "  <<< SIGNAL" if r["signal"] else ""

        print(f"  {r['asset']:<6}  "
              f"{r['spot_ask']:>9.4f}  "
              f"{r['fut_bid']:>9.4f}  "
              f"{basis_type:<11}  "
              f"{r['entry_basis']:>11.3f}%  "
              f"{r['net_est']:>7.3f}%  "
              f"${r['notional']:>9.2f}  "
              f"${r['min_cap']:>7.2f}  "
              f"{status}"
              f"{signal_flag}")

        if r["signal"]:
            any_signal = True

    if any_signal:
        print(f"\n{'!'*100}")
        print("  ENTRY SIGNAL — submit limit orders simultaneously:")
        for r in results:
            if r.get("signal"):
                print(f"\n    {r['asset']}  |  locked-in basis: {r['entry_basis']:.3f}%  |  net after fees: {r['net_est']:.3f}%")
                print(f"      BUY  {r['spot_id']:<25} LIMIT @ {r['spot_ask']:.4f}   (spot ask — pay no more than this)")
                print(f"      SELL {r['fut_id']:<25} LIMIT @ {r['fut_bid']:.4f}   (futures bid — receive no less than this)")
                print(f"      Capital needed: ~${r['min_cap']:.2f}  (notional ${r['notional']:.2f} + margin + buffer)")
                print(f"      Fill window: 60s — cancel both if either leg doesn't fill")
        print(f"\n{'!'*100}")
    else:
        no_signal_msg = " (all markets closed — basis may be stale)" if not any(r.get("live") for r in results if not r.get("error")) else ""
        print(f"\n  No signals above {ENTRY_THRESHOLD}% threshold{no_signal_msg}")

    print_peaks(peaks)


def main():
    print(f"Live Basis Scanner")
    print(f"Assets: {', '.join(TARGETS)}  |  Poll: {POLL_INTERVAL}s  |  Entry threshold: {ENTRY_THRESHOLD}%")
    print(f"Note: Coinbase futures trade Mon–Fri only. Weekday basis uses live bid/ask; weekend uses last-trade price.")
    print("Press Ctrl+C to stop.\n")

    peaks = load_peaks()
    print("Fetching margin rates...")
    margin_rates = fetch_margin_rates()

    while True:
        ts = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        try:
            results = scan_once(peaks, margin_rates)
        except KeyboardInterrupt:
            print("\nStopped.")
            sys.exit(0)
        except Exception as e:
            print(f"[{ts}] Scan error: {e}")
            time.sleep(POLL_INTERVAL)
            continue

        save_peaks(peaks)
        print_table(results, ts, peaks)

        try:
            time.sleep(POLL_INTERVAL)
        except KeyboardInterrupt:
            print("\nStopped.")
            sys.exit(0)


if __name__ == "__main__":
    main()
