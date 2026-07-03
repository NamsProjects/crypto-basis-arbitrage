"""
Paper trading executor for crypto basis (cash-and-carry) trades.

Simulates the full execution algorithm:
  - Entry: both legs as limit orders, simultaneous, 60s fill window
  - Fill logic: limit fills if price is still at or better than submitted price on next poll
  - Cancel-other-on-fail: if one leg misses, both are cancelled
  - Exit: same limit discipline at convergence (basis <= EXIT_THRESHOLD)
  - One trade at a time; skips new signals while a trade is open
  - Persists state to paper_trades.json so you can stop/restart

Entry prices submitted:
  - Spot buy limit  @ spot_ask  (conservative — pay no more)
  - Futures sell limit @ fut_bid (conservative — receive no less)

Exit prices submitted:
  - Spot sell limit @ spot_bid
  - Futures buy limit @ fut_ask

Run: python paper_trader.py
"""

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

from coinbase_client import get as cb_get
from live_scanner import (
    fetch_margin_rates, compute_basis, TARGETS, ENTRY_THRESHOLD,
    FEES_ROUND_TRIP, refresh_targets_if_rolled, DEFAULT_MARGIN_RATE,
)

def futures_market_open() -> bool:
    """
    Check Coinbase's trading_disabled flag on a representative futures contract.
    Returns True if the market is open (trading_disabled=False).
    Falls back to True on API error to avoid blocking trades unnecessarily.
    """
    try:
        representative = next(iter(TARGETS.values()))
        fut_id = representative[1]
        data = cb_get(f"/api/v3/brokerage/market/products/{fut_id}")
        return not data.get("trading_disabled", False)
    except Exception:
        return True


# --- Config ---
EXIT_THRESHOLD   = 0.15    # % — global default; per-coin config overrides this
POLL_INTERVAL    = 60      # seconds
FILL_WINDOW      = 60      # seconds — if limit not filled within this, cancel both legs
STARTING_CAPITAL  = 1000.0  # USD
TRADE_CONFIG_FILE = "trade_config.json"


def load_trade_config() -> dict:
    """Per-coin entry/exit thresholds. Falls back to globals if file missing."""
    from live_scanner import TARGETS as _TARGETS
    default = {asset: {"entry": ENTRY_THRESHOLD, "exit": EXIT_THRESHOLD} for asset in _TARGETS}
    if os.path.exists(TRADE_CONFIG_FILE):
        content = open(TRADE_CONFIG_FILE).read().strip().strip('\x00')
        if content:
            stored = json.loads(content)
            for asset in default:
                if asset in stored:
                    default[asset].update(stored[asset])
    return default


def save_trade_config(cfg: dict):
    with open(TRADE_CONFIG_FILE, "w") as f:
        json.dump(cfg, f, indent=2)



def size_trade(capital: float, spot_ask: float, contract_size: int,
               margin_rate: float) -> dict:
    """
    Capital structure (buffer = margin, impossible margin call):
      contract_value = spot_ask * contract_size
      contracts = floor(capital / (contract_value * (1 + 2 * margin_rate)))
      notional  = contracts * contract_value
      spot_cost = notional
      margin    = notional * margin_rate   (posted to futures account)
      buffer    = margin                   (cash held = margin, makes margin call impossible)
      total     = spot_cost + margin + buffer

    Returns dict with sizing details, or None if 0 contracts fit.
    """
    contract_value = spot_ask * contract_size
    contracts = int(capital // (contract_value * (1 + 2 * margin_rate)))
    if contracts == 0:
        return None

    notional    = contracts * contract_value
    margin_cash = notional * margin_rate
    buffer      = margin_cash
    capital_req = notional + margin_cash + buffer

    return {
        "contracts":   contracts,
        "notional":    round(notional, 2),
        "spot_cost":   round(notional, 2),
        "margin_cash": round(margin_cash, 2),
        "buffer":      round(buffer, 2),
        "capital_req": round(capital_req, 2),
    }

STATE_FILE = "paper_trades.json"
LOG_FILE   = "paper_trades_log.txt"


# ---------------------------------------------------------------------------
# State persistence
# ---------------------------------------------------------------------------

def load_state() -> dict:
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE) as f:
            content = f.read().strip().strip('\x00')
            if content:
                s = json.loads(content)
                # backfill initial_capital for states that predate this field
                if "initial_capital" not in s:
                    s["initial_capital"] = s.get("capital", STARTING_CAPITAL)
                return s
    return {
        "capital":         STARTING_CAPITAL,
        "initial_capital": STARTING_CAPITAL,
        "open_trade":      None,
        "closed_trades":   [],
        "pending_entry":   None,
        "pending_exit":    None,
    }


def save_state(state: dict):
    tmp_file = STATE_FILE + ".tmp"
    with open(tmp_file, "w") as f:
        json.dump(state, f, indent=2, default=str)
    os.replace(tmp_file, STATE_FILE)


def log(msg: str):
    ts  = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    line = f"[{ts}] {msg}"
    print(line)
    with open(LOG_FILE, "a") as f:
        f.write(line + "\n")


# ---------------------------------------------------------------------------
# Fill simulation
#
# A limit order fills if:
#   - BUY  limit: current ask <= submitted limit price  (market came to us)
#   - SELL limit: current bid >= submitted limit price  (market came to us)
#
# This is conservative — in a liquid market it would fill instantly at the
# submitted price, but we simulate it as "price must still be there" to
# mimic the risk of a limit not filling.
#
# No tolerance band: a real buy limit never fills above its limit price, and
# a real sell limit never fills below it, so the check is a strict compare.
# ---------------------------------------------------------------------------

def check_fill_buy(current_ask: float, limit_price: float) -> bool:
    return current_ask <= limit_price


def check_fill_sell(current_bid: float, limit_price: float) -> bool:
    return current_bid >= limit_price


# ---------------------------------------------------------------------------
# Core state machine
# ---------------------------------------------------------------------------

def handle_poll(state: dict, prices: dict[str, dict], margin_rates: dict[str, float],
                trade_cfg: dict | None = None, fees_round_trip: float | None = None) -> dict:
    """
    One poll cycle. Mutates and returns state.
    prices: {asset: {spot: {...}, fut: {...}, live: bool}}
    margin_rates: {asset: float} — short margin rate per asset from API
    trade_cfg: {asset: {entry: float, exit: float}} — per-coin thresholds
    fees_round_trip: total round-trip fee % to deduct at exit. Defaults to the
        module-level FEES_ROUND_TRIP constant (futures-only) when not supplied —
        callers with a configurable fee model (e.g. trade_server.py) should pass
        the live sum of their fee_cfg instead.
    """
    if fees_round_trip is None:
        fees_round_trip = FEES_ROUND_TRIP
    now_ts = datetime.now(tz=timezone.utc).isoformat()

    # --- Case 1: pending entry (limit orders submitted, waiting fill confirmation) ---
    if state["pending_entry"]:
        pe      = state["pending_entry"]
        asset   = pe["asset"]
        p       = prices.get(asset)

        if p is None or p["spot"].get("error") or p["fut"].get("error"):
            log(f"  [PENDING ENTRY {asset}] Price fetch error — holding order open")
            return state

        spot_ask = p["spot"]["ask"]
        fut_bid  = p["fut"]["bid"]

        spot_filled = check_fill_buy(spot_ask,  pe["spot_limit"])
        fut_filled  = check_fill_sell(fut_bid,  pe["fut_limit"])

        elapsed = (datetime.fromisoformat(now_ts) -
                   datetime.fromisoformat(pe["submitted_ts"])).total_seconds()

        if spot_filled and fut_filled:
            # Both legs filled — trade is live
            trade = {
                "asset":          asset,
                "spot_id":        pe["spot_id"],
                "fut_id":         pe["fut_id"],
                "contract_size":  pe["contract_size"],
                "contracts":      pe["contracts"],
                "entry_ts":       now_ts,
                "spot_entry":     pe["spot_limit"],   # filled at our limit (conservative)
                "fut_entry":      pe["fut_limit"],
                "entry_basis":    pe["entry_basis"],
                "capital_used":   pe["capital_used"],
                "notional":       pe["notional"],
            }
            state["open_trade"]    = trade
            state["pending_entry"] = None
            log(f"  [FILLED] {asset} — spot @ {pe['spot_limit']:.4f}, "
                f"fut @ {pe['fut_limit']:.4f}, basis {pe['entry_basis']:.3f}%")

        elif elapsed > FILL_WINDOW:
            # Fill window expired — cancel both
            leg = "spot" if not spot_filled else "futures"
            log(f"  [CANCELLED] {asset} — {leg} leg did not fill within {FILL_WINDOW}s. "
                f"Both orders cancelled. Capital released.")
            state["capital"]       += pe["capital_used"]
            state["pending_entry"]  = None

        else:
            log(f"  [PENDING ENTRY {asset}] {elapsed:.0f}s elapsed — "
                f"spot fill={spot_filled} (ask {spot_ask:.4f} vs limit {pe['spot_limit']:.4f}), "
                f"fut fill={fut_filled} (bid {fut_bid:.4f} vs limit {pe['fut_limit']:.4f})")

        return state

    # --- Case 2: pending exit ---
    if state["pending_exit"]:
        px    = state["pending_exit"]
        asset = px["asset"]
        p     = prices.get(asset)

        if p is None or p["spot"].get("error") or p["fut"].get("error"):
            log(f"  [PENDING EXIT {asset}] Price fetch error — holding exit order open")
            return state

        spot_bid = p["spot"]["bid"]
        fut_ask  = p["fut"]["ask"]

        spot_filled = check_fill_sell(spot_bid, px["spot_limit"])
        fut_filled  = check_fill_buy(fut_ask,   px["fut_limit"])

        elapsed = (datetime.fromisoformat(now_ts) -
                   datetime.fromisoformat(px["submitted_ts"])).total_seconds()

        if spot_filled and fut_filled:
            trade = state["open_trade"]
            exit_basis   = round(compute_basis(px["fut_limit"], px["spot_limit"]), 3)
            gross_profit = trade["entry_basis"] - exit_basis
            net_profit   = gross_profit - fees_round_trip
            # entry_basis/exit_basis are % of spot notional, so convert to
            # dollars using notional (capital at risk), not capital_used
            # (notional + margin + buffer — margin/buffer are parked cash,
            # not exposed to the basis move and must not scale the P&L).
            # entry_basis is a % of entry spot price; exit_basis is a % of
            # exit spot price. notional = contracts*spot_entry, so exit_basis
            # must be rescaled by spot_exit/spot_entry before combining with
            # entry_basis, or spot moving between entry and exit silently
            # skews the dollar P&L. Derivation: $P&L = N*[(F0-S0)-(F1-S1)]
            #   = notional/100 * (entry_basis - exit_basis*spot_exit/spot_entry).
            spot_scale = px["spot_limit"] / trade["spot_entry"]
            pnl_usd = (trade["entry_basis"] - exit_basis * spot_scale) / 100 * trade["notional"] \
                      - fees_round_trip / 100 * trade["notional"]

            closed = {
                **trade,
                "exit_ts":      now_ts,
                "spot_exit":    px["spot_limit"],
                "fut_exit":     px["fut_limit"],
                "exit_basis":   exit_basis,
                "exit_reason":  px["reason"],
                "gross_profit": round(gross_profit, 3),
                "net_profit":   round(net_profit, 3),
                "pnl_usd":      round(pnl_usd, 2),
                "days_held":    round((datetime.fromisoformat(now_ts) -
                                       datetime.fromisoformat(trade["entry_ts"])
                                       ).total_seconds() / 86400, 2),
            }
            state["closed_trades"].append(closed)
            state["capital"]      += trade["capital_used"] + pnl_usd
            state["open_trade"]    = None
            state["pending_exit"]  = None

            log(f"  [EXIT FILLED] {asset} — spot @ {px['spot_limit']:.4f}, "
                f"fut @ {px['fut_limit']:.4f}")
            log(f"  [CLOSED] {asset} — entry {trade['entry_basis']:.3f}% -> exit {exit_basis:.3f}% | "
                f"net {net_profit:.3f}% | P&L ${pnl_usd:+.2f} | capital now ${state['capital']:.2f}")

        elif elapsed > FILL_WINDOW:
            leg = "spot" if not spot_filled else "futures"
            log(f"  [EXIT CANCEL] {asset} — {leg} leg did not fill within {FILL_WINDOW}s. "
                f"Will retry next poll.")
            state["pending_exit"] = None  # retry next poll

        else:
            log(f"  [PENDING EXIT {asset}] {elapsed:.0f}s — "
                f"spot fill={spot_filled} (bid {spot_bid:.4f} vs limit {px['spot_limit']:.4f}), "
                f"fut fill={fut_filled} (ask {fut_ask:.4f} vs limit {px['fut_limit']:.4f})")

        return state

    # --- Case 3: trade open — monitor for exit ---
    if state["open_trade"]:
        trade = state["open_trade"]
        asset = trade["asset"]
        p     = prices.get(asset)

        if p is None or p["spot"].get("error") or p["fut"].get("error"):
            log(f"  [OPEN {asset}] Price fetch error — skipping exit check")
            return state

        if not p["live"]:
            log(f"  [OPEN {asset}] Market closed — skipping exit check")
            return state

        spot_bid = p["spot"]["bid"]
        fut_ask  = p["fut"]["ask"]
        live_basis = compute_basis(fut_ask, spot_bid)

        days_held = (datetime.fromisoformat(now_ts) -
                     datetime.fromisoformat(trade["entry_ts"])).total_seconds() / 86400

        log(f"  [OPEN {asset}] live basis {live_basis:.3f}%  "
            f"(entry was {trade['entry_basis']:.3f}%)  held {days_held:.2f}d")

        exit_thr = (trade_cfg or {}).get(asset, {}).get("exit", EXIT_THRESHOLD)
        if live_basis <= exit_thr:
            # Submit exit limit orders
            state["pending_exit"] = {
                "asset":        asset,
                "spot_id":      trade["spot_id"],
                "fut_id":       trade["fut_id"],
                "spot_limit":   spot_bid,   # sell at current bid
                "fut_limit":    fut_ask,    # buy back at current ask
                "exit_basis":   round(live_basis, 3),
                "submitted_ts": now_ts,
                "reason":       "convergence",
            }
            log(f"  [SUBMIT EXIT] {asset} — basis {live_basis:.3f}% <= {exit_thr}% threshold")
            log(f"    SELL {trade['spot_id']} LIMIT @ {spot_bid:.4f}")
            log(f"    BUY  {trade['fut_id']} LIMIT @ {fut_ask:.4f}")

        return state

    # --- Case 4: no open trade — scan for entry signals ---
    if not futures_market_open():
        return state
    for asset, (spot_id, fut_id, contract_size) in TARGETS.items():
        p = prices.get(asset)
        if p is None or p["spot"].get("error") or p["fut"].get("error"):
            continue
        if not p["live"]:
            continue

        spot_ask = p["spot"]["ask"]
        fut_bid  = p["fut"]["bid"]
        entry_basis = compute_basis(fut_bid, spot_ask)
        entry_thr = (trade_cfg or {}).get(asset, {}).get("entry", ENTRY_THRESHOLD)
        if entry_basis < entry_thr:
            continue

        # Size the trade using 1/3 capital split
        margin_rate = margin_rates.get(asset, DEFAULT_MARGIN_RATE)
        sizing = size_trade(state["capital"], spot_ask, contract_size, margin_rate)

        if sizing is None:
            log(f"  [SKIP {asset}] Signal {entry_basis:.3f}% — cannot fit even 1 contract "
                f"(capital ${state['capital']:.2f}, contract ${spot_ask * contract_size:.2f})")
            continue

        if state["capital"] < sizing["capital_req"]:
            log(f"  [SKIP {asset}] Signal {entry_basis:.3f}% — insufficient capital "
                f"(need ${sizing['capital_req']:.2f}, have ${state['capital']:.2f})")
            continue

        # Submit entry limit orders
        state["capital"]       -= sizing["capital_req"]
        state["pending_entry"]  = {
            "asset":          asset,
            "spot_id":        spot_id,
            "fut_id":         fut_id,
            "contract_size":  contract_size,
            "contracts":      sizing["contracts"],
            "spot_limit":     spot_ask,
            "fut_limit":      fut_bid,
            "entry_basis":    round(entry_basis, 3),
            "capital_used":   sizing["capital_req"],
            "notional":       sizing["notional"],
            "margin_cash":    sizing["margin_cash"],
            "buffer":         sizing["buffer"],
            "submitted_ts":   now_ts,
        }
        log(f"  [SUBMIT ENTRY] {asset} — basis {entry_basis:.3f}% >= {entry_thr}%")
        log(f"    BUY  {spot_id} LIMIT @ {spot_ask:.4f} x {sizing['contracts']} contracts  "
            f"(notional ${sizing['notional']:.2f})")
        log(f"    SELL {fut_id} LIMIT @ {fut_bid:.4f} x {sizing['contracts']} contracts")
        log(f"    Spot: ${sizing['spot_cost']:.2f}  Margin: ${sizing['margin_cash']:.2f}  "
            f"Buffer: ${sizing['buffer']:.2f}  Total: ${sizing['capital_req']:.2f}")
        log(f"    Capital remaining: ${state['capital']:.2f}")
        break   # one trade at a time

    return state


# ---------------------------------------------------------------------------
# Summary display
# ---------------------------------------------------------------------------


def print_summary(state: dict, prices: dict[str, dict], ts: str):
    print(f"\n{'-'*95}")
    print(f"  PAPER TRADER  {ts}")
    print(f"  Capital: ${state['capital']:.2f}  |  "
          f"Closed trades: {len(state['closed_trades'])}  |  "
          f"Open: {'YES - ' + state['open_trade']['asset'] if state['open_trade'] else 'none'}  |  "
          f"Pending: {'entry' if state['pending_entry'] else 'exit' if state['pending_exit'] else 'none'}")
    print(f"{'-'*95}")

    # Price table
    print(f"  {'Asset':<6}  {'Spot Ask':>9}  {'Fut Bid':>9}  {'Live Basis':>11}  "
          f"{'Entry Basis':>12}  {'Net Est':>8}  {'Signal'}")
    print(f"  {'-'*6}  {'-'*9}  {'-'*9}  {'-'*11}  {'-'*12}  {'-'*8}  {'-'*10}")
    for asset, (spot_id, fut_id, contract_size) in TARGETS.items():
        p = prices.get(asset)
        if p is None or p["spot"].get("error") or p["fut"].get("error"):
            print(f"  {asset:<6}  ERROR")
            continue
        spot_ask    = p["spot"]["ask"]
        spot_bid    = p["spot"]["bid"]
        fut_bid     = p["fut"]["bid"]
        fut_ask     = p["fut"]["ask"]
        entry_basis = compute_basis(fut_bid, spot_ask)
        live_basis  = compute_basis(fut_ask, spot_bid)
        net         = entry_basis - FEES_ROUND_TRIP
        mkt         = "OPEN" if p["live"] else "closed"
        sig         = "<<< SIGNAL" if p["live"] and entry_basis >= ENTRY_THRESHOLD else ""
        print(f"  {asset:<6}  {spot_ask:>9.4f}  {fut_bid:>9.4f}  "
              f"{live_basis:>10.3f}%  {entry_basis:>11.3f}%  {net:>7.3f}%  {mkt}  {sig}")

    # Closed trade summary
    if state["closed_trades"]:
        initial_capital = state.get("initial_capital", STARTING_CAPITAL)
        total_pnl    = sum(t["pnl_usd"] for t in state["closed_trades"])
        # Return on realized P&L vs starting capital — NOT state["capital"],
        # which is only idle cash and understates equity while a trade is open
        # (capital_req is reserved out of it until the position closes).
        total_return = total_pnl / initial_capital * 100
        print(f"\n  Closed trades:")
        print(f"  {'#':<4}  {'Asset':<6}  {'Entry Ts':<20}  {'Entry%':>8}  "
              f"{'Exit%':>7}  {'Net%':>7}  {'P&L':>8}  {'Days':>6}  Reason")
        for i, t in enumerate(state["closed_trades"], 1):
            print(f"  {i:<4}  {t['asset']:<6}  {t['entry_ts'][:19]:<20}  "
                  f"{t['entry_basis']:>7.3f}%  {t['exit_basis']:>6.3f}%  "
                  f"{t['net_profit']:>6.3f}%  ${t['pnl_usd']:>+7.2f}  "
                  f"{t['days_held']:>5.2f}d  {t['exit_reason']}")
        print(f"\n  Total P&L: ${total_pnl:+.2f}  |  Return: {total_return:+.2f}%  |  "
              f"Capital: ${state['capital']:.2f} (started ${initial_capital:.2f})")


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

def _batch_best_bid_ask(product_ids: list[str], secondary: bool = False) -> dict[str, dict]:
    """
    Single API call returning best bid/ask for multiple products.
    Returns {product_id: {bid, ask, live, error}}.
    """
    try:
        params = [("product_ids", pid) for pid in product_ids]
        data = cb_get("/api/v3/brokerage/best_bid_ask", params=params, secondary=secondary)
        out  = {}
        for pb in data.get("pricebooks", []):
            pid  = pb["product_id"]
            bids = pb.get("bids", [])
            asks = pb.get("asks", [])
            bid  = float(bids[0]["price"]) if bids else None
            ask  = float(asks[0]["price"]) if asks else None
            if bid is not None and ask is not None:
                out[pid] = {"bid": bid, "ask": ask, "live": True, "error": False}
            else:
                out[pid] = {"error": True, "bid": bid, "ask": ask}
        return out
    except Exception as e:
        print(f"[_batch_best_bid_ask secondary={secondary}] {e}")
        return {pid: {"error": True, "msg": str(e)} for pid in product_ids}


def fetch_all_prices(secondary: bool = False) -> dict[str, dict]:
    """
    Two parallel batch API calls — one for all spot, one for all futures.
    Fired simultaneously so spot and futures prices are captured at the same instant.
    Pass secondary=True to use the second API key (for interleaved polling).
    """
    spot_ids = {asset: spot_id for asset, (spot_id, _, _) in TARGETS.items()}
    fut_ids  = {asset: fut_id  for asset, (_, fut_id, _) in TARGETS.items()}

    with ThreadPoolExecutor(max_workers=2) as ex:
        f_spot = ex.submit(_batch_best_bid_ask, list(spot_ids.values()), secondary)
        f_fut  = ex.submit(_batch_best_bid_ask, list(fut_ids.values()),  secondary)
        spot_data = f_spot.result()
        fut_data  = f_fut.result()

    result = {}
    for asset in TARGETS:
        spot = spot_data.get(spot_ids[asset], {"error": True})
        fut  = fut_data.get(fut_ids[asset],  {"error": True})
        # Spot: if only one side available, use it for both (spread is tiny)
        if spot.get("error") and spot.get("bid") and not spot.get("ask"):
            spot = {"bid": spot["bid"], "ask": spot["bid"], "live": True, "error": False}
        elif spot.get("error") and spot.get("ask") and not spot.get("bid"):
            spot = {"bid": spot["ask"], "ask": spot["ask"], "live": True, "error": False}
        # Futures: never substitute — empty bid means no buyers, prices untrustworthy
        live = not spot.get("error") and not fut.get("error")
        result[asset] = {"spot": spot, "fut": fut, "live": live}
    return result


def main():
    state = load_state()

    print(f"Paper Trader  |  Starting capital: ${STARTING_CAPITAL}  |  "
          f"Entry >= {ENTRY_THRESHOLD}%  |  Exit <= {EXIT_THRESHOLD}%")
    print(f"Fetching margin rates from API...")
    margin_rates = fetch_margin_rates()
    for asset, rate in margin_rates.items():
        leverage = round(1 / rate, 2)
        print(f"  {asset}: short margin rate {rate:.4f} ({leverage}x leverage)")
    print(f"State loaded from {STATE_FILE}  |  "
          f"Capital: ${state['capital']:.2f}  |  "
          f"Closed trades: {len(state['closed_trades'])}")
    print(f"Log: {LOG_FILE}  |  Press Ctrl+C to stop.\n")

    while True:
        ts = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        try:
            if refresh_targets_if_rolled():
                log(f"[ROLL] Contracts rolled. New targets: { {a: t[1] for a, t in TARGETS.items()} }")
            prices = fetch_all_prices()
            state  = handle_poll(state, prices, margin_rates)
            save_state(state)
            print_summary(state, prices, ts)
        except KeyboardInterrupt:
            print("\nStopped. State saved.")
            sys.exit(0)
        except Exception as e:
            log(f"ERROR in main loop: {e}")

        try:
            time.sleep(POLL_INTERVAL)
        except KeyboardInterrupt:
            print("\nStopped. State saved.")
            sys.exit(0)


if __name__ == "__main__":
    main()
