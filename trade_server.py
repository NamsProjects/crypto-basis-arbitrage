"""
Paper Trader web server.

Runs the paper_trader poll loop in a background thread and streams live
state to the browser via SSE. Trade execution happens entirely in Python —
the browser is display-only.

Run: python trade_server.py
Then open: http://localhost:5050
"""

import ctypes
import json
import os
import queue
import sys
import threading
import time
from collections import deque
from datetime import datetime, timezone

from flask import Flask, Response, jsonify, request, send_from_directory

sys.path.insert(0, os.path.dirname(__file__))
from paper_trader import (
    EXIT_THRESHOLD, STARTING_CAPITAL,
    futures_market_open, handle_poll, load_state, load_trade_config, save_state, save_trade_config,
)
from live_scanner import (
    ENTRY_THRESHOLD, TARGETS, compute_basis, fetch_margin_rates, load_peaks,
    refresh_targets_if_rolled, save_peaks, targets_snapshot, update_peaks,
)
from coinbase_ws import CoinbaseWebSocket

# ---------------------------------------------------------------------------
# Keep-awake (Windows)
# ---------------------------------------------------------------------------
_ES_AWAKE = 0x80000003
_FEES_FILE = os.path.join(os.path.dirname(__file__), "fees.json")

# Bump whenever the high/low basis-side logic in the cycle counter changes —
# invalidates cycle_count/cycle_last_was_high computed under the old logic
# even when cycle_high/cycle_low thresholds themselves didn't change.
_CYCLE_LOGIC_VERSION = 2
_DEFAULT_FEES = {"fut_maker": 0.10, "fut_taker": 0.10, "spot_maker": 0.0, "spot_taker": 0.0}


def _load_fees() -> dict:
    try:
        with open(_FEES_FILE) as f:
            return {**_DEFAULT_FEES, **json.load(f)}
    except FileNotFoundError:
        return dict(_DEFAULT_FEES)


def _save_fees(fees: dict):
    with open(_FEES_FILE, "w") as f:
        json.dump(fees, f)

def _keep_awake():
    ctypes.windll.kernel32.SetThreadExecutionState(_ES_AWAKE)


# ---------------------------------------------------------------------------
# Shared state (written by poll thread, read by SSE handler)
# ---------------------------------------------------------------------------
# Ring buffer: last 2h of basis samples at ~5s intervals, per asset
_BASIS_MAX_SAMPLES = 1440
_basis_history: dict[str, deque] = {}   # asset -> deque of [ts_ms, entry_basis, exit_basis]
_basis_last_sample: dict[str, float] = {}  # asset -> monotonic time of last sample

_lock       = threading.Lock()
_sub_lock   = threading.Lock()
_app_state  = {
    "state":         load_state(),
    "prices":        {},
    "peaks":         load_peaks(),
    "trade_cfg":     load_trade_config(),
    "fee_cfg":       _load_fees(),
    "margin_rates":  {},
    "last_poll_ts":  "never",
    "poll_error":    "",
}
_subscribers: list[queue.Queue] = []


def _broadcast(data: dict):
    with _sub_lock:
        subscribers = list(_subscribers)
    dead = []
    for q in subscribers:
        try:
            q.put_nowait(data)
        except queue.Full:
            dead.append(q)
    if dead:
        with _sub_lock:
            for q in dead:
                if q in _subscribers:
                    _subscribers.remove(q)


def _build_prices_from_ws(ws_cache: dict) -> dict:
    """Convert WebSocket price cache into the same format fetch_all_prices() returns."""
    result = {}
    for asset, (spot_id, fut_id, _) in TARGETS.items():
        spot = ws_cache.get(spot_id, {"error": True})
        fut  = ws_cache.get(fut_id,  {"error": True})
        live = not spot.get("error") and not fut.get("error")
        result[asset] = {"spot": spot, "fut": fut, "live": live}
    return result


def _poll_loop():
    _keep_awake()
    margin_rates = fetch_margin_rates()
    with _lock:
        _app_state["margin_rates"] = margin_rates

    # Start WebSocket feed
    all_ids = []
    for spot_id, fut_id, _ in TARGETS.values():
        all_ids += [spot_id, fut_id]
    ws = CoinbaseWebSocket(all_ids)
    ws.start()

    print("[poll_loop] waiting for WebSocket feed to populate...")
    while not ws.is_ready():
        time.sleep(0.1)
    print("[poll_loop] WebSocket live — processing updates")

    last_save      = time.monotonic()
    last_roll_check: float = 0.0
    last_ws_cache: dict = {}

    while True:
        _keep_awake()
        ws_cache = ws.get_prices()
        prices   = _build_prices_from_ws(ws_cache)
        ts       = datetime.now(tz=timezone.utc)

        try:
            # Re-check for futures contract rolls periodically — not every
            # tick, since this hits the Coinbase products API and the poll
            # loop runs at ~20Hz.
            now_mono = time.monotonic()
            if now_mono - last_roll_check >= 60.0:
                last_roll_check = now_mono
                if refresh_targets_if_rolled():
                    print(f"[ROLL] Contracts rolled. New targets: { {a: t[1] for a, t in TARGETS.items()} }")
                    new_ids = []
                    for spot_id, fut_id, _ in TARGETS.values():
                        new_ids += [spot_id, fut_id]
                    ws.resubscribe(new_ids)

            # Held for the whole mutation window: handle_poll/update_peaks/cycle
            # tracking mutate `state`/`peaks`/`trade_cfg` in place, and
            # /api/trader/config and /api/trader/fees mutate the same objects
            # from request-handler threads — without a single lock scope around
            # the full read-mutate-write sequence, those threads can interleave
            # mid-mutation (a real race, not just a hypothetical one).
            with _lock:
                state     = _app_state["state"]
                trade_cfg = _app_state["trade_cfg"]
                peaks     = _app_state["peaks"]
                # Every leg crosses the spread (entry: buy spot at ask, sell
                # futures at bid; exit: sell spot at bid, buy futures at ask),
                # so all four executions are taker fills — round-trip cost is
                # 2x(fut_taker + spot_taker). Maker fees would only apply to
                # resting orders this strategy never posts.
                fc = _app_state["fee_cfg"]
                fees_round_trip = 2 * (fc.get("fut_taker", 0) + fc.get("spot_taker", 0))

                state = handle_poll(state, prices, margin_rates, trade_cfg,
                                    fees_round_trip=fees_round_trip)

                for asset in TARGETS:
                    p = prices.get(asset)
                    if p and not p["spot"].get("error") and not p["fut"].get("error"):
                        # Buy side: buy spot at ask, short futures at bid — locked-in basis if entering now
                        entry_basis = compute_basis(p["fut"]["bid"], p["spot"]["ask"])
                        # Sell side: sell spot at bid, buy back futures at ask — locked-in basis if exiting now
                        exit_basis  = compute_basis(p["fut"]["ask"], p["spot"]["bid"])
                        update_peaks(peaks, asset, entry_basis, exit_basis, ts.isoformat())
                        # Sample basis into ring buffer at most every 5 s (both sides, for the oscillator toggle)
                        now_mono = time.monotonic()
                        if now_mono - _basis_last_sample.get(asset, 0) >= 5.0:
                            _basis_last_sample[asset] = now_mono
                            if asset not in _basis_history:
                                _basis_history[asset] = deque(maxlen=_BASIS_MAX_SAMPLES)
                            _basis_history[asset].append([
                                int(ts.timestamp() * 1000), round(entry_basis, 4), round(exit_basis, 4)
                            ])
                        cfg = trade_cfg.get(asset, {})
                        cy_high = cfg.get("cycle_high")
                        cy_low  = cfg.get("cycle_low")
                        if cy_high is not None and cy_low is not None:
                            ap = peaks.setdefault(asset, {})
                            # Cycle count/state is only valid for the threshold pair it was
                            # computed under — reset when cycle_high/cycle_low change, same as
                            # daily_peak_basis resets when daily_peak_date rolls over.
                            if (ap.get("cycle_high_scope") != cy_high or ap.get("cycle_low_scope") != cy_low
                                    or ap.get("cycle_logic_version") != _CYCLE_LOGIC_VERSION):
                                ap["cycle_count"]          = 0
                                ap["cycle_last_was_high"]  = False
                                ap["cycle_high_scope"]     = cy_high
                                ap["cycle_low_scope"]      = cy_low
                                ap["cycle_logic_version"]  = _CYCLE_LOGIC_VERSION
                            if entry_basis >= cy_high:
                                ap["cycle_last_was_high"] = True
                            elif exit_basis <= cy_low and ap.get("cycle_last_was_high"):
                                ap["cycle_count"] = ap.get("cycle_count", 0) + 1
                                ap["cycle_last_was_high"] = False

                # Save to disk at most once per second to avoid thrashing
                now = time.monotonic()
                if now - last_save >= 1.0:
                    save_state(state)
                    save_peaks(peaks)
                    last_save = now

                _app_state["state"]        = state
                _app_state["prices"]       = prices
                _app_state["peaks"]        = peaks
                _app_state["last_poll_ts"] = ts.strftime("%H:%M:%S.%f")[:-3] + " UTC"
                _app_state["poll_error"]   = ""

            if ws_cache != last_ws_cache:
                _broadcast({"type": "update"})
                last_ws_cache = ws_cache

        except Exception as e:
            print(f"[poll error] {e}")
            with _lock:
                _app_state["poll_error"] = str(e)
            _broadcast({"type": "error", "msg": str(e)})

        time.sleep(0.05)


# ---------------------------------------------------------------------------
# Flask app
# ---------------------------------------------------------------------------
app = Flask(__name__, static_folder="static")


@app.route("/trader")
def trader():
    return send_from_directory("static", "trader.html")


@app.route("/api/trader/state")
def api_state():
    with _lock:
        s         = _app_state["state"]
        prices    = _app_state["prices"]
        peaks     = _app_state["peaks"]
        cfg       = _app_state["trade_cfg"]
        fee_cfg   = _app_state["fee_cfg"]
        last_poll = _app_state["last_poll_ts"]
        error     = _app_state["poll_error"]

    closed   = s.get("closed_trades", [])
    total_pnl = sum(t["pnl_usd"] for t in closed)
    initial  = s.get("initial_capital", STARTING_CAPITAL)

    # See _poll_loop for why this is 2x(fut_taker + spot_taker), not sum(fee_cfg.values()).
    fees_round_trip = 2 * (fee_cfg.get("fut_taker", 0) + fee_cfg.get("spot_taker", 0))

    spreads = {}
    for asset, (spot_id, fut_id, cs) in targets_snapshot().items():
        p = prices.get(asset)
        if not p or p["spot"].get("error") or p["fut"].get("error"):
            spreads[asset] = {"error": True}
            continue
        spot_ask    = p["spot"]["ask"]
        spot_bid    = p["spot"]["bid"]
        fut_bid     = p["fut"]["bid"]
        fut_ask     = p["fut"]["ask"]
        entry_basis = compute_basis(fut_bid, spot_ask)
        live_basis  = compute_basis(fut_ask, spot_bid)
        net         = entry_basis - fees_round_trip
        spreads[asset] = {
            "spot_ask":    spot_ask,
            "spot_bid":    spot_bid,
            "fut_bid":     fut_bid,
            "fut_ask":     fut_ask,
            "entry_basis": round(entry_basis, 3),
            "live_basis":  round(live_basis, 3),
            "net":         round(net, 3),
            "live":        p.get("live", False),
            "contract":    fut_id,
        }

    open_trade = s.get("open_trade")
    open_detail = None
    if open_trade:
        asset = open_trade["asset"]
        p         = prices.get(asset, {})
        spot_bid  = p.get("spot", {}).get("bid")
        spot_ask  = p.get("spot", {}).get("ask")
        fut_bid   = p.get("fut",  {}).get("bid")
        fut_ask   = p.get("fut",  {}).get("ask")
        spot_entry = open_trade.get("spot_entry") or open_trade.get("spot_limit")
        fut_entry  = open_trade.get("fut_entry")  or open_trade.get("fut_limit")
        contracts  = open_trade.get("contracts", 1)
        cs         = open_trade.get("contract_size", 1)
        current_basis = round(compute_basis(fut_ask, spot_bid), 3) if spot_bid and fut_ask else None
        # entry_basis/current_basis are % of spot notional — scale by notional
        # (capital at risk), not capital_used (notional + margin + buffer;
        # margin/buffer are parked cash, not exposed to the basis move).
        notional = open_trade.get("notional") or (spot_entry * contracts * cs if spot_entry else None)
        unrealized = None
        if current_basis is not None and open_trade.get("entry_basis") is not None and notional:
            # current_basis is a % of the CURRENT spot price, while notional
            # was fixed at entry (% of entry spot price) — rescale by
            # spot_now/spot_entry before combining, same fix as the realized
            # P&L in paper_trader.py::handle_poll (see comment there).
            scale = spot_bid / spot_entry if spot_entry else 1
            unrealized = round((open_trade["entry_basis"] - current_basis * scale) / 100 * notional, 2)
        open_detail = {
            "asset":         asset,
            "contracts":     contracts,
            "spot_entry":    spot_entry,
            "fut_entry":     fut_entry,
            "spot_now":      spot_bid,
            "fut_now":       fut_ask,
            "unrealized":    unrealized,
            "entry_time":    open_trade.get("entry_ts", "")[:19].replace("T", " "),
            "entry_basis":   open_trade.get("entry_basis"),
            "current_basis": current_basis,
        }

    peaks_out = {}
    for asset, p in peaks.items():
        entry_side = p.get("entry", {})
        exit_side  = p.get("exit", {})
        peaks_out[asset] = {
            "cycle_count": p.get("cycle_count", 0),
            "entry": {
                "daily_peak":    entry_side.get("daily_peak_basis"),
                "peak_basis":    entry_side.get("peak_basis"),
                "daily_history": entry_side.get("daily_history", []),
                "dist_history":  entry_side.get("dist_history", []),
            },
            "exit": {
                "daily_peak":    exit_side.get("daily_peak_basis"),
                "peak_basis":    exit_side.get("peak_basis"),
                "daily_history": exit_side.get("daily_history", []),
                "dist_history":  exit_side.get("dist_history", []),
            },
        }

    return jsonify({
        "portfolio": {
            "capital":   round(s["capital"], 2),
            "total_pnl": round(total_pnl, 2),
            "ret":       round(total_pnl / initial * 100, 2) if initial else 0,
            "trades":    len(closed),
            "open":      open_trade["asset"] if open_trade else None,
            "pending":   "entry" if s.get("pending_entry") else "exit" if s.get("pending_exit") else None,
        },
        "spreads":     spreads,
        "open_trade":  open_detail,
        "peaks":       peaks_out,
        "closed":      list(reversed(closed)),
        "trade_cfg":   cfg,
        "last_poll":   last_poll,
        "poll_error":  error,
        "entry_threshold": ENTRY_THRESHOLD,
        "fees":        round(fees_round_trip, 4),
        "fee_cfg":     fee_cfg,
        "market_open": futures_market_open(),
    })


@app.route("/api/trader/config", methods=["POST"])
def api_set_config():
    data = request.json
    if not isinstance(data, dict):
        return jsonify({"ok": False, "error": "expected a JSON object"}), 400

    # The whole read-validate-mutate-save sequence is held under one lock so
    # it can't interleave with the poll thread's in-place mutation of the
    # same `trade_cfg` dict (see _poll_loop).
    with _lock:
        cfg = _app_state["trade_cfg"]

        # Validate and convert everything into a staging dict first, so a bad
        # value in one asset can't partially apply before failing on another.
        try:
            updates = {}
            for asset, vals in data.items():
                if asset not in cfg or not isinstance(vals, dict):
                    continue
                asset_update = {}
                if "entry" in vals:
                    asset_update["entry"] = float(vals["entry"])
                if "exit" in vals:
                    asset_update["exit"] = float(vals["exit"])
                for key in ("cycle_high", "cycle_low"):
                    if key in vals:
                        v = vals[key]
                        asset_update[key] = float(v) if v not in (None, "") else None
                updates[asset] = asset_update
        except (TypeError, ValueError) as e:
            return jsonify({"ok": False, "error": f"invalid value: {e}"}), 400

        for asset, asset_update in updates.items():
            cfg[asset].update(asset_update)

        save_trade_config(cfg)
        _app_state["trade_cfg"] = cfg

    return jsonify({"ok": True})


@app.route("/api/trader/fees", methods=["POST"])
def api_set_fees():
    data = request.json
    if not isinstance(data, dict):
        return jsonify({"ok": False, "error": "expected a JSON object"}), 400

    allowed = {"fut_maker", "fut_taker", "spot_maker", "spot_taker"}
    try:
        updates = {k: max(0.0, float(v)) for k, v in data.items() if k in allowed}
    except (TypeError, ValueError) as e:
        return jsonify({"ok": False, "error": f"invalid value: {e}"}), 400

    # Held for the full mutate-save sequence — see api_set_config comment.
    # This fee_cfg is now also read every poll cycle (_poll_loop) to compute
    # the live fees_round_trip fed into handle_poll(), so the race window
    # matters more than it used to.
    with _lock:
        fees = _app_state["fee_cfg"]
        fees.update(updates)
        _save_fees(fees)
        _app_state["fee_cfg"] = fees

    return jsonify({"ok": True, "fees": fees})


@app.route("/api/trader/stream")
def api_stream():
    q = queue.Queue(maxsize=20)
    with _sub_lock:
        _subscribers.append(q)

    def generate():
        # Send current state immediately on connect
        yield f"data: {json.dumps({'type': 'update'})}\n\n"
        try:
            while True:
                try:
                    msg = q.get(timeout=30)
                    yield f"data: {json.dumps(msg)}\n\n"
                except queue.Empty:
                    yield "data: {\"type\":\"ping\"}\n\n"
        except GeneratorExit:
            pass
        finally:
            with _sub_lock:
                if q in _subscribers:
                    _subscribers.remove(q)

    return Response(generate(), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.route("/api/trader/basis_history")
def api_basis_history():
    side = request.args.get("side", "exit")
    idx  = 1 if side == "entry" else 2
    out = {}
    for asset, dq in _basis_history.items():
        out[asset] = [[pt[0], pt[idx]] for pt in dq]
    return jsonify(out)


if __name__ == "__main__":
    t = threading.Thread(target=_poll_loop, daemon=True)
    t.start()
    print("Paper Trader running at http://localhost:5050")
    app.run(host="127.0.0.1", port=5050, debug=False, threaded=True)
