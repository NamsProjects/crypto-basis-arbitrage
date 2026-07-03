"""
Coinbase WebSocket price feed using the 'ticker' channel.

Receives best_bid/best_ask on every price change and maintains a live cache.
Reconnects automatically on disconnect.

Usage:
    from coinbase_ws import CoinbaseWebSocket
    ws = CoinbaseWebSocket(product_ids)
    ws.start()
    prices = ws.get_prices()  # {product_id: {bid, ask, live, error}}
"""

import json
import threading
import time
import websocket

from coinbase_client import _build_jwt


WS_URL = "wss://advanced-trade-ws.coinbase.com"


class CoinbaseWebSocket:
    # If a product hasn't received a ticker update in this many seconds,
    # treat its cached price as stale rather than silently trading on a
    # frozen quote (the socket can stay "connected" — ping/pong alive — while
    # the exchange has stopped publishing ticks, e.g. on a feed hang).
    STALE_AFTER = 30.0

    def __init__(self, product_ids: list[str]):
        self.product_ids = product_ids
        self._cache: dict[str, dict] = {}
        self._last_update: dict[str, float] = {}   # product_id -> monotonic time of last tick
        self._lock   = threading.Lock()
        self._ws     = None
        self._thread = None
        self._running = False

    def start(self):
        self._running = True
        self._thread = threading.Thread(target=self._run_forever, daemon=True)
        self._thread.start()

    def stop(self):
        self._running = False
        if self._ws:
            self._ws.close()

    def get_prices(self) -> dict[str, dict]:
        now = time.monotonic()
        with self._lock:
            out = {}
            for pid, v in self._cache.items():
                entry = dict(v)
                if now - self._last_update.get(pid, 0.0) > self.STALE_AFTER:
                    entry["live"]  = False
                    entry["error"] = True
                    entry["stale"] = True
                out[pid] = entry
            return out

    def is_ready(self) -> bool:
        with self._lock:
            return len(self._cache) > 0

    # ------------------------------------------------------------------

    def _sub_msg(self, msg_type: str, product_ids: list[str]) -> str:
        jwt = _build_jwt("GET", "/api/v3/brokerage/products")
        return json.dumps({
            "type":        msg_type,
            "product_ids": product_ids,
            "channel":     "ticker",
            "jwt":         jwt,
        })

    def _subscribe_msg(self) -> str:
        return self._sub_msg("subscribe", self.product_ids)

    def resubscribe(self, product_ids: list[str]):
        """
        Update the subscribed product set (e.g. after a futures contract roll
        swaps in a new front-month ticker). Subscribes to newly-added ids and
        unsubscribes from ones no longer needed.
        """
        added   = [p for p in product_ids if p not in self.product_ids]
        removed = [p for p in self.product_ids if p not in product_ids]
        self.product_ids = list(product_ids)
        if not self._ws:
            return
        if removed:
            self._ws.send(self._sub_msg("unsubscribe", removed))
        if added:
            self._ws.send(self._sub_msg("subscribe", added))

    def _on_open(self, ws):
        print(f"[coinbase_ws] connected, subscribing to {len(self.product_ids)} products")
        ws.send(self._subscribe_msg())

    def _on_message(self, ws, raw):
        try:
            msg = json.loads(raw)
        except Exception:
            return

        channel = msg.get("channel")
        if channel != "ticker":
            return

        for event in msg.get("events", []):
            for ticker in event.get("tickers", []):
                pid      = ticker.get("product_id")
                best_bid = ticker.get("best_bid")
                best_ask = ticker.get("best_ask")
                if not pid:
                    continue

                bid = float(best_bid) if best_bid else None
                ask = float(best_ask) if best_ask else None

                with self._lock:
                    self._cache[pid] = {
                        "bid":   bid,
                        "ask":   ask,
                        "live":  bid is not None and ask is not None,
                        "error": bid is None or ask is None,
                    }
                    self._last_update[pid] = time.monotonic()

    def _on_error(self, ws, error):
        print(f"[coinbase_ws] error: {error}")

    def _on_close(self, ws, code, msg):
        print(f"[coinbase_ws] closed (code={code})")

    def _run_forever(self):
        while self._running:
            try:
                self._ws = websocket.WebSocketApp(
                    WS_URL,
                    on_open    = self._on_open,
                    on_message = self._on_message,
                    on_error   = self._on_error,
                    on_close   = self._on_close,
                )
                self._ws.run_forever(ping_interval=20, ping_timeout=10)
            except Exception as e:
                print(f"[coinbase_ws] exception: {e}")
            if self._running:
                print("[coinbase_ws] reconnecting in 3s...")
                time.sleep(3)
