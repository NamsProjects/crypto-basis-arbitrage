# Auto-Trade

Flask-based crypto auto-trading backend for spot/futures basis trading on Coinbase.

## Components

- `trade_server.py` — Flask REST API + dashboard, served at `:5050`
- `live_scanner.py` — real-time spot/futures basis scanning
- `paper_trader.py` — paper trading simulation
- `coinbase_client.py` / `coinbase_ws.py` — Coinbase REST + WebSocket integration
- `static/` — dashboard frontend (HTML/CSS/JS)

## Setup

```bash
pip install -r requirements.txt
```

Create a `.env` file in the project root with your Coinbase API credentials:

```
COINBASE_API_KEY_NAME=organizations/.../apiKeys/...
COINBASE_PRIVATE_KEY=-----BEGIN EC PRIVATE KEY-----...
```

## Run

```bash
python trade_server.py
```

Then open http://localhost:5050

## Config

- `trade_config.json` — entry/exit basis thresholds per asset
- `long_config.json` — long-side entry/take-profit thresholds per asset

## Notes

Runtime state (`contracts.json`, `basis_peaks.json`, `paper_trades.json`) and logs (`*.log`, `paper_trades_log.txt`) are regenerated on run and excluded from version control.
