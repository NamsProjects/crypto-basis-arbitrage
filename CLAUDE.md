# Auto-Trade

## Skill Frameworks

This project uses two skill frameworks:

### Superpowers
Load and follow the `using-superpowers` skill at the start of every session:
```
Skill: using-superpowers
```
Skills are in `.claude/skills/superpowers/`. Each skill has a `SKILL.md`.

### GSD (Get Shit Done)
GSD slash commands are available as `/gsd:*` commands (e.g. `/gsd:plan-phase`, `/gsd:execute-phase`, `/gsd:debug`).
Skills are in `.claude/skills/gsd-core/`. Commands are in `.claude/commands/`.

## Project Overview

Flask-based crypto auto-trading backend served at `:5050`.

- **Backend** (`trade_server.py`): REST API for trade management
- **Live scanner** (`live_scanner.py`): Real-time market scanning
- **Paper trader** (`paper_trader.py`): Paper trading simulation
- **Coinbase client** (`coinbase_client.py`): Coinbase API integration
