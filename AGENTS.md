This file provides guidance when working with code in this repository.

## Project Overview

**Scrapyard** is a data pipeline that scrapes/streams from social platforms and web sources, normalizes content into a common envelope format, filters it against a subscription registry, and publishes matches to Valkey streams for downstream consumers (trading bots, datasets, etc.).

## Comments

No corporate/tutorial tone. No "this function is responsible for", no "ensure that", no explaining things a reader here would already know. If a comment doesn't add information beyond the code, skip it.

## Development Commands

This project uses `uv` for Python package management:

```bash
uv sync              # install dependencies
uv run python main.py           # status
uv run python main.py run       # start program loop
uv run python main.py subscriptions sync   # sync subscriptions.toml to database
```

## Project Structure

```
scrapyard/
├── config/               # TOML configs (platforms, sites, subscriptions), credentials/
├── data/                 # Database layer (db.py, db_init.py), wireguard configs
├── filtering/            # Keyword and embedding filter logic, embeddings client
├── models/               # Data models (envelope normalization, subscription registry)
├── routing/              # Broker (Valkey), Filterer (two-layer gate), Processor (pipeline loop)
├── scrapers/             # Platform-specific scrapers (social/)
├── tests/                # Tests and example consumer
├── utils/                # Utility scripts (subscription sync)
├── wg-pool/              # WireGuard SOCKS5 proxy container image
├── main.py               # Orchestrator CLI entrypoint
└── compose.yml           # Valkey + proxy containers
```

## Key Architecture

- **No HTTP in the hot path**: Real-time delivery uses Valkey Streams. HTTP is admin-only.
- **Subscription registry**: In-memory registry (`models/subscription.py`) loads from database at startup and refreshes periodically. The processor and filterer read from this registry on every item — no database hits per-item.
- **Two-layer filtering** (`routing/filterer.py`): Layer 1 is keyword scope (gated), Layer 2 is embedding similarity (optional per-subscription). Ungated subscriptions pass immediately.
- **VPN egress**: WireGuard sidecar containers (`wg-pool/`) act as SOCKS5 proxies for scraper traffic through Mullvad for IP rotation.

## Current State

- Twitter/X scraping via `twscrape` with account pool and cluster support
- Valkey broker, subscription registry, two-layer filter, and processor pipeline are functional
- Database uses SQLite (not PostgreSQL)
- WireGuard proxy sidecars for scraper egress
- Reddit, Telegram, 4chan scrapers not yet implemented
