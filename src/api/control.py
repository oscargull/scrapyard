#!/usr/bin/env python3
"""control API for remote management

endpoints:
    POST /subscriptions/sync                sync TOML -> SQLite
    GET  /health                            ping
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Optional

from fastapi import FastAPI

from settings import settings
from db import Database

if TYPE_CHECKING:
    from pipeline.orchestrator import Orchestrator

logger = logging.getLogger(__name__)


def create_app(orchestrator: Optional[Orchestrator] = None) -> FastAPI:
    """build fastapi app"""
    app = FastAPI(title="scrapyard control")
    app.state.orchestrator = orchestrator
    return app


# Module-level app for ``uvicorn api.control:app``. Bound to an orchestrator
# via ``configure_app`` when launched inside the main process.
app = create_app(orchestrator=None)


def configure_app(orchestrator: Orchestrator) -> FastAPI:
    """attach a running orchestrator to the module-level app"""
    app.state.orchestrator = orchestrator
    return app


@app.post("/subscriptions/sync")
async def sync_subscriptions():
    """trigger ``sync_subscriptions`` from TOML into SQLite"""
    from utils.subscription_sync import sync_subscriptions as _sync

    result = await _sync()
    return {
        "synced": result["synced"],
        "embeddings_computed": result["embeddings_computed"],
    }


@app.get("/health")
async def health():
    """liveness + connectivity check

    reports broker reachability, subscription count from the registry, and
    the orchestrator's active per-subscription task count
    """
    broker_ok = False
    try:
        from pipeline.broker import Broker

        broker = Broker()
        broker_ok = await broker.ping()
        await broker.aclose()
    except Exception as exc:
        logger.warning(f"Health broker ping failed: {exc}")

    subscription_count = 0
    try:
        db = Database()
        subscription_count = len(db.list_active_subscriptions())
    except Exception as exc:
        logger.warning(f"Health subscription count failed: {exc}")

    active_tasks: Optional[int] = None
    orchestrator = app.state.orchestrator
    if orchestrator is not None:
        active_tasks = await orchestrator.active_task_count()

    return {
        "status": "ok" if broker_ok else "degraded",
        "broker": broker_ok,
        "subscription_count": subscription_count,
        "active_tasks": active_tasks,
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host=settings._unparsed.get("mcp", {}).get("host", "0.0.0.0"), port=8765)
