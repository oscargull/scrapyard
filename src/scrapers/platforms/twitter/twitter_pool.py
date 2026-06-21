#!/usr/bin/env python3
"""per-cluster account pool for Twitter

each cluster gets its own ``TwitterPool`` backed by a dedicated SQLite
accounts database. this gives real isolation: account locks, cooldowns,
and rate-limit state never bleed across clusters. twscrape's own
``get_for_queue_or_wait`` runs against this single DB, so the cluster's
accounts are the only candidates

proxy binding is handled at the ``TwitterWorker`` / ``API`` level (the
proxy flows into twscrape's ``make_client``), not here
"""

from __future__ import annotations

from datetime import datetime

from twscrape.accounts_pool import AccountsPool


class SessionsImportError(Exception):
    """raised when sessions.jsonl cannot be read or parsed"""


class TwitterPool(AccountsPool):
    """AccountsPool bound to a single cluster's SQLite DB

    construct one per cluster. the DB file is the isolation boundary --
    searches through this pool only ever see the accounts in this DB
    """

    def __init__(self, accounts_db_path: str):
        super().__init__(db_file=accounts_db_path, raise_when_no_account=True)

    async def seed_from_sessions(self, sessions_path: str) -> dict:
        """import accounts from a sessions.jsonl file (one JSON per line)

        each line: {"username": "...", "auth_token": "...", "ct0": "..."}.
        accounts already in the DB (by username) are skipped. new accounts
        are added as active (cookie-based login, no password/email)

        returns {"added": [...], "skipped": [...]}
        """
        import json
        from pathlib import Path

        path = Path(sessions_path)
        if not path.is_file():
            raise SessionsImportError(f"Sessions file not found: {sessions_path}")

        added: list[str] = []
        skipped: list[str] = []

        with open(path) as f:
            for line_num, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    s = json.loads(line)
                except json.JSONDecodeError as e:
                    raise SessionsImportError(
                        f"Invalid JSON on line {line_num}: {e}"
                    ) from e

                username = s.get("username")
                auth_token = s.get("auth_token")
                ct0 = s.get("ct0")
                if not all([username, auth_token, ct0]):
                    raise SessionsImportError(
                        f"Line {line_num}: missing username/auth_token/ct0"
                    )

                existing = await AccountsPool.get_account(self, username)
                if existing is not None:
                    skipped.append(username)
                    continue

                cookies = f"auth_token={auth_token}; ct0={ct0}"
                await self.add_account(
                    username=username,
                    password="",
                    email="",
                    email_password="",
                    cookies=cookies,
                )
                added.append(username)

        return {"added": added, "skipped": skipped}

    async def status(self) -> list[dict]:
        """per-account status: username, active, last_used, error state"""
        accounts = await self.get_all()
        return [
            {
                "username": acc.username,
                "active": acc.active,
                "last_used": acc.last_used.isoformat()
                if isinstance(acc.last_used, datetime)
                else acc.last_used,
                "error_msg": acc.error_msg,
            }
            for acc in accounts
        ]
