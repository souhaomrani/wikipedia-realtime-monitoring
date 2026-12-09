"""Turn a raw Wikimedia "recentchange" event into the message format shared by the team.

This module has no Kafka dependency so it can be imported and tested anywhere.
The format is documented in docs/message_format.md: change both together.
"""
from __future__ import annotations

import ipaddress
from datetime import datetime, timezone

# Only real edits and page creations are kept (no log actions, no category changes).
KEPT_TYPES = {"edit", "new"}


def is_anonymous(user: str | None) -> bool:
    """IP editors, and the temporary accounts ("~2026-...") that replace them on many wikis."""
    if not user:
        return True
    if user.startswith("~"):
        return True
    try:
        ipaddress.ip_address(user)
        return True
    except ValueError:
        return False


def to_iso(epoch_seconds: int | float) -> str:
    return datetime.fromtimestamp(epoch_seconds, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def keep(raw: dict) -> bool:
    """True for Wikipedia edits/new pages; drops other projects, canary and log events."""
    meta = raw.get("meta") or {}
    if meta.get("domain") == "canary":
        return False
    if raw.get("type") not in KEPT_TYPES:
        return False
    return str(raw.get("server_name", "")).endswith("wikipedia.org")


def transform(raw: dict) -> dict:
    """Flatten one raw event into the shared message (see docs/message_format.md)."""
    meta = raw.get("meta") or {}
    length = raw.get("length") or {}
    revision = raw.get("revision") or {}
    old_len = length.get("old") or 0  # a new page has no old length
    new_len = length.get("new") or 0
    user = raw.get("user") or ""
    return {
        "event_id": meta.get("id"),
        "event_time": to_iso(raw["timestamp"]),
        "wiki": raw.get("wiki"),
        "server_url": raw.get("server_url"),
        "title": raw.get("title"),
        "namespace": raw.get("namespace"),
        "type": raw.get("type"),
        "user": user,
        "is_bot": bool(raw.get("bot", False)),
        "is_anonymous": is_anonymous(user),
        "is_minor": bool(raw.get("minor", False)),
        "length_old": old_len,
        "length_new": new_len,
        "length_delta": new_len - old_len,
        "rev_old": revision.get("old"),
        "rev_new": revision.get("new"),
        "comment": (raw.get("comment") or "")[:500],
    }


def message_key(msg: dict) -> str:
    """Kafka key: one article always lands in the same partition, so its edits stay in order."""
    return f"{msg['wiki']}:{msg['title']}"
