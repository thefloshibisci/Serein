"""Durable companion-context receipts shared by Hook recall and host delivery."""
from __future__ import annotations

import json
import time
from uuid import uuid4

from .core.store import Store, encode, digest

COMPANION_PREFIXES = ("memo:", "dream:", "anti_retreat:")
RECEIPT_TTL = 24 * 60 * 60


def ensure_companion_tables(conn) -> None:
    conn.execute("""CREATE TABLE IF NOT EXISTS hook_companion_receipts (
        receipt_id TEXT PRIMARY KEY,
        window_id TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        ack_hash TEXT NOT NULL DEFAULT ''
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_hook_companion_created ON hook_companion_receipts(created_at)")
    conn.execute("""CREATE TABLE IF NOT EXISTS companion_dream_claims (
        dream_id TEXT PRIMARY KEY, receipt_id TEXT NOT NULL, expires_at INTEGER NOT NULL
    )""")


def new_receipt_id() -> str:
    return "companion:" + uuid4().hex


def save_receipt(database, receipt_id: str, window_id: str, receipt: dict) -> None:
    now = int(time.time())
    with Store(database) as store, store.transaction(immediate=True):
        ensure_companion_tables(store.conn)
        store.conn.execute("DELETE FROM hook_companion_receipts WHERE created_at <= ?", (now - RECEIPT_TTL,))
        store.conn.execute(
            "INSERT INTO hook_companion_receipts(receipt_id,window_id,payload_json,created_at) VALUES (?,?,?,?)",
            (receipt_id, window_id, encode(receipt), now),
        )


def claim_dream_in_transaction(conn, dream_id: str, receipt_id: str, *, ttl_seconds: int = 900) -> bool:
    now = int(time.time())
    ensure_companion_tables(conn)
    conn.execute("DELETE FROM companion_dream_claims WHERE expires_at<=?", (now,))
    return bool(conn.execute(
        "INSERT OR IGNORE INTO companion_dream_claims(dream_id,receipt_id,expires_at) VALUES (?,?,?)",
        (str(dream_id), receipt_id, now + max(60, int(ttl_seconds))),
    ).rowcount)


def claim_dream(database, dream_id: str, receipt_id: str, *, ttl_seconds: int = 900) -> bool:
    with Store(database) as store, store.transaction(immediate=True):
        return claim_dream_in_transaction(store.conn, dream_id, receipt_id, ttl_seconds=ttl_seconds)


def release_claims_in_transaction(conn, receipt_id: str) -> None:
    conn.execute("DELETE FROM companion_reminder_claims WHERE receipt_id=?", (str(receipt_id),))
    conn.execute("DELETE FROM companion_dream_claims WHERE receipt_id=?", (str(receipt_id),))


def validate_companion_delivery(conn, receipt: dict, receipt_id: str, window_id: str, ids: list[str]) -> bool:
    """Check every block before mutating any of them, keeping stale ACKs atomic."""
    from .core.store import digest, encode
    memo_versions = receipt.get("memo_versions", {})
    for item in ids:
        if item.startswith("memo:"):
            key = item[5:]
            row = conn.execute("SELECT * FROM reminders WHERE id=?", (key,)).fetchone()
            if not row:
                return False
            from .compat.memo_store import ReminderStore
            current = ReminderStore._row_to_dict(row)
            if current.get("status") != "active" or digest(encode(current)) != memo_versions.get(key):
                return False
        elif item.startswith("dream:"):
            row = conn.execute("SELECT receipt_id FROM companion_dream_claims WHERE dream_id=?", (item[6:],)).fetchone()
            if not row or row[0] != receipt_id:
                return False
        elif item.startswith("anti_retreat:"):
            row = conn.execute("SELECT value_json FROM background_state WHERE name=?", ("anti_retreat:" + window_id,)).fetchone()
            if not row:
                # The receipt's window is supplied by the caller in its wrapper.
                return False
    return True

def acknowledge_in_transaction(conn, receipt_id: str, window_id: str, delivered_ids: list[str], *, success: bool,
                              query: str = '', reply: str = '', history: list[dict] | None = None,
                              database_path: str = '') -> dict:
    """Apply a host ACK while the host-delivery transaction is held."""
    if not isinstance(receipt_id, str) or not receipt_id.startswith("companion:"):
        return {"status": "absent"}
    ids = [str(item) for item in delivered_ids]
    if len(ids) != len(set(ids)) or any(not item.startswith(COMPANION_PREFIXES) for item in ids):
        raise ValueError("invalid companion delivery IDs")
    from .core.store import digest
    fingerprint = digest(encode([window_id, ids, bool(success), query, reply, history or []]))
    ensure_companion_tables(conn)
    row = conn.execute(
        "SELECT * FROM hook_companion_receipts WHERE receipt_id=? AND window_id=? AND created_at>?",
        (receipt_id, window_id, int(time.time()) - RECEIPT_TTL),
    ).fetchone()
    if not row:
        return {"status": "expired"}
    if row["status"] != "pending":
        if row["ack_hash"] == fingerprint:
            return {"status": "duplicate"}
        raise ValueError("companion receipt already acknowledged differently")
    receipt = json.loads(row["payload_json"])
    allowed = set(receipt.get("companion_ids", []))
    if not set(ids) <= allowed:
        raise ValueError("companion delivery IDs were not issued for this turn")
    if success:
        expected_query_hash = receipt.get("query_hash", "")
        if expected_query_hash and digest(query) != expected_query_hash:
            raise ValueError("companion query does not match prepared turn")
        if not isinstance(reply, str) or not reply.strip() or len(reply) > 20000:
            raise ValueError("companion success requires bounded final reply")
        if not isinstance(history, list) or len(history) > 16:
            raise ValueError("companion history is not bounded")
        if not validate_companion_delivery(conn, receipt, receipt_id, window_id, ids):
            release_claims_in_transaction(conn, receipt_id)
            result = {"status": "stale"}
        else:
            from types import SimpleNamespace
            from .chat_features import apply_delivery
            consumed = apply_delivery(SimpleNamespace(conn=conn, path=database_path), window_id, receipt,
                                      receipt.get("features", {}), delivered_ids=ids)
            missing = set(ids) - set(consumed or ())
            result = {"status": "stale" if missing else "acknowledged"}
        if result["status"] == "acknowledged" and (receipt.get("features", {}).get("persona") or receipt.get("features", {}).get("anti_retreat")):
            result["after_reply"] = {"query": query, "reply": reply, "history": history,
                                      "round": receipt.get("round"), "recalled_ids": receipt.get("selected", []),
                                      "persona_round": receipt.get("persona_round")}
    else:
        release_claims_in_transaction(conn, receipt_id)
        result = {"status": "released"}
    release_claims_in_transaction(conn, receipt_id)
    conn.execute("UPDATE hook_companion_receipts SET status=?,ack_hash=?,payload_json='' WHERE receipt_id=?",
                 (result["status"], fingerprint, receipt_id))
    return result


def acknowledge(database, receipt_id: str, window_id: str, delivered_ids: list[str], *, success: bool,
                query: str = '', reply: str = '', history: list[dict] | None = None) -> str:
    with Store(database) as store, store.transaction(immediate=True):
        return acknowledge_in_transaction(store.conn, receipt_id, window_id, delivered_ids,
                                          success=success, query=query, reply=reply, history=history,
                                          database_path=str(database))["status"]
