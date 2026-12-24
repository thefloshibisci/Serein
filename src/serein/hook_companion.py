"""Durable companion-context receipts shared by Hook recall and host delivery."""
from __future__ import annotations

import json
import time
from types import SimpleNamespace
from uuid import uuid4

from .core.store import Conflict, Store, encode, digest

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
    conn.execute("""CREATE TABLE IF NOT EXISTS companion_reminder_claims (
        reminder_id TEXT PRIMARY KEY, receipt_id TEXT NOT NULL, expires_at INTEGER NOT NULL
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS companion_dream_claims (
        dream_id TEXT PRIMARY KEY, receipt_id TEXT NOT NULL, expires_at INTEGER NOT NULL
    )""")


def utf16_units(text: str) -> int:
    return len(text.encode('utf-16-le', 'surrogatepass')) // 2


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


def acknowledge_in_transaction(conn, receipt_id: str, window_id: str, delivered_ids: list[str], *, success: bool,
                              query: str | None = None, query_hash: str = '', reply: str | None = None,
                              history: list[dict] | None = None, database_path: str = '', assistant_id=None) -> dict:
    """Apply a host ACK while the host-delivery transaction is held."""
    if not isinstance(receipt_id, str) or not receipt_id.startswith("companion:"):
        return {"status": "absent"}
    ids = set(delivered_ids)
    if len(ids) != len(delivered_ids) or any(not item.startswith(COMPANION_PREFIXES) for item in ids):
        raise ValueError("invalid companion delivery IDs")
    ensure_companion_tables(conn)
    row = conn.execute("SELECT * FROM hook_companion_receipts WHERE receipt_id=?", (receipt_id,)).fetchone()
    if not row:
        return {"status": "expired"}
    if row["window_id"] != window_id:
        raise Conflict("companion receipt belongs to a different window")
    if row["created_at"] <= int(time.time()) - RECEIPT_TTL:
        release_claims_in_transaction(conn, receipt_id)
        conn.execute("DELETE FROM hook_companion_receipts WHERE receipt_id=?", (receipt_id,))
        return {"status": "expired"}

    if success and query is not None:
        supplied = digest(query.strip())
        if query_hash and supplied != query_hash:
            raise Conflict("companion query hash does not match query")
        query_hash = supplied
    # A retry may omit previously authorized text. Its delivery is unchanged.
    fingerprint = digest(encode([window_id, sorted(ids), success, query_hash if success else '']))
    if row["status"] != "pending":
        if row["ack_hash"] == fingerprint:
            return {"status": "duplicate"}
        raise Conflict("companion receipt already acknowledged differently")
    receipt = json.loads(row["payload_json"])
    if not ids <= set(receipt.get("companion_ids", [])):
        raise ValueError("companion delivery IDs were not issued for this turn")

    result = {"status": "released"}
    if success:
        if not query_hash or query_hash != receipt.get("query_hash"):
            raise Conflict("companion query hash does not match prepared turn")
        from .chat_features import apply_delivery, evaluation_enabled, persona_due
        from .deployment import read_from_store
        store = SimpleNamespace(conn=conn, path=database_path)
        state = read_from_store(store)
        features = {key: bool(value and state['features'].get(key))
                    for key, value in receipt["features"].items()}
        receipt['companion_receipt_id'] = receipt_id
        # A stale block rolls back only this ACK. Other turns and the host's
        # independent delivery observation can still settle.
        conn.execute("SAVEPOINT companion_delivery")
        if receipt.get('turn_id'):
            from .reply_selection import choose
            branch = (window_id, receipt['turn_id'], assistant_id or receipt_id)
            receipt['branch'] = branch
            if receipt.get('persona_via_upload'):
                delayed = conn.execute('''SELECT v.raw_id FROM reply_versions v
                    JOIN superseded_replies s ON s.raw_id=v.raw_id
                    WHERE v.window_id=? AND v.turn_id=? AND v.reply_id=?''',branch).fetchone()
                if delayed:
                    receipt['delayed_upload'] = delayed[0]
            choose(conn, *branch, issued=receipt['issued'])
        consumed = apply_delivery(store, window_id, receipt, features, delivered_ids=ids)
        if consumed != ids:
            conn.execute("ROLLBACK TO companion_delivery")
            result = {"status": "stale"}
        else:
            result = {"status": "acknowledged"}
        conn.execute("RELEASE companion_delivery")
        if result["status"] == "acknowledged" and not receipt.get("superseded"):
            if receipt.get('delayed_upload'):
                result['delayed_upload'] = receipt['delayed_upload']
            text_available = bool(receipt.get("evaluation_required") and query and reply
                                  and reply.strip() and evaluation_enabled(state))
            requested = receipt.get('evaluation', features)
            allowed = {'persona':False, 'anti_retreat':bool(features.get('anti_retreat')
                                                           and requested.get('anti_retreat'))}
            if features.get('persona') and persona_due(conn, receipt['persona_round']):
                if text_available and requested.get('persona'):
                    allowed['persona'] = True
                    conn.execute("DELETE FROM background_state WHERE name='persona_gateway_pending'")
                else:
                    # Overlapping prepares can both predict a non-evaluation turn.
                    # Keep only a due bit. The next authorized exchange supplies fresh text.
                    conn.execute("INSERT OR REPLACE INTO background_state VALUES ('persona_gateway_pending','1')")
            if text_available and any(allowed.values()):
                result["after_reply"] = {"query": query, "reply": reply, "history": history or [],
                                         "round": receipt["round"], "recalled_ids": receipt.get("selected", []),
                                         "persona_round": receipt.get("persona_round"), "allowed": allowed, "branch": receipt.get("branch")}
    release_claims_in_transaction(conn, receipt_id)
    conn.execute("UPDATE hook_companion_receipts SET status=?,ack_hash=?,payload_json='' WHERE receipt_id=?",
                 (result["status"], fingerprint, receipt_id))
    return result


def acknowledge(database, receipt_id: str, window_id: str, delivered_ids: list[str], *, success: bool,
                query: str | None = None, query_hash: str = '', reply: str | None = None,
                history: list[dict] | None = None) -> str:
    with Store(database) as store, store.transaction(immediate=True):
        return acknowledge_in_transaction(store.conn, receipt_id, window_id, delivered_ids,
                                          success=success, query=query, query_hash=query_hash,
                                          reply=reply, history=history,
                                          database_path=str(database))["status"]
