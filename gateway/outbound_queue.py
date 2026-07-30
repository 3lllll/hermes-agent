"""Durable single-writer outbound queue for the Hermes Weixin gateway.

Producers only insert rows.  This module is loaded by the long-lived gateway
and is the sole automatic-delivery worker; it deliberately has no fallback
transport or sleep-while-leased behaviour.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import sqlite3
import time
import uuid
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any, Dict, Optional

from gateway.conversation_identity import canonical_conversation_id, legacy_weixin_conversation_id

logger = logging.getLogger(__name__)

AUTOMATIC_SOURCES = {"scheduled_report", "status_notification", "critical_alert"}
TERMINAL = {"sent", "expired", "delivery_unknown", "failed", "permanent_failed", "cancelled"}
OUTBOUND_SCHEMA_VERSION = 6
REQUIRED_OUTBOUND_COLUMNS = {
    "message_id", "conversation_id", "message_type", "source", "priority",
    "payload_json", "depends_on_message_id", "status", "not_before", "expires_at",
    "attempt_count", "claimed_by", "claimed_at", "lease_expires_at", "sent_at",
    "last_attempt_at", "delivery_unknown_at", "last_error_code", "last_error_message",
    "error_category", "defer_reason", "attempt_context_generation", "required_context_generation",
    "created_at", "updated_at",
}
REQUIRED_STATE_COLUMNS = {
    "conversation_id", "latest_context_token", "context_generation",
    "context_token_updated_at", "last_sent_at", "next_allowed_at",
    "last_user_activity_at", "pending_chat_count", "in_flight_message_id",
    "lease_owner", "lease_expires_at", "updated_at",
}
legacy_conversation_id_fallback_total = 0


def _now() -> int:
    return int(time.time() * 1000)


def _iso(value: Any) -> Optional[str]:
    """Format queue millisecond timestamps for the external CLI contract."""
    if value is None:
        return None
    try:
        return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(int(value) / 1000)) + f".{int(value) % 1000:03d}Z"
    except (TypeError, ValueError, OverflowError):
        return None


def _hash(value: str) -> str:
    return sha256(value.encode()).hexdigest()[:12]


def _number(name: str, default: int, minimum: int, maximum: int) -> int:
    raw = os.getenv(name, str(default))
    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError(f"{name} must be an integer") from exc
    if not minimum <= value <= maximum:
        raise RuntimeError(f"{name} must be in [{minimum}, {maximum}]")
    return value


@dataclass(frozen=True)
class OutboundConfig:
    db_path: Path
    cooldown_ms: int
    idle_window_ms: int
    preflight_ms: int
    lease_ms: int
    poll_ms: int

    @classmethod
    def from_env(cls) -> Optional["OutboundConfig"]:
        if os.getenv("HERMES_OUTBOUND_SCHEDULER_ENABLED", "true").lower() not in {"1", "true", "yes"}:
            return None
        path = os.getenv("HERMES_OUTBOUND_DB_PATH", "").strip()
        if not path:
            logger.warning("Hermes outbound scheduler disabled: HERMES_OUTBOUND_DB_PATH is not configured")
            return None
        workers = _number("HERMES_OUTBOUND_WORKERS", 1, 1, 1)
        del workers  # validation documents the single-worker production constraint.
        return cls(
            db_path=Path(path),
            cooldown_ms=_number("ILINK_SEND_COOLDOWN_MS", 35000, 1000, 3600000),
            idle_window_ms=_number("HERMES_REPORT_IDLE_WINDOW_MS", 180000, 0, 86400000),
            preflight_ms=_number("HERMES_REPORT_PREFLIGHT_MS", 5000, 0, 600000),
            lease_ms=_number("HERMES_OUTBOUND_LEASE_MS", 15000, 1000, 120000),
            poll_ms=_number("HERMES_OUTBOUND_POLL_MS", 1000, 100, 60000),
        )


@dataclass(frozen=True)
class ContextSnapshot:
    token: Optional[str]
    generation: int


class WeixinContextStore:
    """Contact-level context only; it never changes outbound message state."""

    def __init__(self, config: OutboundConfig):
        self.config = config

    def _db(self) -> sqlite3.Connection:
        db = sqlite3.connect(str(self.config.db_path), timeout=5, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout = 5000")
        return db

    @staticmethod
    def _conversation_id(value: str) -> str:
        return canonical_conversation_id(channel="weixin", conversation_id=value)

    def _row(self, db: sqlite3.Connection, conversation_id: str) -> Optional[sqlite3.Row]:
        return db.execute("SELECT * FROM conversation_send_state WHERE conversation_id=?", (self._conversation_id(conversation_id),)).fetchone()

    def snapshot(self, conversation_id: str, *, db: Optional[sqlite3.Connection] = None) -> Optional[ContextSnapshot]:
        if db is None:
            with self._db() as owned_db:
                return self.snapshot(conversation_id, db=owned_db)
        row = self._row(db, conversation_id)
        if not row:
            return None
        return ContextSnapshot(str(row["latest_context_token"] or "") or None, int(row["context_generation"] or 0))

    def record_inbound(self, conversation_id: str, token: Optional[str]) -> None:
        conversation_id = self._conversation_id(conversation_id)
        now = _now()
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT OR IGNORE INTO conversation_send_state (conversation_id, pending_chat_count, updated_at) VALUES (?, 0, ?)", (conversation_id, now))
            db.execute("""UPDATE conversation_send_state SET last_user_activity_at=?,
                latest_context_token=COALESCE(?, latest_context_token),
                context_generation=CASE WHEN ? IS NULL OR ?='' THEN context_generation ELSE context_generation + 1 END,
                context_token_updated_at=CASE WHEN ? IS NULL OR ?='' THEN context_token_updated_at ELSE ? END,
                updated_at=? WHERE conversation_id=?""",
                (now, token, token, token, token, token, now, now, conversation_id))
            db.execute("COMMIT")

    def has_newer_generation(self, conversation_id: str, generation: int) -> bool:
        snapshot = self.snapshot(conversation_id)
        return bool(snapshot and snapshot.generation > generation)


class OutboundStore:
    def __init__(self, config: OutboundConfig):
        self.config = config
        self.owner = f"gateway-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self.context = WeixinContextStore(config)

    def _db(self) -> sqlite3.Connection:
        db = sqlite3.connect(str(self.config.db_path), timeout=5, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout = 5000")
        return db

    def verify_schema(self) -> None:
        with self._db() as db:
            existing = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            columns = {row[1] for row in db.execute("PRAGMA table_info(outbound_messages)")} if "outbound_messages" in existing else set()
            state_columns = {row[1] for row in db.execute("PRAGMA table_info(conversation_send_state)")} if "conversation_send_state" in existing else set()
            version = db.execute("SELECT MAX(version) FROM hermes_schema_migrations").fetchone()[0] if "hermes_schema_migrations" in existing else 0
        missing = {"outbound_messages", "conversation_send_state", "hermes_schema_migrations"} - existing
        if missing:
            raise RuntimeError("outbound queue migration missing: " + ", ".join(sorted(missing)))
        missing_columns = REQUIRED_OUTBOUND_COLUMNS - columns
        if missing_columns:
            raise RuntimeError("outbound queue schema missing columns: " + ", ".join(sorted(missing_columns)))
        missing_state_columns = REQUIRED_STATE_COLUMNS - state_columns
        if missing_state_columns:
            raise RuntimeError("outbound conversation state schema missing columns: " + ", ".join(sorted(missing_state_columns)))
        if int(version or 0) < OUTBOUND_SCHEMA_VERSION:
            raise RuntimeError(f"outbound queue schema version {version or 0} is below required {OUTBOUND_SCHEMA_VERSION}")

    def delivery_status(self, message_id: str) -> Optional[Dict[str, Any]]:
        """Return the public, read-only state of one outbound message.

        This is deliberately the only long-lived status contract exposed to
        producers.  Consumers must not read the gateway SQLite database
        directly: it contains context state and queue implementation details.
        """
        with self._db() as db:
            row = db.execute("""SELECT message_id, conversation_id, status,
                attempt_count, created_at, claimed_at, sent_at,
                last_error_code, defer_reason FROM outbound_messages WHERE message_id=?""",
                (message_id,)).fetchone()
        if not row:
            return None
        raw_status = str(row["status"])
        status = {
            "sent": "delivered",
            "permanent_failed": "failed",  # legacy rows
            "failed": "failed",
            "delivery_unknown": "blocked",
            "queued": "waiting",
            "deferred": "waiting",
            "retry_wait": "waiting",
        }.get(raw_status, raw_status)
        return {
            "message_id": row["message_id"],
            "conversation_id": _hash(self._conversation_id(row["conversation_id"])),
            "status": status,
            "attempt_count": int(row["attempt_count"] or 0),
            "accepted_at": _iso(row["created_at"]),
            "sending_at": _iso(row["claimed_at"]),
            "delivered_at": _iso(row["sent_at"]) if status == "delivered" else None,
            "error_category": row["defer_reason"] or row["last_error_code"],
        }

    @staticmethod
    def _conversation_id(value: str) -> str:
        return canonical_conversation_id(channel="weixin", conversation_id=value)

    def _legacy_fallback(self, canonical_id: str) -> None:
        global legacy_conversation_id_fallback_total
        legacy_conversation_id_fallback_total += 1
        logger.warning(json.dumps({
            "event": "legacy_conversation_id_fallback",
            "channel": "weixin",
            "conversation_id_hash": _hash(canonical_id),
            "legacy_conversation_id_fallback_total": legacy_conversation_id_fallback_total,
        }, separators=(",", ":")))

    def _state_row(self, db: sqlite3.Connection, conversation_id: str) -> Optional[sqlite3.Row]:
        """Canonical-first read during the migration window; never dual-write."""
        canonical_id = self._conversation_id(conversation_id)
        row = db.execute("SELECT * FROM conversation_send_state WHERE conversation_id=?", (canonical_id,)).fetchone()
        if row:
            return row
        row = db.execute("SELECT * FROM conversation_send_state WHERE conversation_id=?", (legacy_weixin_conversation_id(canonical_id),)).fetchone()
        if row:
            self._legacy_fallback(canonical_id)
        return row

    def _state(self, db: sqlite3.Connection, conversation_id: str, now: int) -> None:
        conversation_id = self._conversation_id(conversation_id)
        db.execute("INSERT OR IGNORE INTO conversation_send_state (conversation_id, pending_chat_count, updated_at) VALUES (?, 0, ?)", (conversation_id, now))

    def latest_context_token(self, conversation_id: str) -> Optional[str]:
        """Return the durable current token for a non-queued adapter send."""
        snapshot = self.context.snapshot(conversation_id)
        return snapshot.token if snapshot else None

    def context_token_for_attempt(self, conversation_id: str, message_id: str) -> Optional[str]:
        """Read the latest token and record its generation for this send.

        Called only after the adapter owns its send lock.  SQLite is the source
        of truth for queued sends; the adapter's in-memory token cache is not.
        """
        conversation_id = self._conversation_id(conversation_id)
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            snapshot = self.context.snapshot(conversation_id, db=db)
            if not snapshot:
                db.execute("ROLLBACK")
                return None
            token = snapshot.token
            generation = snapshot.generation
            updated = db.execute("""UPDATE outbound_messages
                SET attempt_context_generation=?, updated_at=?
                WHERE message_id=? AND status='sending' AND claimed_by=?""",
                (generation, _now(), message_id, self.owner)).rowcount
            if not updated:
                db.execute("ROLLBACK")
                raise RuntimeError("outbound message is no longer owned by this sender")
            db.execute("COMMIT")
        return token

    def record_sent(self, conversation_id: str) -> None:
        conversation_id = self._conversation_id(conversation_id)
        now = _now()
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            self._state(db, conversation_id, now)
            db.execute("UPDATE conversation_send_state SET last_sent_at=?, next_allowed_at=?, updated_at=? WHERE conversation_id=?", (now, now + self.config.cooldown_ms, now, conversation_id))
            db.execute("COMMIT")

    def next_allowed_at(self, conversation_id: str) -> int:
        with self._db() as db:
            row = self._state_row(db, conversation_id)
        return int(row["next_allowed_at"] or 0) if row else 0

    def recover(self) -> None:
        now = _now()
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("UPDATE conversation_send_state SET lease_owner=NULL, lease_expires_at=NULL, updated_at=? WHERE lease_expires_at IS NOT NULL AND lease_expires_at < ?", (now, now))
            db.execute("""UPDATE outbound_messages SET status='delivery_unknown', delivery_unknown_at=?,
                last_error_code='restart_unknown_delivery', last_error_message='gateway restarted after send began', updated_at=?
                WHERE status='sending' AND COALESCE(lease_expires_at, claimed_at + 120000) < ?""", (now, now, now))
            db.execute("COMMIT")

    def candidate(self) -> Optional[Dict[str, Any]]:
        now = _now()
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("UPDATE outbound_messages SET status='expired', updated_at=? WHERE status NOT IN ('sent','expired','delivery_unknown','failed','permanent_failed','cancelled') AND expires_at IS NOT NULL AND expires_at <= ?", (now, now))
            row = db.execute("""SELECT m.* FROM outbound_messages AS m
                LEFT JOIN conversation_send_state AS s ON s.conversation_id=m.conversation_id
                WHERE m.status IN ('queued','deferred','retry_wait')
                  AND COALESCE(m.required_context_generation, 0) <= COALESCE(s.context_generation, 0)
                  AND (m.status != 'deferred' OR COALESCE(m.defer_reason, '') != 'waiting_for_context'
                       OR COALESCE(s.context_generation, 0) >= COALESCE(m.required_context_generation, 1))
                  AND m.not_before <= ? ORDER BY m.priority DESC, m.created_at ASC LIMIT 1""", (now,)).fetchone()
            db.execute("COMMIT")
        if not row:
            return None
        message = dict(row)
        message["conversation_id"] = self._conversation_id(message["conversation_id"])
        return message

    def dependency_state(self, message: Dict[str, Any]) -> tuple[str, Optional[str]]:
        dependency = message.get("depends_on_message_id") or json.loads(message["payload_json"]).get("depends_on")
        if not dependency:
            return "ready", None
        with self._db() as db:
            row = db.execute("SELECT status FROM outbound_messages WHERE message_id=?", (dependency,)).fetchone()
        if row and row[0] == "sent":
            return "ready", None
        if row and row[0] in TERMINAL:
            return "terminal_dependency_failure", str(row[0])
        return "waiting", None

    def cancel(self, message: Dict[str, Any], reason: str) -> None:
        now = _now()
        with self._db() as db:
            db.execute("""UPDATE outbound_messages SET status='cancelled', defer_reason=NULL,
                lease_expires_at=NULL, last_error_code=?, error_category=?, last_error_message=?, updated_at=?
                WHERE message_id=? AND status NOT IN ('sent','expired','delivery_unknown','failed','permanent_failed','cancelled')""",
                (reason, reason, reason, now, message["message_id"]))

    def automatic_ready(self, message: Dict[str, Any]) -> tuple[bool, int, str]:
        now = _now()
        conversation_id = self._conversation_id(message["conversation_id"])
        with self._db() as db:
            state = self._state_row(db, conversation_id)
            pending_chat = db.execute("SELECT 1 FROM outbound_messages WHERE conversation_id IN (?, ?) AND priority >= 100 AND status IN ('queued','deferred','retry_wait','sending') LIMIT 1", (conversation_id, legacy_weixin_conversation_id(conversation_id))).fetchone()
        if not state:
            return False, now + self.config.idle_window_ms, "missing_conversation_state"
        activity = int(state["last_user_activity_at"] or 0)
        idle_at = activity + self.config.idle_window_ms
        if activity and now < idle_at:
            return False, idle_at, "recent_user_activity"
        if int(state["pending_chat_count"] or 0) or pending_chat:
            return False, now + self.config.poll_ms, "pending_chat"
        allowed = int(state["next_allowed_at"] or 0)
        if now < allowed:
            return False, allowed, "cooldown"
        return True, now, "ready"

    def transition(self, message_id: str, status: str, not_before: Optional[int] = None, reason: Optional[str] = None) -> None:
        now = _now()
        with self._db() as db:
            db.execute("""UPDATE outbound_messages SET status=?, not_before=COALESCE(?, not_before),
                defer_reason=CASE WHEN ?='deferred' THEN ? ELSE NULL END,
                last_error_code=?, updated_at=? WHERE message_id=?""", (status, not_before, status, reason, reason, now, message_id))

    def claim(self, message: Dict[str, Any]) -> bool:
        now = _now()
        conversation_id = self._conversation_id(message["conversation_id"])
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            self._state(db, conversation_id, now)
            lease = db.execute("""UPDATE conversation_send_state SET lease_owner=?, lease_expires_at=?, in_flight_message_id=?, updated_at=?
                WHERE conversation_id=? AND (lease_owner IS NULL OR lease_expires_at < ? OR lease_owner=?)""", (self.owner, now + self.config.lease_ms, message["message_id"], now, conversation_id, now, self.owner)).rowcount
            claimed = 0
            if lease:
                claimed = db.execute("""UPDATE outbound_messages SET status='sending', claimed_by=?, claimed_at=?, lease_expires_at=?, last_attempt_at=?, updated_at=?
                    WHERE message_id=? AND status IN ('queued','deferred','retry_wait')
                      AND COALESCE(required_context_generation, 0) <= COALESCE((SELECT context_generation FROM conversation_send_state WHERE conversation_id=?), 0)""",
                    (self.owner, now, now + self.config.lease_ms, now, now, message["message_id"], conversation_id)).rowcount
            db.execute("COMMIT")
        return bool(claimed)

    def release(self, message: Dict[str, Any]) -> None:
        now = _now()
        conversation_id = self._conversation_id(message["conversation_id"])
        with self._db() as db:
            db.execute("UPDATE conversation_send_state SET lease_owner=NULL, lease_expires_at=NULL, in_flight_message_id=NULL, updated_at=? WHERE conversation_id=? AND lease_owner=?", (now, conversation_id, self.owner))
            db.execute("UPDATE outbound_messages SET lease_expires_at=NULL, updated_at=? WHERE message_id=? AND claimed_by=?", (now, message["message_id"], self.owner))

    def success(self, message: Dict[str, Any]) -> None:
        now = _now()
        conversation_id = self._conversation_id(message["conversation_id"])
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("UPDATE outbound_messages SET status='sent', sent_at=?, lease_expires_at=NULL, defer_reason=NULL, last_error_code=NULL, last_error_message=NULL, error_category=NULL, updated_at=? WHERE message_id=?", (now, now, message["message_id"]))
            self._state(db, conversation_id, now)
            db.execute("UPDATE conversation_send_state SET last_sent_at=?, next_allowed_at=?, updated_at=? WHERE conversation_id=?", (now, now + self.config.cooldown_ms, now, conversation_id))
            db.execute("COMMIT")

    def failure(self, message: Dict[str, Any], code: str, detail: str) -> str:
        now = _now(); attempts = int(message["attempt_count"]) + 1
        required_generation: Optional[int] = None
        defer_reason: Optional[str] = None
        if code == "timeout_unknown_delivery": status, retry_at = "delivery_unknown", now
        elif code in {"permanent_payload_error", "authentication_error"}: status, retry_at = "failed", now
        elif code == "invalid_context_token":
            with self._db() as db:
                row = db.execute("SELECT attempt_context_generation FROM outbound_messages WHERE message_id=?", (message["message_id"],)).fetchone()
            attempted_generation = int(row["attempt_context_generation"] or 0) if row else 0
            # iLink cannot refresh a contact context proactively. Never retry
            # the same known-invalid token after a timer: wait for another
            # inbound context generation (or let the message expire).
            status, retry_at, defer_reason = "deferred", now, "waiting_for_context"
            required_generation = attempted_generation + 1
        elif code == "prepare_failed":
            with self._db() as db:
                row = db.execute("SELECT attempt_context_generation, required_context_generation FROM outbound_messages WHERE message_id=?", (message["message_id"],)).fetchone()
            attempted_generation = int(row["attempt_context_generation"] or 0) if row else 0
            previous_required = int(row["required_context_generation"] or 0) if row else 0
            if previous_required and attempted_generation >= previous_required:
                status, retry_at, code = "retry_wait", now + 300000, "channel_prepare_failed"
            else:
                status, retry_at, defer_reason = "deferred", now, "waiting_for_context"
                required_generation = attempted_generation + 1
        elif code == "invalid_context_token": status, retry_at = "retry_wait", now + 300000
        elif code == "rate_limited": status, retry_at = "retry_wait", max(now + self.config.cooldown_ms, self.next_allowed_at(message["conversation_id"]))
        else:
            delays = [35000, 60000, 120000, 300000, 900000]
            status, retry_at = "retry_wait", now + delays[min(attempts - 1, len(delays) - 1)] + int((uuid.uuid4().int % 3500))
        with self._db() as db:
            db.execute("""UPDATE outbound_messages SET status=?, not_before=?, attempt_count=?, lease_expires_at=NULL,
                required_context_generation=COALESCE(?, required_context_generation), defer_reason=?,
                delivery_unknown_at=CASE WHEN ?='delivery_unknown' THEN ? ELSE delivery_unknown_at END,
                last_error_code=?, error_category=?, last_error_message=?, updated_at=? WHERE message_id=?""",
                (status, retry_at, attempts, required_generation, defer_reason, status, now, code, code, detail[:500], now, message["message_id"]))
        return status

    def enqueue_cli_message(self, *, route_target: str, text: str) -> tuple[bool, list[str]]:
        """Accept a CLI Weixin message into the resident gateway queue.

        This is intentionally a database enqueue only: it never constructs an
        adapter or touches iLink.  Preflight requires an inbound conversation
        state, so missing state cannot look like acceptance.
        """
        conversation_id = self._conversation_id(route_target)
        now = _now()
        media_path = None
        lines = text.splitlines()
        if lines and lines[-1].startswith("MEDIA:"):
            media_path = lines.pop()[len("MEDIA:"):].strip()
        body = "\n".join(lines).strip()
        if not body:
            raise ValueError("Weixin message is empty")
        message_id = f"cli-{uuid.uuid4().hex}"
        message_ids = [message_id]
        if media_path:
            message_ids.append(f"{message_id}:media")
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                if not self._state_row(db, conversation_id):
                    db.execute("ROLLBACK")
                    return False, []
                state = self._state_row(db, conversation_id)
                generation = int(state["context_generation"] or 0) if state else 0
                # A normal queued message may use the current snapshot.  The
                # requirement fence is set only when no snapshot exists (or
                # later by a definite prepare failure).
                required_generation = None if state and state["latest_context_token"] else generation + 1
                db.execute("""INSERT INTO outbound_messages (message_id, conversation_id, message_type, source, priority, payload_json, depends_on_message_id, status, not_before, required_context_generation, created_at, updated_at)
                    VALUES (?, ?, 'scheduled_report_text', 'scheduled_report', 20, ?, NULL, 'queued', ?, ?, ?, ?)""",
                    (message_id, conversation_id, json.dumps({"kind": "text", "text": body}), now, required_generation, now, now))
                if media_path:
                    db.execute("""INSERT INTO outbound_messages (message_id, conversation_id, message_type, source, priority, payload_json, depends_on_message_id, status, not_before, required_context_generation, created_at, updated_at)
                        VALUES (?, ?, 'scheduled_report_media', 'scheduled_report', 20, ?, ?, 'queued', ?, ?, ?, ?)""",
                        (message_ids[1], conversation_id, json.dumps({"kind": "media", "path": media_path, "depends_on": message_id}), message_id, now, required_generation, now, now))
                db.execute("COMMIT")
            except Exception:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise
        return True, message_ids


def classify_send_error(error: Exception) -> str:
    detail = str(error).lower()
    if re.search(r"\bret\s*=\s*-2\b.*\berrmsg\s*=\s*prepare failed\b", detail): return "prepare_failed"
    if "rate limit" in detail or "frequency limit" in detail: return "rate_limited"
    if "context_token" in detail or "session expired" in detail or "stale session" in detail: return "invalid_context_token"
    if "timeout" in detail or "timed out" in detail: return "timeout_unknown_delivery"
    if "auth" in detail or "unauthor" in detail or "forbidden" in detail: return "authentication_error"
    if "payload" in detail or "media" in detail and "missing" in detail: return "permanent_payload_error"
    if "connection" in detail or "network" in detail or "temporar" in detail: return "temporary_network_error"
    return "unknown_error"


class OutboundScheduler:
    def __init__(self, adapter: Any, config: OutboundConfig):
        self.adapter, self.config = adapter, config
        # The adapter and scheduler must share one owner identity: the adapter
        # binds the actual context generation after acquiring its send gate.
        self.store = getattr(adapter, "_outbound_store", None) or OutboundStore(config)
        self._stop = asyncio.Event()

    async def start(self) -> None:
        await asyncio.to_thread(self.store.verify_schema)
        await asyncio.to_thread(self.store.recover)
        logger.info("[weixin] outbound scheduler started db=%s cooldown_ms=%d idle_ms=%d", self.config.db_path, self.config.cooldown_ms, self.config.idle_window_ms)

    def stop(self) -> None: self._stop.set()

    def _log_state(self, message: Dict[str, Any], from_status: str, to_status: str, reason: str, attempt_count: Optional[int] = None) -> None:
        """Safe structured log: no token, credential, or user message text."""
        logger.info(json.dumps({
            "event": "outbound_state_changed",
            "message_id": message["message_id"],
            "conversation_id_hash": _hash(message["conversation_id"]),
            "source": message["source"], "message_type": message["message_type"],
            "from_status": from_status, "to_status": to_status, "reason": reason,
            "attempt_count": int(message["attempt_count"] if attempt_count is None else attempt_count),
            "timestamp": _now(),
        }, separators=(",", ":")))

    async def run(self) -> None:
        await self.start()
        while not self._stop.is_set():
            try:
                message = await asyncio.to_thread(self.store.candidate)
                if not message:
                    await asyncio.wait_for(self._stop.wait(), timeout=self.config.poll_ms / 1000)
                    continue
                await self._process(message)
            except asyncio.TimeoutError:
                pass
            except Exception:
                logger.exception("[weixin] outbound scheduler loop failed")
                await asyncio.sleep(self.config.poll_ms / 1000)

    async def _process(self, message: Dict[str, Any]) -> None:
        payload = json.loads(message["payload_json"])
        dependency_state, dependency_detail = await asyncio.to_thread(self.store.dependency_state, message)
        if dependency_state == "terminal_dependency_failure":
            reason = f"dependency_{dependency_detail or 'failed'}"
            await asyncio.to_thread(self.store.cancel, message, reason)
            self._log_state(message, message["status"], "cancelled", reason)
            return
        if dependency_state == "waiting":
            await asyncio.to_thread(self.store.transition, message["message_id"], "deferred", _now() + self.config.poll_ms, "waiting_for_dependency")
            self._log_state(message, message["status"], "deferred", "waiting_for_dependency")
            return
        automatic = message["source"] in AUTOMATIC_SOURCES
        if automatic:
            ready, when, reason = await asyncio.to_thread(self.store.automatic_ready, message)
            if not ready:
                await asyncio.to_thread(self.store.transition, message["message_id"], "deferred", when, reason)
                self._log_state(message, message["status"], "deferred", reason)
                return
            if message["status"] != "deferred" or message.get("defer_reason") != "preflight":
                await asyncio.to_thread(self.store.transition, message["message_id"], "deferred", _now() + self.config.preflight_ms, "preflight")
                self._log_state(message, message["status"], "deferred", "preflight")
                return
        if not await asyncio.to_thread(self.store.claim, message): return
        try:
            # Recheck after the preflight and lease acquisition; a new inbound
            # message always wins over an automatic report.
            if automatic:
                ready, when, reason = await asyncio.to_thread(self.store.automatic_ready, message)
                if not ready:
                    await asyncio.to_thread(self.store.transition, message["message_id"], "deferred", when, reason)
                    self._log_state(message, "sending", "deferred", reason)
                    return
            if payload.get("kind") == "media":
                result = await self.adapter.send_image_file(message["conversation_id"], payload["path"], metadata={"_outbound_message_id": message["message_id"]})
            else:
                result = await self.adapter.send(message["conversation_id"], payload["text"], metadata={"_outbound_message_id": message["message_id"]})
            if not result.success: raise RuntimeError(result.error or "iLink send failed")
            await asyncio.to_thread(self.store.success, message)
            self._log_state(message, "sending", "sent", "iLink_success")
        except Exception as exc:
            code = classify_send_error(exc)
            status = await asyncio.to_thread(self.store.failure, message, code, str(exc))
            self._log_state(message, "sending", status, code, int(message["attempt_count"]) + 1)
        finally:
            await asyncio.to_thread(self.store.release, message)
