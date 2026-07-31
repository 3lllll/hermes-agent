"""Minimal resident-only Weixin outbound queue (schema v7)."""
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
from pathlib import Path
from typing import Any, Dict, Optional

from gateway.conversation_identity import canonical_conversation_id

logger = logging.getLogger(__name__)
TERMINAL = {"sent", "expired", "delivery_unknown", "failed"}
# Only scheduled reports yield to a conversation and observe report cooldown.
# Alerts and status notifications remain immediately deliverable.
AUTOMATIC_SOURCES = {"scheduled_report"}
OUTBOUND_SCHEMA_VERSION = 7
REQUIRED_OUTBOUND_COLUMNS = {"message_id", "conversation_id", "message_type", "source", "priority", "payload_json", "depends_on_message_id", "status", "not_before", "expires_at", "defer_reason", "attempt_count", "required_context_generation", "claimed_by", "claimed_at", "lease_expires_at", "sent_at", "delivery_unknown_at", "last_error_code", "last_error_message", "created_at", "updated_at"}
REQUIRED_STATE_COLUMNS = {"conversation_id", "latest_context_token", "context_generation", "last_user_activity_at", "last_sent_at", "next_allowed_at", "lease_owner", "lease_expires_at", "in_flight_message_id", "updated_at"}
RETRY_DELAYS = (35_000, 60_000, 120_000, 300_000, 900_000)


def _now() -> int: return int(time.time() * 1000)
def _number(name: str, default: int, minimum: int, maximum: int) -> int:
    try: value = int(os.getenv(name, str(default)))
    except ValueError as exc: raise RuntimeError(f"{name} must be an integer") from exc
    if not minimum <= value <= maximum: raise RuntimeError(f"{name} must be in [{minimum}, {maximum}]")
    return value


@dataclass(frozen=True)
class OutboundConfig:
    db_path: Path
    cooldown_ms: int
    idle_window_ms: int
    lease_ms: int
    poll_ms: int

    @classmethod
    def from_env(cls) -> Optional["OutboundConfig"]:
        if os.getenv("HERMES_OUTBOUND_SCHEDULER_ENABLED", "true").lower() not in {"1", "true", "yes"}: return None
        raw = os.getenv("HERMES_OUTBOUND_DB_PATH", "").strip()
        if not raw:
            logger.warning("Hermes outbound scheduler disabled: HERMES_OUTBOUND_DB_PATH is not configured")
            return None
        _number("HERMES_OUTBOUND_WORKERS", 1, 1, 1)
        return cls(Path(raw), _number("ILINK_SEND_COOLDOWN_MS", 35000, 1000, 3600000), _number("HERMES_REPORT_IDLE_WINDOW_MS", 180000, 0, 86400000), _number("HERMES_OUTBOUND_LEASE_MS", 15000, 1000, 120000), _number("HERMES_OUTBOUND_POLL_MS", 1000, 100, 60000))


@dataclass(frozen=True)
class ContextSnapshot:
    token: Optional[str]
    generation: int


class WeixinContextStore:
    """Stores contact context only.  Inbound handling never touches queue rows."""
    def __init__(self, config: OutboundConfig): self.config = config
    def _db(self) -> sqlite3.Connection:
        db = sqlite3.connect(str(self.config.db_path), timeout=5, isolation_level=None); db.row_factory = sqlite3.Row; db.execute("PRAGMA busy_timeout = 5000"); return db
    @staticmethod
    def _id(value: str) -> str: return canonical_conversation_id(channel="weixin", conversation_id=value)
    def snapshot(self, conversation_id: str, db: Optional[sqlite3.Connection] = None) -> Optional[ContextSnapshot]:
        if db is None:
            with self._db() as owned: return self.snapshot(conversation_id, owned)
        row = db.execute("SELECT latest_context_token,context_generation FROM conversation_send_state WHERE conversation_id=?", (self._id(conversation_id),)).fetchone()
        return ContextSnapshot(str(row["latest_context_token"] or "") or None, int(row["context_generation"] or 0)) if row else None
    def record_inbound(self, conversation_id: str, token: Optional[str]) -> None:
        now, conversation_id = _now(), self._id(conversation_id); token = str(token or "").strip() or None
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT OR IGNORE INTO conversation_send_state (conversation_id,context_generation,updated_at) VALUES (?,0,?)", (conversation_id, now))
            if token:
                db.execute("""UPDATE conversation_send_state SET last_user_activity_at=?, latest_context_token=?,
                    context_generation=CASE WHEN latest_context_token IS NULL OR latest_context_token<>? THEN context_generation+1 ELSE context_generation END,
                    updated_at=? WHERE conversation_id=?""", (now, token, token, now, conversation_id))
            else: db.execute("UPDATE conversation_send_state SET last_user_activity_at=?,updated_at=? WHERE conversation_id=?", (now, now, conversation_id))
            db.execute("COMMIT")


class OutboundStore:
    def __init__(self, config: OutboundConfig):
        self.config, self.owner, self.context = config, f"gateway-{os.getpid()}-{uuid.uuid4().hex[:8]}", WeixinContextStore(config)
        self._attempt_generations: Dict[str, int] = {}
    def _db(self) -> sqlite3.Connection:
        db = sqlite3.connect(str(self.config.db_path), timeout=5, isolation_level=None); db.row_factory = sqlite3.Row; db.execute("PRAGMA busy_timeout = 5000"); return db
    @staticmethod
    def _id(value: str) -> str: return canonical_conversation_id(channel="weixin", conversation_id=value)
    def _state(self, db: sqlite3.Connection, conversation_id: str, now: int) -> None:
        db.execute("INSERT OR IGNORE INTO conversation_send_state (conversation_id,context_generation,updated_at) VALUES (?,0,?)", (self._id(conversation_id), now))
    def verify_schema(self) -> None:
        with self._db() as db:
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}; columns = {row[1] for row in db.execute("PRAGMA table_info(outbound_messages)")} if "outbound_messages" in tables else set(); states = {row[1] for row in db.execute("PRAGMA table_info(conversation_send_state)")} if "conversation_send_state" in tables else set(); version = db.execute("SELECT MAX(version) FROM hermes_schema_migrations").fetchone()[0] if "hermes_schema_migrations" in tables else 0
        if {"outbound_messages", "conversation_send_state", "hermes_schema_migrations"} - tables: raise RuntimeError("outbound queue migration missing")
        if REQUIRED_OUTBOUND_COLUMNS - columns: raise RuntimeError("outbound queue schema has obsolete/missing message columns")
        if REQUIRED_STATE_COLUMNS - states: raise RuntimeError("outbound queue schema has obsolete/missing state columns")
        if int(version or 0) < OUTBOUND_SCHEMA_VERSION: raise RuntimeError(f"outbound queue schema version {version or 0} is below required {OUTBOUND_SCHEMA_VERSION}")
    def latest_context_token(self, conversation_id: str) -> Optional[str]:
        snapshot = self.context.snapshot(conversation_id); return snapshot.token if snapshot else None
    def context_token_for_attempt(self, conversation_id: str, message_id: str) -> Optional[str]:
        # Called by the adapter *after* it owns its per-contact send gate.
        snapshot = self.context.snapshot(conversation_id)
        if not snapshot or not snapshot.token: return None
        self._attempt_generations[message_id] = snapshot.generation
        return snapshot.token
    def recover(self) -> None:
        now = _now()
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE"); db.execute("UPDATE conversation_send_state SET lease_owner=NULL,lease_expires_at=NULL,in_flight_message_id=NULL,updated_at=? WHERE lease_expires_at IS NOT NULL AND lease_expires_at<=?", (now, now)); db.execute("UPDATE outbound_messages SET status='delivery_unknown',delivery_unknown_at=?,last_error_code='restart_unknown_delivery',last_error_message='gateway restarted after send began',claimed_by=NULL,lease_expires_at=NULL,updated_at=? WHERE status='sending' AND COALESCE(lease_expires_at,0)<=?", (now, now, now)); db.execute("UPDATE outbound_messages SET status='expired',updated_at=? WHERE status NOT IN ('sent','failed','expired','delivery_unknown') AND expires_at IS NOT NULL AND expires_at<=?", (now, now)); db.execute("COMMIT")
    def candidate(self) -> Optional[Dict[str, Any]]:
        now = _now()
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE"); db.execute("UPDATE outbound_messages SET status='expired',updated_at=? WHERE status NOT IN ('sent','failed','expired','delivery_unknown') AND expires_at IS NOT NULL AND expires_at<=?", (now, now)); row = db.execute("""SELECT m.* FROM outbound_messages m LEFT JOIN conversation_send_state s ON s.conversation_id=m.conversation_id
                WHERE m.not_before<=? AND ((m.status IN ('queued','retry_wait')) OR (m.status='waiting_for_context' AND COALESCE(s.context_generation,0)>=COALESCE(m.required_context_generation,1)))
                AND (m.expires_at IS NULL OR m.expires_at>?) ORDER BY m.priority DESC,m.created_at ASC LIMIT 1""", (now, now)).fetchone(); db.execute("COMMIT")
        return dict(row) if row else None
    def dependency_state(self, message: Dict[str, Any]) -> tuple[str, Optional[str]]:
        dependency = message.get("depends_on_message_id") or json.loads(message["payload_json"]).get("depends_on")
        if not dependency: return "ready", None
        with self._db() as db: row = db.execute("SELECT status FROM outbound_messages WHERE message_id=?", (dependency,)).fetchone()
        if row and row[0] == "sent": return "ready", None
        return ("terminal_failure", str(row[0])) if row and row[0] in TERMINAL else ("waiting", None)
    def mark_failed(self, message: Dict[str, Any], reason: str) -> None:
        with self._db() as db: db.execute("UPDATE outbound_messages SET status='failed',defer_reason=NULL,last_error_code=?,last_error_message=?,claimed_by=NULL,lease_expires_at=NULL,updated_at=? WHERE message_id=? AND status NOT IN ('sent','failed','expired','delivery_unknown')", (reason, reason, _now(), message["message_id"]))
    def automatic_ready(self, message: Dict[str, Any]) -> tuple[bool, int, str]:
        now, conversation_id = _now(), self._id(message["conversation_id"])
        with self._db() as db:
            state = db.execute("SELECT last_user_activity_at,next_allowed_at FROM conversation_send_state WHERE conversation_id=?", (conversation_id,)).fetchone(); chat = db.execute("SELECT 1 FROM outbound_messages WHERE conversation_id=? AND priority>=100 AND status IN ('queued','retry_wait','waiting_for_context','sending') LIMIT 1", (conversation_id,)).fetchone()
        if chat: return False, now + self.config.poll_ms, "pending_chat"
        if not state: return True, now, "ready"
        idle_at = int(state["last_user_activity_at"] or 0) + self.config.idle_window_ms
        if state["last_user_activity_at"] and now < idle_at: return False, idle_at, "recent_user_activity"
        allowed = int(state["next_allowed_at"] or 0)
        return (False, allowed, "cooldown") if now < allowed else (True, now, "ready")
    def defer(self, message_id: str, not_before: int, reason: str) -> None:
        with self._db() as db: db.execute("UPDATE outbound_messages SET status='queued',not_before=?,defer_reason=?,updated_at=? WHERE message_id=? AND status NOT IN ('sent','failed','expired','delivery_unknown')", (not_before, reason, _now(), message_id))
    def claim(self, message: Dict[str, Any]) -> bool:
        now, conversation_id = _now(), self._id(message["conversation_id"])
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE"); self._state(db, conversation_id, now); lease = db.execute("UPDATE conversation_send_state SET lease_owner=?,lease_expires_at=?,in_flight_message_id=?,updated_at=? WHERE conversation_id=? AND (lease_owner IS NULL OR lease_expires_at<=? OR lease_owner=?)", (self.owner, now + self.config.lease_ms, message["message_id"], now, conversation_id, now, self.owner)).rowcount; claimed = db.execute("UPDATE outbound_messages SET status='sending',claimed_by=?,claimed_at=?,lease_expires_at=?,defer_reason=NULL,updated_at=? WHERE message_id=? AND status IN ('queued','retry_wait','waiting_for_context')", (self.owner, now, now + self.config.lease_ms, now, message["message_id"])).rowcount if lease else 0; db.execute("COMMIT")
        return bool(claimed)
    def release(self, message: Dict[str, Any]) -> None:
        now = _now()
        with self._db() as db: db.execute("UPDATE conversation_send_state SET lease_owner=NULL,lease_expires_at=NULL,in_flight_message_id=NULL,updated_at=? WHERE conversation_id=? AND lease_owner=?", (now, self._id(message["conversation_id"]), self.owner)); db.execute("UPDATE outbound_messages SET claimed_by=NULL,lease_expires_at=NULL,updated_at=? WHERE message_id=? AND claimed_by=?", (now, message["message_id"], self.owner))
    def success(self, message: Dict[str, Any]) -> None:
        now = _now()
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE"); db.execute("UPDATE outbound_messages SET status='sent',sent_at=?,claimed_by=NULL,lease_expires_at=NULL,defer_reason=NULL,last_error_code=NULL,last_error_message=NULL,updated_at=? WHERE message_id=?", (now, now, message["message_id"])); self._state(db, message["conversation_id"], now); db.execute("UPDATE conversation_send_state SET last_sent_at=?,next_allowed_at=?,updated_at=? WHERE conversation_id=?", (now, now + self.config.cooldown_ms, now, self._id(message["conversation_id"]))); db.execute("COMMIT")
    def delivery_unknown(self, message: Dict[str, Any], detail: str) -> None:
        """Fence an accepted iLink send whose final SQLite commit failed.

        Once iLink has accepted a message, retrying or marking it failed can
        contradict what the recipient has already received.  Keep it terminal
        and require an operator decision instead.
        """
        now = _now()
        with self._db() as db:
            db.execute("UPDATE outbound_messages SET status='delivery_unknown',delivery_unknown_at=?,claimed_by=NULL,lease_expires_at=NULL,last_error_code='post_send_persistence_failed',last_error_message=?,updated_at=? WHERE message_id=? AND status='sending'", (now, detail[:500], now, message["message_id"]))
    def failure(self, message: Dict[str, Any], code: str, detail: str) -> str:
        now, attempts = _now(), int(message["attempt_count"] or 0) + 1; generation = self._attempt_generations.pop(message["message_id"], 0)
        if code in {"invalid_context_token", "missing_context"}: status, retry, required = "waiting_for_context", now, generation + 1
        elif code == "timeout_unknown_delivery": status, retry, required = "delivery_unknown", now, None
        elif code in {"permanent_payload_error", "authentication_error", "unknown_error"}: status, retry, required = "failed", now, None
        elif attempts > len(RETRY_DELAYS): status, retry, required = "failed", now, None
        else: status, retry, required = "retry_wait", now + RETRY_DELAYS[attempts - 1], None
        with self._db() as db: db.execute("UPDATE outbound_messages SET status=?,not_before=?,attempt_count=?,required_context_generation=COALESCE(?,required_context_generation),defer_reason=?,claimed_by=NULL,lease_expires_at=NULL,delivery_unknown_at=CASE WHEN ?='delivery_unknown' THEN ? ELSE delivery_unknown_at END,last_error_code=?,last_error_message=?,updated_at=? WHERE message_id=?", (status, retry, attempts, required, "waiting_for_context" if status == "waiting_for_context" else None, status, now, code, detail[:500], now, message["message_id"]))
        return status


def classify_send_error(error: Exception) -> str:
    detail = str(error).lower()
    if "invalid context token" in detail: return "invalid_context_token"
    if "prepare failed" in detail and re.search(r"(?:ret|errcode)\s*=\s*-2", detail): return "invalid_context_token"
    if "missing context_token" in detail: return "missing_context"
    if "timeout" in detail or "timed out" in detail: return "timeout_unknown_delivery"
    if "auth" in detail or "unauthor" in detail or "forbidden" in detail: return "authentication_error"
    if "payload" in detail or ("media" in detail and ("missing" in detail or "invalid" in detail)): return "permanent_payload_error"
    if "connection" in detail or "network" in detail or "rate limit" in detail: return "network_error"
    return "unknown_error"


class OutboundScheduler:
    def __init__(self, adapter: Any, config: OutboundConfig): self.adapter, self.config, self.store, self._stop = adapter, config, getattr(adapter, "_outbound_store", None) or OutboundStore(config), asyncio.Event()
    async def start(self) -> None: await asyncio.to_thread(self.store.verify_schema); await asyncio.to_thread(self.store.recover); logger.info("[weixin] outbound scheduler started db=%s", self.config.db_path)
    def stop(self) -> None: self._stop.set()
    async def run(self) -> None:
        await self.start()
        while not self._stop.is_set():
            try:
                message = await asyncio.to_thread(self.store.candidate)
                if not message: await asyncio.wait_for(self._stop.wait(), self.config.poll_ms / 1000); continue
                await self._process(message)
            except asyncio.TimeoutError: pass
            except Exception: logger.exception("[weixin] outbound scheduler loop failed"); await asyncio.sleep(self.config.poll_ms / 1000)
    async def _process(self, message: Dict[str, Any]) -> None:
        dependency, detail = await asyncio.to_thread(self.store.dependency_state, message)
        if dependency == "terminal_failure": await asyncio.to_thread(self.store.mark_failed, message, f"dependency_{detail}"); return
        if dependency == "waiting": await asyncio.to_thread(self.store.defer, message["message_id"], _now() + self.config.poll_ms, "waiting_for_dependency"); return
        if message["source"] in AUTOMATIC_SOURCES:
            ready, when, reason = await asyncio.to_thread(self.store.automatic_ready, message)
            if not ready: await asyncio.to_thread(self.store.defer, message["message_id"], when, reason); return
        if not await asyncio.to_thread(self.store.claim, message): return
        try:
            if message["source"] in AUTOMATIC_SOURCES:
                ready, when, reason = await asyncio.to_thread(self.store.automatic_ready, message)
                if not ready: await asyncio.to_thread(self.store.defer, message["message_id"], when, reason); return
            payload = json.loads(message["payload_json"])
            metadata = {"_outbound_message_id": message["message_id"], "_outbound_automatic": message["source"] in AUTOMATIC_SOURCES}
            result = await (self.adapter.send_image_file(message["conversation_id"], payload["path"], metadata=metadata) if payload.get("kind") == "media" else self.adapter.send(message["conversation_id"], payload["text"], metadata=metadata))
            if not result.success: raise RuntimeError(result.error or "iLink send failed")
            try:
                await asyncio.to_thread(self.store.success, message)
            except Exception as exc:
                logger.exception("[weixin] final outbound persistence failed after iLink accepted message_id=%s", message["message_id"])
                try:
                    await asyncio.to_thread(self.store.delivery_unknown, message, str(exc))
                except Exception:
                    logger.exception("[weixin] could not fence accepted message_id=%s as delivery_unknown", message["message_id"])
        except Exception as exc: await asyncio.to_thread(self.store.failure, message, classify_send_error(exc), str(exc))
        finally: await asyncio.to_thread(self.store.release, message)
