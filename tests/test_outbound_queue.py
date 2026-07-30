"""Durable Weixin outbound scheduler tests; no network or iLink calls."""
import asyncio
import json
import os
import sqlite3
import tempfile
import time
from pathlib import Path

from gateway.outbound_queue import OutboundConfig, OutboundScheduler, OutboundStore, classify_send_error
from gateway.platforms.weixin import send_weixin_direct


SCHEMA = """
CREATE TABLE hermes_schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at INTEGER NOT NULL);
INSERT INTO hermes_schema_migrations VALUES (6, 'deferred_status.sql', 1);
CREATE TABLE outbound_messages (id INTEGER PRIMARY KEY, message_id TEXT UNIQUE NOT NULL, conversation_id TEXT NOT NULL, message_type TEXT NOT NULL, source TEXT NOT NULL, priority INTEGER NOT NULL, payload_json TEXT NOT NULL, depends_on_message_id TEXT, status TEXT NOT NULL, not_before INTEGER NOT NULL, expires_at INTEGER, attempt_count INTEGER NOT NULL DEFAULT 0, claimed_by TEXT, claimed_at INTEGER, lease_expires_at INTEGER, sent_at INTEGER, last_attempt_at INTEGER, delivery_unknown_at INTEGER, last_error_code TEXT, last_error_message TEXT, error_category TEXT, defer_reason TEXT, attempt_context_generation INTEGER, required_context_generation INTEGER, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL);
CREATE TABLE conversation_send_state (conversation_id TEXT PRIMARY KEY, latest_context_token TEXT, context_generation INTEGER NOT NULL DEFAULT 0, context_token_updated_at INTEGER, last_sent_at INTEGER, next_allowed_at INTEGER, last_user_activity_at INTEGER, pending_chat_count INTEGER NOT NULL DEFAULT 0, in_flight_message_id TEXT, lease_owner TEXT, lease_expires_at INTEGER, updated_at INTEGER NOT NULL);
"""


class Result:
    def __init__(self, success=True, error=None): self.success, self.error = success, error


class Adapter:
    _account_id = "account"
    def __init__(self): self._outbound_store = None; self.calls = []; self.failure = None; self.gate = asyncio.Lock()
    async def send(self, chat, text, metadata=None):
        async with self.gate:
            token = self._outbound_store.context_token_for_attempt(chat, metadata["_outbound_message_id"])
            self.calls.append(("text", chat, text, token)); return Result(not self.failure, self.failure)
    async def send_image_file(self, chat, image, metadata=None):
        async with self.gate:
            token = self._outbound_store.context_token_for_attempt(chat, metadata["_outbound_message_id"])
            self.calls.append(("image", chat, image, token)); return Result(not self.failure, self.failure)


def config(path):
    os.environ.update({"HERMES_OUTBOUND_SCHEDULER_ENABLED": "true", "HERMES_OUTBOUND_DB_PATH": str(path), "HERMES_OUTBOUND_WORKERS": "1", "ILINK_SEND_COOLDOWN_MS": "1000", "HERMES_REPORT_IDLE_WINDOW_MS": "0", "HERMES_REPORT_PREFLIGHT_MS": "0", "HERMES_OUTBOUND_LEASE_MS": "1000"})
    return OutboundConfig.from_env()


def add(db_path, message_id, payload, *, status="queued", source="scheduled_report", depends=None, expires=9_999_999_999_999):
    now = int(time.time() * 1000)
    db = sqlite3.connect(db_path)
    db.execute("INSERT INTO outbound_messages (message_id,conversation_id,message_type,source,priority,payload_json,depends_on_message_id,status,not_before,expires_at,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", (message_id, "test", "report", source, 20, json.dumps(payload), depends, status, now - 1, expires, now, now))
    db.commit(); db.close()


def test_schema_requires_version_and_columns():
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "queue.db"; sqlite3.connect(path).close()
        try: OutboundStore(config(path)).verify_schema(); assert False
        except RuntimeError as error: assert "migration" in str(error)


def test_direct_sender_is_disabled_by_default(monkeypatch):
    monkeypatch.delenv("HERMES_DIRECT_SEND_ENABLED", raising=False)
    result = asyncio.run(send_weixin_direct(extra={}, token=None, chat_id="test", message="test"))
    assert result["ok"] is False
    assert result["error_category"] == "direct_send_disabled"


def test_canonical_id_dependency_cooldown_and_fresh_token():
    async def run():
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "queue.db"; db = sqlite3.connect(path); db.executescript(SCHEMA); db.close()
            cfg = config(path); store = OutboundStore(cfg); store.context.record_inbound("weixin:test", "old-token")
            add(path, "text", {"kind": "text", "text": "hello"})
            add(path, "image", {"kind": "media", "path": "/tmp/image.png"}, depends="text")
            store.context.record_inbound("weixin:test", "newest-token")
            adapter = Adapter(); adapter._outbound_store = store; scheduler = OutboundScheduler(adapter, cfg)
            await scheduler._process(store.candidate())
            await scheduler._process(store.candidate())
            assert adapter.calls == [("text", "test", "hello", "newest-token")]
            db = sqlite3.connect(path); row = db.execute("SELECT status, conversation_id FROM outbound_messages WHERE message_id='text'").fetchone(); assert row == ("sent", "test"); db.execute("UPDATE conversation_send_state SET next_allowed_at=0"); db.commit(); db.close()
            await scheduler._process(store.candidate())
            await scheduler._process(store.candidate())
            assert adapter.calls[-1][:3] == ("image", "test", "/tmp/image.png")
    asyncio.run(run())


def test_timeout_is_unknown_and_not_requeued():
    async def run():
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "queue.db"; db = sqlite3.connect(path); db.executescript(SCHEMA); db.close()
            cfg = config(path); store = OutboundStore(cfg); store.context.record_inbound("test", "token"); add(path, "report", {"kind": "text", "text": "hello"})
            adapter = Adapter(); adapter._outbound_store = store; adapter.failure = "timed out"; scheduler = OutboundScheduler(adapter, cfg); await scheduler._process(store.candidate()); await scheduler._process(store.candidate())
            db = sqlite3.connect(path); assert db.execute("SELECT status, delivery_unknown_at FROM outbound_messages WHERE message_id='report'").fetchone()[0] == "delivery_unknown"; db.close()
    asyncio.run(run())


def test_prepare_failure_waits_for_new_context_then_retries():
    async def run():
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "queue.db"; db = sqlite3.connect(path); db.executescript(SCHEMA); db.close()
            cfg = config(path); store = OutboundStore(cfg); store.context.record_inbound("test", "token-3"); add(path, "report", {"kind": "text", "text": "hello"})
            adapter = Adapter(); adapter._outbound_store = store; adapter.failure = "iLink sendmessage error: ret=-2 errcode=None errmsg=prepare failed"; scheduler = OutboundScheduler(adapter, cfg)
            await scheduler._process(store.candidate()); await scheduler._process(store.candidate())
            db = sqlite3.connect(path); assert db.execute("SELECT status,defer_reason,attempt_context_generation,required_context_generation FROM outbound_messages WHERE message_id='report'").fetchone() == ("deferred", "waiting_for_context", 1, 2); db.close()
            assert store.candidate() is None
            store.context.record_inbound("test", "token-4")
            db = sqlite3.connect(path); assert db.execute("SELECT status,defer_reason FROM outbound_messages WHERE message_id='report'").fetchone() == ("deferred", "waiting_for_context"); db.close()
            assert store.context.has_newer_generation("test", 1)
            assert store.candidate() is not None
            await scheduler._process(store.candidate()); await scheduler._process(store.candidate())
            db = sqlite3.connect(path); assert db.execute("SELECT status,last_error_code FROM outbound_messages WHERE message_id='report'").fetchone() == ("retry_wait", "channel_prepare_failed"); db.close()
    asyncio.run(run())


def test_invalid_context_token_waits_for_a_new_generation():
    async def run():
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "queue.db"; db = sqlite3.connect(path); db.executescript(SCHEMA); db.close()
            cfg = config(path); store = OutboundStore(cfg); store.context.record_inbound("test", "token-1"); add(path, "report", {"kind": "text", "text": "hello"})
            adapter = Adapter(); adapter._outbound_store = store; adapter.failure = "context_token expired"; scheduler = OutboundScheduler(adapter, cfg)
            await scheduler._process(store.candidate()); await scheduler._process(store.candidate())
            db = sqlite3.connect(path); assert db.execute("SELECT status,defer_reason,required_context_generation FROM outbound_messages WHERE message_id='report'").fetchone() == ("deferred", "waiting_for_context", 2); db.close()
            assert store.candidate() is None
            store.context.record_inbound("test", "token-2")
            await scheduler._process(store.candidate()); await scheduler._process(store.candidate())
            db = sqlite3.connect(path); assert db.execute("SELECT status,defer_reason,required_context_generation FROM outbound_messages WHERE message_id='report'").fetchone() == ("deferred", "waiting_for_context", 3); db.close()
            assert store.candidate() is None
    asyncio.run(run())


def test_terminal_parent_cancels_media_dependency_without_polling():
    async def run():
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "queue.db"; db = sqlite3.connect(path); db.executescript(SCHEMA); db.close()
            cfg = config(path); store = OutboundStore(cfg); store.context.record_inbound("test", "token"); add(path, "text", {"kind": "text", "text": "hello"}); add(path, "image", {"kind": "media", "path": "/tmp/image.png"}, depends="text")
            db = sqlite3.connect(path); db.execute("UPDATE outbound_messages SET status='failed' WHERE message_id='text'"); db.commit(); db.close()
            adapter = Adapter(); adapter._outbound_store = store; scheduler = OutboundScheduler(adapter, cfg)
            await scheduler._process(store.candidate())
            db = sqlite3.connect(path); assert db.execute("SELECT status,last_error_code FROM outbound_messages WHERE message_id='image'").fetchone() == ("cancelled", "dependency_failed"); db.close()
    asyncio.run(run())


def test_prepare_failed_classification_requires_explicit_ilink_response():
    assert classify_send_error(RuntimeError("prepare failed")) == "unknown_error"
    assert classify_send_error(RuntimeError("iLink sendmessage error: ret=-2 errcode=None errmsg=prepare failed")) == "prepare_failed"


def test_token_refresh_while_waiting_for_send_gate_uses_new_generation():
    async def run():
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "queue.db"; db = sqlite3.connect(path); db.executescript(SCHEMA); db.close()
            cfg = config(path); store = OutboundStore(cfg); store.context.record_inbound("test", "old-token"); add(path, "report", {"kind": "text", "text": "hello"})
            adapter = Adapter(); adapter._outbound_store = store; await adapter.gate.acquire(); scheduler = OutboundScheduler(adapter, cfg)
            await scheduler._process(store.candidate())  # preflight
            task = asyncio.create_task(scheduler._process(store.candidate()))
            await asyncio.sleep(0)
            store.context.record_inbound("test", "new-token")
            adapter.gate.release(); await task
            assert adapter.calls == [("text", "test", "hello", "new-token")]
            db = sqlite3.connect(path); assert db.execute("SELECT attempt_context_generation FROM outbound_messages WHERE message_id='report'").fetchone()[0] == 2; db.close()
    asyncio.run(run())


def test_required_context_generation_cannot_claim_early():
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "queue.db"; db = sqlite3.connect(path); db.executescript(SCHEMA); db.close()
        cfg = config(path); store = OutboundStore(cfg); store.context.record_inbound("test", "token-1"); store.context.record_inbound("test", "token-2"); add(path, "report", {"kind": "text", "text": "hello"})
        db = sqlite3.connect(path); db.execute("UPDATE outbound_messages SET required_context_generation=3 WHERE message_id='report'"); db.commit(); db.close()
        message = {"message_id": "report", "conversation_id": "test"}; assert store.candidate() is None; assert not store.claim(message)
        store.context.record_inbound("test", "token-3"); message = store.candidate(); assert message is not None; assert store.claim(message)
