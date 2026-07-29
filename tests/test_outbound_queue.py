"""Durable Weixin outbound scheduler tests; no network or iLink calls."""
import asyncio
import json
import os
import sqlite3
import tempfile
import time
from pathlib import Path

from gateway.outbound_queue import OutboundConfig, OutboundScheduler, OutboundStore
from gateway.platforms.weixin import send_weixin_direct


SCHEMA = """
CREATE TABLE hermes_schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at INTEGER NOT NULL);
INSERT INTO hermes_schema_migrations VALUES (4, 'canonicalize_weixin_ids.sql', 1);
CREATE TABLE outbound_messages (id INTEGER PRIMARY KEY, message_id TEXT UNIQUE NOT NULL, conversation_id TEXT NOT NULL, message_type TEXT NOT NULL, source TEXT NOT NULL, priority INTEGER NOT NULL, payload_json TEXT NOT NULL, depends_on_message_id TEXT, status TEXT NOT NULL, not_before INTEGER NOT NULL, expires_at INTEGER, attempt_count INTEGER NOT NULL DEFAULT 0, claimed_by TEXT, claimed_at INTEGER, lease_expires_at INTEGER, sent_at INTEGER, last_attempt_at INTEGER, delivery_unknown_at INTEGER, last_error_code TEXT, last_error_message TEXT, error_category TEXT, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL);
CREATE TABLE conversation_send_state (conversation_id TEXT PRIMARY KEY, latest_context_token TEXT, context_token_updated_at INTEGER, last_sent_at INTEGER, next_allowed_at INTEGER, last_user_activity_at INTEGER, pending_chat_count INTEGER NOT NULL DEFAULT 0, in_flight_message_id TEXT, lease_owner TEXT, lease_expires_at INTEGER, updated_at INTEGER NOT NULL);
"""


class Tokens:
    def __init__(self): self.value = "fresh-token"
    def get(self, _account, _conversation): return self.value


class Result:
    def __init__(self, success=True, error=None): self.success, self.error = success, error


class Adapter:
    _account_id = "account"
    def __init__(self): self._token_store = Tokens(); self.calls = []; self.failure = None
    async def send(self, chat, text): self.calls.append(("text", chat, text, self._token_store.value)); return Result(not self.failure, self.failure)
    async def send_image_file(self, chat, image): self.calls.append(("image", chat, image, self._token_store.value)); return Result(not self.failure, self.failure)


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
            cfg = config(path); store = OutboundStore(cfg); store.record_inbound("weixin:test", "old-token")
            add(path, "text", {"kind": "text", "text": "hello"})
            add(path, "image", {"kind": "media", "path": "/tmp/image.png"}, depends="text")
            adapter = Adapter(); adapter._token_store.value = "newest-token"; scheduler = OutboundScheduler(adapter, cfg)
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
            cfg = config(path); store = OutboundStore(cfg); store.record_inbound("test", "token"); add(path, "report", {"kind": "text", "text": "hello"})
            adapter = Adapter(); adapter.failure = "timed out"; scheduler = OutboundScheduler(adapter, cfg); await scheduler._process(store.candidate()); await scheduler._process(store.candidate())
            db = sqlite3.connect(path); assert db.execute("SELECT status, delivery_unknown_at FROM outbound_messages WHERE message_id='report'").fetchone()[0] == "delivery_unknown"; db.close()
    asyncio.run(run())
