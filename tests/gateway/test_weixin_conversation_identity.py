import sqlite3
import tempfile
import unittest
from pathlib import Path

from gateway.conversation_identity import canonical_conversation_id
from gateway.outbound_queue import OutboundConfig, OutboundStore

SCHEMA = """
CREATE TABLE conversation_send_state (conversation_id TEXT PRIMARY KEY, latest_context_token TEXT, context_generation INTEGER NOT NULL DEFAULT 0, context_token_updated_at INTEGER, last_sent_at INTEGER, next_allowed_at INTEGER, last_user_activity_at INTEGER, pending_chat_count INTEGER NOT NULL DEFAULT 0, in_flight_message_id TEXT, lease_owner TEXT, lease_expires_at INTEGER, updated_at INTEGER NOT NULL);
CREATE TABLE outbound_messages (id INTEGER PRIMARY KEY, message_id TEXT UNIQUE NOT NULL, conversation_id TEXT NOT NULL, message_type TEXT NOT NULL, source TEXT NOT NULL, priority INTEGER NOT NULL, payload_json TEXT NOT NULL, depends_on_message_id TEXT, status TEXT NOT NULL, not_before INTEGER NOT NULL, expires_at INTEGER, attempt_count INTEGER NOT NULL DEFAULT 0, claimed_by TEXT, claimed_at INTEGER, lease_expires_at INTEGER, sent_at INTEGER, last_attempt_at INTEGER, delivery_unknown_at INTEGER, last_error_code TEXT, last_error_message TEXT, error_category TEXT, defer_reason TEXT, attempt_context_generation INTEGER, required_context_generation INTEGER, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL);
"""


class WeixinConversationIdentityTests(unittest.TestCase):
    def test_canonical_identity_contract(self):
        for value in ("weixin:abc", "abc", " weixin:abc "):
            self.assertEqual(canonical_conversation_id(channel="weixin", conversation_id=value), "abc")
        self.assertEqual(canonical_conversation_id(channel="telegram", conversation_id="weixin:abc"), "weixin:abc")
        with self.assertRaises(ValueError):
            canonical_conversation_id(channel="weixin", conversation_id="weixin: ")

    def test_prefixed_route_enqueues_bare_database_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "queue.sqlite"
            db = sqlite3.connect(db_path); db.executescript(SCHEMA)
            db.execute("INSERT INTO conversation_send_state (conversation_id, latest_context_token, context_generation, pending_chat_count, updated_at) VALUES ('test-id', 'token', 1, 0, 1)")
            db.commit(); db.close()
            store = OutboundStore(OutboundConfig(db_path, 1000, 0, 0, 1000, 100))
            accepted, message_ids = store.enqueue_cli_message(route_target="weixin:test-id", text="report")
            self.assertTrue(accepted); self.assertEqual(len(message_ids), 1)
            db = sqlite3.connect(db_path)
            self.assertEqual(db.execute("SELECT conversation_id FROM outbound_messages").fetchone()[0], "test-id")
            message = store.candidate()
            self.assertTrue(store.automatic_ready(message)[0])
            self.assertTrue(store.claim(message))

    def test_missing_state_is_not_accepted_or_enqueued(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "queue.sqlite"
            db = sqlite3.connect(db_path); db.executescript(SCHEMA); db.close()
            store = OutboundStore(OutboundConfig(db_path, 1000, 0, 0, 1000, 100))
            accepted, ids = store.enqueue_cli_message(route_target="weixin:test-id", text="report")
            self.assertFalse(accepted); self.assertEqual(ids, [])
            db = sqlite3.connect(db_path)
            self.assertEqual(db.execute("SELECT count(*) FROM outbound_messages").fetchone()[0], 0)

    def test_delivery_status_is_redacted_and_maps_terminal_states(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "queue.sqlite"
            db = sqlite3.connect(db_path); db.executescript(SCHEMA)
            db.execute("""INSERT INTO outbound_messages
                (message_id, conversation_id, message_type, source, priority,
                 payload_json, status, not_before, attempt_count, created_at,
                 claimed_at, sent_at, updated_at)
                VALUES ('msg-1', 'test-id', 'scheduled_report_text',
                 'scheduled_report', 20, '{}', 'sent', 1, 1, 2, 3, 4, 4)""")
            db.commit(); db.close()
            store = OutboundStore(OutboundConfig(db_path, 1000, 0, 0, 1000, 100))
            status = store.delivery_status("msg-1")
            self.assertEqual(status["status"], "delivered")
            self.assertEqual(status["delivered_at"], "1970-01-01T00:00:00.004Z")
            self.assertNotEqual(status["conversation_id"], "test-id")
            self.assertIsNone(store.delivery_status("missing"))


if __name__ == "__main__":
    unittest.main()
