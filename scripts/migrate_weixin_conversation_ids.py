#!/usr/bin/env python3
"""Migrate legacy ``weixin:<id>`` SQLite conversation keys safely.

The script is deliberately schema-aware and leaves terminal outbound history
alone.  It has no network behaviour and never prints context tokens or peer
identities.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
from pathlib import Path

PREFIX = "weixin:"
TERMINAL = {"sent", "delivered", "expired", "permanently_failed", "permanent_failed", "cancelled"}


def digest(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()[:12]


def columns(db: sqlite3.Connection, table: str) -> list[str]:
    return [str(row[1]) for row in db.execute(f"PRAGMA table_info({table})")]


def inspect(db: sqlite3.Connection) -> dict:
    return {
        "integrity_check": [row[0] for row in db.execute("PRAGMA integrity_check")],
        "foreign_key_check": [tuple(row) for row in db.execute("PRAGMA foreign_key_check")],
        "conversation_send_state_columns": columns(db, "conversation_send_state"),
        "outbound_messages_columns": columns(db, "outbound_messages"),
        "conversation_send_state_indexes": [tuple(row) for row in db.execute("PRAGMA index_list(conversation_send_state)")],
        "outbound_messages_indexes": [tuple(row) for row in db.execute("PRAGMA index_list(outbound_messages)")],
    }


def authority(state_columns: list[str], old: sqlite3.Row, new: sqlite3.Row) -> str | None:
    """Choose a state only using an explicit monotonic/version timestamp."""
    for name in ("server_sequence", "token_revision", "context_token_updated_at", "updated_at"):
        if name not in state_columns:
            continue
        lhs, rhs = old[name], new[name]
        if lhs is None and rhs is not None:
            return "canonical"
        if rhs is None and lhs is not None:
            return "legacy"
        if lhs is not None and rhs is not None and lhs != rhs:
            return "legacy" if lhs > rhs else "canonical"
    return None


def plan(db: sqlite3.Connection) -> tuple[dict, list[tuple[str, str | None]]]:
    state_columns, outbound_columns = columns(db, "conversation_send_state"), columns(db, "outbound_messages")
    required = {"conversation_id"}
    if not required <= set(state_columns) or not required <= set(outbound_columns):
        raise RuntimeError("both tables must have conversation_id")
    if "status" not in outbound_columns:
        raise RuntimeError("outbound_messages must have status")
    prefixed_states = [row[0] for row in db.execute("SELECT conversation_id FROM conversation_send_state WHERE conversation_id LIKE 'weixin:%'")]
    prefixed_outbound = db.execute("SELECT count(*) FROM outbound_messages WHERE conversation_id LIKE 'weixin:%'").fetchone()[0]
    canonical_states = db.execute("SELECT count(*) FROM conversation_send_state WHERE conversation_id NOT LIKE 'weixin:%'").fetchone()[0]
    groups: list[tuple[str, str | None]] = []
    ambiguous = 0
    for legacy_id in prefixed_states:
        canonical_id = legacy_id[len(PREFIX):]
        old = db.execute("SELECT * FROM conversation_send_state WHERE conversation_id=?", (legacy_id,)).fetchone()
        new = db.execute("SELECT * FROM conversation_send_state WHERE conversation_id=?", (canonical_id,)).fetchone()
        chosen = None if new is None else authority(state_columns, old, new)
        if new is not None and chosen is None:
            ambiguous += 1
        groups.append((legacy_id, chosen))
    active_terms = tuple(TERMINAL)
    queued = db.execute(f"SELECT count(*) FROM outbound_messages WHERE conversation_id LIKE 'weixin:%' AND status NOT IN ({','.join('?' for _ in active_terms)})", active_terms).fetchone()[0]
    terminal = db.execute(f"SELECT count(*) FROM outbound_messages WHERE conversation_id LIKE 'weixin:%' AND status IN ({','.join('?' for _ in active_terms)})", active_terms).fetchone()[0]
    return ({
        "prefixed_state_rows": len(prefixed_states), "prefixed_outbound_rows": prefixed_outbound,
        "canonical_state_rows": canonical_states, "duplicate_identity_groups": sum(1 for _, picked in groups if picked),
        "queued_rows_to_update": queued, "terminal_rows_unchanged": terminal,
        "blocked_ambiguous_groups": ambiguous,
    }, groups)


def apply(db: sqlite3.Connection, groups: list[tuple[str, str | None]]) -> None:
    state_columns = columns(db, "conversation_send_state")
    for legacy_id, selected in groups:
        canonical_id = legacy_id[len(PREFIX):]
        old = db.execute("SELECT * FROM conversation_send_state WHERE conversation_id=?", (legacy_id,)).fetchone()
        new = db.execute("SELECT * FROM conversation_send_state WHERE conversation_id=?", (canonical_id,)).fetchone()
        if new is None:
            db.execute("UPDATE conversation_send_state SET conversation_id=? WHERE conversation_id=?", (canonical_id, legacy_id))
        else:
            assert selected in {"legacy", "canonical"}
            if selected == "legacy":
                assignments = [name for name in state_columns if name != "conversation_id"]
                db.execute(f"UPDATE conversation_send_state SET {','.join(f'{name}=?' for name in assignments)} WHERE conversation_id=?",
                           tuple(old[name] for name in assignments) + (canonical_id,))
            db.execute("DELETE FROM conversation_send_state WHERE conversation_id=?", (legacy_id,))
    placeholders = ",".join("?" for _ in TERMINAL)
    db.execute(f"UPDATE outbound_messages SET conversation_id=substr(conversation_id, ?) WHERE conversation_id LIKE 'weixin:%' AND status NOT IN ({placeholders})", (len(PREFIX) + 1, *TERMINAL))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--database", required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--apply", action="store_true")
    parser.add_argument("--backup")
    parser.add_argument("--report", required=True)
    args = parser.parse_args()
    db_path, report_path = Path(args.database), Path(args.report)
    if args.apply and not args.backup:
        raise SystemExit("--backup is required with --apply")
    db = sqlite3.connect(db_path, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA busy_timeout=5000")
    before = inspect(db)
    summary, groups = plan(db)
    summary["schema"] = before
    summary["ambiguous_group_hashes"] = [digest(legacy) for legacy, choice in groups if choice is None and db.execute("SELECT 1 FROM conversation_send_state WHERE conversation_id=?", (legacy[len(PREFIX):],)).fetchone()]
    if args.apply:
        if summary["blocked_ambiguous_groups"]:
            raise SystemExit("refusing --apply: ambiguous state groups require an explicit manual decision")
        backup = Path(args.backup)
        backup.parent.mkdir(parents=True, exist_ok=True)
        # SQLite's backup API includes live WAL pages; copying only the main
        # file could otherwise produce an incomplete recovery point.
        backup_db = sqlite3.connect(backup)
        try:
            db.backup(backup_db)
        finally:
            backup_db.close()
        db.execute("BEGIN IMMEDIATE")
        try:
            apply(db, groups)
            db.execute("COMMIT")
        except Exception:
            db.execute("ROLLBACK")
            raise
        after = inspect(db)
        if after["integrity_check"] != ["ok"] or after["foreign_key_check"]:
            raise RuntimeError("post-migration SQLite integrity check failed")
        summary["applied"] = True
        summary["post_schema"] = after
    else:
        summary["applied"] = False
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({key: summary[key] for key in ("prefixed_state_rows", "prefixed_outbound_rows", "canonical_state_rows", "duplicate_identity_groups", "queued_rows_to_update", "terminal_rows_unchanged", "blocked_ambiguous_groups", "applied")}))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"migrate_weixin_conversation_ids: {exc}", file=sys.stderr)
        raise SystemExit(1)
