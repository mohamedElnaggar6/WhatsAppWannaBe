from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import sqlite3
import threading
import time
from typing import Any

from server.protocol import ChatMessage


DEFAULT_DB_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "data",
    "fel_khabatha.db",
)

PBKDF2_ITERATIONS = 120_000


def _hash_password(password: str, salt_hex: str | None = None) -> tuple[str, str]:
    """Generate a random salt (if not supplied) and return (salt_hex, hash_hex)."""
    if salt_hex is None:
        salt_bytes = secrets.token_bytes(16)
        salt_hex = salt_bytes.hex()
    else:
        salt_bytes = bytes.fromhex(salt_hex)

    digest = hashlib.pbkdf2_hmac(
        "sha256",
        password.encode("utf-8"),
        salt_bytes,
        PBKDF2_ITERATIONS,
    )
    return salt_hex, digest.hex()


def _verify_password(password: str, salt_hex: str, expected_hash_hex: str) -> bool:
    _, candidate_hash_hex = _hash_password(password, salt_hex=salt_hex)
    return hmac.compare_digest(candidate_hash_hex, expected_hash_hex)


class PersistentStore:
    """
    Thread-safe SQLite backing store for user accounts (salted PBKDF2 password
    hashes), persisted direct/group message history, and durable offline queues.
    """

    def __init__(self, db_path: str = DEFAULT_DB_PATH) -> None:
        self.db_path = db_path
        parent_dir = os.path.dirname(os.path.abspath(self.db_path))
        if parent_dir:
            os.makedirs(parent_dir, exist_ok=True)

        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL;")
            cur.execute("PRAGMA synchronous=NORMAL;")

            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    username TEXT PRIMARY KEY,
                    salt_hex TEXT NOT NULL,
                    password_hash_hex TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                """
            )

            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    msg_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    sender TEXT NOT NULL,
                    recipient TEXT,
                    group_id TEXT,
                    payload TEXT NOT NULL,
                    proto TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    UNIQUE(msg_id, kind, recipient, group_id)
                );
                """
            )

            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS offline_queue (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    recipient TEXT NOT NULL,
                    msg_id TEXT NOT NULL,
                    msg_json TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    UNIQUE(recipient, msg_id)
                );
                """
            )

            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS group_members (
                    group_id TEXT NOT NULL,
                    username TEXT NOT NULL,
                    PRIMARY KEY (group_id, username)
                );
                """
            )

            self._conn.commit()

    def user_exists(self, username: str) -> bool:
        uname = username.strip().lower()
        if not uname:
            return False
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM users WHERE username = ?;",
                (uname,),
            ).fetchone()
            return row is not None

    def register_user(self, username: str, password: str) -> tuple[bool, str]:
        """
        Register a new user with a salted PBKDF2-HMAC-SHA256 password hash.
        Returns `(True, "Registered")` or `(False, reason)`.
        """
        uname = username.strip().lower()
        if not uname or not password:
            return False, "Username and password are required."

        salt_hex, hash_hex = _hash_password(password)
        now = time.time()

        with self._lock:
            existing = self._conn.execute(
                "SELECT 1 FROM users WHERE username = ?;",
                (uname,),
            ).fetchone()
            if existing is not None:
                return False, f"Username '{uname}' is already registered."

            self._conn.execute(
                """
                INSERT INTO users (username, salt_hex, password_hash_hex, created_at)
                VALUES (?, ?, ?, ?);
                """,
                (uname, salt_hex, hash_hex, now),
            )
            self._conn.commit()
        return True, f"User '{uname}' registered."

    def authenticate_user(self, username: str, password: str | None) -> tuple[bool, str]:
        """
        Verify credentials for `username`.
        - If `username` is registered in SQLite: requires a matching `password`.
        - If `username` is not yet registered and `password` is provided: registers
          them seamlessly so first-time logins with a password work immediately.
        - If `username` is not yet registered and `password` is empty/None: allows
          quick demo login without creating a credential record.
        """
        uname = username.strip().lower()
        if not uname:
            return False, "Username is required."

        with self._lock:
            row = self._conn.execute(
                "SELECT salt_hex, password_hash_hex FROM users WHERE username = ?;",
                (uname,),
            ).fetchone()

        if row is not None:
            if not password or not _verify_password(password, row["salt_hex"], row["password_hash_hex"]):
                return False, "Invalid username or password."
            return True, "Authenticated."

        if password:
            return False, f"User '{uname}' is not registered. Use /register {uname} <password> first."

        return True, "Session started."

    def add_group_member(self, group_id: str, username: str) -> None:
        gid = group_id.strip().lower()
        uname = username.strip().lower()
        if not gid or not uname:
            return
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO group_members (group_id, username) VALUES (?, ?);",
                (gid, uname),
            )
            self._conn.commit()

    def load_all_groups(self) -> dict[str, set[str]]:
        groups: dict[str, set[str]] = {}
        with self._lock:
            rows = self._conn.execute("SELECT group_id, username FROM group_members;").fetchall()
        for r in rows:
            groups.setdefault(r["group_id"], set()).add(r["username"])
        return groups

    def record_message(self, msg: ChatMessage, effective_recipient: str | None = None) -> None:
        """Persist a direct (`msg`) or group (`grp_msg`) message idempotently."""
        kind = "group" if msg.msg_type == "grp_msg" else "dm"
        recip = (effective_recipient or msg.recipient or "").strip().lower() or None
        gid = (msg.group_id or "").strip().lower() or None
        now = time.time()

        with self._lock:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO messages
                    (msg_id, kind, sender, recipient, group_id, payload, proto, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    msg.msg_id,
                    kind,
                    msg.sender.strip().lower(),
                    recip,
                    gid,
                    msg.payload,
                    msg.proto,
                    now,
                ),
            )
            self._conn.commit()

    def get_history_for_user(self, username: str, limit: int = 200) -> list[dict[str, Any]]:
        """
        Return chronological message history involving `username` (either sent by
        them, addressed to them directly, or in a group they belong to) so a
        second device or post-restart session can restore full history.
        """
        uname = username.strip().lower()
        if not uname:
            return []

        with self._lock:
            group_rows = self._conn.execute(
                "SELECT group_id FROM group_members WHERE username = ?;",
                (uname,),
            ).fetchall()
            user_groups = [r["group_id"] for r in group_rows]

            if user_groups:
                placeholders = ",".join("?" for _ in user_groups)
                query = f"""
                    SELECT msg_id, kind, sender, recipient, group_id, payload, proto, created_at
                    FROM messages
                    WHERE sender = ?
                       OR recipient = ?
                       OR (kind = 'group' AND group_id IN ({placeholders}))
                    ORDER BY id ASC
                    LIMIT ?;
                """
                params: list[Any] = [uname, uname, *user_groups, limit]
            else:
                query = """
                    SELECT msg_id, kind, sender, recipient, group_id, payload, proto, created_at
                    FROM messages
                    WHERE sender = ? OR recipient = ?
                    ORDER BY id ASC
                    LIMIT ?;
                """
                params = [uname, uname, limit]

            rows = self._conn.execute(query, params).fetchall()

        history: list[dict[str, Any]] = []
        for r in rows:
            is_group = r["kind"] == "group" and bool(r["group_id"])
            history.append(
                {
                    "type": "grp_msg" if is_group else "msg",
                    "id": r["msg_id"],
                    "from": r["sender"],
                    "to": r["recipient"],
                    "group": r["group_id"],
                    "text": r["payload"],
                    "proto": r["proto"],
                    "history": True,
                }
            )
        return history

    def enqueue_offline(self, recipient: str, msg: ChatMessage) -> bool:
        """Persist an undelivered message for `recipient` in SQLite."""
        target = recipient.strip().lower()
        if not target:
            return False

        serialized = json.dumps(
            {
                "proto": msg.proto,
                "msg_type": msg.msg_type,
                "sender": msg.sender,
                "recipient": target,
                "group_id": msg.group_id,
                "payload": msg.payload,
                "msg_id": msg.msg_id,
            },
            ensure_ascii=False,
        )
        now = time.time()

        with self._lock:
            cur = self._conn.execute(
                """
                INSERT OR IGNORE INTO offline_queue (recipient, msg_id, msg_json, created_at)
                VALUES (?, ?, ?, ?);
                """,
                (target, msg.msg_id, serialized, now),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def pop_offline_queue(self, recipient: str) -> list[ChatMessage]:
        """Atomically read and remove queued messages for `recipient`."""
        target = recipient.strip().lower()
        if not target:
            return []

        with self._lock:
            rows = self._conn.execute(
                """
                SELECT id, msg_json
                FROM offline_queue
                WHERE recipient = ?
                ORDER BY id ASC;
                """,
                (target,),
            ).fetchall()
            if not rows:
                return []

            ids = [r["id"] for r in rows]
            placeholders = ",".join("?" for _ in ids)
            self._conn.execute(
                f"DELETE FROM offline_queue WHERE id IN ({placeholders});",
                ids,
            )
            self._conn.commit()

        messages: list[ChatMessage] = []
        for r in rows:
            try:
                obj = json.loads(r["msg_json"])
                messages.append(
                    ChatMessage(
                        proto=obj.get("proto", "json"),
                        msg_type=obj.get("msg_type", "msg"),
                        sender=obj.get("sender", ""),
                        recipient=obj.get("recipient", target),
                        payload=obj.get("payload", ""),
                        msg_id=obj.get("msg_id"),
                        group_id=obj.get("group_id"),
                    )
                )
            except (json.JSONDecodeError, TypeError):
                continue
        return messages

    def restore_offline_queue(self, recipient: str, messages: list[ChatMessage]) -> None:
        """Re-queue messages if a flush attempt failed mid-way."""
        for m in messages:
            self.enqueue_offline(recipient, m)

    def count_queued_messages(self) -> int:
        with self._lock:
            row = self._conn.execute("SELECT COUNT(*) AS cnt FROM offline_queue;").fetchone()
            return int(row["cnt"]) if row else 0

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except sqlite3.Error:
                pass