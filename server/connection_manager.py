from __future__ import annotations

import socket
import threading
import time
from typing import Any

from server.protocol import ChatMessage, encodeMessage
from server.storage import DEFAULT_DB_PATH, PersistentStore


class ConnectionManager:
    """
    Thread-safe coordination hub for active client sockets, application-layer
    protocol preferences, SQLite-backed user credentials, persisted group
    memberships, durable per-user offline queues, message deduplication, and
    live telemetry metrics.
    """

    def __init__(self, store: PersistentStore | None = None, db_path: str = DEFAULT_DB_PATH) -> None:
        self._lock = threading.Lock()
        self.store: PersistentStore = store if store is not None else PersistentStore(db_path=db_path)

        # Active TCP sockets keyed by temporary "ip:port" before login, or
        # normalized lowercase username after `bind_user()` completes
        self._clients: dict[str, socket.socket] = {}

        # Logged-in username -> wire protocol ("pipe" or "json") used when
        # translating outgoing frames to that recipient
        self._protos: dict[str, str] = {}

        # Restore persisted group memberships on startup so groups survive restarts
        self._groups: dict[str, set[str]] = self.store.load_all_groups()

        # Recipient username -> set of `msg_id` values already delivered live or
        # enqueued offline, preventing duplicate delivery on client retries
        self._seen_msg_ids: dict[str, set[str]] = {}

        # Lifetime counters for monitoring and evaluation
        self._messages_relayed: int = 0
        self._messages_queued: int = self.store.count_queued_messages()
        self._duplicates_dropped: int = 0

        self._start_time: float = time.monotonic()

    def _close_socket_safely(self, conn: socket.socket) -> None:
        try:
            conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            conn.close()
        except OSError:
            pass

    def add_client(self, client_id: str, conn: socket.socket) -> None:
        stale_conn: socket.socket | None = None
        with self._lock:
            existing = self._clients.get(client_id)
            if existing is not None and existing is not conn:
                stale_conn = existing
            self._clients[client_id] = conn

        if stale_conn is not None:
            self._close_socket_safely(stale_conn)

    def join_group(self, username: str, group_id: str) -> list[str]:
        user = username.strip().lower()
        gid = group_id.strip().lower()
        if not user or not gid:
            return []

        with self._lock:
            members = self._groups.setdefault(gid, set())
            members.add(user)
            snapshot = sorted(members)

        self.store.add_group_member(gid, user)
        return snapshot

    def get_group_members(self, group_id: str) -> list[str]:
        gid = group_id.strip().lower()
        with self._lock:
            return sorted(self._groups.get(gid, set()))

    def record_delivered_message(self, msg: ChatMessage, effective_recipient: str | None = None) -> None:
        self.store.record_message(msg, effective_recipient=effective_recipient)

    def get_user_history(self, username: str, limit: int = 200) -> list[dict[str, Any]]:
        return self.store.get_history_for_user(username, limit=limit)

    def bind_user(self, old_id: str, new_id: str, conn: socket.socket, proto: str) -> str:
        """
        Promote a connection from its temporary `"ip:port"` ID to an authenticated
        username, record its preferred protocol (`"pipe"` or `"json"`), retire
        any superseded socket for the same username, and flush pending SQLite
        offline messages in FIFO order.
        """
        normalized_user = new_id.strip().lower()
        normalized_proto = proto.strip().lower()
        stale_conn: socket.socket | None = None

        with self._lock:
            if old_id != normalized_user and self._clients.get(old_id) is conn:
                self._clients.pop(old_id, None)

            existing = self._clients.get(normalized_user)
            if existing is not None and existing is not conn:
                stale_conn = existing

            self._clients[normalized_user] = conn
            self._protos[normalized_user] = normalized_proto

        if stale_conn is not None:
            self._close_socket_safely(stale_conn)

        pending_messages = self.store.pop_offline_queue(normalized_user)
        if pending_messages:
            with self._lock:
                seen = self._seen_msg_ids.setdefault(normalized_user, set())
                for m in pending_messages:
                    seen.add(m.msg_id)

        for idx, queued_msg in enumerate(pending_messages):
            try:
                wire_bytes = encodeMessage(queued_msg, target_proto=normalized_proto)
                conn.sendall(wire_bytes)
                self.increment_messages_relayed(1)
            except OSError:
                remaining = pending_messages[idx:]
                self.store.restore_offline_queue(normalized_user, remaining)
                break

        return normalized_user

    def remove_client(self, client_id: str, expected_conn: socket.socket | None = None) -> bool:
        conn_to_close: socket.socket | None = None
        with self._lock:
            current = self._clients.get(client_id)
            if current is None:
                return False
            if expected_conn is not None and current is not expected_conn:
                return False

            conn_to_close = self._clients.pop(client_id, None)
            self._protos.pop(client_id, None)

        if conn_to_close is not None:
            self._close_socket_safely(conn_to_close)
        return True

    def get_client_socket(self, client_id: str) -> socket.socket | None:
        with self._lock:
            return self._clients.get(client_id.strip().lower())

    def get_client_target(self, client_id: str) -> tuple[socket.socket | None, str | None]:
        key = client_id.strip().lower()
        with self._lock:
            return self._clients.get(key), self._protos.get(key)

    def _queue_offline_for_recipient(self, recipient: str, msg: ChatMessage) -> bool:
        target = recipient.strip().lower()
        if not target:
            return False

        individual_copy = ChatMessage(
            proto=msg.proto,
            msg_type=msg.msg_type,
            sender=msg.sender,
            recipient=target,
            payload=msg.payload,
            msg_id=msg.msg_id,
            group_id=msg.group_id,
        )

        with self._lock:
            seen = self._seen_msg_ids.setdefault(target, set())
            if individual_copy.msg_id in seen:
                self._duplicates_dropped += 1
                return False
            seen.add(individual_copy.msg_id)

        inserted = self.store.enqueue_offline(target, individual_copy)
        if not inserted:
            with self._lock:
                self._duplicates_dropped += 1
            return False

        self.store.record_message(individual_copy, effective_recipient=target)
        with self._lock:
            self._messages_queued += 1
        return True

    def queue_offline_message(self, msg: ChatMessage) -> bool:
        if not msg.recipient:
            return False
        return self._queue_offline_for_recipient(msg.recipient, msg)

    def mark_message_seen(self, recipient: str, msg_id: str) -> bool:
        key = recipient.strip().lower()
        with self._lock:
            seen = self._seen_msg_ids.setdefault(key, set())
            if msg_id in seen:
                self._duplicates_dropped += 1
                return False
            seen.add(msg_id)
            return True

    def relay_or_queue_group_message(self, msg: ChatMessage, sender_id: str) -> tuple[int, int]:
        sender = sender_id.strip().lower()
        gid = (msg.group_id or "").strip().lower()
        if not gid:
            return 0, 0

        msg.sender = sender
        msg.group_id = gid
        msg.recipient = None

        with self._lock:
            members = self._groups.setdefault(gid, set())
            members.add(sender)
            recipients = [m for m in sorted(members) if m != sender]

        self.store.add_group_member(gid, sender)
        self.store.record_message(msg, effective_recipient=None)

        relayed_count = 0
        queued_count = 0

        for member in recipients:
            target_conn, target_proto = self.get_client_target(member)
            if target_conn is not None:
                if not self.mark_message_seen(member, msg.msg_id):
                    continue

                member_msg = ChatMessage(
                    proto=msg.proto,
                    msg_type="grp_msg",
                    sender=sender,
                    recipient=member,
                    payload=msg.payload,
                    msg_id=msg.msg_id,
                    group_id=gid,
                )
                try:
                    wire_bytes = encodeMessage(member_msg, target_proto=target_proto)
                    target_conn.sendall(wire_bytes)
                    self.increment_messages_relayed(1)
                    relayed_count += 1
                except OSError:
                    if self._queue_offline_for_recipient(member, msg):
                        queued_count += 1
            else:
                if self._queue_offline_for_recipient(member, msg):
                    queued_count += 1

        return relayed_count, queued_count

    def list_clients(self) -> list[str]:
        with self._lock:
            return list(self._clients.keys())

    def increment_messages_relayed(self, count: int = 1) -> None:
        with self._lock:
            self._messages_relayed += count

    def get_metrics(self) -> dict[str, int | float]:
        currently_queued = self.store.count_queued_messages()
        with self._lock:
            active_count = len(self._clients)
            relayed = self._messages_relayed
            elapsed = max(time.monotonic() - self._start_time, 1e-6)
            throughput = round(relayed / elapsed, 2)
            return {
                "active_connections": active_count,
                "messages_relayed": relayed,
                "messages_queued": currently_queued,
                "total_messages_queued": self._messages_queued,
                "duplicates_dropped": self._duplicates_dropped,
                "messages_per_sec": throughput,
            }