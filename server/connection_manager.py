from collections import deque
import socket
import threading
import time
from server.protocol import ChatMessage, encodeMessage


class ConnectionManager:
    """
    Thread-safe registry of active client connections, protocol preferences,
    offline message queues, msg_id deduplication, and live server metrics.

    Why this exists:
    Each connected client runs on its own thread. Without synchronization (a Lock),
    concurrent threads modifying `_clients`, `_protos`, or `_offline_queues`
    would cause race conditions, lost offline messages, or corrupt counts.
    """

    def __init__(self) -> None:
        # Protects all shared attributes below against concurrent thread access
        self._lock = threading.Lock()

        # Maps a client identifier ("ip:port" before login, or normalized username after login)
        # to its open TCP socket object
        self._clients: dict[str, socket.socket] = {}

        # [ADDED] Maps logged-in username -> preferred wire protocol ("pipe" or "json")
        # so the server can translate messages automatically when sender and recipient differ
        self._protos: dict[str, str] = {}

        # [ADDED] Maps offline username -> ordered queue of pending ChatMessage objects
        self._offline_queues: dict[str, deque[ChatMessage]] = {}

        # [ADDED] Maps username -> set of processed/queued msg_ids for deduplication
        self._seen_msg_ids: dict[str, set[str]] = {}

        # Tracks total messages routed/queued/deduplicated since server startup
        self._messages_relayed: int = 0
        self._messages_queued: int = 0
        self._duplicates_dropped: int = 0

        # Records server start time using monotonic clock (unaffected by system clock changes)
        self._start_time: float = time.monotonic()

    def _close_socket_safely(self, conn: socket.socket) -> None:
        """Shut down and close a socket without raising if already closed."""
        try:
            # shutdown() wakes up any blocking recv/send on this socket on some OSes
            conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            conn.close()
        except OSError:
            pass

    def add_client(self, client_id: str, conn: socket.socket) -> None:
        """
        Register an active client socket under `client_id`.
        If `client_id` already had an old socket, close the stale socket cleanly
        so file descriptors are not leaked.
        """
        stale_conn: socket.socket | None = None
        with self._lock:
            existing = self._clients.get(client_id)
            if existing is not None and existing is not conn:
                stale_conn = existing
            self._clients[client_id] = conn

        # Close stale socket outside the lock so OS I/O never stalls other threads
        if stale_conn is not None:
            self._close_socket_safely(stale_conn)

    def bind_user(self, old_id: str, new_id: str, conn: socket.socket, proto: str) -> str:
        """
        [ADDED] Atomically swap the temporary "ip:port" key for the authenticated username,
        record the client's protocol ("pipe" or "json"), and flush any offline messages.
        """
        normalized_user = new_id.strip().lower()
        normalized_proto = proto.strip().lower()
        stale_conn: socket.socket | None = None
        pending_messages: list[ChatMessage] = []

        with self._lock:
            # Remove the temporary "ip:port" entry if it still points to this socket
            if old_id != normalized_user and self._clients.get(old_id) is conn:
                self._clients.pop(old_id, None)

            # If this user already had a previous open socket, replace and close it cleanly
            existing = self._clients.get(normalized_user)
            if existing is not None and existing is not conn:
                stale_conn = existing

            self._clients[normalized_user] = conn
            self._protos[normalized_user] = normalized_proto

            # Drain any offline messages queued while this user was disconnected
            queue = self._offline_queues.pop(normalized_user, None)
            if queue:
                pending_messages = list(queue)

        if stale_conn is not None:
            self._close_socket_safely(stale_conn)

        # Deliver queued offline messages outside the lock, translated to `normalized_proto`
        for idx, queued_msg in enumerate(pending_messages):
            try:
                wire_bytes = encodeMessage(queued_msg, target_proto=normalized_proto)
                conn.sendall(wire_bytes)
                self.increment_messages_relayed(1)
            except OSError:
                # If connection drops mid-flush, put undelivered messages back at the front
                remaining = pending_messages[idx:]
                with self._lock:
                    q = self._offline_queues.setdefault(normalized_user, deque())
                    q.extendleft(reversed(remaining))
                break

        return normalized_user

    def remove_client(self, client_id: str, expected_conn: socket.socket | None = None) -> None:
        """
        Remove a disconnected client and close its socket safely.
        [MODIFIED] If `expected_conn` is provided, only remove if `_clients[client_id]`
        still matches that exact socket—preventing a dying old socket from deleting
        a newer reconnect session under the same username.
        """
        conn_to_close: socket.socket | None = None
        with self._lock:
            current = self._clients.get(client_id)
            if current is None:
                return
            if expected_conn is not None and current is not expected_conn:
                return

            conn_to_close = self._clients.pop(client_id, None)
            self._protos.pop(client_id, None)

        if conn_to_close is not None:
            self._close_socket_safely(conn_to_close)

    def get_client_socket(self, client_id: str) -> socket.socket | None:
        """Return the socket for `client_id` if currently connected, else None."""
        with self._lock:
            return self._clients.get(client_id.strip().lower())

    def get_client_target(self, client_id: str) -> tuple[socket.socket | None, str | None]:
        """[ADDED] Return (socket, protocol) for `client_id`, or (None, None) if offline."""
        key = client_id.strip().lower()
        with self._lock:
            return self._clients.get(key), self._protos.get(key)

    def queue_offline_message(self, msg: ChatMessage) -> bool:
        """
        [ADDED] Queue a message for an offline recipient if its msg_id hasn't been seen.
        Returns True if queued, or False if dropped as a duplicate retry.
        """
        if not msg.recipient:
            return False

        recipient = msg.recipient.strip().lower()
        with self._lock:
            seen = self._seen_msg_ids.setdefault(recipient, set())
            if msg.msg_id in seen:
                self._duplicates_dropped += 1
                return False

            seen.add(msg.msg_id)
            self._offline_queues.setdefault(recipient, deque()).append(msg)
            self._messages_queued += 1
            return True

    def mark_message_seen(self, recipient: str, msg_id: str) -> bool:
        """
        [ADDED] Record `msg_id` as processed for `recipient` to deduplicate live retries.
        Returns True if new, or False if already seen.
        """
        key = recipient.strip().lower()
        with self._lock:
            seen = self._seen_msg_ids.setdefault(key, set())
            if msg_id in seen:
                self._duplicates_dropped += 1
                return False
            seen.add(msg_id)
            return True

    def list_clients(self) -> list[str]:
        """Return a snapshot list of currently connected client IDs."""
        with self._lock:
            return list(self._clients.keys())

    def increment_messages_relayed(self, count: int = 1) -> None:
        """Safely increment the relayed-message counter."""
        with self._lock:
            self._messages_relayed += count

    def get_metrics(self) -> dict[str, int | float]:
        """
        Return live server metrics:
        - active_connections: current number of connected clients
        - messages_relayed: total messages delivered
        - messages_queued: total messages stored while recipient was offline
        - duplicates_dropped: duplicate msg_ids filtered out
        - messages_per_sec: average throughput since server startup
        """
        with self._lock:
            active_count = len(self._clients)
            relayed = self._messages_relayed
            elapsed = max(time.monotonic() - self._start_time, 1e-6)
            throughput = round(relayed / elapsed, 2)
            return {
                "active_connections": active_count,
                "messages_relayed": relayed,
                "messages_queued": self._messages_queued,
                "duplicates_dropped": self._duplicates_dropped,
                "messages_per_sec": throughput,
            }