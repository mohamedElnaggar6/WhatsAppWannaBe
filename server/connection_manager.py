import socket
import threading
import time


class ConnectionManager:
    """
    Thread-safe registry of active client connections and basic server counters.

    Why this exists:
    Each connected client runs on its own thread. Without synchronization (a Lock),
    two threads modifying `_clients` at the same time could cause race conditions
    or inconsistent active-connection counts.
    """

    def __init__(self) -> None:
        # Protects all shared attributes below against concurrent thread access
        self._lock = threading.Lock()

        # Maps a client identifier (e.g., username or "ip:port" before login)
        # to its open TCP socket object
        self._clients: dict[str, socket.socket] = {}

        # Tracks total messages routed since the server started (for live metrics)
        self._messages_relayed: int = 0

        # Records server start time using monotonic clock (unaffected by system clock changes)
        self._start_time: float = time.monotonic()

    def add_client(self, client_id: str, conn: socket.socket) -> None:
        """
        Register an active client socket under `client_id`.
        If `client_id` already had an old socket, close the stale socket cleanly
        so file descriptors are not leaked.
        """
        with self._lock:
            existing = self._clients.get(client_id)
            if existing is not None and existing is not conn:
                try:
                    existing.close()
                except OSError:
                    # Ignore errors if the old socket was already closed by the OS/client
                    pass
            self._clients[client_id] = conn

    def remove_client(self, client_id: str) -> None:
        """
        Remove a disconnected client and close its socket safely.
        Called in `finally` blocks when a client disconnects or errors out,
        ensuring one dead client never crashes or blocks other clients.
        """
        with self._lock:
            conn = self._clients.pop(client_id, None)
            if conn is not None:
                try:
                    # shutdown() wakes up any blocking recv/send on this socket on some OSes
                    conn.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                try:
                    conn.close()
                except OSError:
                    pass

    def get_client_socket(self, client_id: str) -> socket.socket | None:
        """Return the socket for `client_id` if currently connected, else None."""
        with self._lock:
            return self._clients.get(client_id)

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
        - messages_relayed: total messages processed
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
                "messages_per_sec": throughput,
            }