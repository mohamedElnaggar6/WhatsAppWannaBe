from collections import deque
import socket
import threading
import time
from server.protocol import (
    ChatMessage,
    FrameBuffer,
    ProtocolError,
    decodeMessage,
    encodeMessage,
)

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 5000
RECV_BUFFER_SIZE = 4096

# Heartbeat and reconnect tuning constants so airplane-mode drops are detected
# within seconds and restored automatically without user intervention.
HEARTBEAT_INTERVAL = 2.0   # Send a transport-level PING every 2 seconds
SOCKET_READ_TIMEOUT = 4.5  # Treat link as dead if no data/PONG arrives within 4.5s
RECONNECT_DELAY = 1.5      # Retry connecting every 1.5 seconds while offline


class ChatClient:
    """
    Stateful TCP chat client supporting dual protocols ('pipe' or 'json'),
    framed stream reception, transport-level PING/PONG heartbeat detection,
    automatic background reconnection after airplane mode, client-side msg_id
    deduplication, and per-peer chat history.
    """

    def __init__(self, host: str, port: int, username: str, proto: str) -> None:
        self.host = host
        self.port = port
        self.username = username.strip().lower()
        self.proto = proto.strip().lower()

        self._lock = threading.Lock()
        self._sock: socket.socket | None = None
        self._connected = False
        self._shutdown = False
        # Signaled whenever a socket drops so the supervisor thread wakes immediately
        self._disconnect_event = threading.Event()

        # Tracks seen incoming msg_ids so client-side rendering never duplicates a frame
        self._seen_msg_ids: set[str] = set()
        # Per-conversation chat logs: peer_username -> list of formatted display lines
        self._chat_logs: dict[str, list[str]] = {}
        # Stores the most recent outgoing ChatMessage so `/retry` can test idempotency
        self._last_sent_msg: ChatMessage | None = None
        # FIFO outbox for messages composed while the client is temporarily offline
        self._outbox: deque[ChatMessage] = deque()

    def _mark_disconnected(self, reason: str = "") -> None:
        """
        Safely tear down the active socket and wake `_connection_supervisor`
        so reconnection begins automatically in the background.
        """
        with self._lock:
            was_connected = self._connected
            self._connected = False
            sock = self._sock
            self._sock = None

        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

        if was_connected and not self._shutdown:
            detail = f" ({reason})" if reason else ""
            print(f"\n[Offline] Connection lost{detail}. Reconnecting automatically...")
            self._disconnect_event.set()

    def _send_raw(self, data: bytes) -> None:
        """Send raw framed bytes over the active socket under thread safety."""
        with self._lock:
            if not self._connected or self._sock is None:
                raise OSError("Not connected to server.")
            sock = self._sock
        sock.sendall(data)

    def _send_message(self, msg: ChatMessage) -> None:
        """Encode a ChatMessage into the client's active wire protocol and send it."""
        wire_bytes = encodeMessage(msg, target_proto=self.proto)
        self._send_raw(wire_bytes)

    def _flush_outbox(self) -> None:
        """
        Transmit any outgoing messages queued while the client was offline.
        Preserves original `msg_id` values so server deduplication remains idempotent.
        """
        while True:
            with self._lock:
                if not self._outbox or not self._connected:
                    return
                pending = self._outbox[0]

            try:
                self._send_message(pending)
                with self._lock:
                    if self._outbox and self._outbox[0] is pending:
                        self._outbox.popleft()
                print(f"[Synced] Sent queued message to {pending.recipient} (id={pending.msg_id})")
            except OSError:
                self._mark_disconnected("send failed during outbox flush")
                return

    def _heartbeat_loop(self, sock: socket.socket) -> None:
        """
        Periodically send `PING\\n` frames on `sock`.
        In TCP, enabling airplane mode drops the link silently without sending a FIN;
        sending periodic heartbeats ensures the dead socket triggers an error/timeout
        within seconds instead of hanging indefinitely.
        """
        while not self._shutdown:
            time.sleep(HEARTBEAT_INTERVAL)
            with self._lock:
                # Exit cleanly if this socket was already replaced by a newer connection
                if self._sock is not sock or not self._connected:
                    return
            try:
                sock.sendall(b"PING\n")
            except OSError:
                self._mark_disconnected("heartbeat failed")
                return

    def _receive_loop(self, sock: socket.socket) -> None:
        """
        Continuously read bytes from `sock`, extract '\\n'-delimited frames via
        FrameBuffer, handle `PONG` heartbeats, decode protocol messages, and
        append new incoming messages to `_chat_logs`.
        """
        frame_buf = FrameBuffer()
        try:
            while not self._shutdown:
                data = sock.recv(RECV_BUFFER_SIZE)
                if not data:
                    self._mark_disconnected("server closed connection")
                    return

                try:
                    lines = frame_buf.feed(data)
                except ProtocolError as exc:
                    self._mark_disconnected(f"corrupt stream: {exc}")
                    return

                for line in lines:
                    # Transport-level heartbeat reply from server; keeps read timeout alive
                    if line == "PONG":
                        continue

                    try:
                        msg = decodeMessage(line)
                    except ProtocolError as exc:
                        print(f"\n[Bad Frame] Could not decode server frame ({exc}): {line!r}")
                        continue

                    if msg.msg_type == "msg":
                        with self._lock:
                            # Deduplicate incoming frames by msg_id before storing/printing
                            if msg.msg_id in self._seen_msg_ids:
                                continue
                            self._seen_msg_ids.add(msg.msg_id)
                            entry = f"[{msg.sender} -> {msg.recipient}] ({msg.proto}): {msg.payload}"
                            self._chat_logs.setdefault(msg.sender, []).append(entry)

                        print(f"\n{entry}")
        except TimeoutError:
            # Fired if neither chat traffic nor `PONG` arrived within SOCKET_READ_TIMEOUT
            self._mark_disconnected("network timeout / airplane mode")
        except OSError:
            self._mark_disconnected("socket error")

    def _establish_connection(self) -> bool:
        """
        Attempt a single TCP connect + LOGIN handshake.
        Spawns receiver and heartbeat threads on success, flushes any queued
        outgoing messages, and returns True. Returns False if unreachable.
        """
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(3.0)  # Short connect timeout so offline retries stay responsive
        try:
            sock.connect((self.host, self.port))
            sock.settimeout(SOCKET_READ_TIMEOUT)

            # Authenticate immediately so the server binds this socket and flushes offline messages
            login_msg = ChatMessage(proto=self.proto, msg_type="login", sender=self.username)
            sock.sendall(encodeMessage(login_msg, target_proto=self.proto))

            with self._lock:
                self._sock = sock
                self._connected = True
                self._disconnect_event.clear()

            threading.Thread(
                target=self._receive_loop,
                args=(sock,),
                name=f"ClientRx-{self.username}",
                daemon=True,
            ).start()
            threading.Thread(
                target=self._heartbeat_loop,
                args=(sock,),
                name=f"ClientPing-{self.username}",
                daemon=True,
            ).start()

            print(f"\n[Online] Connected as '{self.username}' using '{self.proto.upper()}'.")
            self._flush_outbox()
            return True
        except OSError:
            try:
                sock.close()
            except OSError:
                pass
            return False

    def _connection_supervisor(self) -> None:
        """
        Background daemon thread that watches `_disconnect_event` and automatically
        reconnects whenever network connectivity returns (e.g., exiting airplane mode).
        """
        while not self._shutdown:
            self._disconnect_event.wait(timeout=1.0)
            if self._shutdown:
                return

            with self._lock:
                already_up = self._connected
            if already_up:
                self._disconnect_event.clear()
                continue

            while not self._shutdown:
                if self._establish_connection():
                    break
                time.sleep(RECONNECT_DELAY)

    def disconnect(self, silent: bool = False) -> None:
        """Permanently shut down the client and stop background reconnect attempts."""
        self._shutdown = True
        self._disconnect_event.set()
        self._mark_disconnected()
        if not silent:
            print("[Disconnected] Connection closed.")

    def print_history(self, peer: str | None = None) -> None:
        """Display stored chat messages for a specific peer or all peers."""
        with self._lock:
            if not self._chat_logs:
                print("[History] No messages yet.")
                return

            if peer:
                key = peer.strip().lower()
                entries = self._chat_logs.get(key, [])
                if not entries:
                    print(f"[History] No messages with '{key}'.")
                    return
                print(f"--- Chat with {key} ---")
                for item in entries:
                    print(f"  {item}")
            else:
                for chat_peer, entries in self._chat_logs.items():
                    print(f"--- Chat with {chat_peer} ---")
                    for item in entries:
                        print(f"  {item}")

    def run(self) -> None:
        """Connect to the server, start auto-reconnect supervisor, and process user commands."""
        print(f"[Connecting] {self.host}:{self.port} as '{self.username}' ({self.proto})...")
        if not self._establish_connection():
            print("[Offline] Server unreachable right now. Retrying automatically in background...")
            self._disconnect_event.set()

        # Start supervisor so airplane-mode recovery requires zero user input
        threading.Thread(
            target=self._connection_supervisor,
            name=f"ReconnectSupervisor-{self.username}",
            daemon=True,
        ).start()

        print("Commands: '@user message' to chat | '/retry' | '/history [user]' | '/reconnect' | '/quit'")

        try:
            while True:
                raw_input = input()
                line = raw_input.strip()
                if not line:
                    continue

                if line == "/quit":
                    break

                if line == "/reconnect":
                    # Force an immediate manual reconnect cycle if desired
                    self._mark_disconnected("manual reconnect requested")
                    continue

                if line == "/retry":
                    if self._last_sent_msg is None:
                        print("[Retry] No previous message to resend.")
                        continue
                    try:
                        self._send_message(self._last_sent_msg)
                        print(f"[Retried] Resent id={self._last_sent_msg.msg_id} -> {self._last_sent_msg.recipient}")
                    except OSError:
                        with self._lock:
                            self._outbox.append(self._last_sent_msg)
                        print("[Offline] Queued retry locally; will send automatically when back online.")
                    continue

                if line.startswith("/history"):
                    parts = line.split(maxsplit=1)
                    peer_filter = parts[1] if len(parts) == 2 else None
                    self.print_history(peer_filter)
                    continue

                if line.startswith("@"):
                    parts = line[1:].split(maxsplit=1)
                    if len(parts) < 2 or not parts[0].strip():
                        print("[Usage] @recipient your message here")
                        continue

                    recipient = parts[0].strip().lower()
                    text = parts[1]
                    msg = ChatMessage(
                        proto=self.proto,
                        msg_type="msg",
                        sender=self.username,
                        recipient=recipient,
                        payload=text,
                    )
                    self._last_sent_msg = msg
                    with self._lock:
                        entry = f"[you -> {recipient}] ({self.proto}): {text}"
                        self._chat_logs.setdefault(recipient, []).append(entry)

                    try:
                        self._send_message(msg)
                    except OSError:
                        # Queue locally if currently offline so it flushes on reconnect
                        with self._lock:
                            self._outbox.append(msg)
                        print("[Offline] Message queued locally; will send automatically when back online.")
                    continue

                print("[Unknown Command] Use '@recipient message', '/retry', '/history', '/reconnect', or '/quit'.")

        except (KeyboardInterrupt, EOFError):
            print("\n[Exiting] Closing client...")
        finally:
            self.disconnect(silent=True)


if __name__ == "__main__":
    target_host = input(f"Server IP [{DEFAULT_HOST}]: ").strip() or DEFAULT_HOST
    port_raw = input(f"Server Port [{DEFAULT_PORT}]: ").strip()
    target_port = int(port_raw) if port_raw else DEFAULT_PORT

    user = ""
    while not user:
        user = input("Username: ").strip().lower()

    selected_proto = ""
    while selected_proto not in ("pipe", "json"):
        selected_proto = (input("Protocol [pipe/json] (default: json): ").strip().lower() or "json")

    client = ChatClient(target_host, target_port, user, selected_proto)
    client.run()