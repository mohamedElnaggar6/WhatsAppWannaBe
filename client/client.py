import socket
import threading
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


class ChatClient:
    """
    Stateful TCP chat client supporting dual protocols ('pipe' or 'json'),
    framed stream reception, client-side msg_id deduplication, per-peer chat
    history, and clean reconnects.
    """

    def __init__(self, host: str, port: int, username: str, proto: str) -> None:
        self.host = host
        self.port = port
        self.username = username.strip().lower()
        self.proto = proto.strip().lower()

        self._lock = threading.Lock()
        self._sock: socket.socket | None = None
        self._running = False

        # Tracks seen incoming msg_ids so client-side rendering never duplicates a frame
        self._seen_msg_ids: set[str] = set()
        # Per-conversation chat logs: peer_username -> list of formatted display lines
        self._chat_logs: dict[str, list[str]] = {}
        # Stores the most recent outgoing ChatMessage so `/retry` can test idempotency
        self._last_sent_msg: ChatMessage | None = None

    def _send_message(self, msg: ChatMessage) -> None:
        """Encode a ChatMessage into the client's active wire protocol and send it."""
        wire_bytes = encodeMessage(msg, target_proto=self.proto)
        with self._lock:
            if self._sock is None:
                raise OSError("Not connected to server.")
            self._sock.sendall(wire_bytes)

    def _receive_loop(self, sock: socket.socket) -> None:
        """
        Continuously read bytes from `sock`, extract '\n'-delimited frames via
        FrameBuffer, decode them with decodeMessage, and display chat messages.
        """
        frame_buf = FrameBuffer()
        try:
            while self._running:
                data = sock.recv(RECV_BUFFER_SIZE)
                if not data:
                    if self._running:
                        print("\n[Disconnected] Server closed the connection. Type '/reconnect' or '/quit'.")
                    break

                try:
                    lines = frame_buf.feed(data)
                except ProtocolError as exc:
                    print(f"\n[Protocol Error] Corrupt stream from server: {exc}")
                    break

                for line in lines:
                    try:
                        msg = decodeMessage(line)
                    except ProtocolError as exc:
                        print(f"\n[Bad Frame] Could not decode server frame ({exc}): {line!r}")
                        continue

                    if msg.msg_type == "msg":
                        with self._lock:
                            if msg.msg_id in self._seen_msg_ids:
                                continue
                            self._seen_msg_ids.add(msg.msg_id)
                            entry = f"[{msg.sender} -> {msg.recipient}] ({msg.proto}): {msg.payload}"
                            self._chat_logs.setdefault(msg.sender, []).append(entry)

                        print(f"\n{entry}")
        except OSError:
            if self._running:
                print("\n[Disconnected] Socket closed. Type '/reconnect' or '/quit'.")

    def connect(self) -> None:
        """Open a TCP socket, spawn the receiver thread, and send the LOGIN frame."""
        self.disconnect(silent=True)

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        print(f"[Connecting] {self.host}:{self.port} as '{self.username}' ({self.proto})...")
        sock.connect((self.host, self.port))

        with self._lock:
            self._sock = sock
            self._running = True

        rx_thread = threading.Thread(
            target=self._receive_loop,
            args=(sock,),
            name=f"ClientRx-{self.username}",
            daemon=True,
        )
        rx_thread.start()

        # Immediately authenticate so the server binds this socket and flushes offline messages
        login_msg = ChatMessage(proto=self.proto, msg_type="login", sender=self.username)
        self._send_message(login_msg)
        print(f"[Connected] Logged in as '{self.username}' using '{self.proto.upper()}'.")

    def disconnect(self, silent: bool = False) -> None:
        """Gracefully shut down and close the active TCP socket."""
        with self._lock:
            self._running = False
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
        """Connect to the server and process user commands from stdin."""
        self.connect()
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
                    try:
                        self.connect()
                    except OSError as exc:
                        print(f"[Reconnect Failed] {exc}")
                    continue

                if line == "/retry":
                    if self._last_sent_msg is None:
                        print("[Retry] No previous message to resend.")
                        continue
                    try:
                        self._send_message(self._last_sent_msg)
                        print(f"[Retried] Resent id={self._last_sent_msg.msg_id} -> {self._last_sent_msg.recipient}")
                    except OSError as exc:
                        print(f"[Error] Retry failed: {exc}")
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
                    try:
                        self._send_message(msg)
                        self._last_sent_msg = msg
                        with self._lock:
                            entry = f"[you -> {recipient}] ({self.proto}): {text}"
                            self._chat_logs.setdefault(recipient, []).append(entry)
                    except OSError as exc:
                        print(f"[Error] Send failed (try '/reconnect'): {exc}")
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