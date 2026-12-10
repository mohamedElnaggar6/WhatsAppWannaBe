from __future__ import annotations

import base64
import hashlib
import http.server
import json
import os
import socket
import struct
import threading
import time
import urllib.parse
from typing import Any

from server.protocol import (
    ChatMessage,
    FrameBuffer,
    ProtocolError,
    decodeMessage,
    encodeMessage,
)

# HTTP/WebSocket bridge listens on all interfaces so phones on the same Wi-Fi/hotspot
# can load the UI and connect via WebSocket using the laptop's IPv4 address.
WEB_HOST = "0.0.0.0"
WEB_PORT = 8080

# Backend TCP server (server/main.py) runs locally on the same machine.
TCP_HOST = "127.0.0.1"
TCP_PORT = 5000

UI_DIR = os.path.dirname(os.path.abspath(__file__))
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

RECV_BUFFER_SIZE = 4096
HEARTBEAT_INTERVAL = 2.0
SOCKET_READ_TIMEOUT = 4.5
RECONNECT_DELAY = 1.5

CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
}


class WebSocketError(Exception):
    """Raised on malformed or unsupported WebSocket frames."""


def _compute_accept_key(sec_ws_key: str) -> str:
    """Compute Sec-WebSocket-Accept per RFC 6455."""
    digest = hashlib.sha1((sec_ws_key.strip() + WS_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def _recv_exact(sock: socket.socket, length: int) -> bytes:
    """Read exactly `length` bytes from a socket or raise ConnectionResetError/TimeoutError."""
    chunks: list[bytes] = []
    remaining = length
    while remaining > 0:
        piece = sock.recv(remaining)
        if not piece:
            raise ConnectionResetError("Peer closed WebSocket connection")
        chunks.append(piece)
        remaining -= len(piece)
    return b"".join(chunks)


def read_ws_frame(sock: socket.socket) -> tuple[int, bytes]:
    """
    Read a single RFC 6455 WebSocket frame from `sock`.
    Returns `(opcode, payload_bytes)`.
    """
    header = _recv_exact(sock, 2)
    b1, b2 = header[0], header[1]
    opcode = b1 & 0x0F
    masked = bool(b2 & 0x80)
    payload_len = b2 & 0x7F

    if payload_len == 126:
        payload_len = struct.unpack("!H", _recv_exact(sock, 2))[0]
    elif payload_len == 127:
        payload_len = struct.unpack("!Q", _recv_exact(sock, 8))[0]

    mask_key = _recv_exact(sock, 4) if masked else b""
    raw_payload = _recv_exact(sock, payload_len) if payload_len > 0 else b""

    if masked:
        unmasked = bytearray(raw_payload)
        for i in range(payload_len):
            unmasked[i] ^= mask_key[i % 4]
        return opcode, bytes(unmasked)

    return opcode, raw_payload


def send_ws_text(sock: socket.socket, text: str) -> None:
    """Send an unmasked RFC 6455 text frame (opcode 0x1) to a browser client."""
    payload = text.encode("utf-8")
    length = len(payload)
    header = bytearray([0x81])  # FIN=1, opcode=1 (text)

    if length < 126:
        header.append(length)
    elif length < 65536:
        header.append(126)
        header.extend(struct.pack("!H", length))
    else:
        header.append(127)
        header.extend(struct.pack("!Q", length))

    sock.sendall(bytes(header) + payload)


def send_ws_pong(sock: socket.socket, payload: bytes = b"") -> None:
    """Reply to a browser WebSocket ping frame (opcode 0x9) with pong (0xA)."""
    header = bytearray([0x8A, len(payload)])
    sock.sendall(bytes(header) + payload)


class TcpSessionBridge:
    """
    Bridges one phone browser WebSocket session to a persistent TCP connection
    against `server/main.py`, handling LOGIN, PIPE/JSON encoding, heartbeats,
    and automatic reconnects after airplane mode.
    """

    def __init__(self, ws_conn: socket.socket, tcp_host: str = TCP_HOST, tcp_port: int = TCP_PORT) -> None:
        self.ws_conn = ws_conn
        self.tcp_host = tcp_host
        self.tcp_port = tcp_port

        self._lock = threading.Lock()
        self._tcp_sock: socket.socket | None = None
        self._tcp_connected = False
        self._closed = False
        self._reconnect_event = threading.Event()

        self.username: str | None = None
        self.proto: str = "json"
        self._seen_msg_ids: set[str] = set()

    def send_ui(self, event_obj: dict[str, Any]) -> None:
        """Push a JSON status/message event to the browser over WebSocket."""
        with self._lock:
            if self._closed:
                return
            ws = self.ws_conn
        try:
            send_ws_text(ws, json.dumps(event_obj, ensure_ascii=False))
        except OSError:
            self.close()

    def set_identity(self, username: str, proto: str) -> None:
        """Store or update the user's login name and wire protocol ('pipe' or 'json')."""
        clean_user = username.strip().lower()
        clean_proto = proto.strip().lower()
        if clean_proto not in ("pipe", "json"):
            clean_proto = "json"

        with self._lock:
            self.username = clean_user or self.username
            self.proto = clean_proto
            tcp_sock = self._tcp_sock
            is_up = self._tcp_connected
            active_user = self.username
            active_proto = self.proto

        if active_user and is_up and tcp_sock is not None:
            try:
                login_msg = ChatMessage(proto=active_proto, msg_type="login", sender=active_user)
                tcp_sock.sendall(encodeMessage(login_msg, target_proto=active_proto))
            except OSError:
                self._drop_tcp("login send failed")

    def _drop_tcp(self, reason: str = "") -> None:
        """Close the current TCP socket and trigger background reconnect."""
        with self._lock:
            was_up = self._tcp_connected
            self._tcp_connected = False
            sock = self._tcp_sock
            self._tcp_sock = None
            closed = self._closed

        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

        if not closed and was_up:
            self.send_ui({
                "type": "status",
                "online": False,
                "message": f"TCP link lost ({reason or 'offline'}). Reconnecting...",
            })
        if not closed:
            self._reconnect_event.set()

    def _tcp_heartbeat_loop(self, sock: socket.socket) -> None:
        """Send periodic PING frames so dead/airplane-mode TCP sockets time out quickly."""
        while not self._closed:
            time.sleep(HEARTBEAT_INTERVAL)
            with self._lock:
                if self._tcp_sock is not sock or not self._tcp_connected:
                    return
            try:
                sock.sendall(b"PING\n")
            except OSError:
                self._drop_tcp("heartbeat failed")
                return

    def _tcp_reader_loop(self, sock: socket.socket) -> None:
        """Read framed messages from the TCP server and forward them to the browser."""
        frame_buf = FrameBuffer()
        try:
            while not self._closed:
                data = sock.recv(RECV_BUFFER_SIZE)
                if not data:
                    self._drop_tcp("server closed TCP socket")
                    return

                try:
                    lines = frame_buf.feed(data)
                except ProtocolError as exc:
                    self._drop_tcp(f"framing error: {exc}")
                    return

                for line in lines:
                    if line == "PONG":
                        continue
                    try:
                        msg = decodeMessage(line)
                    except ProtocolError:
                        continue

                    if msg.msg_type == "msg":
                        with self._lock:
                            if msg.msg_id in self._seen_msg_ids:
                                continue
                            self._seen_msg_ids.add(msg.msg_id)

                        self.send_ui({
                            "type": "msg",
                            "id": msg.msg_id,
                            "from": msg.sender,
                            "to": msg.recipient,
                            "text": msg.payload,
                            "proto": msg.proto,
                        })
        except TimeoutError:
            self._drop_tcp("TCP heartbeat timeout")
        except OSError:
            self._drop_tcp("TCP socket error")

    def _connect_tcp_once(self) -> bool:
        """Connect to server/main.py and send LOGIN if a username is already set."""
        with self._lock:
            if self._closed:
                return False
            username = self.username
            proto = self.proto

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(2.5)
        try:
            sock.connect((self.tcp_host, self.tcp_port))
            sock.settimeout(SOCKET_READ_TIMEOUT)

            if username:
                login_msg = ChatMessage(proto=proto, msg_type="login", sender=username)
                sock.sendall(encodeMessage(login_msg, target_proto=proto))

            with self._lock:
                if self._closed:
                    sock.close()
                    return False
                self._tcp_sock = sock
                self._tcp_connected = True
                self._reconnect_event.clear()

            threading.Thread(
                target=self._tcp_reader_loop,
                args=(sock,),
                name=f"BridgeTcpRx-{username or 'anon'}",
                daemon=True,
            ).start()
            threading.Thread(
                target=self._tcp_heartbeat_loop,
                args=(sock,),
                name=f"BridgeTcpPing-{username or 'anon'}",
                daemon=True,
            ).start()

            self.send_ui({
                "type": "status",
                "online": True,
                "user": username,
                "proto": proto,
                "message": f"Connected to TCP server ({proto.upper()})",
            })
            return True
        except OSError:
            try:
                sock.close()
            except OSError:
                pass
            return False

    def _tcp_supervisor_loop(self) -> None:
        """Keep the backend TCP connection alive and reconnect automatically."""
        self._connect_tcp_once()
        while not self._closed:
            self._reconnect_event.wait(timeout=1.0)
            if self._closed:
                return
            with self._lock:
                already_up = self._tcp_connected
            if already_up:
                self._reconnect_event.clear()
                continue
            while not self._closed:
                if self._connect_tcp_once():
                    break
                time.sleep(RECONNECT_DELAY)

    def send_chat_message(self, recipient: str, text: str, msg_id: str | None = None) -> bool:
        """Encode and send a chat message over the active TCP connection."""
        clean_to = recipient.strip().lower()
        if not clean_to or not text:
            return False

        with self._lock:
            sender = self.username or "anonymous"
            proto = self.proto
            sock = self._tcp_sock
            is_up = self._tcp_connected

        if not is_up or sock is None:
            return False

        kwargs: dict[str, Any] = {
            "proto": proto,
            "msg_type": "msg",
            "sender": sender,
            "recipient": clean_to,
            "payload": text,
        }
        if msg_id:
            kwargs["msg_id"] = msg_id

        msg = ChatMessage(**kwargs)
        try:
            sock.sendall(encodeMessage(msg, target_proto=proto))
            return True
        except OSError:
            self._drop_tcp("send failed")
            return False

    def start(self) -> None:
        """Start background TCP supervisor and read WebSocket frames from the phone."""
        threading.Thread(
            target=self._tcp_supervisor_loop,
            name="BridgeTcpSupervisor",
            daemon=True,
        ).start()

        try:
            while not self._closed:
                opcode, payload = read_ws_frame(self.ws_conn)
                if opcode == 0x8:  # Close frame
                    break
                if opcode == 0x9:  # Ping frame
                    send_ws_pong(self.ws_conn, payload)
                    continue
                if opcode not in (0x1, 0x2):
                    continue

                raw_text = payload.decode("utf-8", errors="replace").strip()
                if not raw_text:
                    continue

                for line in raw_text.splitlines():
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        data = json.loads(line)
                    except json.JSONDecodeError:
                        continue

                    mtype = str(data.get("type", "")).strip().lower()
                    if mtype == "login":
                        user = str(data.get("from", "")).strip().lower()
                        proto = str(data.get("proto", self.proto)).strip().lower()
                        if user:
                            self.set_identity(user, proto)
                    elif mtype == "msg":
                        sender = str(data.get("from", "")).strip().lower()
                        proto = str(data.get("proto", self.proto)).strip().lower()
                        if sender:
                            self.set_identity(sender, proto)
                        recipient = str(data.get("to", "")).strip().lower()
                        text = data.get("text", "")
                        if isinstance(text, str) and text != "":
                            sent = self.send_chat_message(
                                recipient=recipient,
                                text=text,
                                msg_id=str(data["id"]) if data.get("id") else None,
                            )
                            if not sent:
                                self.send_ui({
                                    "type": "status",
                                    "online": False,
                                    "message": "TCP backend offline; message not relayed yet.",
                                })
        except (OSError, ConnectionResetError, TimeoutError, WebSocketError):
            pass
        finally:
            self.close()

    def close(self) -> None:
        """Shut down both the WebSocket and backend TCP socket cleanly."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            tcp_sock = self._tcp_sock
            self._tcp_sock = None
            ws_sock = self.ws_conn

        self._reconnect_event.set()
        if tcp_sock is not None:
            try:
                tcp_sock.close()
            except OSError:
                pass
        try:
            ws_sock.close()
        except OSError:
            pass


class BridgeHttpHandler(http.server.SimpleHTTPRequestHandler):
    """Serves static files from `ui/` and upgrades `/ws` requests to WebSockets."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, directory=UI_DIR, **kwargs)

    def guess_type(self, path: str) -> str:
        _, ext = os.path.splitext(path.lower())
        if ext in CONTENT_TYPES:
            return CONTENT_TYPES[ext]
        return super().guess_type(path)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/ws":
            self._handle_websocket_upgrade()
            return
        if parsed.path == "/":
            self.path = "/index.html"
        super().do_GET()

    def _handle_websocket_upgrade(self) -> None:
        upgrade = self.headers.get("Upgrade", "").lower()
        ws_key = self.headers.get("Sec-WebSocket-Key", "").strip()
        if upgrade != "websocket" or not ws_key:
            self.send_error(400, "Expected WebSocket upgrade request")
            return

        accept_key = _compute_accept_key(ws_key)
        response_lines = [
            "HTTP/1.1 101 Switching Protocols",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Accept: {accept_key}",
            "\r\n",
        ]
        self.connection.sendall("\r\n".join(response_lines[:-1]).encode("ascii") + b"\r\n")

        # Hand off the underlying client socket to a long-lived session bridge.
        # Keep the socket non-blocking-free by clearing HTTP handler timeout.
        self.connection.settimeout(None)
        self.close_connection = True
        bridge = TcpSessionBridge(self.connection, tcp_host=TCP_HOST, tcp_port=TCP_PORT)
        bridge.start()

    def log_message(self, format: str, *args: object) -> None:
        return


class ThreadedBridgeHTTPServer(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def _detect_local_ips() -> list[str]:
    """Best-effort discovery of local IPv4 addresses for phone access."""
    ips: set[str] = {"127.0.0.1"}
    try:
        hostname = socket.gethostname()
        for info in socket.getaddrinfo(hostname, None, socket.AF_INET):
            ip = info[4][0]
            if ip and not ip.startswith("127."):
                ips.add(ip)
    except OSError:
        pass
    return sorted(ips)


def run_bridge(host: str = WEB_HOST, port: int = WEB_PORT) -> None:
    """Start the HTTP static + WebSocket bridge server."""
    server = ThreadedBridgeHTTPServer((host, port), BridgeHttpHandler)
    ips = _detect_local_ips()
    print(f"[WEB BRIDGE] Serving ui/ on http://127.0.0.1:{port}")
    for ip in ips:
        if ip != "127.0.0.1":
            print(f"[WEB BRIDGE] Phone URL: http://{ip}:{port}")
    print(f"[WEB BRIDGE] Forwarding WebSocket sessions -> TCP {TCP_HOST}:{TCP_PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[WEB BRIDGE] Shutting down...")
    finally:
        server.server_close()


if __name__ == "__main__":
    run_bridge()