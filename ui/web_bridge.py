from __future__ import annotations

import base64
import hashlib
import json
import mimetypes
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

WEB_HOST = "0.0.0.0"
WEB_PORT = 8080

TCP_HOST = "127.0.0.1"
TCP_PORT = 5000

UI_DIR = os.path.dirname(os.path.abspath(__file__))
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

RECV_BUFFER_SIZE = 4096
HEARTBEAT_INTERVAL = 2.0
SOCKET_READ_TIMEOUT = 4.5
WS_PING_INTERVAL = 2.0
WS_READ_TIMEOUT = 5.0
RECONNECT_DELAY = 1.5

CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
}

# Ensures a newer browser tab/reconnect for `username` cleanly retires any stale bridge
# instead of two bridges fighting over the same TCP login on `server/main.py`.
_ACTIVE_BRIDGES_LOCK = threading.Lock()
_ACTIVE_BRIDGES: dict[str, "TcpSessionBridge"] = {}


class WebSocketError(Exception):
    """Raised on malformed or unsupported WebSocket frames."""


def _compute_accept_key(sec_ws_key: str) -> str:
    digest = hashlib.sha1((sec_ws_key.strip() + WS_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def _recv_exact(sock: socket.socket, length: int) -> bytes:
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


def send_ws_ping(sock: socket.socket, payload: bytes = b"hb") -> None:
    header = bytearray([0x89, len(payload)])  # FIN=1, opcode=9 (ping)
    sock.sendall(bytes(header) + payload)


def send_ws_pong(sock: socket.socket, payload: bytes = b"") -> None:
    header = bytearray([0x8A, len(payload)])  # FIN=1, opcode=10 (pong)
    sock.sendall(bytes(header) + payload)


class TcpSessionBridge:
    def __init__(self, ws_conn: socket.socket, tcp_host: str = TCP_HOST, tcp_port: int = TCP_PORT) -> None:
        self.ws_conn = ws_conn
        self.tcp_host = tcp_host
        self.tcp_port = tcp_port

        self._lock = threading.Lock()
        self._ws_send_lock = threading.Lock()
        self._tcp_sock: socket.socket | None = None
        self._tcp_connected = False
        self._closed = False
        self._reconnect_event = threading.Event()

        self.username: str | None = None
        self.password: str | None = None
        self.proto: str = "json"
        self._seen_msg_ids: set[str] = set()
        self._joined_groups: set[str] = set()

    def send_ui(self, event_obj: dict[str, Any]) -> None:
        with self._lock:
            if self._closed:
                return
            ws = self.ws_conn
        try:
            with self._ws_send_lock:
                send_ws_text(ws, json.dumps(event_obj, ensure_ascii=False))
        except OSError as exc:
            print(f"[WEB BRIDGE] WS send failed: {exc}", flush=True)
            self.close()

    def _ws_heartbeat_loop(self) -> None:
        """Send WebSocket Ping frames every 2s so airplane-mode phones time out in ~5s."""
        while not self._closed:
            time.sleep(WS_PING_INTERVAL)
            with self._lock:
                if self._closed or self.ws_conn is None:
                    return
                ws = self.ws_conn
            try:
                with self._ws_send_lock:
                    send_ws_ping(ws)
            except OSError:
                self.close()
                return

    def set_identity(self, username: str, proto: str, password: str | None = None) -> None:
        clean_user = username.strip().lower()
        clean_proto = proto.strip().lower()
        if clean_proto not in ("pipe", "json"):
            clean_proto = "json"

        if clean_user:
            stale_bridge: TcpSessionBridge | None = None
            with _ACTIVE_BRIDGES_LOCK:
                prev = _ACTIVE_BRIDGES.get(clean_user)
                if prev is not None and prev is not self:
                    stale_bridge = prev
                _ACTIVE_BRIDGES[clean_user] = self
            if stale_bridge is not None:
                print(f"[WEB BRIDGE] Retiring superseded WS session for user={clean_user}", flush=True)
                stale_bridge.close()

        with self._lock:
            if self._closed:
                return
            self.username = clean_user or self.username
            if password is not None:
                self.password = password
            self.proto = clean_proto
            tcp_sock = self._tcp_sock
            is_up = self._tcp_connected
            active_user = self.username
            active_pwd = self.password
            active_proto = self.proto
            groups_snapshot = sorted(self._joined_groups)

        if active_user and is_up and tcp_sock is not None:
            try:
                login_msg = ChatMessage(
                    proto=active_proto,
                    msg_type="login",
                    sender=active_user,
                    password=active_pwd,
                )
                tcp_sock.sendall(encodeMessage(login_msg, target_proto=active_proto))
                for gid in groups_snapshot:
                    join_msg = ChatMessage(
                        proto=active_proto,
                        msg_type="join",
                        sender=active_user,
                        group_id=gid,
                    )
                    tcp_sock.sendall(encodeMessage(join_msg, target_proto=active_proto))
            except (OSError, ProtocolError, TypeError) as exc:
                print(f"[WEB BRIDGE] Login/group sync send failed for {active_user}: {exc}", flush=True)
                self._drop_tcp("login send failed")

    def send_register_frame(self, username: str, password: str, proto: str | None = None) -> bool:
        clean_user = username.strip().lower()
        clean_proto = (proto or self.proto or "json").strip().lower()
        if clean_proto not in ("pipe", "json"):
            clean_proto = "json"
        if not clean_user:
            return False

        stale_bridge: TcpSessionBridge | None = None
        with _ACTIVE_BRIDGES_LOCK:
            prev = _ACTIVE_BRIDGES.get(clean_user)
            if prev is not None and prev is not self:
                stale_bridge = prev
            _ACTIVE_BRIDGES[clean_user] = self
        if stale_bridge is not None:
            stale_bridge.close()

        with self._lock:
            if self._closed:
                return False
            self.username = clean_user
            self.password = password
            self.proto = clean_proto
            sock = self._tcp_sock
            is_up = self._tcp_connected

        if not is_up or sock is None:
            return False

        try:
            reg_msg = ChatMessage(
                proto=clean_proto,
                msg_type="register",
                sender=clean_user,
                password=password,
            )
            sock.sendall(encodeMessage(reg_msg, target_proto=clean_proto))
            return True
        except (OSError, ProtocolError, TypeError) as exc:
            print(f"[WEB BRIDGE] Register send failed for {clean_user}: {exc}", flush=True)
            self._drop_tcp("register send failed")
            return False


    def _drop_tcp(self, reason: str = "") -> None:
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
            print(f"[WEB BRIDGE] TCP dropped ({reason or 'offline'}) for user={self.username}", flush=True)
            self.send_ui({
                "type": "status",
                "online": False,
                "message": f"TCP link lost ({reason or 'offline'}). Reconnecting...",
            })
        if not closed:
            self._reconnect_event.set()

    def _tcp_heartbeat_loop(self, sock: socket.socket) -> None:
        while not self._closed:
            time.sleep(HEARTBEAT_INTERVAL)
            with self._lock:
                if self._closed or self._tcp_sock is not sock or not self._tcp_connected:
                    return
            try:
                sock.sendall(b"PING\n")
            except OSError:
                self._drop_tcp("heartbeat failed")
                return

    def _tcp_reader_loop(self, sock: socket.socket) -> None:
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

                    # Server sends `auth` and `history` payloads as JSON lines
                    if line.lstrip().startswith("{"):
                        try:
                            raw_obj = json.loads(line)
                            if isinstance(raw_obj, dict) and raw_obj.get("type") in ("auth", "history"):
                                self.send_ui(raw_obj)
                                continue
                        except json.JSONDecodeError:
                            pass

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
                    elif msg.msg_type == "grp_msg":
                        with self._lock:
                            if msg.msg_id in self._seen_msg_ids:
                                continue
                            self._seen_msg_ids.add(msg.msg_id)

                        self.send_ui({
                            "type": "grp_msg",
                            "id": msg.msg_id,
                            "from": msg.sender,
                            "group": msg.group_id,
                            "text": msg.payload,
                            "proto": msg.proto,
                        })
        except TimeoutError:
            self._drop_tcp("TCP heartbeat timeout")
        except OSError as exc:
            self._drop_tcp(f"TCP socket error: {exc}")

    def _connect_tcp_once(self) -> bool:
        with self._lock:
            if self._closed:
                return False
            username = self.username
            password = self.password
            proto = self.proto
            groups_snapshot = sorted(self._joined_groups)

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(2.5)
        try:
            sock.connect((self.tcp_host, self.tcp_port))
            sock.settimeout(SOCKET_READ_TIMEOUT)

            if username:
                login_msg = ChatMessage(
                    proto=proto,
                    msg_type="login",
                    sender=username,
                    password=password,
                )
                sock.sendall(encodeMessage(login_msg, target_proto=proto))
                for gid in groups_snapshot:
                    join_msg = ChatMessage(
                        proto=proto,
                        msg_type="join",
                        sender=username,
                        group_id=gid,
                    )
                    sock.sendall(encodeMessage(join_msg, target_proto=proto))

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

            print(f"[WEB BRIDGE] TCP connected -> {self.tcp_host}:{self.tcp_port} (user={username}, proto={proto})", flush=True)
            self.send_ui({
                "type": "status",
                "online": True,
                "user": username,
                "proto": proto,
                "message": f"Connected to TCP server ({proto.upper()})",
            })
            return True
        except (OSError, ProtocolError, TypeError) as exc:
            print(f"[WEB BRIDGE] TCP connect failed: {exc}", flush=True)
            try:
                sock.close()
            except OSError:
                pass
            return False

    def _tcp_supervisor_loop(self) -> None:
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

        try:
            msg = ChatMessage(**kwargs)
            sock.sendall(encodeMessage(msg, target_proto=proto))
            return True
        except (OSError, ProtocolError, TypeError) as exc:
            print(f"[WEB BRIDGE] Chat send failed ({sender} -> {clean_to}): {exc}", flush=True)
            self._drop_tcp("send failed")
            return False

    def send_group_join(self, group_id: str) -> bool:
        clean_group = group_id.strip().lower()
        if not clean_group:
            return False

        with self._lock:
            self._joined_groups.add(clean_group)
            sender = self.username or "anonymous"
            proto = self.proto
            sock = self._tcp_sock
            is_up = self._tcp_connected

        if not is_up or sock is None:
            return False

        try:
            msg = ChatMessage(
                proto=proto,
                msg_type="join",
                sender=sender,
                group_id=clean_group,
            )
            sock.sendall(encodeMessage(msg, target_proto=proto))
            return True
        except (OSError, ProtocolError, TypeError) as exc:
            print(f"[WEB BRIDGE] Group join failed ({sender} -> {clean_group}): {exc}", flush=True)
            self._drop_tcp("join send failed")
            return False

    def send_group_message(self, group_id: str, text: str, msg_id: str | None = None) -> bool:
        clean_group = group_id.strip().lower()
        if not clean_group or not text:
            return False

        with self._lock:
            self._joined_groups.add(clean_group)
            sender = self.username or "anonymous"
            proto = self.proto
            sock = self._tcp_sock
            is_up = self._tcp_connected

        if not is_up or sock is None:
            return False

        kwargs: dict[str, Any] = {
            "proto": proto,
            "msg_type": "grp_msg",
            "sender": sender,
            "payload": text,
            "group_id": clean_group,
        }
        if msg_id:
            kwargs["msg_id"] = msg_id

        try:
            msg = ChatMessage(**kwargs)
            sock.sendall(encodeMessage(msg, target_proto=proto))
            return True
        except (OSError, ProtocolError, TypeError) as exc:
            print(f"[WEB BRIDGE] Group send failed ({sender} -> {clean_group}): {exc}", flush=True)
            self._drop_tcp("grp_msg send failed")
            return False

    def start(self) -> None:
        self.ws_conn.settimeout(WS_READ_TIMEOUT)
        threading.Thread(
            target=self._tcp_supervisor_loop,
            name="BridgeTcpSupervisor",
            daemon=True,
        ).start()
        threading.Thread(
            target=self._ws_heartbeat_loop,
            name="BridgeWsPing",
            daemon=True,
        ).start()

        try:
            while not self._closed:
                opcode, payload = read_ws_frame(self.ws_conn)
                if opcode == 0x8:  # Close frame
                    print("[WEB BRIDGE] WS close frame received", flush=True)
                    break
                if opcode == 0x9:  # Ping frame
                    with self._ws_send_lock:
                        send_ws_pong(self.ws_conn, payload)
                    continue
                if opcode == 0xA:  # Pong frame (keeps WS_READ_TIMEOUT alive)
                    continue
                if opcode not in (0x1, 0x2):
                    continue

                raw_text = payload.decode("utf-8", errors="replace").strip()
                if not raw_text:
                    continue
                print(f"[WEB BRIDGE] WS rx: {raw_text}", flush=True)

                for line in raw_text.splitlines():
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        data = json.loads(line)
                    except json.JSONDecodeError:
                        continue

                    mtype = str(data.get("type", "")).strip().lower()
                    if mtype == "register":
                        user = str(data.get("from", "")).strip().lower()
                        proto = str(data.get("proto", self.proto)).strip().lower()
                        pwd = data.get("password")
                        pwd_str = pwd if isinstance(pwd, str) else ""
                        if user:
                            sent = self.send_register_frame(user, pwd_str, proto=proto)
                            if not sent:
                                self.send_ui({
                                    "type": "auth",
                                    "action": "register",
                                    "ok": False,
                                    "user": user,
                                    "error": "TCP backend offline; registration not sent yet.",
                                })
                    elif mtype == "login":
                        user = str(data.get("from", "")).strip().lower()
                        proto = str(data.get("proto", self.proto)).strip().lower()
                        pwd = data.get("password")
                        if user:
                            self.set_identity(
                                user,
                                proto,
                                password=pwd if isinstance(pwd, str) else None,
                            )
                    elif mtype == "join":
                        sender = str(data.get("from", "")).strip().lower()
                        proto = str(data.get("proto", self.proto)).strip().lower()
                        if sender:
                            self.set_identity(sender, proto)
                        gid = str(data.get("group", "")).strip().lower()
                        if gid:
                            self.send_group_join(gid)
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
                    elif mtype == "grp_msg":
                        sender = str(data.get("from", "")).strip().lower()
                        proto = str(data.get("proto", self.proto)).strip().lower()
                        if sender:
                            self.set_identity(sender, proto)
                        gid = str(data.get("group", "")).strip().lower()
                        text = data.get("text", "")
                        if gid and isinstance(text, str) and text != "":
                            sent = self.send_group_message(
                                group_id=gid,
                                text=text,
                                msg_id=str(data["id"]) if data.get("id") else None,
                            )
                            if not sent:
                                self.send_ui({
                                    "type": "status",
                                    "online": False,
                                    "message": "TCP backend offline; group message not relayed yet.",
                                })
        except TimeoutError:
            print(f"[WEB BRIDGE] WS ping timeout (airplane mode / link lost) for user={self.username}", flush=True)
        except Exception as exc:
            print(f"[WEB BRIDGE] WS loop ended with exception: {type(exc).__name__}: {exc}", flush=True)
        finally:
            self.close()

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            tcp_sock = self._tcp_sock
            self._tcp_sock = None
            ws_sock = self.ws_conn
            self.ws_conn = None  # type: ignore[assignment]
            uname = self.username

        if uname:
            with _ACTIVE_BRIDGES_LOCK:
                if _ACTIVE_BRIDGES.get(uname) is self:
                    _ACTIVE_BRIDGES.pop(uname, None)

        self._reconnect_event.set()
        if tcp_sock is not None:
            try:
                tcp_sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                tcp_sock.close()
            except OSError:
                pass
        if ws_sock is not None:
            try:
                ws_sock.close()
            except OSError:
                pass


def _read_http_request(conn: socket.socket) -> tuple[str, str, dict[str, str]] | None:
    conn.settimeout(5.0)
    buf = bytearray()
    while b"\r\n\r\n" not in buf:
        chunk = conn.recv(2048)
        if not chunk:
            return None
        buf.extend(chunk)
        if len(buf) > 32768:
            return None

    header_end = buf.find(b"\r\n\r\n")
    header_text = buf[:header_end].decode("iso-8859-1", errors="replace")
    lines = header_text.split("\r\n")
    if not lines or not lines[0]:
        return None

    parts = lines[0].split(" ")
    if len(parts) < 2:
        return None

    method = parts[0].upper()
    raw_target = parts[1]
    headers: dict[str, str] = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()

    return method, raw_target, headers


def _guess_content_type(file_path: str) -> str:
    _, ext = os.path.splitext(file_path.lower())
    if ext in CONTENT_TYPES:
        return CONTENT_TYPES[ext]
    guessed, _ = mimetypes.guess_type(file_path)
    return guessed or "application/octet-stream"


def _serve_static_file(conn: socket.socket, raw_target: str) -> None:
    parsed = urllib.parse.urlparse(raw_target)
    rel_path = urllib.parse.unquote(parsed.path)
    if rel_path in ("", "/"):
        rel_path = "/index.html"

    clean_rel = os.path.normpath(rel_path).lstrip("\\/")
    full_path = os.path.abspath(os.path.join(UI_DIR, clean_rel))
    ui_root = os.path.abspath(UI_DIR)
    if not full_path.startswith(ui_root + os.sep) and full_path != ui_root:
        body = b"403 Forbidden"
        resp = (
            f"HTTP/1.1 403 Forbidden\r\nContent-Type: text/plain\r\n"
            f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n"
        ).encode("ascii") + body
        conn.sendall(resp)
        return

    if not os.path.isfile(full_path):
        body = b"404 Not Found"
        resp = (
            f"HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\n"
            f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n"
        ).encode("ascii") + body
        conn.sendall(resp)
        return

    with open(full_path, "rb") as f:
        body = f.read()

    ctype = _guess_content_type(full_path)
    headers = (
        f"HTTP/1.1 200 OK\r\n"
        f"Content-Type: {ctype}\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Cache-Control: no-store\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii")
    conn.sendall(headers + body)


def _handle_client_socket(conn: socket.socket, addr: tuple[str, int]) -> None:
    try:
        req = _read_http_request(conn)
        if req is None:
            conn.close()
            return

        method, raw_target, headers = req
        parsed = urllib.parse.urlparse(raw_target)

        if method == "GET" and parsed.path == "/ws":
            upgrade = headers.get("upgrade", "").lower()
            ws_key = headers.get("sec-websocket-key", "").strip()
            if upgrade != "websocket" or not ws_key:
                body = b"400 Bad Request"
                conn.sendall(
                    f"HTTP/1.1 400 Bad Request\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode("ascii")
                    + body
                )
                conn.close()
                return

            print(f"[WEB BRIDGE] WS upgrade request from {addr}", flush=True)
            accept_key = _compute_accept_key(ws_key)
            handshake = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept_key}\r\n"
                "\r\n"
            ).encode("ascii")
            conn.sendall(handshake)

            bridge = TcpSessionBridge(conn, tcp_host=TCP_HOST, tcp_port=TCP_PORT)
            bridge.start()
            return

        if method in ("GET", "HEAD"):
            _serve_static_file(conn, raw_target)
            conn.close()
            return

        body = b"405 Method Not Allowed"
        conn.sendall(
            f"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode("ascii")
            + body
        )
        conn.close()
    except OSError:
        try:
            conn.close()
        except OSError:
            pass


def _detect_local_ips() -> list[str]:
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
    ips = _detect_local_ips()
    print(f"[WEB BRIDGE] Serving ui/ on http://127.0.0.1:{port}", flush=True)
    for ip in ips:
        if ip != "127.0.0.1":
            print(f"[WEB BRIDGE] Phone URL: http://{ip}:{port}", flush=True)
    print(f"[WEB BRIDGE] Forwarding WebSocket sessions -> TCP {TCP_HOST}:{TCP_PORT}", flush=True)

    stop_event = threading.Event()
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, port))
    srv.listen(64)
    srv.settimeout(1.0)

    try:
        while not stop_event.is_set():
            try:
                conn, addr = srv.accept()
            except TimeoutError:
                continue
            except OSError:
                break

            threading.Thread(
                target=_handle_client_socket,
                args=(conn, addr),
                name=f"BridgeConn-{addr[0]}:{addr[1]}",
                daemon=True,
            ).start()
    except KeyboardInterrupt:
        print("\n[WEB BRIDGE] Shutting down...", flush=True)
    finally:
        stop_event.set()
        try:
            srv.close()
        except OSError:
            pass


if __name__ == "__main__":
    run_bridge()