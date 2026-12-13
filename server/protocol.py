import json
from typing import Any
import uuid


class ChatMessage:
    def __init__(
        self,
        proto,
        msg_type,
        sender,
        recipient=None,
        payload="",
        msg_id=None,
        group_id=None,
        password=None,
    ):
        self.proto = proto.strip().lower()
        self.msg_type = msg_type.strip().lower()
        self.sender = sender.strip().lower()
        self.recipient = recipient.strip().lower() if recipient else None
        self.group_id = group_id.strip().lower() if group_id else None
        self.payload = payload
        self.password = password
        self.msg_id = msg_id or str(uuid.uuid4())


class ProtocolError(Exception):
    pass


def _escape_pipe(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\r", "\\r").replace("\n", "\\n")


def _unescape_pipe(text: str) -> str:
    out: list[str] = []
    i = 0
    while i < len(text):
        if text[i] == "\\" and i + 1 < len(text):
            nxt = text[i + 1]
            if nxt == "n":
                out.append("\n")
            elif nxt == "r":
                out.append("\r")
            elif nxt == "\\":
                out.append("\\")
            else:
                out.append("\\" + nxt)
            i += 2
        else:
            out.append(text[i])
            i += 1
    return "".join(out)


class FrameBuffer:
    def __init__(self, max_frame_bytes: int = 65536):
        self._buf = bytearray()
        self._max_frame_bytes = max_frame_bytes

    def feed(self, chunk: bytes) -> list[str]:
        self._buf.extend(chunk)
        lines: list[str] = []

        while True:
            newLine_index = self._buf.find(b"\n")
            if newLine_index == -1:
                if len(self._buf) > self._max_frame_bytes:
                    self._buf.clear()
                    raise ProtocolError("Frame exceeds maximum allowed size")
                break
            raw_line = bytes(self._buf[:newLine_index])
            del self._buf[: newLine_index + 1]
            cleaned = raw_line.rstrip(b"\r")
            try:
                lines.append(cleaned.decode("utf-8"))
            except UnicodeDecodeError as exc:
                raise ProtocolError("Invalid UTF-8 Frame") from exc
        return lines


def decodeMessage(line: str) -> ChatMessage:
    if line.strip() == "":
        raise ProtocolError("Empty Message")

    if line[0:5] == "PIPE|":
        parts = line.split("|")
        if len(parts) < 3:
            raise ProtocolError("Malformed PIPE frame")
        cmd = parts[1].strip().lower()
        sender = parts[2].strip().lower()
        if not sender:
            raise ProtocolError("PIPE message missing sender")

        if cmd == "login" and len(parts) == 3:
            return ChatMessage("pipe", "login", sender, None, "", password=None)
        elif cmd == "login" and len(parts) >= 4:
            pwd = _unescape_pipe("|".join(parts[3:]))
            return ChatMessage("pipe", "login", sender, None, "", password=pwd)
        elif cmd == "register" and len(parts) >= 4:
            pwd = _unescape_pipe("|".join(parts[3:]))
            return ChatMessage("pipe", "register", sender, None, "", password=pwd)
        elif cmd == "join" and len(parts) >= 4:
            group_id = "|".join(parts[3:]).strip().lower()
            if not group_id:
                raise ProtocolError("PIPE 'join' requires group_id")
            return ChatMessage("pipe", "join", sender, None, "", group_id=group_id)
        elif cmd == "msg" and len(parts) >= 6:
            msg_id = parts[3].strip()
            recipient = parts[4].strip().lower()
            payload = _unescape_pipe("|".join(parts[5:]))
            if not msg_id or not recipient:
                raise ProtocolError("PIPE 'msg' requires msg_id and recipient")
            return ChatMessage("pipe", "msg", sender, recipient, payload, msg_id=msg_id)
        elif cmd in ("grp_msg", "grpmsg") and len(parts) >= 6:
            msg_id = parts[3].strip()
            group_id = parts[4].strip().lower()
            payload = _unescape_pipe("|".join(parts[5:]))
            if not msg_id or not group_id:
                raise ProtocolError("PIPE 'grp_msg' requires msg_id and group_id")
            return ChatMessage("pipe", "grp_msg", sender, None, payload, msg_id=msg_id, group_id=group_id)
        else:
            raise ProtocolError("Unsupported or malformed PIPE command")

    elif line[0] == "{":
        try:
            data = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ProtocolError("Invalid JSON") from exc
        if not isinstance(data, dict):
            raise ProtocolError("JSON frame must be an object")

        msg_type = str(data.get("type", "")).strip().lower()
        sender = str(data.get("from", "")).strip().lower()
        if not sender:
            raise ProtocolError("JSON message missing 'from'")

        if msg_type == "login":
            pwd = data.get("password")
            return ChatMessage(
                "json",
                "login",
                sender,
                None,
                "",
                password=pwd if isinstance(pwd, str) else None,
            )
        elif msg_type == "register":
            pwd = data.get("password")
            return ChatMessage(
                "json",
                "register",
                sender,
                None,
                "",
                password=pwd if isinstance(pwd, str) else None,
            )
        elif msg_type == "join":
            group_id = str(data.get("group", "")).strip().lower()
            if not group_id:
                raise ProtocolError("JSON 'join' requires 'group'")
            return ChatMessage("json", "join", sender, None, "", group_id=group_id)
        elif msg_type == "msg":
            recipient = str(data.get("to", "")).strip().lower()
            text = data.get("text")
            msg_id = str(data.get("id") or uuid.uuid4()).strip()
            if not recipient or not isinstance(text, str):
                raise ProtocolError("JSON 'msg' requires 'to' and string 'text'")
            return ChatMessage("json", "msg", sender, recipient, text, msg_id=msg_id)
        elif msg_type in ("grp_msg", "grpmsg"):
            group_id = str(data.get("group", "")).strip().lower()
            text = data.get("text")
            msg_id = str(data.get("id") or uuid.uuid4()).strip()
            if not group_id or not isinstance(text, str):
                raise ProtocolError("JSON 'grp_msg' requires 'group' and string 'text'")
            return ChatMessage("json", "grp_msg", sender, None, text, msg_id=msg_id, group_id=group_id)
        else:
            raise ProtocolError(f"Unsupported JSON message type: {msg_type!r}")
    else:
        raise ProtocolError("Unknown Protocol Frame")


def encodeMessage(msg: ChatMessage, target_proto: str | None = None) -> bytes:
    proto = (target_proto or msg.proto or "").strip().lower()
    if proto not in ("pipe", "json"):
        raise ProtocolError("Unknown Protocol Frame")
    if not msg.sender:
        raise ProtocolError("Message missing sender")

    if msg.msg_type == "msg":
        if not msg.recipient:
            raise ProtocolError("Message missing recipient")
        if proto == "pipe":
            escaped_payload = _escape_pipe(msg.payload)
            return f"PIPE|MSG|{msg.sender}|{msg.msg_id}|{msg.recipient}|{escaped_payload}\n".encode("utf-8")
        return (
            json.dumps(
                {
                    "proto": "json",
                    "type": "msg",
                    "id": msg.msg_id,
                    "from": msg.sender,
                    "to": msg.recipient,
                    "text": msg.payload,
                }
            )
            + "\n"
        ).encode("utf-8")

    elif msg.msg_type == "grp_msg":
        if not msg.group_id:
            raise ProtocolError("Group message missing group_id")
        if proto == "pipe":
            escaped_payload = _escape_pipe(msg.payload)
            return f"PIPE|GRPMSG|{msg.sender}|{msg.msg_id}|{msg.group_id}|{escaped_payload}\n".encode("utf-8")
        return (
            json.dumps(
                {
                    "proto": "json",
                    "type": "grp_msg",
                    "id": msg.msg_id,
                    "from": msg.sender,
                    "group": msg.group_id,
                    "text": msg.payload,
                }
            )
            + "\n"
        ).encode("utf-8")

    elif msg.msg_type == "join":
        if not msg.group_id:
            raise ProtocolError("Join message missing group_id")
        if proto == "pipe":
            return f"PIPE|JOIN|{msg.sender}|{msg.group_id}\n".encode("utf-8")
        return (
            json.dumps({"proto": "json", "type": "join", "from": msg.sender, "group": msg.group_id}) + "\n"
        ).encode("utf-8")

    elif msg.msg_type in ("login", "register"):
        pwd = msg.password or ""
        if proto == "pipe":
            if msg.msg_type == "register" or pwd:
                return f"PIPE|{msg.msg_type.upper()}|{msg.sender}|{_escape_pipe(pwd)}\n".encode("utf-8")
            return f"PIPE|LOGIN|{msg.sender}\n".encode("utf-8")
        obj: dict[str, Any] = {"proto": "json", "type": msg.msg_type, "from": msg.sender}
        if msg.msg_type == "register" or pwd:
            obj["password"] = pwd
        return (json.dumps(obj) + "\n").encode("utf-8")

    else:
        raise ProtocolError(f"Unsupported message type: {msg.msg_type!r}")