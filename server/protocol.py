import json
import uuid

class ChatMessage:
    def __init__(self, proto, msg_type, sender, recipient = None , payload ="",msg_id=None):
        # [MODIFIED] Added default values (recipient=None, payload="", msg_id=None) and normalized casing
        self.proto = proto.strip().lower()
        self.msg_type = msg_type.strip().lower()
        self.sender = sender.strip().lower()
        self.recipient = recipient.strip().lower() if recipient else None
        self.payload = payload
        # [ADDED] Unique message ID so offline sync & retries can deduplicate messages
        self.msg_id = msg_id or str(uuid.uuid4())




class ProtocolError(Exception):

    pass


# [ADDED] Escapes backslashes and newlines so multi-line text doesn't break PIPE's '\n' frame delimiter
def _escape_pipe(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\r", "\\r").replace("\n", "\\n")

# [ADDED] Restores escaped '\n', '\r', and '\\' back to original characters when decoding PIPE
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
        # [ADDED] Guardrail to prevent an un-terminated stream from growing memory infinitely
        self._max_frame_bytes = max_frame_bytes

    def feed(self,chunk : bytes) -> list[str]:
        self._buf.extend(chunk)
        lines: list[str] = []

        while True:
            newLine_index = self._buf.find(b"\n")
            if newLine_index == -1:
                # [ADDED] Reject oversized incomplete frames before returning
                if len(self._buf) > self._max_frame_bytes:
                    self._buf.clear()
                    raise ProtocolError("Frame exceeds maximum allowed size")
                break
            raw_line = bytes(self._buf[:newLine_index])
            del self._buf[:newLine_index + 1]
            cleaned = raw_line.rstrip(b"\r")
            try:
                lines.append(cleaned.decode("utf-8"))
            except UnicodeDecodeError as exc:
                raise ProtocolError("Invalid UTF-8 Frame") from exc
        return lines

def decodeMessage(line: str) -> ChatMessage:
    if line.strip() == "":
        raise ProtocolError("Empty Message")
    else:
        if line[0:5] == "PIPE|":
            parts = line.split("|")
            if len(parts) >= 3:
                cmd = parts[1].strip().lower()
                sender = parts[2].strip().lower()
                if not sender:
                    raise ProtocolError("PIPE message missing sender")
                if cmd == "login" and len(parts) == 3:
                    return ChatMessage("pipe", "login", sender, None, "")
                elif cmd == "msg" and len(parts) >= 6:
                    msg_id = parts[3].strip()
                    recipient = parts[4].strip().lower()
                    payload = _unescape_pipe("|".join(parts[5:]))
                    if not msg_id or not recipient:
                        raise ProtocolError("PIPE 'msg' requires msg_id and recipient")
                    return ChatMessage("pipe", "msg", sender, recipient, payload, msg_id=msg_id)
                else:
                    raise ProtocolError("Unsupported or malformed PIPE command")
            else:  # <-- Aligned with `if len(parts) >= 3:` (12 spaces from left)
                raise ProtocolError("Malformed PIPE frame")
        elif line[0] == "{":  # <-- Aligned with `if line[0:5] == "PIPE|":` (8 spaces from left)
            try:
                data = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ProtocolError("Invalid JSON") from exc
            if not isinstance(data, dict):
                raise ProtocolError("JSON frame must be an object")
            msg_type = str(data.get("type", "")).strip().lower()
            # [MODIFIED] Added .lower() so JSON sender casing matches PIPE sender casing
            sender = str(data.get("from", "")).strip().lower()
            if not sender:
                raise ProtocolError("JSON message missing 'from'")
            if msg_type == "login":
                return ChatMessage("json","login",sender, None, "")
            elif msg_type == "msg":
                # [MODIFIED] Added .lower() on recipient and extracted optional "id" for msg_id
                recipient = str(data.get("to", "")).strip().lower()
                text = data.get("text")
                msg_id = str(data.get("id") or uuid.uuid4()).strip()
                if not recipient or not isinstance(text, str):
                    raise ProtocolError("JSON 'msg' requires 'to' and string 'text'")
                return ChatMessage("json", "msg", sender, recipient, text, msg_id=msg_id)
            else:
                raise ProtocolError(f"Unsupported JSON message type: {msg_type!r}")
        else:
            raise ProtocolError("Unknown Protocol Frame")

def encodeMessage(msg: ChatMessage, target_proto: str | None = None) -> bytes:
    # [MODIFIED] Collapsed your duplicate `if not target_proto:` and `else:` branches into
    # one single `proto` variable so validation and formatting aren't written twice.
    # [DELETED] The entire duplicated second half of encodeMessage (`else: if target_proto.lower() == ...`)
    proto = (target_proto or msg.proto or "").strip().lower()

    if proto == "pipe" or proto == "json":
        if not msg.sender:
            raise ProtocolError("Message missing sender")
        elif msg.msg_type == "msg":
            if not msg.recipient:
                raise ProtocolError("Message missing recipient")
            else:
                if proto == "pipe":
                    # [MODIFIED] Added msg.msg_id and escaped payload newlines/backslashes
                    escaped_payload = _escape_pipe(msg.payload)
                    return f"PIPE|MSG|{msg.sender}|{msg.msg_id}|{msg.recipient}|{escaped_payload}\n".encode("utf-8")
                else:
                    # [MODIFIED] Added "id": msg.msg_id field to the JSON payload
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
        elif msg.msg_type == "login":
            if proto == "pipe":
                return f"PIPE|LOGIN|{msg.sender}\n".encode("utf-8")
            else:
                return (json.dumps({"proto": "json", "type": "login", "from": msg.sender}) + "\n").encode("utf-8")
        else:
            raise ProtocolError(f"Unsupported message type: {msg.msg_type!r}")
    else:
        raise ProtocolError("Unknown Protocol Frame")