# TODO: Implement application-layer message protocols/formats here.
import json
from typing import Protocol

class ChatMessage:
    def __init__(self, proto, msg_type, sender, recipient, payload):
        self.proto = proto
        self.msg_type = msg_type
        self.sender = sender
        self.recipient = recipient
        self.payload = payload




class ProtocolError(Exception):

    pass

class FrameBuffer:
    def __init__(self):
        self._buf = bytearray()

    def feed(self,chunk : bytes) -> list[str]:
        self._buf.extend(chunk)
        lines: list[str] = []

        while True:
            newLine_index = self._buf.find(b"\n")
            if newLine_index == -1:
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
        raise ProtocolError("Emtpy Message")
    else:
        if line[0:5] == "PIPE|":
            parts = line.split("|")
            if len(parts) >= 3:
                cmd = parts[1].lower()
                sender = parts[2].lower()
                if not sender:
                    raise ProtocolError("PIPE message missing sender")
                if cmd == "login" and len(parts) == 3:
                    return ChatMessage("pipe","login",sender,None,"")
                elif cmd == "msg" and len(parts) >= 5:
                    recipient = parts[3].strip()
                    payload = "|".join(parts[4:])
                    return ChatMessage("pipe","msg",sender, recipient, payload)
                else:
                       raise ProtocolError()
        elif line[0] == "{":
            try:
                data = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ProtocolError("Invalid JSON") from exc
            if not isinstance(data, dict):
                raise ProtocolError("JSON frame must be an object")
            msg_type = str(data.get("type","")).lower()
            sender = str(data.get("from","")).strip()
            if not sender:
                raise ProtocolError("JSON message missing 'from'")
            if msg_type == "login":
                return ChatMessage("json","login",sender, None, "")
            elif msg_type == "msg":
                recipient = str(data.get("to","")).strip()
                text = data.get("text")
                if not recipient or not isinstance(text, str):
                    raise ProtocolError("JSON 'msg' requires 'to' and string 'text'")
                return ChatMessage("json","msg",sender, recipient, text)
            else:
                raise ProtocolError(f"Unsupported JSON message type: {msg_type!r}")
        else:
            raise ProtocolError("Unknown Protocol Frame")

def encodeMessage(msg : ChatMessage, target_proto : str | None = None) -> bytes:
    if not target_proto:
        if str(msg.proto).lower() == "pipe" or str(msg.proto).lower() == "json":
            if not msg.sender:
                raise ProtocolError()
            elif msg.msg_type == "msg":
                if not msg.recipient:
                    raise ProtocolError()
                else:
                    if str(msg.proto).lower() == "pipe":
                        return f"PIPE|MSG|{msg.sender}|{msg.recipient}|{msg.payload}\n".encode("utf-8")
                    else:
                        return (json.dumps({"proto": "json", "type": "msg", "from": msg.sender,
                                                    "to": msg.recipient, "text": msg.payload}) + "\n").encode("utf-8")
            elif msg.msg_type == "login":
                if str(msg.proto).lower() == "pipe":
                    return f"PIPE|LOGIN|{msg.sender}\n".encode("utf-8")
                else:
                    return (json.dumps({"proto": "json", "type": "login", "from": msg.sender}) + "\n").encode("utf-8")
            else:
                raise ProtocolError()
        else:
            raise ProtocolError("Unknown Protocol Frame")
    else:
        if target_proto.lower() == "pipe" or target_proto.lower() == "json":
            if not msg.sender:
                raise ProtocolError()
            if msg.msg_type == "msg":
                if not msg.recipient:
                    raise ProtocolError()
                else:
                    if target_proto.lower() == "pipe":
                        return f"PIPE|MSG|{msg.sender}|{msg.recipient}|{msg.payload}\n".encode("utf-8")
                    else:
                        return (json.dumps({"proto": "json", "type": "msg", "from": msg.sender,
                                                    "to": msg.recipient, "text": msg.payload}) + "\n").encode("utf-8")
            elif msg.msg_type == "login":
                if target_proto.lower() == "pipe":
                    return f"PIPE|LOGIN|{msg.sender}\n".encode("utf-8")
                else:
                    return (json.dumps({"proto": "json", "type": "login", "from": msg.sender}) + "\n").encode("utf-8")
            else:
                raise ProtocolError()
        else:
            raise ProtocolError("Unknown Protocol Frame")