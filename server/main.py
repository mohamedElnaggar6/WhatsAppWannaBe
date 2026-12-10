from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import time
import socket
import threading
from server.connection_manager import ConnectionManager
from server.protocol import FrameBuffer, ProtocolError, decodeMessage, encodeMessage

# Default host "0.0.0.0" binds to all available IPv4 interfaces on the machine
# (loopback 127.0.0.1 AND local Wi-Fi/hotspot IP), allowing phones on the same
# local network to connect using the laptop's Wi-Fi IPv4 address.
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 5000
METRICS_HTTP_PORT = 5001
RECV_BUFFER_SIZE = 4096
CLIENT_IDLE_TIMEOUT = 6.0  # Detect dead/airplane-mode clients within ~6s

def start_metrics_http_server(manager: ConnectionManager, host: str = DEFAULT_HOST, port: int = METRICS_HTTP_PORT) -> None:
    """Serve live server metrics on http://<host>:5001/metrics (auto-refreshes every 1s)."""

    class MetricsHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            metrics = manager.get_metrics()
            metrics["online_users"] = manager.list_clients()

            if self.path == "/metrics.json":
                body = json.dumps(metrics, indent=2).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            html = f"""<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <meta http-equiv="refresh" content="1">
  <title>CSEN 503 Live Server Metrics</title>
  <style>
    body {{ font-family: system-ui, sans-serif; background: #111; color: #eee; padding: 24px; }}
    .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 16px; }}
    .card {{ background: #1e1e1e; border: 1px solid #333; border-radius: 10px; padding: 16px; }}
    .val {{ font-size: 2rem; font-weight: 700; color: #4ade80; }}
    .lbl {{ font-size: 0.9rem; color: #aaa; margin-top: 4px; }}
  </style>
</head>
<body>
  <h2>CSEN 503 Real-Time Messaging Server Metrics</h2>
  <div class="grid">
    <div class="card"><div class="val">{metrics['active_connections']}</div><div class="lbl">Active Connections</div></div>
    <div class="card"><div class="val">{metrics['messages_relayed']}</div><div class="lbl">Messages Relayed</div></div>
    <div class="card"><div class="val">{metrics['messages_per_sec']}</div><div class="lbl">Throughput (msg/s)</div></div>
    <div class="card"><div class="val">{metrics['messages_queued']}</div><div class="lbl">Offline Queued</div></div>
    <div class="card"><div class="val">{metrics['duplicates_dropped']}</div><div class="lbl">Duplicates Dropped</div></div>
  </div>
  <p style="margin-top:16px;color:#aaa;">Online users: {", ".join(metrics["online_users"]) or "none"}</p>
</body>
</html>""".encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)

        def log_message(self, format: str, *args: object) -> None:
            # Suppress noisy HTTP access logs in the server terminal
            return

    httpd = ThreadingHTTPServer((host, port), MetricsHandler)
    t = threading.Thread(target=httpd.serve_forever, name="MetricsHTTP", daemon=True)
    t.start()
    print(f"[METRICS UI] Live dashboard available at http://127.0.0.1:{port}/metrics")


def metrics_ticker(manager: ConnectionManager, interval: float = 1.0) -> None:
    """
    Background thread that prints live metrics every second whenever state changes
    (or every 5s as a status heartbeat), giving instant visual feedback during bursts.
    """
    last_snapshot: tuple[int, int, int, int] | None = None
    ticks_since_print = 0

    while True:
        time.sleep(interval)
        m = manager.get_metrics()
        snapshot = (
            int(m["active_connections"]),
            int(m["messages_relayed"]),
            int(m["messages_queued"]),
            int(m["duplicates_dropped"]),
        )
        ticks_since_print += 1
        if snapshot != last_snapshot or ticks_since_print >= 5:
            print(
                f"[METRICS] active={m['active_connections']} | "
                f"relayed={m['messages_relayed']} | "
                f"rate={m['messages_per_sec']} msg/s | "
                f"queued={m['messages_queued']} | "
                f"dups={m['duplicates_dropped']}"
            )
            last_snapshot = snapshot
            ticks_since_print = 0


def handle_client(conn: socket.socket, addr: tuple[str, int], manager: ConnectionManager) -> None:
    """
    Runs in its own thread for a single connected client socket (`conn`).
    Reads incoming TCP byte streams, reassembles delimited frames, decodes
    protocol messages, routes or queues traffic, and guarantees thread-safe cleanup.
    """
    # Use temporary "ip:port" ID until the client sends an explicit LOGIN frame
    client_id = f"{addr[0]}:{addr[1]}"
    is_logged_in = False
    manager.add_client(client_id, conn)
    print(f"[CONNECT] {client_id} joined | Active: {manager.get_metrics()['active_connections']}")

    try:
        # Per-connection FrameBuffer prevents partial TCP chunks or coalesced
        # packets from corrupting messages or mixing across client threads.
        frame_buf = FrameBuffer()
        conn.settimeout(CLIENT_IDLE_TIMEOUT)

        # `with conn:` ensures the underlying OS socket descriptor is closed on exit
        with conn:
            while True:
                # Blocks until bytes arrive, peer closes connection, or socket errors
                data = conn.recv(RECV_BUFFER_SIZE)

                # Empty bytes `b""` in TCP means the peer performed an orderly shutdown
                if not data:
                    print(f"[DISCONNECT] {client_id} closed connection cleanly.")
                    break



                # Feed raw bytes into the stream buffer to extract complete '\n' frames
                try:
                    lines = frame_buf.feed(data)
                except ProtocolError as exc:
                    # Drop connection on framing/UTF-8 violations (e.g., oversized stream)
                    print(f"[PROTOCOL ERROR] from {client_id}: {exc}")
                    break

                for line in lines:
                    # Transport-level heartbeat ping (keeps airplane-mode detection fast)
                    if line == "PING":
                        conn.sendall(b"PONG\n")
                        continue

                    print(f"[RECV] from {client_id} ({len(line)} chars): {line!r}")
                    # Parse each complete frame into a normalized ChatMessage (PIPE or JSON)
                    try:
                        msg = decodeMessage(line)
                    except ProtocolError as exc:
                        # Ignore single malformed frames without killing a healthy session
                        print(f"[BAD MESSAGE] from {client_id}: {exc}")
                        continue

                    print(f"[DECODED] from {client_id}: {msg.proto} {msg.msg_type} -> {msg.payload!r}")

                    if msg.msg_type == "login":
                        old_id = client_id
                        # Atomically swap temporary "ip:port" key for the authenticated username,
                        # record which wire protocol ("pipe" or "json") this client speaks,
                        # and flush any offline messages queued while they were disconnected.
                        client_id = manager.bind_user(old_id, msg.sender, conn, msg.proto)
                        is_logged_in = True
                        print(f"[LOGIN] {old_id} logged in as {client_id} ({msg.proto})")

                    elif msg.msg_type == "msg":
                        # Reject messages before LOGIN so unauthenticated sockets cannot route traffic
                        if not is_logged_in:
                            print(f"[REJECT] Unauthenticated message from {client_id}")
                            continue

                        # Enforce authenticated identity on `msg.sender` to prevent sender spoofing
                        msg.sender = client_id

                        # Look up recipient's live socket AND their preferred wire protocol
                        target_conn, target_proto = manager.get_client_target(msg.recipient)

                        if target_conn is not None:
                            # Deduplicate live retries carrying an already-delivered msg_id
                            if not manager.mark_message_seen(msg.recipient, msg.msg_id):
                                print(f"[DUPLICATE] Dropped live retry {msg.msg_id} for {msg.recipient}")
                                continue

                            # Translate the message into the recipient's active protocol (PIPE <-> JSON)
                            wire_bytes = encodeMessage(msg, target_proto=target_proto)
                            try:
                                target_conn.sendall(wire_bytes)
                            except OSError as exc:
                                print(f"[SEND ERROR] to {msg.recipient}: {exc}")
                                # Socket broke mid-send; queue message for delivery when recipient reconnects
                                manager.queue_offline_message(msg)
                                continue

                            manager.increment_messages_relayed(1)
                            print(f"[RELAY] {client_id} -> {msg.recipient} ({msg.proto} -> {target_proto})")
                        else:
                            # Recipient is offline: store in ordered queue with msg_id deduplication
                            if manager.queue_offline_message(msg):
                                print(f"[QUEUED] {client_id} -> {msg.recipient} offline (id={msg.msg_id})")
                            else:
                                print(f"[DUPLICATE] Dropped offline retry {msg.msg_id} for {msg.recipient}")

    except TimeoutError:
        # Occurs when a client enters airplane mode and stops sending PING heartbeats
        print(f"[TIMEOUT] {client_id} stopped responding (airplane mode / link drop).")
    except ConnectionResetError:
        # Occurs when a client drops abruptly (e.g., killing the app or toggling airplane mode)
        print(f"[DROP] {client_id} reset the connection.")
    except OSError as exc:
        # Catch remaining socket/network errors so one bad client never crashes the server
        print(f"[SOCKET ERROR] {client_id}: {exc}")
    finally:
        # Pass `expected_conn=conn` so an old dead socket cannot accidentally delete
        # a newer socket if the same user already reconnected under `client_id`.
        manager.remove_client(client_id, expected_conn=conn)
        print(f"[CLEANUP] {client_id} removed | Active: {manager.get_metrics()['active_connections']}")


def start_server(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> None:
    """
    Create a listening TCP socket, bind to (host, port), and spawn a daemon
    thread for every accepted client connection.
    """
    manager = ConnectionManager()
    """Start TCP chat server, live 1s metrics ticker, and HTTP metrics dashboard."""
    threading.Thread(target=metrics_ticker, args=(manager, 1.0), name="MetricsTicker", daemon=True).start()
    start_metrics_http_server(manager, host=host, port=METRICS_HTTP_PORT)

    # AF_INET = IPv4; SOCK_STREAM = TCP (reliable, ordered byte stream)
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_sock:
        # SO_REUSEADDR lets the server restart immediately on the same port
        # without waiting for the OS TIME_WAIT state to expire.
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        server_sock.bind((host, port))
        server_sock.listen()
        print(f"[SERVER STARTED] Listening on {host}:{port}")

        while True:
            # Blocks until a client completes the TCP 3-way handshake
            conn, addr = server_sock.accept()

            # Spawn a dedicated thread per client so:
            # 1. Accepting new clients is never delayed by an active client.
            # 2. A slow or silent client never blocks messages between other clients.
            # daemon=True allows the Python process to exit cleanly on Ctrl+C.
            client_thread = threading.Thread(
                target=handle_client,
                args=(conn, addr, manager),
                name=f"Client-{addr[0]}:{addr[1]}",
                daemon=True,
            )
            client_thread.start()


if __name__ == "__main__":
    start_server()