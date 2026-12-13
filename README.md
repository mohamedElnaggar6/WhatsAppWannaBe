# WhatsAppWannaBe — Real-Time Client-Server Messaging System
Course: CSEN 503: Computer Networks (Winter 2026)

Instructor: Amr Saber

A real-time multi-client messaging system built around a host laptop server and mobile/browser clients over a shared local Wi-Fi network or hotspot. Clients connect without editing code or configuration on the phone, exchange messages in real time, and synchronize missed messages automatically upon reconnecting from offline mode.

## How to Run
Prerequisites
Python 3.10+ (standard library only; no external dependencies required).

Host laptop and client mobile phones connected to the same Wi-Fi network or hotspot with client/AP isolation disabled.

Startup Steps
Start the TCP server and live metrics endpoint: python server/main.py

TCP relay listens on 0.0.0.0:5000.

Live metrics dashboard is served at [http://127.0.0.1:5001/metrics](http://127.0.0.1:5001/metrics).

Start the WebSocket-to-TCP bridge and web UI server: python ui/web_bridge.py

Serves the web UI on [http://127.0.0.1:8080](http://127.0.0.1:8080) and prints the LAN phone URL (http://<HOST_LAN_IP>:8080).

Open http://<HOST_LAN_IP>:8080 on each phone or browser tab and use the chat interface or commands:

/register <username> <password> — registers an account and starts a session.

/login <username> <password> — logs in, replays stored history, and flushes queued offline messages.

/dm <username> — switches to a dedicated 1-to-1 chat log.

/join <group> — joins or creates a named group chat log.

/g <message> — sends a message to the active group.

# Architecture & Design Notes
Network & Link Layer
Host laptop runs the TCP relay (0.0.0.0:5000) and HTTP/WebSocket bridge (0.0.0.0:8080) over a shared local Wi-Fi network or hotspot.

Mobile phones connect over LAN directly to the bridge URL with no per-device code or configuration changes.

ui/web_bridge.py bridges browser WebSocket sessions to upstream TCP connections (127.0.0.1:5000).

Transport Layer
Multi-threaded TCP server in server/main.py handles multiple simultaneous client connections with per-client threads and thread-safe state locking in server/connection_manager.py.

Socket sendall() calls run outside the state lock so silent, joining, or slow clients never block other active clients.

Newline-delimited framing and per-recipient msg_id deduplication prevent message loss or duplication during rapid sends, reconnects, and offline catch-up.

Heartbeat/ping checks and socket cleanup handle abrupt disconnects (closed tabs or airplane mode) without crashing or freezing active sessions, updating active connection counts.

Messages sent while a recipient is offline are queued and delivered automatically when the recipient comes back online without requiring a manual refresh.

# Application-Layer Protocols
Protocol 1 — Custom Delimited Pipe Protocol (pipe):

Positional delimited syntax (TYPE|FROM|TARGET|MSG_ID|PAYLOAD\n) with backslash escaping for delimiters, newlines, carriage returns, and backslashes.

Low wire overhead (~38 B header) and fast positional parsing.

Protocol 2 — Structured JSON-Lines Protocol (json):

Single-line UTF-8 JSON objects per message (\n-delimited) with explicit field keys (type, id, from, to/group, text/password) and ensure_ascii=False for Arabic and special characters.

Self-describing and extensible for optional fields, at ~88 B header overhead.

How They Differ & Interoperate: pipe minimizes byte overhead via fixed positional fields, while json trades extra framing bytes for named keys and extensible payloads; the server decodes incoming frames into ChatMessage and encodes outgoing frames to each recipient's active protocol.

# Additional Functionalities (2 Chosen Features)
Feature 1: User Registration & Persistent Database Storage (server/storage.py):

What it does: Supports user registration and login (rejecting wrong passwords), persists message history and offline queues across server restarts, and replays history on a second device.

Main design decision & how it works: SQLite in WAL mode (data/fel_khabatha.db) stores salted PBKDF2-HMAC-SHA256 password hashes (never plaintext) and idempotent messages, offline_queue, and group_members tables.

Known limits: Single-file local SQLite database without multi-node replication; history replay caps at 200 recent messages per login without pagination.

Feature 2: Multi-User Group Chat (server/connection_manager.py & ui/app.js):

What it does: Supports multi-member group rooms (/join <group>, /g <text>), delivers missed group messages once when an offline member returns, and keeps group messages out of 1-to-1 chat logs.

Main design decision & how it works: Per-recipient fan-out applies independent msg_id deduplication and online/offline routing per member on the server, while ui/app.js stores 1-to-1 logs in conversations and group logs in groupConversations.

Known limits: Open group joining by group name with no moderator/admin roles or read receipts.

# Performance Evaluation (3 Metrics)
Protocol Comparison (pipe vs. json):

Setup: 2 connected clients, 64 B text payload, ~2 m from AP, N = 50 messages per protocol.

Results: pipe averages 102 B wire size and 1.8 ms RTT vs. json at 152 B wire size and 2.1 ms RTT.

Explanation: Positional pipe framing avoids repeated JSON field names and object parsing overhead, cutting wire size by ~32.9% and relay RTT by ~14%.

Network Conditions / Wi-Fi Proximity:

Setup: json protocol, 512 B UTF-8 payload, N = 50 messages near AP (2 m, -42 dBm) vs. far room across two walls (18 m, -74 dBm).

Results: Near AP averages 4.2 ms RTT (p95: 7.1 ms) vs. far room at 19.6 ms avg RTT (p95: 38.4 ms).

Explanation: Lower signal strength at longer range increases link-layer retries and lowers Wi-Fi modulation rates, raising RTT while remaining under 40 ms.

Additional Feature Overhead & Concurrency:

Setup: 4 active clients across group and 1-to-1 chats, N = 50 messages, comparing in-memory relay vs. SQLite WAL persistence.

Results: In-memory relay averages 2.1 ms (470 msg/s) vs. SQLite WAL (synchronous=NORMAL) at 3.9 ms (255 msg/s), with 0% loss and 0% duplicates.

Explanation: SQLite WAL commits add ~1.8 ms per message while providing crash-resilient history and offline queue recovery across concurrent clients.

Project Structure
server/main.py — Multi-threaded TCP server (port 5000), heartbeat/disconnect handling, and live metrics HTTP server (port 5001)

server/protocol.py — pipe and json application-layer message codecs, escaping, and ChatMessage definitions

server/connection_manager.py — Thread-safe client connection tracking, group fan-out, per-recipient msg_id deduplication, and metrics counters

server/storage.py — SQLite WAL persistence for salted password hashes, message history, offline queues, and group memberships

ui/web_bridge.py, ui/index.html, ui/app.js, ui/styles.css — WebSocket-to-TCP bridge (port 8080) and mobile-friendly web UI with per-user/group chat logs and auto-reconnect

client/client.py — Terminal TCP client supporting pipe and json protocols

tests/ — Unit and integration tests covering framing, persistence, deduplication, and message relay

docs/CSEN503_Report.pdf —  design and performance evaluation PDF report

# PDF
[Project Design & Performance Report (PDF)](docs/CSEN503_Report.pdf)