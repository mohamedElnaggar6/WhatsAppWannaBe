import socket
import threading
from server.connection_manager import ConnectionManager

# Default host "0.0.0.0" binds to all available IPv4 interfaces on the laptop
# (loopback 127.0.0.1 AND local Wi-Fi/hotspot IP), allowing phones on the same
# local network to connect using the laptop's Wi-Fi IPv4 address.
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 5000
RECV_BUFFER_SIZE = 4096


def handle_client(conn: socket.socket, addr: tuple[str, int], manager: ConnectionManager) -> None:
    """
    Runs in its own thread for a single connected client socket (`conn`).
    Reads incoming bytes, handles disconnects cleanly, and guarantees cleanup
    in the `finally` block without affecting any other client thread.
    """
    # Temporary ID until the client sends an explicit identifier/login
    client_id = f"{addr[0]}:{addr[1]}"
    manager.add_client(client_id, conn)
    print(f"[CONNECT] {client_id} joined | Active: {manager.get_metrics()['active_connections']}")

    try:
        # `with conn:` ensures the socket is closed when leaving this block
        with conn:
            while True:
                # Blocks until data arrives, client closes connection (returns b""),
                # or a network/socket error occurs.
                data = conn.recv(RECV_BUFFER_SIZE)

                # An empty bytes object `b""` in TCP means the peer performed an
                # orderly shutdown (closed its socket / app).
                if not data:
                    print(f"[DISCONNECT] {client_id} closed connection cleanly.")
                    break

                # TODO (Step 2+): Pass raw bytes/frames to application-layer parser,
                # route messages to target client(s), and update metrics.
                manager.increment_messages_relayed(1)
                print(f"[RECV] from {client_id} ({len(data)} bytes): {data!r}")

    except ConnectionResetError:
        # Common on Windows/Linux when a client drops abruptly (e.g., killing app
        # or toggling airplane mode while sending/receiving).
        print(f"[DROP] {client_id} reset the connection.")
    except OSError as exc:
        # Catches other socket/network errors without crashing the server process.
        print(f"[SOCKET ERROR] {client_id}: {exc}")
    finally:
        # Always detach and clean up this client so active_connections stays accurate
        # and other clients continue unaffected.
        manager.remove_client(client_id)
        print(f"[CLEANUP] {client_id} removed | Active: {manager.get_metrics()['active_connections']}")


def start_server(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> None:
    """
    Create a listening TCP socket, bind to (host, port), and spawn a daemon
    thread for every accepted client connection.
    """
    manager = ConnectionManager()

    # AF_INET = IPv4; SOCK_STREAM = TCP (reliable, ordered byte stream)
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_sock:
        # SO_REUSEADDR lets you restart the server quickly on the same port
        # without waiting for the OS TIME_WAIT state to expire.
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        # Bind to all local interfaces on `port`
        server_sock.bind((host, port))

        # Start listening for incoming TCP SYN handshakes
        server_sock.listen()
        print(f"[SERVER STARTED] Listening on {host}:{port}")

        while True:
            # Blocks until a new client completes the TCP 3-way handshake
            conn, addr = server_sock.accept()

            # Spawn a dedicated thread per client so:
            # 1. Accepting new clients is never delayed by an active client.
            # 2. A silent or slow client never blocks messages between other clients.
            # daemon=True allows the Python process to exit cleanly if interrupted.
            client_thread = threading.Thread(
                target=handle_client,
                args=(conn, addr, manager),
                name=f"Client-{addr[0]}:{addr[1]}",
                daemon=True,
            )
            client_thread.start()


if __name__ == "__main__":
    start_server()