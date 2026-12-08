# Connected via TCP socket to target host/IP and port (test with local Wi-Fi IP).
# TODO: Receive synced offline messages on reconnect and decode framed protocol messages.
# TODO: Manage client state, per-user chat views/logs, and reconnect logic.

import socket
import threading

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 5000
RECV_BUFFER_SIZE = 4096


def receive_loop(sock: socket.socket) -> None:
    """Continuously read incoming bytes from the server without blocking input."""
    try:
        while True:
            data = sock.recv(RECV_BUFFER_SIZE)
            if not data:
                print("\n[Disconnected] Server closed the connection.")
                break
            # TODO (Step 2+): Pass raw bytes to protocol decoder/framer and display by chat/user.
            print(f"\n[Server raw] {data.decode('utf-8', errors='replace')}")
    except OSError:
        print("\n[Disconnected] Socket closed.")
    finally:
        try:
            sock.close()
        except OSError:
            pass


def start_client(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> None:
    """Connect to the TCP server, start a receiver thread, and send user input."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        print(f"[Connecting] {host}:{port}...")
        sock.connect((host, port))
        print(f"[Connected] Connected to {host}:{port}. Type '/quit' to exit.")

        rx_thread = threading.Thread(target=receive_loop, args=(sock,), daemon=True)
        rx_thread.start()

        try:
            while True:
                line = input()
                if line.strip() == "/quit":
                    break
                # TODO (Step 2+): Encode and frame structured message via protocol module.
                sock.sendall((line + "\n").encode("utf-8"))
        except (KeyboardInterrupt, EOFError):
            print("\n[Exiting] Closing client...")
        except OSError as exc:
            print(f"[Error] Send failed: {exc}")
        finally:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


if __name__ == "__main__":
    target_host = input(f"Server IP [{DEFAULT_HOST}]: ").strip() or DEFAULT_HOST
    port_raw = input(f"Server Port [{DEFAULT_PORT}]: ").strip()
    target_port = int(port_raw) if port_raw else DEFAULT_PORT
    start_client(target_host, target_port)