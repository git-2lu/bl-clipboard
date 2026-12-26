import os
import socket
import struct
import threading
import time
import pyperclip
from dotenv import load_dotenv

load_dotenv()

PEER_MAC = os.getenv("PEER_BT_MAC")
CHANNEL = int(os.getenv("BT_CHANNEL", 4))

# Shared state to prevent infinite copy-paste loops
last_clipboard_text = ""
state_lock = threading.Lock()


def send_text_to_peer(text: str):
    """Connects to the peer's RFCOMM socket and sends length-prefixed UTF-8 text."""
    if not PEER_MAC:
        print("[Error] PEER_BT_MAC not set in .env")
        return

    sock = socket.socket(socket.AF_BLUETOOTH, socket.SOCK_STREAM, socket.BTPROTO_RFCOMM)
    sock.settimeout(5.0)
    try:
        sock.connect((PEER_MAC, CHANNEL))
        data = text.encode("utf-8")
        # Pack the payload length as a 4-byte unsigned integer (network byte order)
        header = struct.pack("!I", len(data))
        sock.sendall(header + data)
        print(f"[Sent] {len(data)} bytes -> {PEER_MAC}")
    except Exception as e:
        print(f"[Send Failed] Could not reach peer ({PEER_MAC}): {e}")
    finally:
        sock.close()


def recv_exact(sock: socket.socket, num_bytes: int) -> bytes:
    """Helper to ensure exact byte count is read from the stream."""
    buf = bytearray()
    while len(buf) < num_bytes:
        chunk = sock.recv(num_bytes - len(buf))
        if not chunk:
            raise ConnectionError("Socket closed prematurely")
        buf.extend(chunk)
    return bytes(buf)


def server_listener():
    """Listens for incoming clipboard data on the default local Bluetooth adapter."""
    global last_clipboard_text

    server_sock = socket.socket(socket.AF_BLUETOOTH, socket.SOCK_STREAM, socket.BTPROTO_RFCOMM)
    try:
        # "00:00:00:00:00:00" automatically binds to the local Bluetooth adapter
        server_sock.bind(("00:00:00:00:00:00", CHANNEL))
        server_sock.listen(1)
        print(f"[Listening] Ready on local Bluetooth adapter (Channel {CHANNEL})...")
    except Exception as e:
        print(f"[Fatal] Could not bind to Bluetooth adapter: {e}")
        os._exit(1)

    while True:
        try:
            client_sock, addr = server_sock.accept()
            with client_sock:
                # Read 4-byte length header
                header = recv_exact(client_sock, 4)
                msg_len = struct.unpack("!I", header)[0]

                # Read exact text payload
                payload = recv_exact(client_sock, msg_len).decode("utf-8")

                # Update local clipboard safely without triggering the sender loop
                with state_lock:
                    last_clipboard_text = payload
                    pyperclip.copy(payload)

                print(f"[Received] {msg_len} bytes from {addr[0]}")
        except Exception as e:
            print(f"[Receive Error] {e}")


def watch_local_clipboard():
    """Polls local clipboard for changes and pushes only newly copied text."""
    global last_clipboard_text

    # Initialize with current clipboard content so we don't send old data on startup
    try:
        with state_lock:
            last_clipboard_text = pyperclip.paste()
    except Exception:
        last_clipboard_text = ""

    print("[Watcher] Monitoring local clipboard for new copies...")

    while True:
        time.sleep(0.4)
        try:
            current_text = pyperclip.paste()
        except Exception:
            # Clipboard might be temporarily locked by another app or contain non-text (images/files)
            continue

        if not current_text:
            continue

        should_send = False
        with state_lock:
            if current_text != last_clipboard_text:
                last_clipboard_text = current_text
                should_send = True

        if should_send:
            # Run send in a separate thread so network timeouts don't block clipboard polling
            threading.Thread(target=send_text_to_peer, args=(current_text,), daemon=True).start()


if __name__ == "__main__":
    if not PEER_MAC:
        print("Please configure PEER_BT_MAC in your .env file.")
        exit(1)

    listener_thread = threading.Thread(target=server_listener, daemon=True)
    listener_thread.start()

    try:
        watch_local_clipboard()
    except KeyboardInterrupt:
        print("\nExiting clipboard sync.")
