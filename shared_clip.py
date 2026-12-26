import os
import socket
import struct
import threading
import time
import pyperclip
from dotenv import load_dotenv

load_dotenv()

# Sanitize MAC address (strip quotes/spaces and convert hyphens to colons)
RAW_MAC = os.getenv("PEER_BT_MAC", "").strip().strip('"').strip("'")
PEER_MAC = RAW_MAC.replace("-", ":").upper()
CHANNEL = int(os.getenv("BT_CHANNEL", 22))

last_clipboard_text = ""
state_lock = threading.Lock()
active_conn = None
conn_lock = threading.Lock()

def set_active_conn(sock):
    global active_conn
    with conn_lock:
        if active_conn and active_conn is not sock:
            try:
                active_conn.close()
            except Exception:
                pass
        active_conn = sock

def get_active_conn():
    with conn_lock:
        return active_conn

def recv_exact(sock: socket.socket, num_bytes: int) -> bytes:
    buf = bytearray()
    while len(buf) < num_bytes:
        chunk = sock.recv(num_bytes - len(buf))
        if not chunk:
            raise ConnectionError("Peer disconnected")
        buf.extend(chunk)
    return bytes(buf)

def handle_connection(sock: socket.socket, peer_addr: str):
    """Continuously listens for incoming clipboard text over the open connection."""
    global last_clipboard_text
    print(f"[Connected] Active bidirectional link established with {peer_addr}!")
    set_active_conn(sock)

    try:
        while True:
            header = recv_exact(sock, 4)
            msg_len = struct.unpack("!I", header)[0]
            payload = recv_exact(sock, msg_len).decode("utf-8")

            with state_lock:
                last_clipboard_text = payload
                pyperclip.copy(payload)

            print(f"[Received] {msg_len} bytes")
    except Exception as e:
        print(f"[Disconnected] Link closed ({e})")
    finally:
        with conn_lock:
            if active_conn is sock:
                active_conn = None
        try:
            sock.close()
        except Exception:
            pass

def server_loop():
    """Accepts incoming persistent connection from peer."""
    server_sock = socket.socket(socket.AF_BLUETOOTH, socket.SOCK_STREAM, socket.BTPROTO_RFCOMM)
    try:
        server_sock.bind(("00:00:00:00:00:00", CHANNEL))
        server_sock.listen(1)
        print(f"[Listening] Waiting on channel {CHANNEL}...")
    except Exception as e:
        print(f"[Fatal] Could not bind Bluetooth adapter: {e}")
        os._exit(1)

    while True:
        try:
            client_sock, addr = server_sock.accept()
            if get_active_conn() is None:
                threading.Thread(
                    target=handle_connection, args=(client_sock, addr[0]), daemon=True
                ).start()
            else:
                client_sock.close()
        except Exception as e:
            print(f"[Accept Error] {e}")
            time.sleep(2)

def client_connector_loop():
    """Maintains outgoing persistent connection if not already connected."""
    while True:
        if get_active_conn() is None:
            sock = socket.socket(socket.AF_BLUETOOTH, socket.SOCK_STREAM, socket.BTPROTO_RFCOMM)
            sock.settimeout(5.0)
            try:
                sock.connect((PEER_MAC, CHANNEL))
                sock.settimeout(None)  # Switch to blocking mode once connected
                threading.Thread(
                    target=handle_connection, args=(sock, PEER_MAC), daemon=True
                ).start()
            except Exception as e:
                sock.close()
                print(f"[Connecting...] Waiting for {PEER_MAC} ({e})")
        time.sleep(4)

def watch_local_clipboard():
    """Watches local clipboard and sends new text over the persistent socket."""
    global last_clipboard_text

    # Verify pyperclip works on startup
    try:
        with state_lock:
            last_clipboard_text = pyperclip.paste()
        print("[Clipboard] Backend initialized successfully.")
    except Exception as e:
        print(f"[Clipboard Error] Cannot read clipboard (install wl-clipboard/xclip on Linux): {e}")

    while True:
        time.sleep(0.3)
        try:
            current_text = pyperclip.paste()
        except Exception:
            continue

        if not current_text:
            continue

        should_send = False
        with state_lock:
            if current_text != last_clipboard_text:
                last_clipboard_text = current_text
                should_send = True

        if should_send:
            conn = get_active_conn()
            if conn:
                try:
                    data = current_text.encode("utf-8")
                    header = struct.pack("!I", len(data))
                    conn.sendall(header + data)
                    print(f"[Sent] {len(data)} bytes")
                except Exception as e:
                    print(f"[Send Error] {e}")
            else:
                print("[Skipped] Copied new text, but peer is not connected yet.")

if __name__ == "__main__":
    if len(PEER_MAC) != 17:
        print(f"[Config Error] Invalid PEER_BT_MAC: '{PEER_MAC}'. Expected format AA:BB:CC:11:22:33")
        exit(1)

    print(f"[Config] Target Peer: {PEER_MAC} | Channel: {CHANNEL}")

    threading.Thread(target=server_loop, daemon=True).start()
    threading.Thread(target=client_connector_loop, daemon=True).start()

    try:
        watch_local_clipboard()
    except KeyboardInterrupt:
        print("\nExiting.")
