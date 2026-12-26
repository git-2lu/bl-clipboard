import asyncio
import os
import struct
import threading
import time
import pyperclip
from bless import (
    BlessGATTCharacteristic,
    BlessServer,
    GATTAttributePermissions,
    GATTCharacteristicProperties,
)
from dotenv import load_dotenv

load_dotenv()

SERVICE_UUID = os.getenv("CLIP_SERVICE_UUID", "A07498CA-AD5B-474E-940D-16F1FBE7E8CD").strip()
CHAR_UUID = os.getenv("CLIP_CHAR_UUID", "51FF12BB-3ED8-46E5-B4F9-D64E2FEC021B").strip()

last_clipboard_text = ""
state_lock = threading.Lock()
outgoing_queue: asyncio.Queue = None
main_loop: asyncio.AbstractEventLoop = None

rx_buffer = bytearray()
expected_rx_len = None

def on_ble_write(characteristic: BlessGATTCharacteristic, value: bytearray, **kwargs):
    """Receives newly copied text written by Windows."""
    global rx_buffer, expected_rx_len, last_clipboard_text
    rx_buffer.extend(value)

    while True:
        if expected_rx_len is None:
            if len(rx_buffer) >= 4:
                expected_rx_len = struct.unpack("!I", rx_buffer[:4])[0]
                del rx_buffer[:4]
            else:
                break

        if expected_rx_len is not None:
            if len(rx_buffer) >= expected_rx_len:
                payload = bytes(rx_buffer[:expected_rx_len]).decode("utf-8", errors="replace")
                del rx_buffer[:expected_rx_len]
                expected_rx_len = None

                with state_lock:
                    last_clipboard_text = payload
                    pyperclip.copy(payload)

                print(f"[Received] {len(payload.encode('utf-8'))} bytes from Windows")
            else:
                break

def clipboard_watcher():
    """Monitors Arch clipboard and queues new copies to send via BLE notifications."""
    global last_clipboard_text
    try:
        with state_lock:
            last_clipboard_text = pyperclip.paste()
        print("[Clipboard] Arch clipboard ready.")
    except Exception as e:
        print(f"[Clipboard Error] {e}")

    while True:
        time.sleep(0.3)
        try:
            curr = pyperclip.paste()
        except Exception:
            continue

        if not curr:
            continue

        with state_lock:
            if curr != last_clipboard_text:
                last_clipboard_text = curr
                if main_loop and outgoing_queue:
                    main_loop.call_soon_threadsafe(outgoing_queue.put_nowait, curr)

async def main():
    global outgoing_queue, main_loop
    main_loop = asyncio.get_running_loop()
    outgoing_queue = asyncio.Queue()

    server = BlessServer(name="ArchClipSync", loop=main_loop)
    server.write_request_func = on_ble_write

    await server.add_new_service(SERVICE_UUID)
    await server.add_new_characteristic(
        SERVICE_UUID,
        CHAR_UUID,
        GATTCharacteristicProperties.write
        | GATTCharacteristicProperties.write_without_response
        | GATTCharacteristicProperties.notify,
        None,
        GATTAttributePermissions.writeable,
    )
    await server.start()
    print("[BLE Server] Advertising 'ArchClipSync'... Waiting for Windows.")

    threading.Thread(target=clipboard_watcher, daemon=True).start()

    try:
        while True:
            text = await outgoing_queue.get()
            data = text.encode("utf-8")
            packet = struct.pack("!I", len(data)) + data

            chunk_size = 180
            char = server.get_characteristic(CHAR_UUID)
            for i in range(0, len(packet), chunk_size):
                char.value = bytearray(packet[i : i + chunk_size])
                server.update_value(SERVICE_UUID, CHAR_UUID)
                await asyncio.sleep(0.02)

            print(f"[Sent] {len(data)} bytes -> Windows")
    finally:
        await server.stop()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nExiting.")
