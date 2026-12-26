import asyncio
import os
import struct
import threading
import time
import pyperclip
from bleak import BleakClient, BleakScanner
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

def on_ble_notify(_, value: bytearray):
    """Receives newly copied text pushed from Arch Linux."""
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

                print(f"[Received] {len(payload.encode('utf-8'))} bytes from Arch Linux")
            else:
                break

def clipboard_watcher():
    """Monitors Windows clipboard and queues new copies to write to Arch."""
    global last_clipboard_text
    try:
        with state_lock:
            last_clipboard_text = pyperclip.paste()
        print("[Clipboard] Windows clipboard ready.")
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

    threading.Thread(target=clipboard_watcher, daemon=True).start()

    while True:
        try:
            print("[BLE Client] Scanning for ArchClipSync...")
            device = await BleakScanner.find_device_by_filter(
                lambda d, ad: SERVICE_UUID.lower() in [u.lower() for u in (ad.service_uuids or [])],
                timeout=8.0,
            )
            if not device:
                await asyncio.sleep(2)
                continue

            async with BleakClient(device) as client:
                print(f"[Connected] Linked to {device.name or device.address}!")
                await client.start_notify(CHAR_UUID, on_ble_notify)

                while client.is_connected:
                    text = await outgoing_queue.get()
                    data = text.encode("utf-8")
                    packet = struct.pack("!I", len(data)) + data

                    chunk_size = 180
                    for i in range(0, len(packet), chunk_size):
                        await client.write_gatt_char(
                            CHAR_UUID, packet[i : i + chunk_size], response=True
                        )
                    print(f"[Sent] {len(data)} bytes -> Arch Linux")

        except Exception as e:
            print(f"[BLE Client] Disconnected/Retrying ({e})...")
            await asyncio.sleep(3)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nExiting.")
