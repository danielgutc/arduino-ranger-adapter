import asyncio
import contextlib
import json
import os
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from bleak import BleakClient

DEVICE_ADDRESS = "70:3E:97:F5:55:D4"  # Replace with your actual device MAC
NOTIFY_CHARACTERISTICS_TO_TRY = [
    "0000ffe2-0000-1000-8000-00805f9b34fb",
]
PREFERRED_RANGER_COMMAND_WRITE_UUIDS = [
    "0000ffe3-0000-1000-8000-00805f9b34fb",
]

RANGER_COMMAND_SERVICE_URL = os.getenv(
    "RANGER_COMMAND_SERVICE_URL",
    os.getenv("VIRTUAL_RANGER_ENDPOINT", "http://127.0.0.1:8080/ranger-command"),
)
RANGER_COMMAND_SERVICE_TIMEOUT_SEC = float(
    os.getenv(
        "RANGER_COMMAND_SERVICE_TIMEOUT_SEC",
        os.getenv("RANGER_COMMAND_TIMEOUT_SEC", "5"),
    )
)

_event_loop: asyncio.AbstractEventLoop | None = None
_telemetry_queue: asyncio.Queue | None = None
_notification_buffers: dict[str, str] = {}
_TELEMETRY_DEFAULTS = {
    "Lidar": 0,
    "Angle": 0,
    "LeftMotorSpeed": 0,
    "RightMotorSpeed": 0,
}


def _supports_write(properties) -> bool:
    return "write" in properties or "write-without-response" in properties


def _decode_payload(data: bytearray) -> str | None:
    cleaned = bytes(data).replace(b"\x00", b"")
    if not cleaned:
        return ""
    try:
        return cleaned.decode("utf-8")
    except UnicodeDecodeError:
        return None


def _to_number(value):
    if isinstance(value, (int, float)):
        return value
    if value is None:
        return 0
    text = str(value).strip()
    if not text:
        return 0
    try:
        if "." in text:
            return float(text)
        return int(text)
    except ValueError:
        return 0


def _find_json_object_start(buffer: str) -> int:
    object_start = buffer.find("{")
    array_start = buffer.find("[")
    starts = [index for index in (object_start, array_start) if index != -1]
    return min(starts) if starts else -1


def _normalize_telemetry_payload(parsed: dict) -> dict:
    payload = dict(_TELEMETRY_DEFAULTS)
    for key in payload:
        payload[key] = _to_number(parsed.get(key))
    return payload


def _extract_telemetry_payloads(char_uuid: str, text: str | None) -> list[dict]:
    if not text:
        return []

    buffer = _notification_buffers.get(char_uuid, "") + text
    complete_payloads: list[dict] = []
    decoder = json.JSONDecoder()

    while True:
        stripped_buffer = buffer.lstrip()
        if not stripped_buffer:
            buffer = ""
            break

        if stripped_buffer is not buffer:
            buffer = stripped_buffer

        try:
            parsed, end_index = decoder.raw_decode(buffer)
        except json.JSONDecodeError:
            if buffer.startswith("{") or buffer.startswith("["):
                break

            next_json_start = _find_json_object_start(buffer)
            if next_json_start == -1:
                print(f"Dropping non-JSON telemetry suffix from {char_uuid}: {buffer!r}")
                buffer = ""
                break

            dropped = buffer[:next_json_start]
            print(f"Dropping non-JSON telemetry bytes from {char_uuid}: {dropped!r}")
            buffer = buffer[next_json_start:]
            continue

        if isinstance(parsed, dict):
            complete_payloads.append(_normalize_telemetry_payload(parsed))
        else:
            print(f"Ignoring non-object telemetry payload from {char_uuid}: {parsed!r}")
        buffer = buffer[end_index:]

    _notification_buffers[char_uuid] = buffer
    return complete_payloads


def _normalize_ranger_command(response_payload: dict) -> dict[str, int]:
    return {
        "LeftMotorSpeed": int(_to_number(response_payload.get("LeftMotorSpeed"))),
        "RightMotorSpeed": int(_to_number(response_payload.get("RightMotorSpeed"))),
    }


def _request_ranger_command(payload: dict) -> dict[str, int]:
    body = json.dumps(payload).encode("utf-8")
    req = Request(
        RANGER_COMMAND_SERVICE_URL,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urlopen(req, timeout=RANGER_COMMAND_SERVICE_TIMEOUT_SEC) as response:
        response_body = response.read().decode("utf-8")
        parsed = json.loads(response_body or "{}")
        if not isinstance(parsed, dict):
            raise ValueError(f"Ranger command service returned non-object payload: {parsed!r}")
        return _normalize_ranger_command(parsed)


def _format_ranger_command_message(command: dict[str, int]) -> bytes:
    return (json.dumps(command, separators=(",", ":")) + "\n").encode("utf-8")


def _pick_write_characteristic(client) -> object | None:
    writable_characteristics = []
    for service in client.services:
        for characteristic in service.characteristics:
            if _supports_write(characteristic.properties):
                writable_characteristics.append(characteristic)

    for preferred_uuid in PREFERRED_RANGER_COMMAND_WRITE_UUIDS:
        for characteristic in writable_characteristics:
            if characteristic.uuid.lower() == preferred_uuid:
                return characteristic

    return writable_characteristics[0] if writable_characteristics else None


def handle_notification(characteristic, data: bytearray):
    now = datetime.now(timezone.utc).isoformat()
    char_uuid = getattr(characteristic, "uuid", str(characteristic))
    text = _decode_payload(data)
    if text is None:
        print(f"[{now}] Notification from {char_uuid}: raw={bytes(data)!r}")
        return
    if not text.strip():
        return

    print(f"[{now}] Notification chunk from {char_uuid}: {text!r}")
    if _event_loop is None or _telemetry_queue is None:
        print("Telemetry queue is not ready. Dropping payload.")
        return

    payloads = _extract_telemetry_payloads(char_uuid, text)
    if not payloads:
        buffered = _notification_buffers.get(char_uuid, "")
        print(f"[{now}] Buffered partial telemetry from {char_uuid}: {buffered!r}")
        return

    for payload in payloads:
        print(f"[{now}] Telemetry payload: {payload}")
        _event_loop.call_soon_threadsafe(_telemetry_queue.put_nowait, payload)


async def ranger_command_worker(client: BleakClient, write_characteristic):
    write_with_response = "write" in write_characteristic.properties
    while True:
        payload = await _telemetry_queue.get()
        try:
            ranger_command = await asyncio.to_thread(_request_ranger_command, payload)
            print(
                f"Ranger command service response from {RANGER_COMMAND_SERVICE_URL}: "
                f"{ranger_command}"
            )
            await client.write_gatt_char(
                write_characteristic.uuid,
                _format_ranger_command_message(ranger_command),
                response=write_with_response,
            )
            print(f"Forwarded ranger command to BLE via {write_characteristic.uuid}")
        except HTTPError as exc:
            print(f"Ranger command service failed with HTTP {exc.code}: {exc.reason}")
        except URLError as exc:
            print(f"Ranger command service network error: {exc.reason}")
        except json.JSONDecodeError as exc:
            print(f"Ranger command service returned invalid JSON: {exc}")
        except Exception as exc:
            print(f"Ranger command service unexpected error: {exc}")
        finally:
            _telemetry_queue.task_done()


async def main():
    global _event_loop, _telemetry_queue
    _event_loop = asyncio.get_running_loop()
    _telemetry_queue = asyncio.Queue()
    worker_task = None

    try:
        async with BleakClient(DEVICE_ADDRESS) as client:
            write_characteristic = _pick_write_characteristic(client)
            if write_characteristic is None:
                print("No writable BLE characteristic found for ranger commands.")
                return

            worker_task = asyncio.create_task(ranger_command_worker(client, write_characteristic))
            print(
                "Telemetry forwarding enabled -> "
                f"POST {RANGER_COMMAND_SERVICE_URL} -> BLE {write_characteristic.uuid}"
            )
            print("Connected. Scanning for available notify characteristics...")
            for char_uuid in NOTIFY_CHARACTERISTICS_TO_TRY:
                try:
                    await client.start_notify(char_uuid, handle_notification)
                    print(f"Listening on characteristic: {char_uuid}")
                except Exception as exc:
                    print(f"Failed to subscribe to {char_uuid}: {exc}")

            print("Now listening for telemetry data. Press Ctrl+C to stop.")
            while True:
                await asyncio.sleep(1)
    finally:
        if worker_task is not None:
            worker_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker_task


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopped.")
