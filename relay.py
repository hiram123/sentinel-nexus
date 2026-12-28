"""Gate relay controller for Sentinel Nexus (Arduino Nano + LC Technology STC15F104W + Wi-Fi HTTP)."""

from __future__ import annotations

import glob
import os
import select
import termios
import threading
import time
import urllib.request
from typing import Any

# LC Technology ESP8266 Relay v1.0 (STC15F104W) 9600-baud hex commands
RELAY_ON_CMD = b"\xA0\x01\x01\xA2"
RELAY_OFF_CMD = b"\xA0\x01\x00\xA1"

_RELAY_LOCK = threading.Lock()


def detect_serial_port() -> str | None:
    """Return configured GATE_RELAY_PORT or auto-detect Arduino/USB-to-TTL on macOS/Linux."""
    configured = os.getenv("GATE_RELAY_PORT", "").strip()
    if configured:
        return configured

    for pattern in ("/dev/cu.usbserial-*", "/dev/cu.wchusbserial*", "/dev/ttyUSB*", "/dev/ttyACM*"):
        matches = sorted(glob.glob(pattern))
        if matches:
            return matches[0]
    return None


def get_relay_status() -> dict[str, Any]:
    url = os.getenv("GATE_RELAY_URL", "").strip()
    if url:
        return {"configured": True, "mode": "http", "target": url}
    port = detect_serial_port()
    if port:
        return {"configured": True, "mode": "serial", "target": port}
    return {"configured": False, "mode": "none", "target": ""}


def _configure_9600_8n1(fd: int) -> None:
    attrs = termios.tcgetattr(fd)
    attrs[0] = 0  # iflag
    attrs[1] = 0  # oflag
    attrs[2] = termios.CS8 | termios.CREAD | termios.CLOCAL  # cflag
    attrs[3] = 0  # lflag
    attrs[4] = termios.B9600  # ispeed
    attrs[5] = termios.B9600  # ospeed
    attrs[6][termios.VMIN] = 0
    attrs[6][termios.VTIME] = 1
    termios.tcsetattr(fd, termios.TCSANOW, attrs)


def _read_available(fd: int, timeout: float = 0.6) -> str:
    end = time.monotonic() + timeout
    chunks: list[bytes] = []
    while time.monotonic() < end:
        remaining = max(0.05, end - time.monotonic())
        ready, _, _ = select.select([fd], [], [], remaining)
        if not ready:
            break
        data = os.read(fd, 256)
        if not data:
            break
        chunks.append(data)
    return b"".join(chunks).decode("utf-8", errors="ignore")


def _pulse_serial(port: str, duration: float = 1.5) -> dict[str, Any]:
    with _RELAY_LOCK:
        fd = os.open(port, os.O_RDWR | os.O_NOCTTY | os.O_NONBLOCK)
        try:
            _configure_9600_8n1(fd)
            os.set_blocking(fd, True)
            # Wait for Arduino Nano DTR auto-reset bootloader (~1.8s)
            boot_msg = _read_available(fd, timeout=2.0)

            if "SENTINEL_NANO_READY" in boot_msg:
                os.write(fd, b"OPEN\n")
                termios.tcdrain(fd)
                reply = _read_available(fd, timeout=duration + 1.0)
                return {
                    "ok": True,
                    "mode": "arduino-nano",
                    "port": port,
                    "duration": duration,
                    "reply": reply.strip(),
                    "message": f"Arduino Nano pulsed gate relay on {port} ({reply.strip() or 'OK'}).",
                }

            # Fallback: send both Arduino OPEN command and raw LC Tech hex bytes
            os.write(fd, b"OPEN\n")
            termios.tcdrain(fd)
            reply = _read_available(fd, timeout=0.5)
            if "GATE_OPENING" in reply:
                reply += _read_available(fd, timeout=duration + 0.8)
                return {
                    "ok": True,
                    "mode": "arduino-nano",
                    "port": port,
                    "duration": duration,
                    "reply": reply.strip(),
                    "message": f"Arduino Nano pulsed gate relay on {port}.",
                }

            os.write(fd, RELAY_ON_CMD)
            termios.tcdrain(fd)
            time.sleep(duration)
            os.write(fd, RELAY_OFF_CMD)
            termios.tcdrain(fd)
            return {
                "ok": True,
                "mode": "serial",
                "port": port,
                "duration": duration,
                "message": f"Gate relay pulsed ON for {duration:.1f}s on {port}.",
            }
        finally:
            os.close(fd)


def trigger_gate_open(duration: float = 1.5) -> dict[str, Any]:
    """Pulse the gate relay ON for `duration` seconds then OFF."""
    url = os.getenv("GATE_RELAY_URL", "").strip()
    if url:
        try:
            req = urllib.request.Request(url, method="POST")
            with urllib.request.urlopen(req, timeout=8) as resp:
                return {
                    "ok": 200 <= resp.status < 300,
                    "mode": "http",
                    "target": url,
                    "message": f"Triggered Wi-Fi gate relay at {url} (HTTP {resp.status}).",
                }
        except Exception as exc:
            return {"ok": False, "mode": "http", "error": f"Wi-Fi relay error: {exc}"}

    port = detect_serial_port()
    if not port:
        return {
            "ok": False,
            "mode": "none",
            "error": "No Arduino or USB-to-TTL relay adapter detected.",
        }

    try:
        return _pulse_serial(port, duration=duration)
    except Exception as exc:
        return {"ok": False, "mode": "serial", "port": port, "error": f"Serial error on {port}: {exc}"}
