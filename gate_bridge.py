#!/usr/bin/env python3
"""Sentinel Nexus Mac-to-Cloud Gate Bridge.

Polls your Render cloud server (/api/gate/poll) and triggers your local
USB-connected Arduino Nano / LC Technology gate relay whenever an approved
WhatsApp button tap or Admin 'Test Open Gate' click arrives.
"""

from __future__ import annotations

import argparse
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path

# Ensure sibling relay.py can be imported regardless of current working directory
sys.path.insert(0, str(Path(__file__).resolve().parent))
import relay  # noqa: E402


DEFAULT_CLOUD_URL = "https://sentinel-nexus-h4lw.onrender.com"
DEFAULT_DEVICE_KEY = "sentinel2026"
DEFAULT_DEVICE_ID = "mac-arduino-bridge"


def build_ssl_context() -> ssl.SSLContext:
    try:
        import certifi  # type: ignore

        return ssl.create_default_context(cafile=certifi.where())
    except Exception:
        pass
    for ca_file in ("/etc/ssl/cert.pem", "/private/etc/ssl/cert.pem"):
        if os.path.exists(ca_file):
            return ssl.create_default_context(cafile=ca_file)
    return ssl.create_default_context()


def now_str() -> str:
    return datetime.now().strftime("%H:%M:%S")


def resolve_serial_port(requested: str | None) -> str | None:
    if requested:
        if os.path.exists(requested):
            os.environ["GATE_RELAY_PORT"] = requested
            return requested
        detected = relay.detect_serial_port()
        if detected:
            print(
                f"[{now_str()}] Note: '{requested}' not found — auto-detected '{detected}' instead.",
                flush=True,
            )
            os.environ["GATE_RELAY_PORT"] = detected
            return detected
        return None
    return relay.detect_serial_port()


def poll_once(poll_url: str, ssl_ctx: ssl.SSLContext, timeout: float = 15.0) -> tuple[int, str]:
    req = urllib.request.Request(
        poll_url,
        headers={"User-Agent": "SentinelNexus-GateBridge/1.0"},
        method="GET",
    )
    with urllib.request.urlopen(req, timeout=timeout, context=ssl_ctx) as resp:
        body = resp.read().decode("utf-8", errors="ignore").strip()
        return resp.status, body


def main() -> int:
    parser = argparse.ArgumentParser(description="Sentinel Nexus Cloud-to-Arduino Gate Bridge")
    parser.add_argument("--url", default=os.getenv("SENTINEL_CLOUD_URL", DEFAULT_CLOUD_URL))
    parser.add_argument("--key", default=os.getenv("GATE_DEVICE_KEY", DEFAULT_DEVICE_KEY))
    parser.add_argument("--device", default="", help="Optional USB serial port (auto-detected if omitted)")
    parser.add_argument("--id", dest="device_id", default=DEFAULT_DEVICE_ID)
    parser.add_argument("--interval", type=float, default=1.5, help="Poll interval in seconds")
    args = parser.parse_args()

    base_url = args.url.rstrip("/")
    query = urllib.parse.urlencode({"key": args.key, "device": args.device_id})
    poll_url = f"{base_url}/api/gate/poll?{query}"
    ssl_ctx = build_ssl_context()

    port = resolve_serial_port(args.device.strip() or None)

    print("=" * 62)
    print("  SENTINEL NEXUS — CLOUD GATE RELAY BRIDGE")
    print("=" * 62)
    print(f"  Cloud Server : {base_url}")
    print(f"  Device ID    : {args.device_id}")
    print(f"  Arduino Port : {port or 'NOT DETECTED YET (plug in USB cable)'}")
    print(f"  Poll Rate    : every {args.interval:.1f}s")
    print("=" * 62)
    print("  Listening for WhatsApp 'Approve Gate' & Dashboard signals...")
    print("  Press Ctrl+C to stop.\n", flush=True)

    connected = False
    last_err = ""

    try:
        while True:
            try:
                status, body = poll_once(poll_url, ssl_ctx)
                if status == 200:
                    if not connected:
                        print(
                            f"[{now_str()}] CONNECTED to Render cloud queue! Standing by for gate signals...",
                            flush=True,
                        )
                        connected = True
                        last_err = ""

                    if body.upper() == "OPEN":
                        print(f"[{now_str()}] >>> OPEN SIGNAL RECEIVED FROM CLOUD! <<<", flush=True)
                        # Re-check port in case USB cable was replugged
                        active_port = resolve_serial_port(args.device.strip() or None)
                        if not active_port:
                            print(
                                f"[{now_str()}] ERROR: Arduino Nano not detected on USB! Check the cable.",
                                flush=True,
                            )
                        else:
                            result = relay.trigger_gate_open(duration=1.5)
                            if result.get("ok"):
                                print(f"[{now_str()}] RELAY CLICKED! {result.get('message', '')}", flush=True)
                            else:
                                print(f"[{now_str()}] RELAY ERROR: {result.get('error', result)}", flush=True)
            except urllib.error.HTTPError as exc:
                msg = f"HTTP {exc.code}: {exc.reason}"
                if exc.code == 403:
                    msg += " (check GATE_DEVICE_KEY matches Render)"
                if msg != last_err:
                    print(f"[{now_str()}] Cloud warning: {msg}", flush=True)
                    last_err = msg
                connected = False
            except Exception as exc:
                msg = str(exc)
                if msg != last_err:
                    print(f"[{now_str()}] Waiting for cloud server ({msg})...", flush=True)
                    last_err = msg
                connected = False

            time.sleep(max(0.5, args.interval))
    except KeyboardInterrupt:
        print(f"\n[{now_str()}] Sentinel Nexus Gate Bridge stopped.")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
