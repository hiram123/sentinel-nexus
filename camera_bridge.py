#!/usr/bin/env python3
"""Sentinel Nexus Local RTSP / RTSPS (Wyze Cam Pan v3) Camera Bridge.

Connects to a local Wyze Cam Pan v3 (rtsps://...) or any IP/RTSP camera on the
same Wi-Fi network, grabs live JPEG frames using bundled ffmpeg (imageio-ffmpeg),
and pushes them to the Sentinel Nexus cloud dashboard on Render so the
"Cameras (LPR & Face)" tab displays the live stream and runs AI Face/Plate checks.

Example:
  python3 camera_bridge.py \
    --rtsp "rtsps://sentinel:sentinel2026@192.168.68.53:322/stream0" \
    --camera-id 2 \
    --url "https://sentinel-nexus-h4lw.onrender.com" \
    --key "sentinel2026"
"""

from __future__ import annotations

import argparse
import os
import shutil
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request


def find_ffmpeg() -> str:
    found = shutil.which("ffmpeg")
    if found:
        return found
    try:
        import imageio_ffmpeg  # type: ignore

        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        pass
    raise SystemExit(
        "ffmpeg not found. Run: python3 -m pip install --user imageio-ffmpeg"
    )


def build_ssl_context() -> ssl.SSLContext:
    try:
        import certifi  # type: ignore

        return ssl.create_default_context(cafile=certifi.where())
    except Exception:
        return ssl.create_default_context()


def push_frame(base_url: str, camera_id: int, key: str, jpeg_bytes: bytes, ctx: ssl.SSLContext) -> None:
    endpoint = f"{base_url.rstrip('/')}/api/cameras/{camera_id}/push-frame?key={urllib.parse.quote(key)}"
    req = urllib.request.Request(
        endpoint,
        data=jpeg_bytes,
        method="POST",
        headers={"Content-Type": "image/jpeg"},
    )
    with urllib.request.urlopen(req, timeout=8, context=ctx) as resp:
        resp.read()


def stream_loop(rtsp_url: str, base_url: str, camera_id: int, key: str, fps: float, width: int) -> None:
    ffmpeg = find_ffmpeg()
    ssl_ctx = build_ssl_context()
    safe_label = rtsp_url.split("@")[-1] if "@" in rtsp_url else rtsp_url

    print("============================================================")
    print("  SENTINEL NEXUS — WYZE / RTSPS LIVE CAMERA BRIDGE")
    print("============================================================")
    print(f"  Camera Stream : {safe_label}")
    print(f"  Cloud Target  : {base_url.rstrip('/')}/api/cameras/{camera_id}/push-frame")
    print(f"  Frame Rate    : {fps} fps  (width {width}px)")
    print("  Press Control + C to stop.")
    print("============================================================\n")

    cmd = [
        ffmpeg,
        "-hide_banner",
        "-loglevel", "warning",
        "-rtsp_transport", "tcp",
        "-i", rtsp_url,
        "-vf", f"fps={fps},scale={width}:-2",
        "-f", "image2pipe",
        "-vcodec", "mjpeg",
        "-q:v", "6",
        "pipe:1",
    ]

    SOI = b"\xff\xd8"
    EOI = b"\xff\xd9"

    while True:
        print(f"[BRIDGE] Connecting to {safe_label} ...")
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
        )
        buf = bytearray()
        sent_count = 0
        try:
            assert proc.stdout is not None
            while True:
                chunk = proc.stdout.read(16384)
                if not chunk:
                    break
                buf.extend(chunk)
                while True:
                    start = buf.find(SOI)
                    if start == -1:
                        buf.clear()
                        break
                    if start > 0:
                        del buf[:start]
                    end = buf.find(EOI, 2)
                    if end == -1:
                        break
                    frame = bytes(buf[: end + 2])
                    del buf[: end + 2]
                    try:
                        push_frame(base_url, camera_id, key, frame, ssl_ctx)
                        sent_count += 1
                        if sent_count == 1 or sent_count % 30 == 0:
                            print(f"[LIVE] Pushed frame #{sent_count} ({len(frame)} bytes) -> Camera #{camera_id}")
                    except Exception as exc:
                        print(f"[CLOUD] Push error: {exc}")
        except KeyboardInterrupt:
            proc.terminate()
            print("\n[BRIDGE] Stopped.")
            return
        finally:
            try:
                proc.terminate()
            except Exception:
                pass
            err_out = ""
            if proc.stderr:
                try:
                    err_out = proc.stderr.read().decode("utf-8", errors="replace").strip()
                except Exception:
                    pass
            if err_out:
                print(f"[FFMPEG] {err_out[:400]}")
        print("[BRIDGE] Stream ended — reconnecting in 4 seconds...")
        time.sleep(4)


def main() -> None:
    parser = argparse.ArgumentParser(description="Sentinel Nexus Wyze / RTSPS Camera Bridge")
    parser.add_argument("--rtsp", required=True, help="Full RTSP/RTSPS URL (e.g. rtsps://sentinel:sentinel2026@192.168.68.53:322/stream0)")
    parser.add_argument("--camera-id", type=int, default=2, help="Dashboard camera ID (1=LPR Tablillas, 2=Face Recognition)")
    parser.add_argument("--url", default=os.getenv("PUBLIC_BASE_URL", "https://sentinel-nexus-h4lw.onrender.com"), help="Sentinel Nexus cloud URL")
    parser.add_argument("--key", default=os.getenv("GATE_DEVICE_KEY", "sentinel2026"), help="GATE_DEVICE_KEY")
    parser.add_argument("--fps", type=float, default=1.5, help="Frames per second pushed to dashboard")
    parser.add_argument("--width", type=int, default=640, help="Frame width in pixels")
    args = parser.parse_args()
    stream_loop(args.rtsp, args.url, args.camera_id, args.key, args.fps, args.width)


if __name__ == "__main__":
    main()
