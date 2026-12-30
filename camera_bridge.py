#!/usr/bin/env python3
"""Sentinel Nexus Auto-Sync Multi-Camera Wyze / RTSPS Live Bridge.

Run once in the background on a Mac or Raspberry Pi on the same Wi-Fi as your
Wyze / IP cameras:
  python3 camera_bridge.py --auto

Every 10 seconds it checks your Sentinel Nexus dashboard's configured cameras
(/api/cameras). Whenever you add, edit, or remove ANY RTSP/RTSPS/Wyze camera
directly in the dashboard UI, this bridge automatically starts, updates, or
stops its TLS stream worker and pushes live JPEG frames to Render — no Terminal
changes needed when adding future cameras!
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import socket
import ssl
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from typing import Any


def find_ffmpeg() -> str:
    found = shutil.which("ffmpeg")
    if found:
        return found
    try:
        import imageio_ffmpeg  # type: ignore

        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        pass
    raise SystemExit("ffmpeg not found. Run: python3 -m pip install --user imageio-ffmpeg")


def build_cloud_ssl_context() -> ssl.SSLContext:
    try:
        import certifi  # type: ignore

        return ssl.create_default_context(cafile=certifi.where())
    except Exception:
        return ssl.create_default_context()


class LocalTlsRtspProxy:
    """Terminates Wyze's self-signed TLS (port 322) on localhost so ffmpeg never hits -9807."""

    def __init__(self, target_host: str, target_port: int) -> None:
        self.target_host = target_host
        self.target_port = target_port
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(8)
        self.local_port = self._srv.getsockname()[1]
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def _pipe(self, src: socket.socket, dst: socket.socket) -> None:
        try:
            while not self._stop.is_set():
                data = src.recv(16384)
                if not data:
                    break
                dst.sendall(data)
        except Exception:
            pass
        finally:
            for s in (src, dst):
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except Exception:
                    pass
                try:
                    s.close()
                except Exception:
                    pass

    def _handle(self, client: socket.socket) -> None:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        try:
            raw = socket.create_connection((self.target_host, self.target_port), timeout=8)
            tls_sock = ctx.wrap_socket(raw, server_hostname=self.target_host)
        except Exception as exc:
            print(f"[TLS-PROXY] Connect failed ({self.target_host}:{self.target_port}): {exc}", flush=True)
            try:
                client.close()
            except Exception:
                pass
            return
        threading.Thread(target=self._pipe, args=(client, tls_sock), daemon=True).start()
        threading.Thread(target=self._pipe, args=(tls_sock, client), daemon=True).start()

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                client, _ = self._srv.accept()
                threading.Thread(target=self._handle, args=(client,), daemon=True).start()
            except OSError:
                break

    def close(self) -> None:
        self._stop.set()
        try:
            self._srv.close()
        except Exception:
            pass


def normalize_rtsp_url(raw_url: str, user: str = "", password: str = "") -> tuple[str, bool, str, int]:
    """Parse RTSP/RTSPS URL and safely percent-encode credentials (handling '@' in passwords)."""
    url = raw_url.strip()
    is_tls = url.lower().startswith("rtsps://")
    scheme = "rtsps" if is_tls else "rtsp"
    rest = url.split("://", 1)[1] if "://" in url else url

    if "/" in rest:
        authority, path = rest.split("/", 1)
        path = "/" + path
    else:
        authority, path = rest, "/stream0"

    u, p = user.strip(), password
    if "@" in authority:
        creds, hostport = authority.rsplit("@", 1)
        if not u and not p:
            if ":" in creds:
                u, p = creds.split(":", 1)
                u = urllib.parse.unquote(u)
                p = urllib.parse.unquote(p)
            else:
                u = urllib.parse.unquote(creds)
    else:
        hostport = authority

    if ":" in hostport:
        host, port_s = hostport.rsplit(":", 1)
        port = int(port_s)
    else:
        host = hostport
        port = 322 if is_tls else 554

    cred_part = ""
    if u:
        cred_part = urllib.parse.quote(u, safe="")
        if p:
            cred_part += ":" + urllib.parse.quote(p, safe="")
        cred_part += "@"

    normalized = f"{scheme}://{cred_part}{host}:{port}{path}"
    return normalized, is_tls, host, port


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


def push_audio(base_url: str, camera_id: int, key: str, mp3_bytes: bytes, ctx: ssl.SSLContext) -> None:
    endpoint = f"{base_url.rstrip('/')}/api/cameras/{camera_id}/push-audio?key={urllib.parse.quote(key)}"
    req = urllib.request.Request(
        endpoint,
        data=mp3_bytes,
        method="POST",
        headers={"Content-Type": "audio/mpeg"},
    )
    with urllib.request.urlopen(req, timeout=6, context=ctx) as resp:
        resp.read()


class CameraWorker:
    """Dedicated background worker pushing live JPEG frames for one camera."""

    def __init__(
        self,
        cam_id: int,
        name: str,
        rtsp_url: str,
        user: str,
        password: str,
        base_url: str,
        key: str,
        fps: float,
        width: int,
        ffmpeg_exe: str,
        ssl_ctx: ssl.SSLContext,
    ) -> None:
        self.cam_id = cam_id
        self.name = name
        self.signature = (rtsp_url, user, password, fps, width)
        self.rtsp_url = rtsp_url
        self.user = user
        self.password = password
        self.base_url = base_url
        self.key = key
        self.fps = fps
        self.width = width
        self.ffmpeg_exe = ffmpeg_exe
        self.ssl_ctx = ssl_ctx
        self._stop = threading.Event()
        self._proc: subprocess.Popen[bytes] | None = None
        self._audio_proc: subprocess.Popen[bytes] | None = None
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        for p in (self._proc, self._audio_proc):
            if p:
                try:
                    p.terminate()
                except Exception:
                    pass

    def _run_audio(self, ffmpeg_input_url: str) -> None:
        audio_cmd = [
            self.ffmpeg_exe,
            "-hide_banner",
            "-loglevel", "error",
            "-rtsp_transport", "tcp",
            "-i", ffmpeg_input_url,
            "-vn",
            "-acodec", "libmp3lame",
            "-b:a", "64k",
            "-ar", "22050",
            "-ac", "1",
            "-f", "mp3",
            "pipe:1",
        ]
        while not self._stop.is_set():
            proc = None
            try:
                proc = subprocess.Popen(audio_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0)
                self._audio_proc = proc
                assert proc.stdout is not None
                buf = bytearray()
                pushed = 0
                while not self._stop.is_set():
                    chunk = proc.stdout.read(4096)
                    if not chunk:
                        break
                    buf.extend(chunk)
                    if len(buf) >= 4096:
                        payload = bytes(buf)
                        buf.clear()
                        try:
                            push_audio(self.base_url, self.cam_id, self.key, payload, self.ssl_ctx)
                            pushed += 1
                            if pushed == 1:
                                print(f"[AUDIO CAM #{self.cam_id} {self.name}] Live microphone audio streaming!", flush=True)
                        except Exception:
                            # Cloud may not have /push-audio deployed yet — retry gently without hurting video
                            time.sleep(2.5)
            except Exception:
                pass
            finally:
                if proc:
                    try:
                        proc.terminate()
                    except Exception:
                        pass
            if not self._stop.is_set():
                time.sleep(4)

    def _run(self) -> None:
        try:
            norm_url, is_tls, host, port = normalize_rtsp_url(self.rtsp_url, self.user, self.password)
        except Exception as exc:
            print(f"[CAM #{self.cam_id} {self.name}] Invalid URL '{self.rtsp_url}': {exc}", flush=True)
            return

        proxy = None
        ffmpeg_input_url = norm_url
        if is_tls:
            proxy = LocalTlsRtspProxy(host, port)
            rest = norm_url.split("://", 1)[1]
            creds_prefix = ""
            after_creds = rest
            if "@" in rest:
                creds_prefix, after_creds = rest.split("@", 1)
                creds_prefix += "@"
            path = "/" + after_creds.split("/", 1)[1] if "/" in after_creds else "/stream0"
            ffmpeg_input_url = f"rtsp://{creds_prefix}127.0.0.1:{proxy.local_port}{path}"

        vf_filter = f"fps={self.fps}" if self.width <= 0 else f"fps={self.fps},scale='min({self.width},iw)':-2"
        cmd = [
            self.ffmpeg_exe,
            "-hide_banner",
            "-loglevel", "warning",
            "-rtsp_transport", "tcp",
            "-i", ffmpeg_input_url,
            "-vf", vf_filter,
            "-f", "image2pipe",
            "-vcodec", "mjpeg",
            "-q:v", "3",
            "pipe:1",
        ]

        SOI = b"\xff\xd8"
        EOI = b"\xff\xd9"

        audio_thread = threading.Thread(target=self._run_audio, args=(ffmpeg_input_url,), daemon=True)
        audio_thread.start()

        try:
            while not self._stop.is_set():
                print(f"[CAM #{self.cam_id} {self.name}] Connecting to {host}:{port} ...", flush=True)
                proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0)
                self._proc = proc
                buf = bytearray()
                sent_count = 0
                try:
                    assert proc.stdout is not None
                    while not self._stop.is_set():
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
                                push_frame(self.base_url, self.cam_id, self.key, frame, self.ssl_ctx)
                                sent_count += 1
                                if sent_count == 1 or sent_count % 30 == 0:
                                    print(
                                        f"[LIVE CAM #{self.cam_id} {self.name}] Pushed frame #{sent_count} ({len(frame)} bytes)",
                                        flush=True,
                                    )
                            except Exception as exc:
                                print(f"[CLOUD CAM #{self.cam_id}] Push error: {exc}", flush=True)
                finally:
                    try:
                        proc.terminate()
                    except Exception:
                        pass
                    self._proc = None
                    if proc.stderr:
                        try:
                            err_out = proc.stderr.read().decode("utf-8", errors="replace").strip()
                            if err_out:
                                print(f"[FFMPEG CAM #{self.cam_id}] {err_out[:300]}", flush=True)
                        except Exception:
                            pass
                if not self._stop.is_set():
                    time.sleep(5)
        finally:
            if proxy:
                proxy.close()


def fetch_dashboard_cameras(base_url: str, admin_pin: str, ssl_ctx: ssl.SSLContext) -> list[dict[str, Any]]:
    req = urllib.request.Request(
        f"{base_url.rstrip('/')}/api/cameras",
        headers={"X-Admin-Pin": admin_pin},
    )
    with urllib.request.urlopen(req, timeout=10, context=ssl_ctx) as resp:
        data = json.loads(resp.read().decode("utf-8"))
        return data.get("cameras") or []


def run_local_ollama_vision_worker(
    base_url: str, key: str, ssl_ctx: ssl.SSLContext, ollama_url: str = "http://127.0.0.1:11434", model: str = "qwen2.5vl:3b"
) -> None:
    """Polls Render for vehicle vision jobs and solves them 100% locally & free on Apple Silicon via Ollama."""
    prompt = (
        "You are an expert automotive forensics & ALPR analyst inspecting a security camera image of a vehicle in Puerto Rico / USA. "
        "Focus ONLY on the LARGEST, CLOSEST FOREGROUND vehicle centered in the image (ignore smaller cars parked behind it). "
        "Read the front/rear brand emblem carefully first (e.g. Nissan circle + V-Motion = Kicks/Versa/Sentra; Mazda = Mazda3/CX-5; "
        "Hyundai = Elantra/Ioniq/Tucson; Toyota = Corolla/Yaris/RAV4). "
        "Reply ONLY with a single JSON object (no markdown) with keys: "
        "make (exact brand like Nissan, Mazda, Toyota, Honda, Ford, Hyundai, Kia, Mitsubishi, Chevrolet, or Desconocido), "
        "model (exact model like Kicks, Versa, 3, Corolla, Yaris, RAV4, Civic, Mirage, Elantra, Ioniq 6, F-150, or Desconocido), "
        "color (in Spanish like Blanco, Negro, Rojo, Gris, Plata, Azul, or Desconocido), "
        "vehicle_type (SUV, Crossover, Sedan, Hatchback, Pickup, Van, Moto, Camion, or Vehiculo), "
        "plate_number (exact alphanumeric license plate characters if clearly readable, otherwise empty string), "
        "detected (boolean true if a vehicle is clearly visible)."
    )

    def _ollama_ready() -> bool:
        try:
            with urllib.request.urlopen(f"{ollama_url}/api/tags", timeout=2) as r:
                data = json.loads(r.read().decode("utf-8"))
                models = [m.get("name", "") for m in (data.get("models") or [])]
                return any(m.startswith(model.split(":")[0]) for m in models)
        except Exception:
            return False

    announced = False
    while True:
        if not _ollama_ready():
            time.sleep(5)
            continue
        if not announced:
            print(f"[OLLAMA-VISION] Local Apple M4 Vision AI ready ({model}) — 100% FREE & UNLIMITED!", flush=True)
            announced = True
        try:
            poll_url = f"{base_url.rstrip('/')}/api/vision/poll?key={urllib.parse.quote(key)}"
            with urllib.request.urlopen(poll_url, timeout=8, context=ssl_ctx) as resp:
                pdata = json.loads(resp.read().decode("utf-8"))
            job = pdata.get("job")
            if not job:
                time.sleep(1.0)
                continue
            job_id = job["job_id"]
            b64_img = job["image_b64"]
            t0 = time.time()
            try:
                ollama_payload = json.dumps(
                    {
                        "model": model,
                        "prompt": prompt,
                        "images": [b64_img],
                        "stream": False,
                        "format": "json",
                        "options": {"temperature": 0.0},
                    }
                ).encode("utf-8")
                oreq = urllib.request.Request(
                    f"{ollama_url}/api/generate",
                    data=ollama_payload,
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(oreq, timeout=25) as oresp:
                    odata = json.loads(oresp.read().decode("utf-8"))
                raw_text = str(odata.get("response") or "").strip()
                m = re.search(r"\{.*\}", raw_text, re.S)
                parsed = json.loads(m.group(0)) if m else json.loads(raw_text)
                make = str(parsed.get("make") or "Desconocido").strip()
                model_name = str(parsed.get("model") or "").strip()
                color = str(parsed.get("color") or "").strip()
                vtype = str(parsed.get("vehicle_type") or "Vehículo").strip()
                plate = re.sub(r"[^A-Z0-9]", "", str(parsed.get("plate_number") or "").upper())[:12]
                detected = bool(parsed.get("detected", True))
                parts_lbl = [p for p in (make, model_name, color) if p and p.lower() not in {"unknown", "desconocido", "none"}]
                label = " ".join(parts_lbl) if parts_lbl else vtype
                summary = f"{label} ({vtype})" + (f" • Tablilla: {plate}" if plate else "")
                result_payload = {
                    "ok": True,
                    "provider": f"ollama-local:{model}",
                    "detected": detected,
                    "make": make,
                    "model": model_name,
                    "color": color,
                    "vehicle_type": vtype,
                    "plate_number": plate,
                    "label": label,
                    "summary": summary,
                }
                print(f"[OLLAMA-VISION] Solved {job_id} in {time.time() - t0:.1f}s -> {summary}", flush=True)
            except Exception as exc:
                result_payload = {"ok": False, "error": f"Local Ollama error: {exc}"}
                print(f"[OLLAMA-VISION] Error on {job_id}: {exc}", flush=True)

            post_url = f"{base_url.rstrip('/')}/api/vision/result/{urllib.parse.quote(job_id)}?key={urllib.parse.quote(key)}"
            preq = urllib.request.Request(
                post_url,
                data=json.dumps(result_payload).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(preq, timeout=10, context=ssl_ctx) as presp:
                presp.read()
        except Exception:
            time.sleep(2.5)


def auto_sync_loop(base_url: str, key: str, admin_pin: str, fps: float, width: int) -> None:
    ffmpeg = find_ffmpeg()
    ssl_ctx = build_cloud_ssl_context()
    workers: dict[int, CameraWorker] = {}
    threading.Thread(
        target=run_local_ollama_vision_worker,
        args=(base_url, key, ssl_ctx, os.getenv("OLLAMA_URL", "http://127.0.0.1:11434"), os.getenv("OLLAMA_VISION_MODEL", "qwen2.5vl:3b")),
        daemon=True,
    ).start()

    print("============================================================", flush=True)
    print("  SENTINEL NEXUS — AUTO-SYNC MULTI-CAMERA BRIDGE", flush=True)
    print("============================================================", flush=True)
    print(f"  Dashboard : {base_url.rstrip('/')}/admin", flush=True)
    print(f"  Sync Mode : Automatically starts ANY RTSP/Wyze camera added in dashboard!", flush=True)
    print("  Press Control + C to stop.", flush=True)
    print("============================================================\n", flush=True)

    try:
        while True:
            try:
                cams = fetch_dashboard_cameras(base_url, admin_pin, ssl_ctx)
                wanted_ids: set[int] = set()
                for c in cams:
                    cid = int(c["id"])
                    url = (c.get("stream_url") or "").strip()
                    enabled = bool(c.get("enabled", 1))
                    if not enabled or not url.lower().startswith(("rtsp://", "rtsps://")):
                        continue
                    wanted_ids.add(cid)
                    sig = (url, (c.get("username") or "").strip(), c.get("password") or "", fps, width)
                    existing = workers.get(cid)
                    if existing and existing.signature == sig:
                        continue
                    if existing:
                        print(f"[SYNC] Camera #{cid} updated in dashboard — restarting stream...", flush=True)
                        existing.stop()
                    workers[cid] = CameraWorker(
                        cam_id=cid,
                        name=c.get("name") or f"Cam {cid}",
                        rtsp_url=url,
                        user=(c.get("username") or "").strip(),
                        password=c.get("password") or "",
                        base_url=base_url,
                        key=key,
                        fps=fps,
                        width=width,
                        ffmpeg_exe=ffmpeg,
                        ssl_ctx=ssl_ctx,
                    )
                for cid in list(workers.keys()):
                    if cid not in wanted_ids:
                        print(f"[SYNC] Camera #{cid} removed/disabled — stopping stream.", flush=True)
                        workers.pop(cid).stop()
            except Exception as exc:
                print(f"[SYNC] Dashboard check retry: {exc}", flush=True)
            time.sleep(10)
    except KeyboardInterrupt:
        print("\n[BRIDGE] Stopping all camera workers...", flush=True)
        for w in workers.values():
            w.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Sentinel Nexus Wyze / RTSPS Multi-Camera Bridge")
    parser.add_argument("--auto", action="store_true", help="Auto-sync ALL RTSP/RTSPS cameras configured in the dashboard")
    parser.add_argument("--rtsp", default="", help="Single-camera mode: RTSP/RTSPS URL")
    parser.add_argument("--user", default="", help="Single-camera RTSP username")
    parser.add_argument("--password", default="", help="Single-camera RTSP password")
    parser.add_argument("--camera-id", type=int, default=2, help="Single-camera dashboard ID")
    parser.add_argument("--url", default=os.getenv("PUBLIC_BASE_URL", "https://sentinel-nexus-h4lw.onrender.com"), help="Sentinel Nexus cloud URL")
    parser.add_argument("--key", default=os.getenv("GATE_DEVICE_KEY", "sentinel2026"), help="GATE_DEVICE_KEY")
    parser.add_argument("--pin", default=os.getenv("ADMIN_PIN", "1234"), help="Dashboard ADMIN_PIN for auto-sync")
    parser.add_argument("--fps", type=float, default=1.5, help="Frames per second pushed to dashboard")
    parser.add_argument("--width", type=int, default=1920, help="Max frame width in pixels (1920 = Full 1080p HD)")
    args = parser.parse_args()

    if args.auto or not args.rtsp:
        auto_sync_loop(args.url, args.key, args.pin, args.fps, args.width)
    else:
        ffmpeg = find_ffmpeg()
        ssl_ctx = build_cloud_ssl_context()
        worker = CameraWorker(
            cam_id=args.camera_id,
            name=f"Camera #{args.camera_id}",
            rtsp_url=args.rtsp,
            user=args.user,
            password=args.password,
            base_url=args.url,
            key=args.key,
            fps=args.fps,
            width=args.width,
            ffmpeg_exe=ffmpeg,
            ssl_ctx=ssl_ctx,
        )
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            worker.stop()


if __name__ == "__main__":
    main()
