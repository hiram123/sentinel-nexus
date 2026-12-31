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
from collections import deque
import http.client
import json
import os
import queue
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

    def __init__(self, target_host: str, target_port: int, io_timeout: float = 20.0) -> None:
        self.target_host = target_host
        self.target_port = target_port
        self.io_timeout = io_timeout
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(8)
        self.local_port = self._srv.getsockname()[1]
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._sockets: set[socket.socket] = set()
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def _track_socket(self, sock: socket.socket) -> None:
        with self._lock:
            self._sockets.add(sock)

    def _close_socket(self, sock: socket.socket) -> None:
        with self._lock:
            self._sockets.discard(sock)
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except Exception:
            pass
        try:
            sock.close()
        except Exception:
            pass

    def _pipe(self, src: socket.socket, dst: socket.socket) -> None:
        try:
            src.settimeout(self.io_timeout)
            dst.settimeout(self.io_timeout)
            while not self._stop.is_set():
                data = src.recv(16384)
                if not data:
                    break
                dst.sendall(data)
        except Exception:
            pass
        finally:
            self._close_socket(src)
            self._close_socket(dst)

    def _handle(self, client: socket.socket) -> None:
        self._track_socket(client)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        try:
            raw = socket.create_connection((self.target_host, self.target_port), timeout=8)
            tls_sock = ctx.wrap_socket(raw, server_hostname=self.target_host)
            self._track_socket(tls_sock)
        except Exception as exc:
            print(f"[TLS-PROXY] Connect failed ({self.target_host}:{self.target_port}): {exc}", flush=True)
            self._close_socket(client)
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
        with self._lock:
            active = list(self._sockets)
            self._sockets.clear()
        for sock in active:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                sock.close()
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


class KeepAlivePusher:
    """Reuses a persistent HTTPS connection to Render so 4 FPS pushes skip repeated TLS handshakes."""

    def __init__(self, base_url: str, ssl_ctx: ssl.SSLContext) -> None:
        parsed = urllib.parse.urlparse(base_url.rstrip("/"))
        self.scheme = parsed.scheme or "https"
        self.host = parsed.hostname or ""
        self.port = parsed.port or (443 if self.scheme == "https" else 80)
        self.base_path = parsed.path.rstrip("/")
        self.ssl_ctx = ssl_ctx
        self._conn: http.client.HTTPConnection | None = None

    def _connect(self) -> http.client.HTTPConnection:
        if self.scheme == "https":
            return http.client.HTTPSConnection(self.host, self.port, timeout=6, context=self.ssl_ctx)
        return http.client.HTTPConnection(self.host, self.port, timeout=6)

    def post(self, path_and_query: str, data: bytes, content_type: str) -> None:
        full_path = f"{self.base_path}{path_and_query}"
        headers = {"Content-Type": content_type, "Connection": "keep-alive"}
        for attempt in range(2):
            try:
                if self._conn is None:
                    self._conn = self._connect()
                self._conn.request("POST", full_path, body=data, headers=headers)
                resp = self._conn.getresponse()
                resp.read()
                if resp.status >= 400:
                    raise RuntimeError(f"HTTP {resp.status}")
                return
            except Exception:
                try:
                    if self._conn:
                        self._conn.close()
                except Exception:
                    pass
                self._conn = None
                if attempt == 1:
                    raise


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
    """Dedicated background worker pushing live JPEG frames and audio over a single RTSP connection."""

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
        self._proxy: LocalTlsRtspProxy | None = None
        self._frame_lock = threading.Lock()
        self._latest_frame: bytes | None = None
        self._frame_event = threading.Event()
        self._audio_queue: queue.Queue[bytes] = queue.Queue(maxsize=8)
        self._video_pusher = threading.Thread(target=self._push_video_loop, daemon=True)
        self._audio_pusher = threading.Thread(target=self._push_audio_loop, daemon=True)
        self._video_pusher.start()
        self._audio_pusher.start()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._frame_event.set()
        proc = self._proc
        if proc:
            try:
                proc.terminate()
            except Exception:
                pass
        proxy = self._proxy
        if proxy:
            proxy.close()

    def _enqueue_frame(self, frame: bytes) -> None:
        with self._frame_lock:
            self._latest_frame = frame
        self._frame_event.set()

    def _push_video_loop(self) -> None:
        sent_count = 0
        pusher = KeepAlivePusher(self.base_url, self.ssl_ctx)
        path_q = f"/api/cameras/{self.cam_id}/push-frame?key={urllib.parse.quote(self.key)}"
        while not self._stop.is_set():
            self._frame_event.wait(timeout=1.0)
            self._frame_event.clear()
            with self._frame_lock:
                frame = self._latest_frame
                self._latest_frame = None
            if not frame or self._stop.is_set():
                continue
            try:
                pusher.post(path_q, frame, "image/jpeg")
                sent_count += 1
                if sent_count == 1 or sent_count % 60 == 0:
                    print(
                        f"[LIVE CAM #{self.cam_id} {self.name}] Pushed frame #{sent_count} ({len(frame)} bytes)",
                        flush=True,
                    )
            except Exception as exc:
                print(f"[CLOUD CAM #{self.cam_id}] Push error: {exc}", flush=True)

    def _push_audio_loop(self) -> None:
        pushed = 0
        backoff_until = 0.0
        while not self._stop.is_set():
            try:
                payload = self._audio_queue.get(timeout=1.0)
            except queue.Empty:
                continue
            if self._stop.is_set():
                break
            now = time.time()
            if now < backoff_until:
                continue
            try:
                push_audio(self.base_url, self.cam_id, self.key, payload, self.ssl_ctx)
                pushed += 1
                if pushed == 1:
                    print(f"[AUDIO CAM #{self.cam_id} {self.name}] Live microphone audio streaming!", flush=True)
            except Exception:
                # Back off gently without stalling the ffmpeg audio pipe or video feed
                backoff_until = time.time() + 2.5

    def _drain_audio_pipe(self, audio_r_fd: int) -> None:
        buf = bytearray()
        try:
            with os.fdopen(audio_r_fd, "rb", buffering=0) as af:
                while not self._stop.is_set():
                    chunk = af.read(4096)
                    if not chunk:
                        break
                    buf.extend(chunk)
                    while len(buf) >= 16384:
                        payload = bytes(buf[:16384])
                        del buf[:16384]
                        try:
                            if self._audio_queue.full():
                                try:
                                    self._audio_queue.get_nowait()
                                except queue.Empty:
                                    pass
                            self._audio_queue.put_nowait(payload)
                        except Exception:
                            pass
        except Exception:
            pass

    @staticmethod
    def _drain_stderr(stream: Any, tail: deque[str]) -> None:
        try:
            for raw_line in iter(stream.readline, b""):
                line = raw_line.decode("utf-8", errors="replace").strip()
                if line:
                    tail.append(line)
        except Exception:
            pass

    def _run(self) -> None:
        try:
            norm_url, is_tls, host, port = normalize_rtsp_url(self.rtsp_url, self.user, self.password)
        except Exception as exc:
            print(f"[CAM #{self.cam_id} {self.name}] Invalid URL '{self.rtsp_url}': {exc}", flush=True)
            return

        proxy: LocalTlsRtspProxy | None = None
        ffmpeg_input_url = norm_url
        if is_tls:
            proxy = LocalTlsRtspProxy(host, port, io_timeout=20.0)
            self._proxy = proxy
            rest = norm_url.split("://", 1)[1]
            creds_prefix = ""
            after_creds = rest
            if "@" in rest:
                creds_prefix, after_creds = rest.split("@", 1)
                creds_prefix += "@"
            path = "/" + after_creds.split("/", 1)[1] if "/" in after_creds else "/stream0"
            ffmpeg_input_url = f"rtsp://{creds_prefix}127.0.0.1:{proxy.local_port}{path}"

        vf_filter = f"fps={self.fps}" if self.width <= 0 else f"fps={self.fps},scale='min({self.width},iw)':-2"
        SOI = b"\xff\xd8"
        EOI = b"\xff\xd9"
        use_audio = True

        try:
            while not self._stop.is_set():
                mode_label = "video+audio" if use_audio else "video-only"
                print(f"[CAM #{self.cam_id} {self.name}] Connecting to {host}:{port} ({mode_label}) ...", flush=True)

                audio_r_fd: int | None = None
                audio_w_fd: int | None = None
                pass_fds: tuple[int, ...] = ()
                cmd = [
                    self.ffmpeg_exe,
                    "-hide_banner",
                    "-loglevel", "warning",
                    "-rtsp_transport", "tcp",
                    "-timeout", "15000000",
                    "-i", ffmpeg_input_url,
                    "-map", "0:v:0",
                    "-vf", vf_filter,
                    "-f", "image2pipe",
                    "-vcodec", "mjpeg",
                    "-q:v", "5",
                    "pipe:1",
                ]
                if use_audio:
                    audio_r_fd, audio_w_fd = os.pipe()
                    pass_fds = (audio_w_fd,)
                    cmd.extend([
                        "-map", "0:a:0",
                        "-vn",
                        "-acodec", "libmp3lame",
                        "-b:a", "64k",
                        "-ar", "22050",
                        "-ac", "1",
                        "-f", "mp3",
                        f"pipe:{audio_w_fd}",
                    ])

                stderr_tail: deque[str] = deque(maxlen=15)
                frames_seen = 0
                proc: subprocess.Popen[bytes] | None = None
                stderr_thread: threading.Thread | None = None
                audio_thread: threading.Thread | None = None

                try:
                    proc = subprocess.Popen(
                        cmd,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        pass_fds=pass_fds,
                        bufsize=0,
                    )
                    self._proc = proc
                    if audio_w_fd is not None:
                        os.close(audio_w_fd)
                        audio_w_fd = None
                    if audio_r_fd is not None:
                        audio_thread = threading.Thread(target=self._drain_audio_pipe, args=(audio_r_fd,), daemon=True)
                        audio_thread.start()
                        audio_r_fd = None
                    if proc.stderr is not None:
                        stderr_thread = threading.Thread(
                            target=self._drain_stderr, args=(proc.stderr, stderr_tail), daemon=True
                        )
                        stderr_thread.start()

                    buf = bytearray()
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
                            frames_seen += 1
                            self._enqueue_frame(frame)
                finally:
                    if audio_w_fd is not None:
                        try:
                            os.close(audio_w_fd)
                        except OSError:
                            pass
                    if audio_r_fd is not None:
                        try:
                            os.close(audio_r_fd)
                        except OSError:
                            pass
                    if proc is not None:
                        try:
                            proc.terminate()
                            proc.wait(timeout=3)
                        except Exception:
                            try:
                                proc.kill()
                            except Exception:
                                pass
                    self._proc = None
                    if stderr_thread is not None:
                        stderr_thread.join(timeout=1.5)
                    if audio_thread is not None:
                        audio_thread.join(timeout=1.5)
                    err_out = " | ".join(stderr_tail)
                    if err_out:
                        print(f"[FFMPEG CAM #{self.cam_id}] {err_out[:300]}", flush=True)

                if (
                    use_audio
                    and frames_seen == 0
                    and (
                        "matches no streams" in err_out
                        or "does not contain any stream" in err_out
                    )
                ):
                    print(f"[CAM #{self.cam_id} {self.name}] No audio track detected — retrying video-only.", flush=True)
                    use_audio = False
                    continue

                if not self._stop.is_set():
                    time.sleep(5)
        finally:
            if proxy:
                proxy.close()
                self._proxy = None


def fetch_dashboard_cameras(base_url: str, admin_pin: str, ssl_ctx: ssl.SSLContext) -> list[dict[str, Any]]:
    req = urllib.request.Request(
        f"{base_url.rstrip('/')}/api/cameras",
        headers={"X-Admin-Pin": admin_pin},
    )
    with urllib.request.urlopen(req, timeout=10, context=ssl_ctx) as resp:
        data = json.loads(resp.read().decode("utf-8"))
        return data.get("cameras") or []


def sanitize_plate_number(raw: Any) -> str:
    """Validate Puerto Rico / US license plates and drop AI hallucinations (e.g. DESCONOCIDO, 123456789)."""
    cleaned = re.sub(r"[^A-Z0-9]", "", str(raw or "").upper())
    if not cleaned:
        return ""
    bad_words = {
        "DESCONOCIDO", "UNKNOWN", "NONE", "NULL", "NA", "N/A", "SINTABLILLA",
        "NOPLATE", "UNREADABLE", "BLURRY", "PLATE", "TABLILLA", "CAR", "VEHICLE",
        "123456", "1234567", "12345678", "123456789", "000000", "ABCDEF", "ABC123",
    }
    if cleaned in bad_words or any(w in cleaned for w in ("DESCONOC", "UNKNOWN", "UNREAD", "TABLILLA")):
        return ""
    # Puerto Rico standard plates are 3 letters + 3 digits (e.g. EIR877); trim stray trailing bolt digit like EIR8771 -> EIR877
    m_pr7 = re.fullmatch(r"([A-Z]{3}[0-9]{3})[0-9I]", cleaned)
    if m_pr7:
        return m_pr7.group(1)
    if len(cleaned) < 5 or len(cleaned) > 7:
        return ""
    # Reject pure long digit strings like 1234567 or repeated single characters
    if cleaned.isdigit() and len(cleaned) > 6:
        return ""
    if len(set(cleaned)) <= 1:
        return ""
    return cleaned


def run_local_ollama_vision_worker(
    base_url: str, key: str, ssl_ctx: ssl.SSLContext, ollama_url: str = "http://127.0.0.1:11434", model: str = "qwen2.5vl:3b"
) -> None:
    """Polls Render for vehicle & child-safety vision jobs and solves them 100% locally & free on Apple Silicon via Ollama."""
    vehicle_prompt = (
        "You are an expert automotive forensics & ALPR analyst inspecting a security camera image of a vehicle in Puerto Rico / USA. "
        "Focus ONLY on the LARGEST, CLOSEST FOREGROUND vehicle (car, SUV, pickup, van, motorcycle, scooter, bicycle, or truck) centered in the image (ignore smaller vehicles parked behind it). "
        "Read the front/rear brand emblem carefully first (cars: Nissan, Mazda, Hyundai, Toyota, Honda, Ford, Kia, Chevrolet, Jeep, Tesla; "
        "motorcycles: Yamaha, Honda, Suzuki, Kawasaki, Harley-Davidson, BMW, Ducati, KTM, Vespa, Can-Am; bicycles: Trek, Specialized, Giant, Schwinn, BMX, or Desconocido). "
        "CRITICAL LICENSE PLATE RULES: Puerto Rico plates have strictly 6 characters: 3 uppercase letters followed by 3 digits (max 7 characters). "
        "ONLY output plate_number if the actual characters physically printed on the plate in this image are clearly sharp and readable. "
        "NEVER invent or copy any example plate, NEVER write 'Desconocido' or 'Unknown' in plate_number, and NEVER guess extra digits. "
        "If the plate is dark, blurry, motion-blurred, or washed out by headlights/IR glare, set plate_number to empty string \"\". "
        "Reply ONLY with a single JSON object (no markdown) with keys: "
        "make (exact brand like Nissan, Mazda, Toyota, Honda, Ford, Hyundai, Kia, Mitsubishi, Chevrolet, Yamaha, Suzuki, Kawasaki, Harley-Davidson, Trek, or Desconocido), "
        "model (exact model like Kicks, Versa, 3, Corolla, Yaris, RAV4, Civic, Mirage, Elantra, Ioniq 6, F-150, MT-07, Ninja, BMX, or Desconocido), "
        "color (in Spanish like Blanco, Negro, Rojo, Gris, Plata, Azul, or Desconocido), "
        "vehicle_type (SUV, Crossover, Sedan, Hatchback, Pickup, Van, Moto, Scooter, Bicicleta, Camion, or Vehiculo), "
        "plate_number (exact 5-7 alphanumeric characters ONLY if clearly legible, otherwise empty string \"\"), "
        "detected (boolean true if a vehicle, motorcycle, or bicycle is clearly visible)."
    )
    safety_prompt = (
        "You are a building & elevator safety security AI inspecting a camera frame. "
        "Carefully check for: "
        "1) ADULTS/TEENS count, "
        "2) TODDLERS / YOUNG CHILDREN count (roughly ages 1 to 6, much smaller body proportions relative to doors/cars/railings), "
        "3) BABY CARRIAGE / STROLLER (coche de bebé / pram / baby carriage), "
        "4) MOTORCYCLE / SCOOTER or BICYCLE if present. "
        "Do NOT mistake a distant adult for a toddler; judge by body/head proportions and surrounding objects (doors, handrails, cars, walls). "
        "Reply ONLY with a single JSON object (no markdown) with keys: "
        "adults_count (integer >= 0), "
        "toddlers_count (integer >= 0), "
        "stroller_carriage (boolean true if a baby stroller / carriage / coche de bebé is clearly visible), "
        "motorcycle_present (boolean true if a motorcycle / scooter is clearly visible), "
        "bicycle_present (boolean true if a bicycle is clearly visible), "
        "unattended_toddler (boolean true ONLY if (toddlers_count >= 1 OR stroller_carriage is true) AND adults_count == 0), "
        "summary (short phrase in Spanish, e.g. 'NIÑO SOLO SIN ADULTO', 'Coche de bebé con adulto', 'Niño acompañado de adulto', 'Motocicleta', 'Bicicleta', 'Adulto', or 'Sin personas')."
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
                time.sleep(2.5)
                continue
            job_id = job["job_id"]
            job_kind = str(job.get("kind") or "vehicle").strip().lower()
            b64_img = job["image_b64"]
            active_prompt = safety_prompt if job_kind == "person_safety" else vehicle_prompt
            t0 = time.time()
            try:
                ollama_payload = json.dumps(
                    {
                        "model": model,
                        "prompt": active_prompt,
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
                if job_kind == "person_safety":
                    adults = max(0, int(parsed.get("adults_count") or 0))
                    toddlers = max(0, int(parsed.get("toddlers_count") or 0))
                    stroller = bool(parsed.get("stroller_carriage", False))
                    moto = bool(parsed.get("motorcycle_present", False))
                    bike = bool(parsed.get("bicycle_present", False))
                    unattended = bool((toddlers > 0 or stroller) and adults == 0)
                    if unattended:
                        category = "toddler_alone"
                        summary = "🚨 COCHE / NIÑO SOLO SIN ADULTO" if stroller else "🚨 NIÑO / TODDLER SOLO SIN ADULTO"
                    elif stroller:
                        category = "carriage_with_adult"
                        summary = f"Coche de bebé / Carriage ({adults} adulto)"
                    elif toddlers > 0:
                        category = "toddler_with_adult"
                        summary = f"Niño acompañado ({adults} adulto)"
                    elif moto:
                        category = "motorcycle"
                        summary = "Motocicleta detectada"
                    elif bike:
                        category = "bicycle"
                        summary = "Bicicleta detectada"
                    elif adults > 0:
                        category = "adult"
                        summary = f"Adulto ({adults})"
                    else:
                        category = "none"
                        summary = str(parsed.get("summary") or "Sin personas").strip()
                    result_payload = {
                        "ok": True,
                        "provider": f"ollama-local:{model}",
                        "adults_count": adults,
                        "toddlers_count": toddlers,
                        "stroller_carriage": stroller,
                        "motorcycle_present": moto,
                        "bicycle_present": bike,
                        "unattended_toddler": unattended,
                        "category": category,
                        "summary": summary,
                    }
                    print(f"[OLLAMA-SAFETY] Solved {job_id} in {time.time() - t0:.1f}s -> {summary}", flush=True)
                else:
                    make = str(parsed.get("make") or "Desconocido").strip()
                    model_name = str(parsed.get("model") or "").strip()
                    color = str(parsed.get("color") or "").strip()
                    vtype = str(parsed.get("vehicle_type") or "Vehículo").strip()
                    plate = sanitize_plate_number(parsed.get("plate_number"))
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
    parser.add_argument("--fps", type=float, default=2.0, help="Frames per second pushed to dashboard")
    parser.add_argument("--width", type=int, default=1280, help="Max frame width in pixels (1280 = 720p HD, Render-friendly)")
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
