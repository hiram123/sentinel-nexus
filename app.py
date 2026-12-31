#!/usr/bin/env python3
"""Sentinel Nexus Admin Web Dashboard, WhatsApp Alert API & Meta Webhook Server."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import queue
import re
import socket
import subprocess
import threading
import time
from http import HTTPStatus
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse
import urllib.request
import urllib.error

import db
import notifier
import relay
import tts
import whatsapp

STATIC_DIR = Path(__file__).with_name("static")
DEFAULT_PORT = int(os.getenv("PORT", "8080"))
DEFAULT_GATE_DEVICE_KEY = "sentinel_gate_key"
CAMERA_LIVE_FRAMES: dict[int, tuple[bytes, float]] = {}
CAMERA_AUDIO_LOCK = threading.Lock()
CAMERA_AUDIO_SUBSCRIBERS: dict[int, list[queue.Queue[bytes]]] = {}
CAMERA_AUDIO_LAST_TS: dict[int, float] = {}
VISION_LOCK = threading.Lock()
VISION_WORKER_LAST_SEEN: float = 0.0
VISION_PENDING_JOBS: list[dict[str, Any]] = []
VISION_JOB_RESULTS: dict[str, dict[str, Any]] = {}
VISION_JOB_EVENTS: dict[str, threading.Event] = {}
VISION_JOB_COUNTER: int = 0


def get_public_base_url(headers: Any = None) -> str:
    env_url = os.getenv("PUBLIC_BASE_URL", "").strip()
    if env_url:
        return env_url.rstrip("/")
    if headers is not None:
        host = headers.get("X-Forwarded-Host") or headers.get("Host") or ""
        proto = headers.get("X-Forwarded-Proto") or ("https" if "onrender.com" in host else "http")
        if host:
            return f"{proto}://{host}".rstrip("/")
    return "https://sentinel-nexus-h4lw.onrender.com"


def dispatch_resident_notifications(
    resident: dict[str, Any],
    visitor_name: str,
    notes: str,
    log_id: int,
    photo_data: str = "",
    base_url: str = "",
    whatsapp_mode: str = "buttons",
) -> dict[str, Any]:
    """Send visitor gate alert across all enabled channels for a resident (whatsapp, sms, email)."""
    channels = [
        c.strip()
        for c in db.normalize_notify_channels(resident.get("notify_channels", "whatsapp")).split(",")
        if c.strip()
    ]
    resident_name = f"{resident['first_name']} {resident['last_name']}".strip()
    apartment = resident.get("apartment", "")
    phone = resident.get("phone", "")
    email = resident.get("email", "")

    results: dict[str, Any] = {}
    succeeded: list[str] = []
    errors: list[str] = []
    first_msg_id = ""

    for ch in channels:
        if ch == "whatsapp":
            res = whatsapp.send_visitor_alert(
                recipient=phone,
                visitor_name=visitor_name,
                resident_name=resident_name,
                apartment=apartment,
                notes=notes,
                mode=whatsapp_mode,
                log_id=log_id,
                photo_data=photo_data,
            )
        elif ch == "sms":
            res = notifier.send_sms_alert(
                recipient=phone,
                visitor_name=visitor_name,
                resident_name=resident_name,
                apartment=apartment,
                notes=notes,
                log_id=log_id,
                base_url=base_url,
            )
        elif ch == "email":
            res = notifier.send_email_alert(
                recipient_email=email,
                visitor_name=visitor_name,
                resident_name=resident_name,
                apartment=apartment,
                notes=notes,
                log_id=log_id,
                base_url=base_url,
                photo_data=photo_data,
            )
        else:
            continue

        results[ch] = res
        if res.get("ok"):
            succeeded.append(ch)
            if not first_msg_id and res.get("message_id"):
                first_msg_id = str(res["message_id"])
        else:
            errors.append(f"{ch.upper()}: {res.get('error', 'Failed')}")

    return {
        "ok": len(succeeded) > 0,
        "channels": channels,
        "succeeded": succeeded,
        "message_id": first_msg_id,
        "error": "; ".join(errors),
        "results": results,
    }


_DOTENV_LOADED = False


def _ensure_dotenv() -> None:
    global _DOTENV_LOADED
    if not _DOTENV_LOADED:
        whatsapp.load_dotenv()
        _DOTENV_LOADED = True


def get_admin_pin() -> str:
    _ensure_dotenv()
    return os.getenv("ADMIN_PIN", "").strip()


def get_gate_device_key() -> str:
    _ensure_dotenv()
    return os.getenv("GATE_DEVICE_KEY", DEFAULT_GATE_DEVICE_KEY).strip() or DEFAULT_GATE_DEVICE_KEY


def _pin_cookie_token(pin: str) -> str:
    return hashlib.sha256(f"sentinel-nexus-admin:{pin}".encode("utf-8")).hexdigest()


def dispatch_local_vision_job(jpeg_bytes: bytes, timeout: float = 28.0, kind: str = "vehicle") -> dict[str, Any] | None:
    """If the user's Mac Local Ollama Vision Worker is online, offload vision analysis to it (100% free & unlimited!)."""
    global VISION_JOB_COUNTER
    with VISION_LOCK:
        if (time.time() - VISION_WORKER_LAST_SEEN) > 22.0:
            return None
        VISION_JOB_COUNTER += 1
        job_id = f"vjob-{int(time.time())}-{VISION_JOB_COUNTER}"
        ev = threading.Event()
        VISION_JOB_EVENTS[job_id] = ev
        VISION_PENDING_JOBS.append(
            {
                "job_id": job_id,
                "kind": kind,
                "image_b64": base64.b64encode(jpeg_bytes).decode("ascii"),
                "created_at": time.time(),
            }
        )
        # Cap queue size to avoid memory buildup
        if len(VISION_PENDING_JOBS) > 8:
            VISION_PENDING_JOBS.pop(0)
    signaled = ev.wait(timeout=timeout)
    with VISION_LOCK:
        VISION_JOB_EVENTS.pop(job_id, None)
        res = VISION_JOB_RESULTS.pop(job_id, None)
    if signaled and res:
        return res
    return None


def analyze_vehicle_image(jpeg_bytes: bytes) -> dict[str, Any]:
    """Identify vehicle make, model, color, type, and license plate via Local Mac Ollama Worker, direct Ollama, or Gemini Vision."""
    whatsapp.load_dotenv()
    # 1. Prefer Local Mac Ollama Vision Worker when online (100% FREE, UNLIMITED, ZERO 429!)
    local_worker_res = dispatch_local_vision_job(jpeg_bytes)
    if local_worker_res is not None:
        return local_worker_res

    b64_img = base64.b64encode(jpeg_bytes).decode("ascii")
    prompt = (
        "You are an expert automotive forensics & ALPR analyst inspecting a security camera image of a vehicle in Puerto Rico / USA. "
        "Focus ONLY on the LARGEST, CLOSEST FOREGROUND vehicle centered in the image (ignore smaller cars parked behind it). "
        "Read the front/rear brand emblem carefully first (e.g. Nissan circle emblem + V-Motion chrome grille = Nissan Kicks, Versa, Sentra, Rogue; "
        "Hyundai slanted H = Elantra/Tucson; Toyota oval = Corolla/Yaris/RAV4). Examine grille, headlights, C-pillar, and ride height (SUV/Crossover vs Sedan). "
        "CRITICAL LICENSE PLATE RULES: Puerto Rico plates have strictly 6 characters: 3 letters + 3 numbers (max 7 characters). "
        "ONLY return plate_number if the characters are clearly legible; NEVER write 'Desconocido', NEVER invent numbers like 123456789, and NEVER guess extra digits. "
        "If blurry, dark, or glare-washed, return empty string \"\". "
        "Reply ONLY with a single JSON object (no markdown) with keys: "
        "make (exact brand like Nissan, Toyota, Honda, Ford, Hyundai, Kia, Mitsubishi, Chevrolet, or Desconocido), "
        "model (exact model like Kicks, Versa, Sentra, Rogue, Corolla, Yaris, RAV4, Civic, Mirage, Elantra, F-150, or Desconocido), "
        "color (in Spanish like Blanco, Negro, Rojo, Gris, Plata, Azul, or Desconocido), "
        "vehicle_type (SUV, Crossover, Sedan, Hatchback, Pickup, Van, Moto, Camion, or Vehiculo), "
        "plate_number (exact 5-7 alphanumeric license plate characters if clearly readable, otherwise empty string \"\"), "
        "detected (boolean true if a vehicle is clearly visible)."
    )

    ollama_url = os.getenv("OLLAMA_URL", "").strip().rstrip("/")
    gemini_key = os.getenv("GEMINI_API_KEY", "").strip()

    raw_text = ""
    provider = ""

    if ollama_url:
        provider = "ollama-local"
        model = os.getenv("OLLAMA_VISION_MODEL", "qwen2.5vl").strip() or "qwen2.5vl"
        payload = json.dumps(
            {
                "model": model,
                "prompt": prompt,
                "images": [b64_img],
                "stream": False,
                "format": "json",
            }
        ).encode("utf-8")
        req = urllib.request.Request(
            f"{ollama_url}/api/generate",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=25) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        raw_text = str(data.get("response") or "").strip()
    elif gemini_key:
        provider = "gemini-vision"
        preferred_env = os.getenv("GEMINI_VISION_MODEL", "").strip()
        candidates_models = [
            m
            for m in (
                preferred_env,
                "gemini-2.5-flash",
                "gemini-2.0-flash",
                "gemini-2.5-flash-lite",
                "gemini-flash-latest",
            )
            if m
        ]
        # Auto-discover live models for this exact API key if static names 404
        payload = json.dumps(
            {
                "contents": [
                    {
                        "parts": [
                            {"text": prompt},
                            {"inline_data": {"mime_type": "image/jpeg", "data": b64_img}},
                        ]
                    }
                ],
                "generationConfig": {"responseMimeType": "application/json", "temperature": 0.1},
            }
        ).encode("utf-8")

        def _call_gemini(model_id: str) -> str:
            clean_id = model_id.removeprefix("models/")
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{clean_id}:generateContent?key={gemini_key}"
            req = urllib.request.Request(
                url, data=payload, headers={"Content-Type": "application/json"}, method="POST"
            )
            with urllib.request.urlopen(req, timeout=25) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            cands = data.get("candidates") or []
            parts = ((cands[0].get("content") or {}).get("parts") or []) if cands else []
            return str(parts[0].get("text") or "").strip() if parts else ""

        last_err: Exception | None = None
        saw_quota_err = False
        for m_name in candidates_models:
            try:
                raw_text = _call_gemini(m_name)
                if raw_text:
                    provider = f"gemini:{m_name}"
                    break
            except urllib.error.HTTPError as exc:
                last_err = exc
                if exc.code == 429:
                    saw_quota_err = True
                    continue  # Try next model with separate free-tier quota!
                if exc.code != 404:
                    err_body = exc.read().decode("utf-8", errors="ignore")[:240]
                    raise RuntimeError(f"HTTP {exc.code}: {err_body or exc.reason}") from exc
            except Exception as exc:
                last_err = exc
                break

        if not raw_text:
            # Query the key's live available models list and pick the best vision-capable model!
            list_url = f"https://generativelanguage.googleapis.com/v1beta/models?key={gemini_key}"
            with urllib.request.urlopen(list_url, timeout=15) as lresp:
                ldata = json.loads(lresp.read().decode("utf-8"))
            avail = [
                m.get("name", "")
                for m in (ldata.get("models") or [])
                if "generateContent" in (m.get("supportedGenerationMethods") or [])
                and "embedding" not in (m.get("name") or "").lower()
                and "imagen" not in (m.get("name") or "").lower()
                and "veo" not in (m.get("name") or "").lower()
            ]
            # Prefer flash-lite / flash / hydrogen models
            avail.sort(
                key=lambda n: (
                    0 if ("flash-lite" in n.lower() or "flash" in n.lower() or "hydrogen" in n.lower()) else (1 if "gemini" in n.lower() else 2),
                    n,
                )
            )
            tried = set(candidates_models)
            for m_name in avail[:8]:
                short = m_name.removeprefix("models/")
                if short in tried:
                    continue
                try:
                    raw_text = _call_gemini(short)
                    if raw_text:
                        provider = f"gemini:{short}"
                        break
                except urllib.error.HTTPError as exc:
                    last_err = exc
                    if exc.code == 429:
                        saw_quota_err = True
                except Exception as exc:
                    last_err = exc
            if not raw_text:
                if saw_quota_err:
                    return {
                        "ok": False,
                        "quota_exceeded": True,
                        "error": (
                            "Límite diario/por minuto del plan gratuito de Google AI alcanzado (429). "
                            "Espera 1 minuto, activa Pay-as-you-go en Google AI Studio (~$0.0002/foto), "
                            "o usa IA local gratuita (Ollama) sin límites."
                        ),
                    }
                raise RuntimeError(f"No compatible Gemini vision model responded ({last_err})")
    else:
        return {
            "ok": False,
            "not_configured": True,
            "error": (
                "Para activar la lectura de Marca, Modelo y Tablilla por IA, agrega GEMINI_API_KEY "
                "(gratis en aistudio.google.com) en Render Environment, o OLLAMA_URL para IA 100% local."
            ),
        }

    m = re.search(r"\{.*\}", raw_text, re.S)
    parsed = json.loads(m.group(0)) if m else json.loads(raw_text)
    make = str(parsed.get("make") or "Desconocido").strip()
    model_name = str(parsed.get("model") or "").strip()
    color = str(parsed.get("color") or "").strip()
    vtype = str(parsed.get("vehicle_type") or "Vehículo").strip()
    plate = db.normalize_plate(str(parsed.get("plate_number") or ""))
    detected = bool(parsed.get("detected", True))

    parts_lbl = [p for p in (make, model_name, color) if p and p.lower() not in {"unknown", "desconocido", "none"}]
    label = " ".join(parts_lbl) if parts_lbl else vtype
    summary = f"{label} ({vtype})" + (f" • Tablilla: {plate}" if plate else "")
    return {
        "ok": True,
        "provider": provider,
        "detected": detected,
        "make": make,
        "model": model_name,
        "color": color,
        "vehicle_type": vtype,
        "plate_number": plate,
        "label": label,
        "summary": summary,
    }


def dispatch_gate_open(source: str = "dashboard", duration: float = 1.5) -> dict[str, Any]:
    """Queue command for standalone Wi-Fi ESP-01 relay AND pulse local USB relay if attached."""
    cmd = db.enqueue_gate_open(source=source, duration_ms=int(duration * 1000))
    wifi_state = db.get_wifi_relay_heartbeat()
    local_res = relay.trigger_gate_open(duration=duration) if relay.get_relay_status()["configured"] else None

    if local_res and local_res.get("ok"):
        return {
            "ok": True,
            "mode": local_res.get("mode", "serial"),
            "queued_command_id": cmd["id"],
            "wifi_relay_online": wifi_state["online"],
            "message": local_res.get("message", "Gate relay triggered."),
        }
    if wifi_state["online"]:
        return {
            "ok": True,
            "mode": "wifi-queue",
            "queued_command_id": cmd["id"],
            "wifi_relay_online": True,
            "message": f"Wi-Fi gate relay command #{cmd['id']} queued (ESP-01 online).",
        }
    if local_res and not local_res.get("ok"):
        return {
            "ok": False,
            "mode": local_res.get("mode", "serial"),
            "queued_command_id": cmd["id"],
            "wifi_relay_online": False,
            "error": local_res.get("error", "Gate relay error."),
        }
    return {
        "ok": True,
        "mode": "wifi-queue",
        "queued_command_id": cmd["id"],
        "wifi_relay_online": False,
        "message": f"Gate command #{cmd['id']} queued for Wi-Fi relay (waiting for ESP-01 to connect).",
    }


def get_lan_ips() -> list[str]:
    """Return local LAN IPs, preferring Wi-Fi (en1/en0) so phones on Wi-Fi connect easily."""
    ips: list[str] = []
    for iface in ("en1", "en0"):
        try:
            out = subprocess.check_output(
                ["ipconfig", "getifaddr", iface], stderr=subprocess.DEVNULL, text=True
            ).strip()
            if out and out not in ips:
                ips.append(out)
        except Exception:
            pass

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            primary = s.getsockname()[0]
            if primary and primary not in ips:
                ips.append(primary)
    except OSError:
        pass

    return ips or ["127.0.0.1"]


def parse_webhook_decision(message: dict[str, Any]) -> tuple[str | None, int | None]:
    """Extract ('approved' | 'denied', optional log_id) from a WhatsApp incoming message."""
    msg_type = message.get("type", "")
    raw_id = ""
    raw_text = ""

    if msg_type == "interactive":
        btn = (message.get("interactive") or {}).get("button_reply") or {}
        raw_id = (btn.get("id") or "").strip().lower()
        raw_text = (btn.get("title") or "").strip().lower()
    elif msg_type == "button":
        btn = message.get("button") or {}
        raw_id = (btn.get("payload") or "").strip().lower()
        raw_text = (btn.get("text") or "").strip().lower()
    elif msg_type == "text":
        raw_text = ((message.get("text") or {}).get("body") or "").strip().lower()

    match = re.fullmatch(r"(approve|deny):(\d+|latest)", raw_id)
    if match:
        decision = "approved" if match.group(1) == "approve" else "denied"
        log_id = int(match.group(2)) if match.group(2).isdigit() else None
        return decision, log_id

    if any(word in raw_text for word in ("approve", "open", "allow", "yes", "si", "sí")):
        return "approved", None
    if any(word in raw_text for word in ("deny", "reject", "decline", "block", "no")):
        return "denied", None
    return None, None


def handle_incoming_webhook(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Process Meta WhatsApp Cloud API webhook payload and update gate status."""
    actions: list[dict[str, Any]] = []
    for entry in payload.get("entry") or []:
        for change in entry.get("changes") or []:
            value = change.get("value") or {}
            for message in value.get("messages") or []:
                sender_phone = db.sanitize_phone(message.get("from") or "")
                decision, log_id = parse_webhook_decision(message)
                if not decision:
                    continue

                log_entry = db.get_visitor_log(log_id) if log_id is not None else None
                if not log_entry and sender_phone:
                    log_entry = db.find_latest_pending_log_by_phone(sender_phone)

                if not log_entry:
                    continue

                # Ensure only the alerted resident's phone can approve/deny that visit
                if sender_phone and log_entry["recipient_phone"][-10:] != sender_phone[-10:]:
                    print(
                        f"[WEBHOOK] Ignored decision from +{sender_phone} "
                        f"(expected +{log_entry['recipient_phone']})"
                    )
                    continue

                updated = db.update_gate_status(log_entry["id"], decision)
                if not updated:
                    continue

                apt = f" (Apt {updated['apartment']})" if updated.get("apartment") else ""
                if decision == "approved":
                    relay_res = dispatch_gate_open(source=f"whatsapp:{sender_phone}")
                    print(
                        f"\n[GATE ACTION] APPROVED by +{sender_phone} — "
                        f"Opening gate for {updated['visitor_name']} visiting {updated['resident_name']}{apt} "
                        f"| Relay: {relay_res}\n"
                    )
                    reply_text = (
                        f"Gate APPROVED for {updated['visitor_name']} "
                        f"({updated['resident_name']}{apt}). Opening gate now."
                    )
                else:
                    print(
                        f"\n[GATE ACTION] DENIED by +{sender_phone} — "
                        f"Entry denied for {updated['visitor_name']} visiting {updated['resident_name']}{apt}\n"
                    )
                    reply_text = (
                        f"Gate DENIED for {updated['visitor_name']} "
                        f"({updated['resident_name']}{apt}). Security has been notified."
                    )

                if sender_phone:
                    whatsapp.send_text_message(sender_phone, reply_text)

                actions.append(
                    {
                        "log_id": updated["id"],
                        "decision": decision,
                        "visitor_name": updated["visitor_name"],
                    }
                )
    return actions


class SentinelHandler(BaseHTTPRequestHandler):
    server_version = "SentinelNexus/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        print(f"[{self.address_string()}] {format % args}")

    def _get_cookie(self, name: str) -> str:
        cookie_hdr = self.headers.get("Cookie") or ""
        if not cookie_hdr:
            return ""
        jar = SimpleCookie()
        try:
            jar.load(cookie_hdr)
            morsel = jar.get(name)
            return morsel.value if morsel else ""
        except Exception:
            return ""

    def _current_user(self) -> dict[str, Any] | None:
        # 1. Persistent user session cookie (username + password login)
        sess_token = self._get_cookie("sentinel_session")
        if sess_token:
            user = db.get_session_user(sess_token)
            if user:
                return user
        # 2. Admin PIN header (for camera_bridge.py / automation tools) or legacy PIN cookie
        pin = get_admin_pin()
        if pin:
            header_pin = (self.headers.get("X-Admin-Pin") or "").strip()
            if header_pin and hmac.compare_digest(header_pin, pin):
                return {
                    "id": 0,
                    "username": "admin",
                    "full_name": "Administrator",
                    "role": "admin",
                    "status": "active",
                }
            legacy = self._get_cookie("sentinel_admin")
            if legacy and hmac.compare_digest(legacy, _pin_cookie_token(pin)):
                return {
                    "id": 0,
                    "username": "admin",
                    "full_name": "Administrator",
                    "role": "admin",
                    "status": "active",
                }
        return None

    def _is_authenticated(self) -> bool:
        return self._current_user() is not None

    def _require_auth(self) -> bool:
        if self._is_authenticated():
            return True
        self._send_json({"error": "Sign in required.", "auth_required": True}, HTTPStatus.UNAUTHORIZED)
        return False

    def _require_admin(self) -> dict[str, Any] | None:
        user = self._current_user()
        if not user:
            self._send_json({"error": "Sign in required.", "auth_required": True}, HTTPStatus.UNAUTHORIZED)
            return None
        if user.get("role") != "admin":
            self._send_json({"error": "Administrator permission required."}, HTTPStatus.FORBIDDEN)
            return None
        return user

    def _send_json(
        self, payload: Any, status: int = HTTPStatus.OK, extra_headers: dict[str, Any] | None = None
    ) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (extra_headers or {}).items():
            if isinstance(v, list):
                for item in v:
                    self.send_header(k, str(item))
            else:
                self.send_header(k, str(v))
        self.end_headers()
        self.wfile.write(body)

    def _send_plain(self, text: str, status: int = HTTPStatus.OK) -> None:
        body = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path: Path, content_type: str) -> None:
        if not path.is_file():
            self._send_json({"error": "Not found"}, HTTPStatus.NOT_FOUND)
            return
        data = path.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        if content_type.startswith("text/html"):
            self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
        else:
            self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(data)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        if length > 24 * 1024 * 1024:
            raise ValueError("Payload too large (max 15 MB per uploaded file).")
        raw = self.rfile.read(length).decode("utf-8")
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError("Invalid JSON request body.") from exc
        if not isinstance(data, dict):
            raise ValueError("JSON body must be an object.")
        return data

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        if path in {"/", "/kiosk", "/kiosk.html"}:
            self._send_file(STATIC_DIR / "kiosk.html", "text/html; charset=utf-8")
            return
        if path in {"/admin", "/admin/", "/index.html"}:
            self._send_file(STATIC_DIR / "index.html", "text/html; charset=utf-8")
            return
        if path == "/manifest.json":
            self._send_file(STATIC_DIR / "manifest.json", "application/manifest+json; charset=utf-8")
            return
        if path == "/icon.svg":
            self._send_file(STATIC_DIR / "icon.svg", "image/svg+xml")
            return
        if path == "/icon.png":
            if (STATIC_DIR / "icon.png").is_file():
                self._send_file(STATIC_DIR / "icon.png", "image/png")
                return
            self._send_file(STATIC_DIR / "icon.svg", "image/svg+xml")
            return
        if path in {"/icon-192.png", "/favicon.ico"}:
            if (STATIC_DIR / "icon-192.png").is_file():
                self._send_file(STATIC_DIR / "icon-192.png", "image/png")
                return
            self._send_file(STATIC_DIR / "icon.png", "image/png")
            return
        if path == "/visitor-qr.png":
            self._send_file(STATIC_DIR / "visitor-qr.png", "image/png")
            return
        if path == "/visitor-qr-sign.svg":
            self._send_file(STATIC_DIR / "visitor-qr-sign.svg", "image/svg+xml")
            return

        if path == "/gate-action":
            qs = parse_qs(parsed.query)
            raw_log = qs.get("log", [""])[0]
            action = (qs.get("action", [""])[0] or "").strip().lower()
            sig = qs.get("sig", [""])[0]
            try:
                log_id = int(raw_log)
            except ValueError:
                log_id = -1

            if log_id <= 0 or action not in {"approve", "deny"} or not notifier.verify_gate_action(log_id, action, sig):
                html = (
                    "<html><body style='background:#030a18;color:#fca5a5;font-family:-apple-system,sans-serif;text-align:center;padding:60px 20px;'>"
                    "<h2>Invalid or Expired Gate Link</h2><p>Please check Sentinel Nexus Admin.</p></body></html>"
                ).encode("utf-8")
                self.send_response(HTTPStatus.FORBIDDEN)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(html)))
                self.end_headers()
                self.wfile.write(html)
                return

            new_status = "approved" if action == "approve" else "denied"
            updated = db.update_gate_status(log_id, new_status)
            if updated and new_status == "approved":
                dispatch_gate_open(source=f"link:log-{log_id}")
                print(f"[GATE LINK] Approved Log #{log_id} -> Dispatched gate open!")
            visitor_lbl = updated["visitor_name"] if updated else f"Visitor #{log_id}"
            color = "#22c55e" if new_status == "approved" else "#ef4444"
            title = "GATE APPROVED — OPENING NOW" if new_status == "approved" else "ENTRY DENIED"
            html = (
                f"<html><head><meta name='viewport' content='width=device-width,initial-scale=1'/>"
                f"<title>Sentinel Nexus — {title}</title></head>"
                f"<body style='margin:0;min-height:100vh;background:#030a18;color:#f1f5f9;font-family:-apple-system,sans-serif;display:flex;align-items:center;justify-content:center;padding:24px;'>"
                f"<div style='max-width:420px;width:100%;background:#071429;border:2px solid {color};border-radius:20px;padding:30px;text-align:center;box-shadow:0 0 32px rgba(0,212,255,0.2);'>"
                f"<h1 style='color:{color};margin:0 0 10px;font-size:1.35rem;'>{title}</h1>"
                f"<p style='font-size:1.05rem;margin:0 0 14px;'>Visitor: <strong>{visitor_lbl}</strong></p>"
                f"<p style='color:#94a3b8;font-size:0.86rem;margin:0;'>Sentinel Nexus — AI Security Solutions</p>"
                f"</div></body></html>"
            ).encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)
            return
        if path == "/logo":
            for filename, mime in (
                ("logo.png", "image/png"),
                ("logo.webp", "image/webp"),
                ("logo.jpg", "image/jpeg"),
                ("logo.jpeg", "image/jpeg"),
                ("logo.svg", "image/svg+xml"),
            ):
                candidate = STATIC_DIR / filename
                if candidate.is_file():
                    self._send_file(candidate, mime)
                    return
            self._send_file(STATIC_DIR / "icon.svg", "image/svg+xml")
            return

        if path == "/webhook":
            qs = parse_qs(parsed.query)
            mode = qs.get("hub.mode", [""])[0]
            token = qs.get("hub.verify_token", [""])[0]
            challenge = qs.get("hub.challenge", [""])[0]
            cfg = whatsapp.get_meta_config()
            if mode == "subscribe" and token == cfg["webhook_verify_token"]:
                print("[WEBHOOK] Meta webhook verification succeeded.")
                self._send_plain(challenge, HTTPStatus.OK)
            else:
                print("[WEBHOOK] Meta webhook verification failed (token mismatch).")
                self._send_plain("Forbidden", HTTPStatus.FORBIDDEN)
            return

        if path == "/api/auth/status":
            user = self._current_user()
            self._send_json(
                {
                    "auth_required": True,
                    "pin_enabled": bool(get_admin_pin()),
                    "authenticated": user is not None,
                    "user": user,
                    "require_approval": db.get_setting("require_employee_approval", "1") == "1",
                }
            )
            return

        if path == "/api/users":
            if not self._require_admin():
                return
            self._send_json(
                {
                    "users": db.list_users(),
                    "require_approval": db.get_setting("require_employee_approval", "1") == "1",
                }
            )
            return

        if path == "/api/vision/poll":
            qs = parse_qs(parsed.query)
            provided_key = (qs.get("key", [""])[0] or self.headers.get("X-Device-Key") or "").strip()
            if not hmac.compare_digest(provided_key, get_gate_device_key()):
                self._send_json({"error": "Invalid device key."}, HTTPStatus.UNAUTHORIZED)
                return
            global VISION_WORKER_LAST_SEEN
            now_ts = time.time()
            job = None
            with VISION_LOCK:
                VISION_WORKER_LAST_SEEN = now_ts
                while VISION_PENDING_JOBS:
                    cand = VISION_PENDING_JOBS.pop(0)
                    if (now_ts - cand["created_at"]) <= 30.0:
                        job = cand
                        break
            self._send_json({"ok": True, "job": job})
            return

        if path == "/api/gate/poll":
            qs = parse_qs(parsed.query)
            provided_key = qs.get("key", [""])[0].strip()
            device_id = (qs.get("device", ["esp01-main"])[0].strip() or "esp01-main")[:40]
            if not hmac.compare_digest(provided_key, get_gate_device_key()):
                self._send_plain("UNAUTHORIZED", HTTPStatus.UNAUTHORIZED)
                return
            cmd = db.claim_next_gate_command(device_id=device_id)
            if cmd:
                print(f"[WIFI RELAY] Dispatched gate open #{cmd['id']} to device '{device_id}'")
                self._send_plain("OPEN", HTTPStatus.OK)
            else:
                self._send_plain("IDLE", HTTPStatus.OK)
            return

        if path == "/api/status":
            if not self._require_auth():
                return
            qs = parse_qs(parsed.query)
            check_live = qs.get("check", ["0"])[0] == "1"
            cfg = whatsapp.get_meta_config()
            meta_status = (
                whatsapp.check_connection()
                if check_live
                else {
                    "configured": bool(cfg["phone_id"] and cfg["token"]),
                    "connected": None,
                    "api_version": cfg["api_version"],
                }
            )
            port = self.server.server_port
            lan_ips = get_lan_ips()
            self._send_json(
                {
                    "meta": meta_status,
                    "database": db.get_backend_info(),
                    "relay": relay.get_relay_status(),
                    "wifi_relay": db.get_wifi_relay_heartbeat(),
                    "stats": db.get_stats(),
                    "lan_url": f"http://{lan_ips[0]}:{port}",
                    "lan_urls": [f"http://{ip}:{port}" for ip in lan_ips],
                    "local_url": f"http://localhost:{port}",
                    "webhook_verify_token": cfg["webhook_verify_token"],
                }
            )
            return

        if path == "/api/residents":
            if not self._require_auth():
                return
            qs = parse_qs(parsed.query)
            query = qs.get("q", [""])[0]
            self._send_json({"residents": db.list_residents(query)})
            return

        if path == "/api/logs":
            if not self._require_auth():
                return
            self._send_json({"logs": db.list_visitor_logs(limit=100)})
            return

        if path == "/api/cameras":
            if not self._require_auth():
                return
            cams = db.list_cameras()
            now_ts = time.time()
            for c in cams:
                cid = int(c["id"])
                entry = CAMERA_LIVE_FRAMES.get(cid)
                if entry and (now_ts - entry[1]) <= 20.0:
                    c["live"] = True
                    c["live_age_s"] = round(now_ts - entry[1], 1)
                else:
                    c["live"] = False
                    c["live_age_s"] = None
                a_ts = CAMERA_AUDIO_LAST_TS.get(cid, 0.0)
                c["audio_live"] = (now_ts - a_ts) <= 15.0
            self._send_json({"cameras": cams})
            return

        cam_audio_match = re.fullmatch(r"/api/cameras/(\d+)/audio\.mp3", path)
        if cam_audio_match:
            if not self._require_auth():
                return
            cid = int(cam_audio_match.group(1))
            q: queue.Queue[bytes] = queue.Queue(maxsize=24)
            with CAMERA_AUDIO_LOCK:
                CAMERA_AUDIO_SUBSCRIBERS.setdefault(cid, []).append(q)
            try:
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "audio/mpeg")
                self.send_header("Cache-Control", "no-store, no-cache, max-age=0")
                self.send_header("Connection", "close")
                self.end_headers()
                deadline = time.time() + 1800
                while time.time() < deadline:
                    try:
                        chunk = q.get(timeout=5.0)
                    except queue.Empty:
                        if (time.time() - CAMERA_AUDIO_LAST_TS.get(cid, 0.0)) > 20.0:
                            break
                        continue
                    self.wfile.write(chunk)
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                with CAMERA_AUDIO_LOCK:
                    subs = CAMERA_AUDIO_SUBSCRIBERS.get(cid)
                    if subs and q in subs:
                        subs.remove(q)
            return

        cam_live_match = re.fullmatch(r"/api/cameras/(\d+)/live\.jpg", path)
        if cam_live_match:
            if not self._require_auth():
                return
            entry = CAMERA_LIVE_FRAMES.get(int(cam_live_match.group(1)))
            if not entry or (time.time() - entry[1]) > 30.0:
                self._send_json({"error": "No live frame available."}, HTTPStatus.NOT_FOUND)
                return
            jpeg_bytes = entry[0]
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "image/jpeg")
            self.send_header("Content-Length", str(len(jpeg_bytes)))
            self.send_header("Cache-Control", "no-store, no-cache, max-age=0")
            self.end_headers()
            self.wfile.write(jpeg_bytes)
            return

        if path == "/api/plates":
            if not self._require_auth():
                return
            self._send_json({"plates": db.list_plate_records()})
            return

        if path == "/api/plate-logs":
            if not self._require_auth():
                return
            self._send_json({"plate_logs": db.list_plate_logs(limit=40)})
            return

        if path == "/api/face-captures":
            if not self._require_auth():
                return
            self._send_json({"face_captures": db.list_face_captures(limit=40)})
            return

        if path == "/api/faces":
            if not self._require_auth():
                return
            faces = db.list_face_profiles(include_descriptors=False)
            all_atts = db.list_face_attachments()
            by_face: dict[int, list[dict[str, Any]]] = {}
            for att in all_atts:
                by_face.setdefault(int(att["face_profile_id"]), []).append(att)
            for f in faces:
                f["attachments"] = by_face.get(int(f["id"]), [])
            self._send_json({"faces": faces})
            return

        face_atts_match = re.fullmatch(r"/api/faces/(\d+)/attachments", path)
        if face_atts_match:
            if not self._require_auth():
                return
            self._send_json(
                {"attachments": db.list_face_attachments(int(face_atts_match.group(1)))}
            )
            return

        att_dl_match = re.fullmatch(r"/api/attachments/(\d+)", path)
        if att_dl_match:
            if not self._require_auth():
                return
            found = db.get_face_attachment_bytes(int(att_dl_match.group(1)))
            if not found:
                self._send_json({"error": "Attachment not found."}, HTTPStatus.NOT_FOUND)
                return
            meta, raw_bytes = found
            safe_name = meta.get("filename", "file").replace('"', "_")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", meta.get("mime_type") or "application/octet-stream")
            self.send_header("Content-Length", str(len(raw_bytes)))
            self.send_header("Content-Disposition", f'inline; filename="{safe_name}"')
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(raw_bytes)
            return

        if path == "/api/voices":
            self._send_json(
                {
                    "neural_available": tts.is_available(),
                    "default_voice": tts.DEFAULT_VOICE_ID,
                    "voices": tts.list_voices(),
                }
            )
            return

        kiosk_status_match = re.fullmatch(r"/api/kiosk/status/(\d+)", path)
        if kiosk_status_match:
            log_entry = db.get_visitor_log(int(kiosk_status_match.group(1)))
            if not log_entry:
                self._send_json({"error": "Not found"}, HTTPStatus.NOT_FOUND)
                return
            # Privacy-safe: expose only gate decision for this visit (no phone/email/notes)
            self._send_json(
                {
                    "id": log_entry["id"],
                    "visitor_name": log_entry["visitor_name"],
                    "resident_name": log_entry["resident_name"],
                    "apartment": log_entry["apartment"],
                    "gate_status": log_entry["gate_status"],
                }
            )
            return

        self._send_json({"error": "Endpoint not found"}, HTTPStatus.NOT_FOUND)

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        # Fast binary JPEG push from local RTSP/Wyze camera bridge (authenticated by GATE_DEVICE_KEY)
        cam_push_match = re.fullmatch(r"/api/cameras/(\d+)/push-frame", path)
        if cam_push_match:
            qs = parse_qs(parsed.query)
            key = (qs.get("key", [""])[0] or self.headers.get("X-Gate-Key") or "").strip()
            expected_key = get_gate_device_key()
            if not hmac.compare_digest(key, expected_key):
                self._send_json({"error": "Invalid device key."}, HTTPStatus.UNAUTHORIZED)
                return
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length <= 0 or length > 2 * 1024 * 1024:
                self._send_json({"error": "Invalid frame size."}, HTTPStatus.BAD_REQUEST)
                return
            raw_bytes = self.rfile.read(length)
            if (self.headers.get("Content-Type") or "").startswith("application/json"):
                try:
                    j = json.loads(raw_bytes.decode("utf-8"))
                    b64 = str(j.get("photo_data") or "")
                    if "," in b64:
                        b64 = b64.split(",", 1)[1]
                    raw_bytes = base64.b64decode(b64)
                except Exception:
                    self._send_json({"error": "Invalid JSON frame."}, HTTPStatus.BAD_REQUEST)
                    return
            cam_id = int(cam_push_match.group(1))
            CAMERA_LIVE_FRAMES[cam_id] = (raw_bytes, time.time())
            self._send_json({"ok": True, "camera_id": cam_id, "bytes": len(raw_bytes)})
            return

        vision_res_match = re.fullmatch(r"/api/vision/result/([^/]+)", path)
        if vision_res_match:
            qs = parse_qs(parsed.query)
            provided_key = (qs.get("key", [""])[0] or self.headers.get("X-Device-Key") or "").strip()
            if not hmac.compare_digest(provided_key, get_gate_device_key()):
                self._send_json({"error": "Invalid device key."}, HTTPStatus.UNAUTHORIZED)
                return
            try:
                res_body = self._read_json_body()
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            job_id = vision_res_match.group(1)
            with VISION_LOCK:
                VISION_JOB_RESULTS[job_id] = res_body
                ev = VISION_JOB_EVENTS.get(job_id)
                if ev:
                    ev.set()
            self._send_json({"ok": True, "job_id": job_id})
            return

        cam_audio_push_match = re.fullmatch(r"/api/cameras/(\d+)/push-audio", path)
        if cam_audio_push_match:
            qs = parse_qs(parsed.query)
            provided_key = (qs.get("key", [""])[0] or self.headers.get("X-Device-Key") or "").strip()
            if not hmac.compare_digest(provided_key, get_gate_device_key()):
                self._send_json({"error": "Invalid device key."}, HTTPStatus.UNAUTHORIZED)
                return
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length <= 0 or length > 512 * 1024:
                self._send_json({"error": "Invalid audio chunk size."}, HTTPStatus.BAD_REQUEST)
                return
            raw_audio = self.rfile.read(length)
            cam_id = int(cam_audio_push_match.group(1))
            CAMERA_AUDIO_LAST_TS[cam_id] = time.time()
            with CAMERA_AUDIO_LOCK:
                subs = list(CAMERA_AUDIO_SUBSCRIBERS.get(cam_id) or [])
            for q in subs:
                try:
                    if q.full():
                        try:
                            q.get_nowait()
                        except queue.Empty:
                            pass
                    q.put_nowait(raw_audio)
                except Exception:
                    pass
            self._send_json({"ok": True, "camera_id": cam_id, "bytes": len(raw_audio), "listeners": len(subs)})
            return

        try:
            body = self._read_json_body()
        except ValueError as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            return

        if path == "/webhook":
            raw_line = json.dumps(body)
            print(f"[WEBHOOK POST] {raw_line[:800]}")
            try:
                with Path(__file__).with_name("webhook_debug.log").open("a", encoding="utf-8") as f:
                    f.write(raw_line + "\n")
            except OSError:
                pass
            actions = handle_incoming_webhook(body)
            self._send_json({"received": True, "actions": actions}, HTTPStatus.OK)
            return

        if path == "/api/auth/login":
            username = str(body.get("username") or "").strip()
            password = str(body.get("password") or "")
            entered_pin = str(body.get("pin") or "").strip()
            if username:
                user, err = db.authenticate_user(username, password)
                if not user:
                    self._send_json({"ok": False, "error": err}, HTTPStatus.UNAUTHORIZED)
                    return
                token = db.create_session(int(user["id"]))
                cookie = f"sentinel_session={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000"
                self._send_json({"ok": True, "user": user}, HTTPStatus.OK, {"Set-Cookie": cookie})
                return
            pin = get_admin_pin()
            if pin and entered_pin and hmac.compare_digest(entered_pin, pin):
                cookie = f"sentinel_admin={_pin_cookie_token(pin)}; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000"
                admin_user = {
                    "id": 0,
                    "username": "admin",
                    "full_name": "Administrator",
                    "role": "admin",
                    "status": "active",
                }
                self._send_json({"ok": True, "user": admin_user}, HTTPStatus.OK, {"Set-Cookie": cookie})
                return
            self._send_json({"ok": False, "error": "Invalid username, password, or PIN."}, HTTPStatus.UNAUTHORIZED)
            return

        if path == "/api/auth/register":
            try:
                require_approval = db.get_setting("require_employee_approval", "1") == "1"
                status = "pending" if require_approval else "active"
                user = db.create_user(
                    username=str(body.get("username") or ""),
                    password=str(body.get("password") or ""),
                    full_name=str(body.get("full_name") or ""),
                    role="employee",
                    status=status,
                )
            except ValueError as exc:
                self._send_json({"ok": False, "error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            if status == "active":
                token = db.create_session(int(user["id"]))
                cookie = f"sentinel_session={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000"
                self._send_json(
                    {"ok": True, "user": user, "pending": False},
                    HTTPStatus.CREATED,
                    {"Set-Cookie": cookie},
                )
            else:
                self._send_json(
                    {
                        "ok": True,
                        "user": user,
                        "pending": True,
                        "message": "Employee account created! Ask the Administrator to approve it in Users & Staff.",
                    },
                    HTTPStatus.CREATED,
                )
            return

        if path == "/api/auth/logout":
            sess_token = self._get_cookie("sentinel_session")
            if sess_token:
                db.delete_session(sess_token)
            self._send_json(
                {"ok": True},
                HTTPStatus.OK,
                {
                    "Set-Cookie": [
                        "sentinel_session=; Path=/; HttpOnly; Max-Age=0",
                        "sentinel_admin=; Path=/; HttpOnly; Max-Age=0",
                    ]
                },
            )
            return

        if path == "/api/auth/me":
            user = self._current_user()
            if not user:
                self._send_json({"error": "Sign in required."}, HTTPStatus.UNAUTHORIZED)
                return
            if int(user.get("id") or 0) <= 0:
                self._send_json(
                    {"error": "Sign in with your Administrator username & password to edit your own profile."},
                    HTTPStatus.BAD_REQUEST,
                )
                return
            try:
                cur_pwd = str(body.get("current_password") or "")
                chk_user, chk_err = db.authenticate_user(user["username"], cur_pwd)
                if not chk_user:
                    self._send_json({"error": "Current password is incorrect."}, HTTPStatus.UNAUTHORIZED)
                    return
                update_payload: dict[str, Any] = {}
                if body.get("full_name") is not None:
                    update_payload["full_name"] = body.get("full_name")
                if body.get("username") and user.get("role") == "admin":
                    update_payload["username"] = body.get("username")
                if body.get("new_password"):
                    update_payload["password"] = body.get("new_password")
                updated = db.update_user(int(user["id"]), update_payload)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            self._send_json({"ok": True, "user": updated})
            return

        if path == "/api/users":
            if not self._require_admin():
                return
            try:
                user = db.create_user(
                    username=str(body.get("username") or ""),
                    password=str(body.get("password") or ""),
                    full_name=str(body.get("full_name") or ""),
                    role=str(body.get("role") or "employee"),
                    status=str(body.get("status") or "active"),
                )
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            self._send_json({"user": user}, HTTPStatus.CREATED)
            return

        if path == "/api/tts":
            text = (body.get("text") or "").strip()
            voice = (body.get("voice") or tts.DEFAULT_VOICE_ID).strip()
            rate = (body.get("rate") or "+16%").strip()
            volume = (body.get("volume") or "+35%").strip()
            try:
                mp3 = tts.synthesize_mp3(text=text, voice=voice, rate=rate, volume=volume)
            except Exception as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_GATEWAY)
                return
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "audio/mpeg")
            self.send_header("Content-Length", str(len(mp3)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(mp3)
            return

        if path == "/api/gate/open":
            if not self._require_auth():
                return
            duration = float(body.get("duration") or 1.5)
            duration = max(0.3, min(5.0, duration))
            result = dispatch_gate_open(source="dashboard", duration=duration)
            status_code = HTTPStatus.OK if result.get("ok") else HTTPStatus.BAD_GATEWAY
            print(f"[GATE TEST] {result}")
            self._send_json(result, status_code)
            return

        if path == "/api/kiosk/match":
            spoken = (body.get("query") or "").strip().lower()
            if not spoken:
                self._send_json({"matched": None})
                return
            residents = db.list_residents(active_only=True)
            cleaned = re.sub(
                r"\b(apartment|apartamento|apt|unit|unidad|room|number|numero|número|visiting|visitando|visito|for|para|see|seeing|ver|mr|mrs|ms|sr|sra)\b",
                " ",
                spoken,
            )
            cleaned = re.sub(r"[^a-z0-9\s]", " ", cleaned)
            tokens = [t for t in cleaned.split() if t]
            best = None
            best_score = 0
            for r in residents:
                full = f"{r['first_name']} {r['last_name']}".strip().lower()
                apt = (r.get("apartment") or "").strip().lower()
                score = 0
                if apt and (apt == cleaned.strip() or apt in tokens or apt in spoken.replace(" ", "")):
                    score += 10
                if full and full in spoken:
                    score += 10
                for tok in tokens:
                    if len(tok) >= 2:
                        if tok in r["first_name"].lower():
                            score += 5
                        if r["last_name"] and tok in r["last_name"].lower():
                            score += 4
                        if apt and tok == apt:
                            score += 8
                if score > best_score:
                    best_score = score
                    best = r
            if best and best_score >= 4:
                # Privacy-safe response: never expose phone/email/address to public visitor kiosk
                self._send_json(
                    {
                        "matched": {
                            "id": best["id"],
                            "first_name": best["first_name"],
                            "last_name": best["last_name"],
                            "apartment": best.get("apartment", ""),
                        }
                    }
                )
            else:
                self._send_json({"matched": None})
            return

        if path == "/api/kiosk/face-identify":
            descriptor = body.get("descriptor")
            photo_data = db._sanitize_photo_data(body.get("photo_data"))
            auto_open = bool(body.get("auto_open_resident", True))
            if not descriptor:
                self._send_json({"matched": False, "error": "Missing face descriptor."}, HTTPStatus.BAD_REQUEST)
                return
            try:
                res = db.match_face_descriptor(descriptor)
            except ValueError as exc:
                self._send_json({"matched": False, "error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return

            gate_opened = False
            log_id = None
            prof = res.get("profile")
            inactive_resident = False
            if res.get("matched") and prof and prof.get("role") == "resident":
                resident = db.get_resident(int(prof["resident_id"])) if prof.get("resident_id") else None
                if resident is None:
                    # Also match by full name in case the face profile wasn't explicitly linked by resident_id
                    lbl_low = (prof.get("label") or "").strip().lower()
                    for cand in db.list_residents():
                        full_cand = f"{cand['first_name']} {cand['last_name']}".strip().lower()
                        if full_cand and full_cand == lbl_low:
                            resident = cand
                            break
                if resident is not None and not int(resident.get("is_active", 1)):
                    inactive_resident = True
                    res["matched"] = False
                    prof = None
                    print(f"[FACE ID] Blocked auto-entry for INACTIVE resident '{resident['first_name']} {resident['last_name']}'")
                elif auto_open:
                    res_label = prof["label"]
                    apt = resident.get("apartment", "") if resident else ""
                    phone = resident.get("phone", "") if resident else ""
                    log_entry = db.create_visitor_log(
                        {
                            "visitor_name": res_label,
                            "resident_id": resident["id"] if resident else None,
                            "resident_name": res_label,
                            "apartment": apt,
                            "recipient_phone": phone,
                            "message_mode": "face_id",
                            "delivery_status": "sent",
                            "gate_status": "approved",
                            "notes": f"Face ID auto-entry ({res['confidence']}% match)",
                            "photo_data": photo_data,
                            "face_status": "verified_resident",
                            "face_detail": f"Resident Face ID ({res['confidence']}%)",
                        }
                    )
                    log_id = log_entry["id"]
                    dispatch_gate_open(source=f"face-id:{log_id}")
                    gate_opened = True
                    print(f"[FACE ID] Auto-opened gate for resident '{res_label}' ({res['confidence']}%)")

            capture_id = None
            if bool(body.get("record_capture", False)) and photo_data:
                cam_id_raw = body.get("camera_id")
                cam_id_int = int(cam_id_raw) if cam_id_raw not in (None, "") else None
                cap_name = "Desconocido"
                cap_status = "unknown"
                cap_conf = 0
                if inactive_resident:
                    cap_status = "inactive_resident"
                elif res.get("matched") and prof:
                    cap_name = str(prof.get("label") or "Desconocido").strip() or "Desconocido"
                    cap_conf = int(res.get("confidence") or 0)
                    st_val = str(prof.get("visitor_status") or "normal").strip().lower()
                    if prof.get("role") == "resident":
                        cap_status = "resident"
                    elif st_val in {"suspicious", "theft", "detained", "wanted", "watchlist"}:
                        cap_status = st_val
                    else:
                        cap_status = "known_visitor"

                # Avoid duplicate captures for the same person on the same camera within 25s
                dup_face = False
                now_dt = db.datetime.now(db.timezone.utc)
                for prev in db.list_face_captures(limit=6):
                    if cam_id_int is not None and prev.get("camera_id") != cam_id_int:
                        continue
                    try:
                        prev_dt = db.datetime.fromisoformat(str(prev.get("created_at") or "").replace("Z", "+00:00"))
                        age_s = (now_dt - prev_dt).total_seconds()
                    except Exception:
                        age_s = 9999
                    if age_s <= 25 and (prev.get("person_name") or "").strip().lower() == cap_name.lower():
                        dup_face = True
                        break
                if not dup_face:
                    fcap = db.create_face_capture(
                        {
                            "camera_id": cam_id_int,
                            "person_name": cap_name,
                            "match_status": cap_status,
                            "confidence": cap_conf,
                            "photo_data": photo_data,
                        }
                    )
                    capture_id = fcap["id"]

            self._send_json(
                {
                    "matched": bool(res.get("matched")),
                    "profile": prof,
                    "confidence": 0 if inactive_resident else res.get("confidence", 0),
                    "distance": res.get("distance"),
                    "gate_opened": gate_opened,
                    "inactive_resident": inactive_resident,
                    "log_id": log_id,
                    "capture_id": capture_id,
                }
            )
            return

        if path == "/api/kiosk/checkin":
            visitor_name = (body.get("visitor_name") or "").strip()
            resident_id = body.get("resident_id")
            notes = (body.get("notes") or "").strip()[:120]
            photo_data = db._sanitize_photo_data(body.get("photo_data"))
            face_descriptor = body.get("face_descriptor")
            if not visitor_name or resident_id is None:
                self._send_json(
                    {"error": "Visitor name and matched resident are required."},
                    HTTPStatus.BAD_REQUEST,
                )
                return
            try:
                resident = db.get_resident(int(resident_id))
            except ValueError:
                self._send_json({"error": "Invalid resident_id."}, HTTPStatus.BAD_REQUEST)
                return
            if not resident:
                self._send_json({"error": "Resident not found."}, HTTPStatus.NOT_FOUND)
                return
            if not int(resident.get("is_active", 1)):
                self._send_json({"error": "Resident is currently inactive."}, HTTPStatus.FORBIDDEN)
                return

            face_status = "no_camera"
            face_detail = ""
            face_note = ""
            if isinstance(face_descriptor, list) and len(face_descriptor) >= 32:
                try:
                    match_res = db.match_face_descriptor(face_descriptor, claimed_name=visitor_name)
                    prof = match_res.get("profile")
                    if match_res.get("name_mismatch"):
                        mismatch_lbl = match_res.get("mismatch_label") or visitor_name
                        face_status = "name_mismatch"
                        if prof:
                            face_detail = (
                                f"ALERT: Face matches '{prof['label']}' ({match_res['confidence']}%), "
                                f"NOT saved '{mismatch_lbl}'"
                            )
                            face_note = (
                                f"FACE ALERT: Different face than saved '{mismatch_lbl}' "
                                f"(looks like '{prof['label']}')"
                            )
                        else:
                            face_detail = f"ALERT: Different face than saved '{mismatch_lbl}'"
                            face_note = f"FACE ALERT: Different face than previous '{mismatch_lbl}' on file!"
                    elif match_res.get("matched") and prof:
                        v_status = db.normalize_visitor_status(prof.get("visitor_status"))
                        if prof.get("role") == "resident":
                            face_status = "verified_resident"
                            face_detail = f"Verified face: {prof['label']} ({match_res['confidence']}%)"
                            face_note = f"Face ID: Verified {prof['label']} ({match_res['confidence']}%)"
                        elif v_status == "wanted":
                            face_status = "wanted"
                            face_detail = f"ALERTA BUSCADO / WANTED: {prof['label']} ({match_res['confidence']}%)"
                            face_note = f"ALERTA BUSCADO: {prof['label']} ({match_res['confidence']}%)"
                        elif v_status == "theft":
                            face_status = "theft"
                            face_detail = f"ALERTA ROBO / THEFT: {prof['label']} ({match_res['confidence']}%)"
                            face_note = f"ALERTA ROBO: {prof['label']} ({match_res['confidence']}%)"
                        elif v_status == "detained":
                            face_status = "detained"
                            face_detail = f"ALERTA DETENIDO / DETAINED: {prof['label']} ({match_res['confidence']}%)"
                            face_note = f"ALERTA DETENIDO: {prof['label']} ({match_res['confidence']}%)"
                        elif v_status == "suspicious":
                            face_status = "suspicious"
                            face_detail = f"SUSPICIOUS / SOSPECHOSO: {prof['label']} ({match_res['confidence']}%)"
                            face_note = f"ALERTA SOSPECHOSO: {prof['label']} ({match_res['confidence']}%)"
                        elif v_status == "watchlist":
                            face_status = "watchlist"
                            face_detail = f"WATCHLIST / EN VELA: {prof['label']} ({match_res['confidence']}%)"
                            face_note = f"EN VELA / WATCHLIST: {prof['label']} ({match_res['confidence']}%)"
                        elif v_status == "recurring":
                            face_status = "recurring"
                            face_detail = f"Recurring Visitor: {prof['label']} ({match_res['confidence']}%)"
                            face_note = f"Visitante Recurrente: {prof['label']} ({match_res['confidence']}%)"
                        else:
                            face_status = "returning_visitor"
                            face_detail = f"Verified face: {prof['label']} ({match_res['confidence']}%)"
                            face_note = f"Face ID: Verified {prof['label']} ({match_res['confidence']}%)"
                    else:
                        face_status = "new_visitor"
                        face_detail = "New face enrolled in database"
                        face_note = "Face ID: First-time visitor (snapshot saved)"
                        db.create_face_profile(
                            label=visitor_name,
                            descriptor=face_descriptor,
                            role="visitor",
                            photo_data=photo_data,
                        )
                except Exception as exc:
                    print(f"[FACE ID] Check-in face match skipped: {exc}")
            elif photo_data:
                face_status = "photo_only"
                face_detail = "Snapshot captured (no face vector)"

            combined_notes = " | ".join(p for p in (notes, face_note) if p)[:180]
            resident_name = f"{resident['first_name']} {resident['last_name']}".strip()
            apartment = resident.get("apartment", "")
            recipient_phone = resident["phone"]

            channels_str = db.normalize_notify_channels(resident.get("notify_channels", "whatsapp"))
            pending_log = db.create_visitor_log(
                {
                    "visitor_name": visitor_name,
                    "resident_id": resident["id"],
                    "resident_name": resident_name,
                    "apartment": apartment,
                    "recipient_phone": recipient_phone,
                    "message_mode": channels_str,
                    "delivery_status": "sending",
                    "gate_status": "awaiting_approval",
                    "notes": combined_notes,
                    "photo_data": photo_data,
                    "face_status": face_status,
                    "face_detail": face_detail,
                }
            )
            result = dispatch_resident_notifications(
                resident=resident,
                visitor_name=visitor_name,
                notes=combined_notes,
                log_id=pending_log["id"],
                photo_data=photo_data,
                base_url=get_public_base_url(self.headers),
                whatsapp_mode="buttons",
            )
            log_entry = db.update_visitor_log_delivery(
                log_id=pending_log["id"],
                delivery_status="sent" if result.get("ok") else "failed",
                gate_status="awaiting_approval" if result.get("ok") else "denied",
                meta_message_id=result.get("message_id", ""),
                error_detail=result.get("error", ""),
            )
            status_code = HTTPStatus.OK if result.get("ok") else HTTPStatus.BAD_GATEWAY
            self._send_json(
                {
                    "ok": bool(result.get("ok")),
                    "log_id": log_entry["id"] if log_entry else pending_log["id"],
                    "channels": result.get("channels", []),
                    "succeeded": result.get("succeeded", []),
                    "face_status": face_status,
                    "face_detail": face_detail,
                    "error": "" if result.get("ok") else result.get("error", "Could not alert resident."),
                },
                status_code,
            )
            return

        face_att_post = re.fullmatch(r"/api/faces/(\d+)/attachments", path)
        if face_att_post:
            if not self._require_auth():
                return
            raw_b64 = str(body.get("data_b64") or "").strip()
            if "," in raw_b64 and raw_b64.startswith("data:"):
                raw_b64 = raw_b64.split(",", 1)[1]
            try:
                raw_bytes = base64.b64decode(raw_b64, validate=True)
            except Exception:
                self._send_json({"error": "Invalid file encoding."}, HTTPStatus.BAD_REQUEST)
                return
            try:
                att = db.create_face_attachment(
                    face_profile_id=int(face_att_post.group(1)),
                    filename=str(body.get("filename") or "evidence"),
                    mime_type=str(body.get("mime_type") or "application/octet-stream"),
                    raw_bytes=raw_bytes,
                    note=str(body.get("note") or ""),
                )
                self._send_json({"attachment": att}, HTTPStatus.CREATED)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            return

        if path == "/api/cameras":
            if not self._require_auth():
                return
            try:
                cam = db.create_camera(body)
                self._send_json({"camera": cam}, HTTPStatus.CREATED)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            return

        if path == "/api/plates":
            if not self._require_auth():
                return
            try:
                rec = db.create_plate_record(body)
                self._send_json({"plate": rec}, HTTPStatus.CREATED)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            return

        if path == "/api/cameras/analyze-person-safety":
            if not self._require_auth():
                return
            cam_id = body.get("camera_id")
            cam_id_int = int(cam_id) if cam_id not in (None, "") else None
            jpeg_bytes = b""
            photo_data = str(body.get("photo_data") or "").strip()
            if photo_data:
                raw_b64 = photo_data.split(",", 1)[1] if "," in photo_data else photo_data
                try:
                    jpeg_bytes = base64.b64decode(raw_b64)
                except Exception:
                    jpeg_bytes = b""
            if not jpeg_bytes and cam_id_int is not None:
                entry = CAMERA_LIVE_FRAMES.get(cam_id_int)
                if entry and (time.time() - entry[1]) <= 20.0:
                    jpeg_bytes = entry[0]
            if not jpeg_bytes:
                self._send_json({"ok": False, "error": "No camera frame available."}, HTTPStatus.BAD_REQUEST)
                return
            res = dispatch_local_vision_job(jpeg_bytes, timeout=22.0, kind="person_safety")
            if not res or not res.get("ok"):
                self._send_json(res or {"ok": False, "error": "Local AI worker offline."}, HTTPStatus.OK)
                return
            capture_id = None
            should_log_cap = bool(res.get("unattended_toddler") or res.get("stroller_carriage"))
            if should_log_cap:
                snap = db._sanitize_photo_data(photo_data) or (
                    "data:image/jpeg;base64," + base64.b64encode(jpeg_bytes).decode("ascii")
                    if len(jpeg_bytes) <= 260000
                    else ""
                )
                is_unattended = bool(res.get("unattended_toddler"))
                cap_label = (
                    ("🚨 COCHE/NIÑO SOLO (TODDLER)" if res.get("stroller_carriage") else "🚨 NIÑO SOLO (TODDLER)")
                    if is_unattended
                    else "Coche de Bebé / Carriage"
                )
                cap_status = "suspicious" if is_unattended else "carriage"
                dup_alert = False
                now_dt = db.datetime.now(db.timezone.utc)
                for prev in db.list_face_captures(limit=6):
                    if cam_id_int is not None and prev.get("camera_id") != cam_id_int:
                        continue
                    try:
                        prev_dt = db.datetime.fromisoformat(str(prev.get("created_at") or "").replace("Z", "+00:00"))
                        age_s = (now_dt - prev_dt).total_seconds()
                    except Exception:
                        age_s = 9999
                    if age_s <= 30 and str(prev.get("person_name") or "").upper() == cap_label.upper():
                        dup_alert = True
                        break
                if not dup_alert and snap:
                    fcap = db.create_face_capture(
                        {
                            "camera_id": cam_id_int,
                            "person_name": cap_label,
                            "match_status": cap_status,
                            "confidence": 95 if is_unattended else 90,
                            "photo_data": snap,
                        }
                    )
                    capture_id = fcap["id"]
            res["capture_id"] = capture_id
            self._send_json(res, HTTPStatus.OK)
            return

        if path == "/api/cameras/analyze-vehicle":
            if not self._require_auth():
                return
            cam_id = body.get("camera_id")
            cam_id_int = int(cam_id) if cam_id not in (None, "") else None
            jpeg_bytes = b""
            # Prefer crisp zoomed vehicle/zone crop when sent; otherwise fall back to full 1080p live buffer
            if cam_id_int is not None and not bool(body.get("use_crop", False)):
                entry = CAMERA_LIVE_FRAMES.get(cam_id_int)
                if entry and (time.time() - entry[1]) <= 20.0:
                    jpeg_bytes = entry[0]
            if not jpeg_bytes:
                photo_data = str(body.get("photo_data") or "").strip()
                if "," in photo_data:
                    photo_data = photo_data.split(",", 1)[1]
                if photo_data:
                    try:
                        jpeg_bytes = base64.b64decode(photo_data)
                    except Exception:
                        jpeg_bytes = b""
            if not jpeg_bytes:
                self._send_json({"ok": False, "error": "No camera image available to analyze."}, HTTPStatus.BAD_REQUEST)
                return
            try:
                ai_res = analyze_vehicle_image(jpeg_bytes)
            except Exception as exc:
                self._send_json({"ok": False, "error": f"Vision AI error: {exc}"}, HTTPStatus.BAD_GATEWAY)
                return
            if not ai_res.get("ok"):
                self._send_json(ai_res, HTTPStatus.OK)
                return

            # Always log analyzed vehicles (with strict PR/US plate validation so hallucinations like DESCONOCIDO/123456789 are dropped!)
            raw_plate = re.sub(r"[^A-Z0-9]", "", str(ai_res.get("plate_number") or "").upper())
            if raw_plate in {"DESCONOCIDO", "UNKNOWN", "NONE", "NULL", "NA", "SINTABLILLA", "NOPLATE", "UNREADABLE", "123456", "1234567", "12345678", "123456789", "000000", "ABC123"} or any(w in raw_plate for w in ("DESCONOC", "UNKNOWN", "UNREAD", "TABLILLA")):
                raw_plate = ""
            m_pr7 = re.fullmatch(r"([A-Z]{3}[0-9]{3})[0-9I]", raw_plate)
            if m_pr7:
                raw_plate = m_pr7.group(1)
            if len(raw_plate) < 5 or len(raw_plate) > 7 or (raw_plate.isdigit() and len(raw_plate) > 6) or (raw_plate and len(set(raw_plate)) <= 1):
                raw_plate = ""
            plate = raw_plate
            ai_res["plate_number"] = plate
            plate_match = None
            thumb_data = db._sanitize_photo_data(body.get("thumb_data") or body.get("photo_data"))
            full_photo_data = db._sanitize_photo_data(body.get("full_photo_data"))
            if not thumb_data and len(jpeg_bytes) <= 220000:
                thumb_data = "data:image/jpeg;base64," + base64.b64encode(jpeg_bytes).decode("ascii")

            if ai_res.get("detected") or len(plate) >= 3:
                rec = db.match_plate_number(plate) if len(plate) >= 3 else None
                match_status = "vehicle_ai" if len(plate) < 3 else "unknown"
                owner_name = ""
                gate_opened = False
                if rec:
                    owner_name = rec.get("owner_name") or ""
                    role = rec.get("role") or "visitor"
                    if role == "resident":
                        resident = db.get_resident(int(rec["resident_id"])) if rec.get("resident_id") else None
                        if resident is not None and not int(resident.get("is_active", 1)):
                            match_status = "inactive_resident"
                        else:
                            match_status = "authorized_resident"
                            if bool(body.get("auto_open", True)):
                                dispatch_gate_open(source=f"ai-lpr:{plate}")
                                gate_opened = True
                    elif role == "blocked":
                        match_status = "blocked"
                    elif role == "watchlist":
                        match_status = "watchlist"
                    else:
                        match_status = "known_visitor"

                vehicle_desc = ai_res.get("label") or ai_res.get("vehicle_type") or "Vehículo"
                display_owner = f"{owner_name} • {vehicle_desc}" if owner_name else vehicle_desc
                norm_plate_val = plate if len(plate) >= 2 else "SIN-TABLILLA"
                is_auto_scan = bool(body.get("auto_scan", False))
                # Deduplicate parked / stationary vehicles on automatic scans (skip re-logging same car within 5 min)
                duplicate_parked = False
                if is_auto_scan:
                    recent_logs = db.list_plate_logs(limit=6)
                    now_dt = db.datetime.now(db.timezone.utc)
                    for prev in recent_logs:
                        if cam_id_int is not None and prev.get("camera_id") != cam_id_int:
                            continue
                        try:
                            prev_dt = db.datetime.fromisoformat(str(prev.get("created_at") or "").replace("Z", "+00:00"))
                            age_s = (now_dt - prev_dt).total_seconds()
                        except Exception:
                            age_s = 9999
                        if age_s <= 45:
                            same_plate = (
                                age_s <= 30
                                and norm_plate_val != "SIN-TABLILLA"
                                and prev.get("plate_number") == norm_plate_val
                            )
                            same_car = (
                                norm_plate_val == "SIN-TABLILLA"
                                and (prev.get("owner_name") or "").strip().lower() == display_owner[:120].strip().lower()
                            )
                            if same_plate or same_car:
                                duplicate_parked = True
                                break

                if duplicate_parked:
                    ai_res["deduplicated"] = True
                    plate_match = {
                        "match_status": match_status,
                        "owner_name": display_owner,
                        "gate_opened": False,
                        "deduplicated": True,
                    }
                else:
                    plog = db.create_plate_log(
                        {
                            "camera_id": cam_id_int,
                            "plate_number": norm_plate_val,
                            "match_status": match_status,
                            "owner_name": display_owner[:120],
                            "gate_opened": gate_opened,
                            "photo_data": thumb_data,
                            "full_photo_data": full_photo_data,
                        }
                    )
                    plate_match = {
                        "match_status": match_status,
                        "owner_name": display_owner,
                        "gate_opened": gate_opened,
                        "log_id": plog["id"],
                    }
            if cam_id_int is not None:
                db.update_camera(
                    cam_id_int,
                    {"last_capture_at": db._utc_now(), "last_result": ai_res.get("summary", "")[:120]},
                )
            ai_res["plate_match"] = plate_match
            self._send_json(ai_res, HTTPStatus.OK)
            return

        if path == "/api/cameras/lpr-scan":
            if not self._require_auth():
                return
            raw_plate = str(body.get("plate_number") or "").strip()
            norm_plate = db.normalize_plate(raw_plate)
            if len(norm_plate) < 2:
                self._send_json({"error": "Valid license plate is required."}, HTTPStatus.BAD_REQUEST)
                return
            cam_id = body.get("camera_id")
            cam_id_int = int(cam_id) if cam_id not in (None, "") else None
            photo_data = db._sanitize_photo_data(body.get("photo_data"))
            auto_open = bool(body.get("auto_open", True))
            rec = db.match_plate_number(norm_plate)
            match_status = "unknown"
            owner_name = ""
            gate_opened = False
            if rec:
                owner_name = rec.get("owner_name") or ""
                role = rec.get("role") or "visitor"
                if role == "resident":
                    resident = db.get_resident(int(rec["resident_id"])) if rec.get("resident_id") else None
                    if resident is not None and not int(resident.get("is_active", 1)):
                        match_status = "inactive_resident"
                    else:
                        match_status = "authorized_resident"
                        if auto_open:
                            dispatch_gate_open(source=f"lpr:{norm_plate}")
                            gate_opened = True
                elif role == "blocked":
                    match_status = "blocked"
                elif role == "watchlist":
                    match_status = "watchlist"
                else:
                    match_status = "known_visitor"

            plog = db.create_plate_log(
                {
                    "camera_id": cam_id_int,
                    "plate_number": norm_plate,
                    "match_status": match_status,
                    "owner_name": owner_name,
                    "gate_opened": gate_opened,
                    "photo_data": photo_data,
                }
            )
            if cam_id_int is not None:
                db.update_camera(
                    cam_id_int,
                    {
                        "last_capture_at": plog["created_at"],
                        "last_result": f"{norm_plate} ({match_status})",
                    },
                )
            self._send_json(
                {
                    "ok": True,
                    "plate_number": norm_plate,
                    "match_status": match_status,
                    "owner_name": owner_name,
                    "gate_opened": gate_opened,
                    "record": rec,
                    "log": plog,
                }
            )
            return

        if path == "/api/faces":
            if not self._require_auth():
                return
            try:
                res_id = body.get("resident_id")
                profile = db.create_face_profile(
                    label=body.get("label") or "",
                    descriptor=body.get("descriptor"),
                    role=body.get("role") or "resident",
                    resident_id=int(res_id) if res_id not in (None, "") else None,
                    photo_data=body.get("photo_data") or "",
                    phone=body.get("phone") or "",
                    notes=body.get("notes") or "",
                    visitor_status=body.get("visitor_status") or "normal",
                )
                self._send_json({"face": profile}, HTTPStatus.CREATED)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            return

        if path == "/api/residents":
            if not self._require_auth():
                return
            try:
                resident = db.create_resident(body)
                self._send_json({"resident": resident}, HTTPStatus.CREATED)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            return

        if path == "/api/alerts":
            if not self._require_auth():
                return
            visitor_name = (body.get("visitor_name") or "").strip()
            if not visitor_name:
                self._send_json({"error": "Visitor name is required."}, HTTPStatus.BAD_REQUEST)
                return

            resident_id = body.get("resident_id")
            resident = None
            if resident_id is not None and str(resident_id).strip() != "":
                try:
                    resident = db.get_resident(int(resident_id))
                except ValueError:
                    self._send_json({"error": "Invalid resident_id."}, HTTPStatus.BAD_REQUEST)
                    return
                if not resident:
                    self._send_json({"error": "Resident not found."}, HTTPStatus.NOT_FOUND)
                    return

            if resident:
                resident_name = f"{resident['first_name']} {resident['last_name']}".strip()
                apartment = resident.get("apartment", "")
                recipient_phone = resident["phone"]
            else:
                resident_name = (body.get("resident_name") or "").strip() or "Resident"
                apartment = (body.get("apartment") or "").strip()
                recipient_phone = db.sanitize_phone(body.get("recipient_phone") or "")
                if len(recipient_phone) < 10:
                    self._send_json(
                        {"error": "Select a resident or enter a valid WhatsApp number."},
                        HTTPStatus.BAD_REQUEST,
                    )
                    return

            mode = (body.get("mode") or "buttons").strip()
            if mode not in {"buttons", "text", "template", "hello_world"}:
                mode = "buttons"
            template_name = (body.get("template_name") or "visitor_alert").strip()
            language_code = (body.get("language_code") or "en_US").strip()
            notes = (body.get("notes") or "").strip()

            # Create log row first so its exact ID is embedded in Approve/Deny button payloads
            pending_log = db.create_visitor_log(
                {
                    "visitor_name": visitor_name,
                    "resident_id": resident["id"] if resident else None,
                    "resident_name": resident_name,
                    "apartment": apartment,
                    "recipient_phone": recipient_phone,
                    "message_mode": mode,
                    "delivery_status": "sending",
                    "gate_status": "awaiting_approval",
                    "notes": notes,
                }
            )

            result = whatsapp.send_visitor_alert(
                recipient=recipient_phone,
                visitor_name=visitor_name,
                resident_name=resident_name,
                apartment=apartment,
                notes=notes,
                mode=mode,
                template_name=template_name,
                language_code=language_code,
                log_id=pending_log["id"],
            )

            log_entry = db.update_visitor_log_delivery(
                log_id=pending_log["id"],
                delivery_status="sent" if result.get("ok") else "failed",
                gate_status="awaiting_approval" if result.get("ok") else "denied",
                meta_message_id=result.get("message_id", ""),
                error_detail=result.get("error", ""),
            )

            status_code = HTTPStatus.OK if result.get("ok") else HTTPStatus.BAD_GATEWAY
            self._send_json({"result": result, "log": log_entry}, status_code)
            return

        self._send_json({"error": "Endpoint not found"}, HTTPStatus.NOT_FOUND)

    def do_PUT(self) -> None:
        if not self._require_auth():
            return
        parsed = urlparse(self.path)

        user_put_match = re.fullmatch(r"/api/users/(\d+)", parsed.path)
        if user_put_match:
            if not self._require_admin():
                return
            try:
                body = self._read_json_body()
                updated = db.update_user(int(user_put_match.group(1)), body)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            if not updated:
                self._send_json({"error": "User not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"user": updated})
            return

        cam_put_match = re.fullmatch(r"/api/cameras/(\d+)", parsed.path)
        if cam_put_match:
            try:
                body = self._read_json_body()
                updated = db.update_camera(int(cam_put_match.group(1)), body)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            if not updated:
                self._send_json({"error": "Camera not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"camera": updated})
            return

        log_put_match = re.fullmatch(r"/api/logs/(\d+)", parsed.path)
        if log_put_match:
            try:
                body = self._read_json_body()
                updated = db.update_visitor_log(int(log_put_match.group(1)), body)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            if not updated:
                self._send_json({"error": "Log entry not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"log": updated})
            return

        face_match = re.fullmatch(r"/api/faces/(\d+)", parsed.path)
        if face_match:
            try:
                body = self._read_json_body()
                updated = db.update_face_profile(int(face_match.group(1)), body)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            if not updated:
                self._send_json({"error": "Face profile not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"face": updated})
            return

        match = re.fullmatch(r"/api/residents/(\d+)", parsed.path)
        if not match:
            self._send_json({"error": "Endpoint not found"}, HTTPStatus.NOT_FOUND)
            return

        try:
            body = self._read_json_body()
            updated = db.update_resident(int(match.group(1)), body)
        except ValueError as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            return

        if not updated:
            self._send_json({"error": "Resident not found."}, HTTPStatus.NOT_FOUND)
            return
        self._send_json({"resident": updated})

    def do_PATCH(self) -> None:
        if not self._require_auth():
            return
        parsed = urlparse(self.path)

        if parsed.path == "/api/users/settings":
            if not self._require_admin():
                return
            try:
                body = self._read_json_body()
                req_appr = "1" if bool(body.get("require_approval")) else "0"
                db.set_setting("require_employee_approval", req_appr)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            self._send_json({"require_approval": req_appr == "1"})
            return

        res_active_match = re.fullmatch(r"/api/residents/(\d+)/active", parsed.path)
        if res_active_match:
            try:
                body = self._read_json_body()
                if "is_active" not in body:
                    raise ValueError("Missing 'is_active' boolean field.")
                updated = db.set_resident_active(
                    int(res_active_match.group(1)), bool(body.get("is_active"))
                )
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            if not updated:
                self._send_json({"error": "Resident not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"resident": updated})
            return

        face_status_match = re.fullmatch(r"/api/faces/(\d+)/status", parsed.path)
        if face_status_match:
            try:
                body = self._read_json_body()
                v_status = str(body.get("visitor_status") or "").strip().lower()
                if v_status not in db.VALID_VISITOR_STATUSES:
                    raise ValueError(
                        "Invalid visitor_status (must be normal, recurring, watchlist, suspicious, theft, detained, or wanted)."
                    )
                updated = db.set_face_visitor_status(int(face_status_match.group(1)), v_status)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            if not updated:
                self._send_json({"error": "Face profile not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"face": updated})
            return

        face_notes_match = re.fullmatch(r"/api/faces/(\d+)/notes", parsed.path)
        if face_notes_match:
            try:
                body = self._read_json_body()
                updated = db.update_face_notes(
                    int(face_notes_match.group(1)), str(body.get("notes") or "")
                )
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            if not updated:
                self._send_json({"error": "Face profile not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"face": updated})
            return

        log_notes_match = re.fullmatch(r"/api/logs/(\d+)/notes", parsed.path)
        if log_notes_match:
            try:
                body = self._read_json_body()
                updated = db.update_visitor_log_notes(
                    int(log_notes_match.group(1)), str(body.get("notes") or "")
                )
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            if not updated:
                self._send_json({"error": "Log entry not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"log": updated})
            return

        match = re.fullmatch(r"/api/logs/(\d+)/gate", parsed.path)
        if not match:
            self._send_json({"error": "Endpoint not found"}, HTTPStatus.NOT_FOUND)
            return

        try:
            body = self._read_json_body()
            gate_status = (body.get("gate_status") or "").strip()
            updated = db.update_gate_status(int(match.group(1)), gate_status)
        except ValueError as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            return

        if not updated:
            self._send_json({"error": "Log entry not found."}, HTTPStatus.NOT_FOUND)
            return
        relay_result = None
        if gate_status == "approved":
            relay_result = dispatch_gate_open(source=f"dashboard:log-{updated['id']}")
            print(f"[GATE APPROVE] Log #{updated['id']} -> Relay: {relay_result}")
        self._send_json({"log": updated, "relay": relay_result})

    def do_DELETE(self) -> None:
        if not self._require_auth():
            return
        parsed = urlparse(self.path)
        user_del_match = re.fullmatch(r"/api/users/(\d+)", parsed.path)
        if user_del_match:
            if not self._require_admin():
                return
            try:
                deleted = db.delete_user(int(user_del_match.group(1)))
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
                return
            if not deleted:
                self._send_json({"error": "User not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"deleted": True})
            return

        cam_del_match = re.fullmatch(r"/api/cameras/(\d+)", parsed.path)
        if cam_del_match:
            deleted = db.delete_camera(int(cam_del_match.group(1)))
            if not deleted:
                self._send_json({"error": "Camera not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"deleted": True})
            return

        plate_del_match = re.fullmatch(r"/api/plates/(\d+)", parsed.path)
        if plate_del_match:
            deleted = db.delete_plate_record(int(plate_del_match.group(1)))
            if not deleted:
                self._send_json({"error": "Plate record not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"deleted": True})
            return

        face_cap_del_match = re.fullmatch(r"/api/face-captures/(\d+)", parsed.path)
        if face_cap_del_match:
            deleted = db.delete_face_capture(int(face_cap_del_match.group(1)))
            if not deleted:
                self._send_json({"error": "Face capture not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"deleted": True})
            return

        plog_del_match = re.fullmatch(r"/api/plate-logs/(\d+)", parsed.path)
        if plog_del_match:
            deleted = db.delete_plate_log(int(plog_del_match.group(1)))
            if not deleted:
                self._send_json({"error": "Plate log not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"deleted": True})
            return

        if parsed.path == "/api/logs":
            count = db.clear_visitor_logs()
            self._send_json({"deleted": True, "count": count})
            return

        log_del_match = re.fullmatch(r"/api/logs/(\d+)", parsed.path)
        if log_del_match:
            deleted = db.delete_visitor_log(int(log_del_match.group(1)))
            if not deleted:
                self._send_json({"error": "Log entry not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"deleted": True})
            return

        att_del_match = re.fullmatch(r"/api/attachments/(\d+)", parsed.path)
        if att_del_match:
            deleted = db.delete_face_attachment(int(att_del_match.group(1)))
            if not deleted:
                self._send_json({"error": "Attachment not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"deleted": True})
            return

        face_match = re.fullmatch(r"/api/faces/(\d+)", parsed.path)
        if face_match:
            deleted = db.delete_face_profile(int(face_match.group(1)))
            if not deleted:
                self._send_json({"error": "Face profile not found."}, HTTPStatus.NOT_FOUND)
                return
            self._send_json({"deleted": True})
            return

        match = re.fullmatch(r"/api/residents/(\d+)", parsed.path)
        if not match:
            self._send_json({"error": "Endpoint not found"}, HTTPStatus.NOT_FOUND)
            return

        deleted = db.delete_resident(int(match.group(1)))
        if not deleted:
            self._send_json({"error": "Resident not found."}, HTTPStatus.NOT_FOUND)
            return
        self._send_json({"deleted": True})


def run_server(port: int = DEFAULT_PORT) -> None:
    whatsapp.load_dotenv()
    cfg = whatsapp.get_meta_config()
    db.init_db(default_phone=cfg["default_recipient"])

    server = ThreadingHTTPServer(("0.0.0.0", port), SentinelHandler)
    lan_ips = get_lan_ips()
    print("\n============================================")
    print("      SENTINEL NEXUS — ADMIN DASHBOARD")
    print("============================================")
    print(f"  Mac browser:   http://localhost:{port}")
    for ip in lan_ips:
        print(f"  Phone (Wi-Fi): http://{ip}:{port}")
    relay_info = relay.get_relay_status()
    print(f"  Gate relay:    {relay_info['mode']} ({relay_info['target'] or 'not connected'})")
    print(f"  Webhook path:  /webhook (verify token: {cfg['webhook_verify_token']})")
    print("  Press Control + C to stop the server.")
    print("============================================\n")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down Sentinel Nexus dashboard.")
    finally:
        server.server_close()


if __name__ == "__main__":
    run_server()
