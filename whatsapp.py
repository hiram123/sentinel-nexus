"""Meta WhatsApp Cloud API client for Sentinel Nexus (zero external dependencies)."""

from __future__ import annotations

import base64
import json
import os
import ssl
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

from db import sanitize_phone

DEFAULT_API_VERSION = "v25.0"
DEFAULT_WEBHOOK_VERIFY_TOKEN = "sentinel_nexus_verify"
DOTENV_PATH = Path(__file__).with_name(".env")

ERROR_HINTS = {
    190: "Access token is invalid or expired. Generate a fresh token in Meta Business Settings -> System Users.",
    100: "Invalid parameter or Phone Number ID. Double-check META_PHONE_NUMBER_ID in .env.",
    131030: "Recipient phone number is not in your Meta Allowed/Test Recipient list (WhatsApp -> API Setup -> 'To').",
    131047: "Outside the 24-hour customer service window. Have the resident reply 'hi' to your Meta number, or use an approved template.",
    132001: "Template does not exist or is not approved for that language code. Check WhatsApp Manager -> Message Templates.",
    131026: "Message undeliverable: verify the resident number is active on WhatsApp and includes country code.",
}


def load_dotenv(path: Path = DOTENV_PATH) -> None:
    """Load KEY=VALUE pairs from local .env without overwriting existing env vars."""
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def build_ssl_context() -> ssl.SSLContext:
    """Use default CA bundle if available, else certifi or macOS /etc/ssl/cert.pem."""
    paths = ssl.get_default_verify_paths()
    if paths.cafile or paths.capath:
        return ssl.create_default_context()
    try:
        import certifi  # type: ignore

        return ssl.create_default_context(cafile=certifi.where())
    except Exception:
        pass
    if Path("/etc/ssl/cert.pem").is_file():
        return ssl.create_default_context(cafile="/etc/ssl/cert.pem")
    return ssl.create_default_context()


SSL_CONTEXT = build_ssl_context()


def get_meta_config() -> dict[str, str]:
    load_dotenv(DOTENV_PATH)
    return {
        "phone_id": os.getenv("META_PHONE_NUMBER_ID", "").strip(),
        "token": os.getenv("META_ACCESS_TOKEN", "").strip(),
        "api_version": os.getenv("META_API_VERSION", DEFAULT_API_VERSION).strip()
        or DEFAULT_API_VERSION,
        "default_recipient": sanitize_phone(
            os.getenv("DEFAULT_RECIPIENT", "17879090700")
        ),
        "webhook_verify_token": os.getenv(
            "META_WEBHOOK_VERIFY_TOKEN", DEFAULT_WEBHOOK_VERIFY_TOKEN
        ).strip()
        or DEFAULT_WEBHOOK_VERIFY_TOKEN,
    }


def _api_request(url: str, token: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
    headers = {"Authorization": f"Bearer {token}"}
    data = None
    method = "GET"
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
        method = "POST"

    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=25, context=SSL_CONTEXT) as resp:
        body = resp.read().decode("utf-8")
        return json.loads(body) if body else {}


def _parse_http_error(error: urllib.error.HTTPError) -> dict[str, Any]:
    raw = error.read().decode("utf-8", errors="replace")
    try:
        parsed = json.loads(raw)
        err = parsed.get("error", {})
        code = err.get("code")
        subcode = err.get("error_subcode")
        message = err.get("message", raw)
        details = err.get("error_data", {}).get("details", "")
        return {
            "ok": False,
            "http_status": error.code,
            "code": code,
            "subcode": subcode,
            "error": f"{message} ({details})" if details else message,
            "fix": ERROR_HINTS.get(code, ""),
        }
    except json.JSONDecodeError:
        return {
            "ok": False,
            "http_status": error.code,
            "code": None,
            "error": raw,
            "fix": "",
        }


def check_connection() -> dict[str, Any]:
    cfg = get_meta_config()
    if not cfg["phone_id"] or not cfg["token"]:
        return {
            "connected": False,
            "configured": False,
            "message": "Missing META_PHONE_NUMBER_ID or META_ACCESS_TOKEN in .env",
        }

    url = (
        f"https://graph.facebook.com/{cfg['api_version']}/{cfg['phone_id']}"
        "?fields=display_phone_number,verified_name,quality_rating"
    )
    try:
        info = _api_request(url, cfg["token"])
        return {
            "connected": True,
            "configured": True,
            "display_phone_number": info.get("display_phone_number", ""),
            "verified_name": info.get("verified_name", ""),
            "quality_rating": info.get("quality_rating", ""),
            "api_version": cfg["api_version"],
        }
    except urllib.error.HTTPError as err:
        parsed = _parse_http_error(err)
        return {
            "connected": False,
            "configured": True,
            "message": parsed["error"],
            "fix": parsed.get("fix", ""),
            "code": parsed.get("code"),
        }
    except Exception as exc:
        return {
            "connected": False,
            "configured": True,
            "message": f"Connection error: {exc}",
        }


def send_text_message(recipient: str, body: str) -> dict[str, Any]:
    """Send a plain WhatsApp text reply (used for approval/denial confirmations)."""
    cfg = get_meta_config()
    if not cfg["phone_id"] or not cfg["token"]:
        return {"ok": False, "error": "Meta credentials are not configured in .env."}
    clean_to = sanitize_phone(recipient)
    if len(clean_to) < 10:
        return {"ok": False, "error": "Invalid recipient WhatsApp number."}
    payload = {
        "messaging_product": "whatsapp",
        "recipient_type": "individual",
        "to": clean_to,
        "type": "text",
        "text": {"body": body},
    }
    url = f"https://graph.facebook.com/{cfg['api_version']}/{cfg['phone_id']}/messages"
    try:
        result = _api_request(url, cfg["token"], payload)
        msg = (result.get("messages") or [{}])[0]
        return {"ok": True, "message_id": msg.get("id", "")}
    except urllib.error.HTTPError as err:
        return _parse_http_error(err)
    except Exception as exc:
        return {"ok": False, "error": f"Connection error: {exc}"}


def upload_media_data_url(photo_data: str) -> str:
    """Upload a base64 data:image/jpeg URL to Meta Media API and return media_id (or '')."""
    if not photo_data or not photo_data.startswith("data:image/") or "," not in photo_data:
        return ""
    cfg = get_meta_config()
    if not cfg["phone_id"] or not cfg["token"]:
        return ""
    try:
        header, b64 = photo_data.split(",", 1)
        mime = "image/jpeg"
        if "image/png" in header:
            mime = "image/png"
        elif "image/webp" in header:
            mime = "image/webp"
        ext = "png" if mime == "image/png" else ("webp" if mime == "image/webp" else "jpg")
        img_bytes = base64.b64decode(b64)
        if len(img_bytes) < 100 or len(img_bytes) > 4_000_000:
            return ""

        boundary = f"----SentinelBoundary{uuid.uuid4().hex}"
        body = bytearray()
        body.extend(f"--{boundary}\r\n".encode())
        body.extend(b'Content-Disposition: form-data; name="messaging_product"\r\n\r\nwhatsapp\r\n')
        body.extend(f"--{boundary}\r\n".encode())
        body.extend(f'Content-Disposition: form-data; name="type"\r\n\r\n{mime}\r\n'.encode())
        body.extend(f"--{boundary}\r\n".encode())
        body.extend(
            f'Content-Disposition: form-data; name="file"; filename="visitor.{ext}"\r\n'
            f"Content-Type: {mime}\r\n\r\n".encode()
        )
        body.extend(img_bytes)
        body.extend(f"\r\n--{boundary}--\r\n".encode())

        url = f"https://graph.facebook.com/{cfg['api_version']}/{cfg['phone_id']}/media"
        req = urllib.request.Request(
            url,
            data=bytes(body),
            headers={
                "Authorization": f"Bearer {cfg['token']}",
                "Content-Type": f"multipart/form-data; boundary={boundary}",
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=20, context=SSL_CONTEXT) as resp:
            parsed = json.loads(resp.read().decode("utf-8"))
            return str(parsed.get("id") or "")
    except Exception as exc:
        print(f"[WHATSAPP MEDIA] Photo upload skipped: {exc}")
        return ""


def send_visitor_alert(
    recipient: str,
    visitor_name: str,
    resident_name: str,
    apartment: str = "",
    notes: str = "",
    mode: str = "buttons",
    template_name: str = "visitor_alert",
    language_code: str = "en_US",
    log_id: int | None = None,
    photo_data: str = "",
) -> dict[str, Any]:
    cfg = get_meta_config()
    if not cfg["phone_id"] or not cfg["token"]:
        return {
            "ok": False,
            "error": "Meta credentials are not configured in .env.",
            "fix": "Run sentinel_nexus.py once or add META_PHONE_NUMBER_ID and META_ACCESS_TOKEN to .env.",
        }

    clean_to = sanitize_phone(recipient)
    if len(clean_to) < 10:
        return {
            "ok": False,
            "error": "Invalid recipient WhatsApp number (include country code).",
        }

    if mode == "buttons":
        lines = [
            f"Visitor: {visitor_name}",
            f"Resident: {resident_name}" + (f" (Apt {apartment})" if apartment else ""),
        ]
        if notes:
            lines.append(f"Note: {notes}")
        lines.append("\nTap below to approve or deny gate entry:")
        tag = str(log_id) if log_id is not None else "latest"

        media_id = upload_media_data_url(photo_data) if photo_data else ""
        header_obj: dict[str, Any] = (
            {"type": "image", "image": {"id": media_id}}
            if media_id
            else {"type": "text", "text": "SENTINEL NEXUS GATE ALERT"}
        )

        payload: dict[str, Any] = {
            "messaging_product": "whatsapp",
            "recipient_type": "individual",
            "to": clean_to,
            "type": "interactive",
            "interactive": {
                "type": "button",
                "header": header_obj,
                "body": {"text": "\n".join(lines)},
                "footer": {"text": "Sentinel Nexus — AI Security Solutions"},
                "action": {
                    "buttons": [
                        {
                            "type": "reply",
                            "reply": {"id": f"approve:{tag}", "title": "Approve Gate"},
                        },
                        {
                            "type": "reply",
                            "reply": {"id": f"deny:{tag}", "title": "Deny Entry"},
                        },
                    ]
                },
            },
        }
    elif mode == "text":
        lines = [
            "SENTINEL NEXUS VISITOR ALERT",
            f"Visitor: {visitor_name}",
            f"Resident: {resident_name}" + (f" (Apt {apartment})" if apartment else ""),
        ]
        if notes:
            lines.append(f"Note: {notes}")
        lines.append("Gate status: Awaiting approval")
        payload = {
            "messaging_product": "whatsapp",
            "recipient_type": "individual",
            "to": clean_to,
            "type": "text",
            "text": {"body": "\n".join(lines)},
        }
    elif mode == "template":
        payload = {
            "messaging_product": "whatsapp",
            "to": clean_to,
            "type": "template",
            "template": {
                "name": template_name.strip() or "visitor_alert",
                "language": {"code": language_code.strip() or "en_US"},
                "components": [
                    {
                        "type": "body",
                        "parameters": [
                            {"type": "text", "text": visitor_name},
                            {
                                "type": "text",
                                "text": f"{resident_name} (Apt {apartment})"
                                if apartment
                                else resident_name,
                            },
                        ],
                    }
                ],
            },
        }
    else:
        payload = {
            "messaging_product": "whatsapp",
            "to": clean_to,
            "type": "template",
            "template": {
                "name": "hello_world",
                "language": {"code": "en_US"},
            },
        }

    url = f"https://graph.facebook.com/{cfg['api_version']}/{cfg['phone_id']}/messages"
    try:
        result = _api_request(url, cfg["token"], payload)
        msg = (result.get("messages") or [{}])[0]
        contact = (result.get("contacts") or [{}])[0]
        return {
            "ok": True,
            "message_id": msg.get("id", ""),
            "wa_id": contact.get("wa_id", clean_to),
            "message_status": msg.get("message_status", "accepted"),
        }
    except urllib.error.HTTPError as err:
        return _parse_http_error(err)
    except Exception as exc:
        return {"ok": False, "error": f"Connection error: {exc}"}
