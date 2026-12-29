"""Multi-channel visitor gate notifications for Sentinel Nexus (SMS via Twilio + Email via SMTP)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import smtplib
import urllib.error
import urllib.parse
import urllib.request
from email.mime.image import MIMEImage
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Any

from db import sanitize_phone
from whatsapp import SSL_CONTEXT


def _signing_secret() -> bytes:
    secret = (
        os.getenv("GATE_ACTION_SECRET")
        or os.getenv("GATE_DEVICE_KEY")
        or os.getenv("ADMIN_PIN")
        or "sentinel_nexus_secret"
    )
    return secret.encode("utf-8")


def sign_gate_action(log_id: int, action: str) -> str:
    msg = f"{log_id}:{action}".encode("utf-8")
    return hmac.new(_signing_secret(), msg, hashlib.sha256).hexdigest()[:24]


def verify_gate_action(log_id: int, action: str, sig: str) -> bool:
    expected = sign_gate_action(log_id, action)
    return hmac.compare_digest(expected, (sig or "").strip())


def build_action_urls(base_url: str, log_id: int) -> tuple[str, str]:
    clean_base = (base_url or "https://sentinel-nexus-h4lw.onrender.com").rstrip("/")
    approve_sig = sign_gate_action(log_id, "approve")
    deny_sig = sign_gate_action(log_id, "deny")
    approve_url = f"{clean_base}/gate-action?log={log_id}&action=approve&sig={approve_sig}"
    deny_url = f"{clean_base}/gate-action?log={log_id}&action=deny&sig={deny_sig}"
    return approve_url, deny_url


def send_sms_alert(
    recipient: str,
    visitor_name: str,
    resident_name: str,
    apartment: str = "",
    notes: str = "",
    log_id: int | None = None,
    base_url: str = "",
) -> dict[str, Any]:
    """Send an SMS gate alert via Twilio REST API (zero extra packages needed)."""
    sid = os.getenv("TWILIO_ACCOUNT_SID", "").strip()
    token = os.getenv("TWILIO_AUTH_TOKEN", "").strip()
    from_num = os.getenv("TWILIO_FROM_NUMBER", "").strip()
    if not (sid and token and from_num):
        return {
            "ok": False,
            "error": "SMS is not configured yet (add TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, and TWILIO_FROM_NUMBER in Render Environment).",
        }

    clean_to = sanitize_phone(recipient)
    if len(clean_to) < 10:
        return {"ok": False, "error": "Invalid resident phone number for SMS."}
    to_e164 = f"+{clean_to}"

    lines = [
        "SENTINEL NEXUS GATE ALERT",
        f"Visitor: {visitor_name}",
        f"For: {resident_name}" + (f" (Apt {apartment})" if apartment else ""),
    ]
    if notes:
        lines.append(f"Note: {notes}")
    if log_id is not None:
        approve_url, deny_url = build_action_urls(base_url, log_id)
        lines.append(f"Approve Gate: {approve_url}")
        lines.append(f"Deny Entry: {deny_url}")

    form = urllib.parse.urlencode(
        {"To": to_e164, "From": from_num, "Body": "\n".join(lines)}
    ).encode("utf-8")
    auth = base64.b64encode(f"{sid}:{token}".encode("utf-8")).decode("ascii")
    url = f"https://api.twilio.com/2010-04-01/Accounts/{sid}/Messages.json"
    req = urllib.request.Request(
        url,
        data=form,
        headers={
            "Authorization": f"Basic {auth}",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=20, context=SSL_CONTEXT) as resp:
            parsed = json.loads(resp.read().decode("utf-8"))
            return {"ok": True, "message_id": parsed.get("sid", "")}
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        try:
            msg = json.loads(raw).get("message", raw)
        except Exception:
            msg = raw
        return {"ok": False, "error": f"Twilio SMS error: {msg}"}
    except Exception as exc:
        return {"ok": False, "error": f"SMS connection error: {exc}"}


def send_email_alert(
    recipient_email: str,
    visitor_name: str,
    resident_name: str,
    apartment: str = "",
    notes: str = "",
    log_id: int | None = None,
    base_url: str = "",
    photo_data: str = "",
) -> dict[str, Any]:
    """Send an HTML Email gate alert with embedded visitor photo & one-tap Approve/Deny buttons."""
    host = os.getenv("SMTP_HOST", "smtp.gmail.com").strip()
    port = int(os.getenv("SMTP_PORT", "587").strip() or "587")
    user = os.getenv("SMTP_USER", "").strip()
    password = os.getenv("SMTP_PASS", "").strip()
    sender = os.getenv("SMTP_FROM", user).strip()

    if not (user and password):
        return {
            "ok": False,
            "error": "Email is not configured yet (add SMTP_USER and SMTP_PASS in Render Environment, e.g. Gmail + App Password).",
        }

    to_addr = (recipient_email or "").strip()
    if "@" not in to_addr:
        return {"ok": False, "error": "Resident does not have an email address saved."}

    approve_url, deny_url = (
        build_action_urls(base_url, log_id) if log_id is not None else ("#", "#")
    )

    msg = MIMEMultipart("related")
    msg["Subject"] = f"Sentinel Nexus Gate Alert: {visitor_name} at Gate"
    msg["From"] = f"Sentinel Nexus Security <{sender}>"
    msg["To"] = to_addr

    has_img = False
    img_part = None
    if photo_data and photo_data.startswith("data:image/") and "," in photo_data:
        try:
            _, b64 = photo_data.split(",", 1)
            img_bytes = base64.b64decode(b64)
            img_part = MIMEImage(img_bytes, _subtype="jpeg")
            img_part.add_header("Content-ID", "<visitor_photo>")
            img_part.add_header("Content-Disposition", "inline", filename="visitor.jpg")
            has_img = True
        except Exception:
            has_img = False

    apt_text = f" (Apt {apartment})" if apartment else ""
    photo_html = (
        '<div style="text-align:center;margin:16px 0;">'
        '<img src="cid:visitor_photo" alt="Visitor Photo" '
        'style="max-width:260px;border-radius:14px;border:2px solid #00d4ff;" />'
        "</div>"
        if has_img
        else ""
    )
    notes_html = f"<p style='color:#fde68a;margin:8px 0;'><strong>Note:</strong> {notes}</p>" if notes else ""

    html = f"""
    <div style="font-family:-apple-system,Segoe UI,Roboto,sans-serif;background:#030a18;color:#f1f5f9;padding:24px;border-radius:16px;max-width:460px;margin:auto;border:1px solid #00d4ff;">
      <h2 style="margin:0 0 4px;color:#38e8ff;letter-spacing:2px;text-align:center;">SENTINEL NEXUS</h2>
      <p style="margin:0 0 14px;color:#94a3b8;font-size:12px;letter-spacing:2px;text-align:center;">AI SECURITY GATE ALERT</p>
      {photo_html}
      <p style="margin:6px 0;font-size:16px;"><strong>Visitor:</strong> {visitor_name}</p>
      <p style="margin:6px 0;font-size:15px;"><strong>Resident:</strong> {resident_name}{apt_text}</p>
      {notes_html}
      <div style="text-align:center;margin-top:20px;">
        <a href="{approve_url}" style="display:inline-block;padding:12px 24px;margin:6px;background:#10b981;color:#ffffff;text-decoration:none;border-radius:999px;font-weight:700;">Approve Gate</a>
        <a href="{deny_url}" style="display:inline-block;padding:12px 24px;margin:6px;background:#ef4444;color:#ffffff;text-decoration:none;border-radius:999px;font-weight:700;">Deny Entry</a>
      </div>
    </div>
    """

    alt = MIMEMultipart("alternative")
    plain = f"Sentinel Nexus Gate Alert\nVisitor: {visitor_name}\nResident: {resident_name}{apt_text}\n"
    if notes:
        plain += f"Note: {notes}\n"
    plain += f"\nApprove Gate: {approve_url}\nDeny Entry: {deny_url}\n"
    alt.attach(MIMEText(plain, "plain", "utf-8"))
    alt.attach(MIMEText(html, "html", "utf-8"))
    msg.attach(alt)
    if has_img and img_part is not None:
        msg.attach(img_part)

    try:
        with smtplib.SMTP(host, port, timeout=20) as smtp:
            smtp.ehlo()
            smtp.starttls(context=SSL_CONTEXT)
            smtp.ehlo()
            smtp.login(user, password)
            smtp.sendmail(sender, [to_addr], msg.as_string())
        return {"ok": True, "message_id": f"email:{to_addr}"}
    except Exception as exc:
        return {"ok": False, "error": f"Email send error: {exc}"}
