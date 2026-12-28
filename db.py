"""SQLite storage layer for Sentinel Nexus residents and visitor gate logs."""

from __future__ import annotations

import os
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DB_PATH = Path(__file__).with_name("sentinel_nexus.db")


def sanitize_phone(raw: str) -> str:
    """Keep digits only (Meta expects country code + subscriber digits, no '+')."""
    return re.sub(r"\D", "", raw or "")


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get_connection(db_path: Path | None = None) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path or DB_PATH))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db(db_path: Path = DB_PATH, default_phone: str | None = None) -> None:
    """Create tables if needed and seed one starter resident on a brand-new database."""
    with get_connection(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS residents (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                first_name TEXT NOT NULL,
                last_name TEXT NOT NULL DEFAULT '',
                address TEXT NOT NULL DEFAULT '',
                apartment TEXT NOT NULL DEFAULT '',
                phone TEXT NOT NULL,
                email TEXT NOT NULL DEFAULT '',
                notes TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS visitor_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                visitor_name TEXT NOT NULL,
                resident_id INTEGER REFERENCES residents(id) ON DELETE SET NULL,
                resident_name TEXT NOT NULL,
                apartment TEXT NOT NULL DEFAULT '',
                recipient_phone TEXT NOT NULL,
                message_mode TEXT NOT NULL,
                delivery_status TEXT NOT NULL,
                gate_status TEXT NOT NULL DEFAULT 'awaiting_approval',
                meta_message_id TEXT NOT NULL DEFAULT '',
                error_detail TEXT NOT NULL DEFAULT '',
                notes TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS gate_commands (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source TEXT NOT NULL DEFAULT 'dashboard',
                duration_ms INTEGER NOT NULL DEFAULT 1500,
                status TEXT NOT NULL DEFAULT 'pending',
                created_at TEXT NOT NULL,
                dispatched_at TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS device_state (
                device_id TEXT PRIMARY KEY,
                last_seen TEXT NOT NULL
            );
            """
        )

        count = conn.execute("SELECT COUNT(*) FROM residents").fetchone()[0]
        if count == 0:
            seed_phone = sanitize_phone(
                default_phone or os.getenv("DEFAULT_RECIPIENT", "17879090700")
            )
            now = _utc_now()
            conn.execute(
                """
                INSERT INTO residents
                    (first_name, last_name, address, apartment, phone, email, notes, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "Hiram",
                    "Carrasquillo",
                    "Main Building",
                    "101",
                    seed_phone or "17879090700",
                    "",
                    "Primary admin / verified test number",
                    now,
                    now,
                ),
            )
        conn.commit()


def _row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    return dict(row) if row is not None else None


def list_residents(search: str = "", db_path: Path = DB_PATH) -> list[dict[str, Any]]:
    query = search.strip().lower()
    with get_connection(db_path) as conn:
        if query:
            like = f"%{query}%"
            rows = conn.execute(
                """
                SELECT * FROM residents
                WHERE lower(first_name || ' ' || last_name) LIKE ?
                   OR lower(apartment) LIKE ?
                   OR lower(address) LIKE ?
                   OR lower(phone) LIKE ?
                   OR lower(email) LIKE ?
                ORDER BY apartment ASC, first_name ASC, last_name ASC
                """,
                (like, like, like, like, like),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM residents ORDER BY apartment ASC, first_name ASC, last_name ASC"
            ).fetchall()
    return [dict(r) for r in rows]


def get_resident(resident_id: int, db_path: Path = DB_PATH) -> dict[str, Any] | None:
    with get_connection(db_path) as conn:
        row = conn.execute("SELECT * FROM residents WHERE id = ?", (resident_id,)).fetchone()
    return _row_to_dict(row)


def create_resident(data: dict[str, Any], db_path: Path = DB_PATH) -> dict[str, Any]:
    first_name = (data.get("first_name") or "").strip()
    last_name = (data.get("last_name") or "").strip()
    address = (data.get("address") or "").strip()
    apartment = (data.get("apartment") or "").strip()
    phone = sanitize_phone(data.get("phone") or "")
    email = (data.get("email") or "").strip()
    notes = (data.get("notes") or "").strip()

    if not first_name:
        raise ValueError("First name is required.")
    if len(phone) < 10:
        raise ValueError("WhatsApp phone number must include country code and digits (e.g. 17875551234).")

    now = _utc_now()
    with get_connection(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO residents
                (first_name, last_name, address, apartment, phone, email, notes, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (first_name, last_name, address, apartment, phone, email, notes, now, now),
        )
        conn.commit()
        row = conn.execute("SELECT * FROM residents WHERE id = ?", (cur.lastrowid,)).fetchone()
    return dict(row)


def update_resident(
    resident_id: int, data: dict[str, Any], db_path: Path = DB_PATH
) -> dict[str, Any] | None:
    existing = get_resident(resident_id, db_path)
    if not existing:
        return None

    first_name = (data.get("first_name", existing["first_name"]) or "").strip()
    last_name = (data.get("last_name", existing["last_name"]) or "").strip()
    address = (data.get("address", existing["address"]) or "").strip()
    apartment = (data.get("apartment", existing["apartment"]) or "").strip()
    phone = sanitize_phone(data.get("phone", existing["phone"]) or "")
    email = (data.get("email", existing["email"]) or "").strip()
    notes = (data.get("notes", existing["notes"]) or "").strip()

    if not first_name:
        raise ValueError("First name is required.")
    if len(phone) < 10:
        raise ValueError("WhatsApp phone number must include country code and digits (e.g. 17875551234).")

    now = _utc_now()
    with get_connection(db_path) as conn:
        conn.execute(
            """
            UPDATE residents
               SET first_name = ?,
                   last_name = ?,
                   address = ?,
                   apartment = ?,
                   phone = ?,
                   email = ?,
                   notes = ?,
                   updated_at = ?
             WHERE id = ?
            """,
            (first_name, last_name, address, apartment, phone, email, notes, now, resident_id),
        )
        conn.commit()
        row = conn.execute("SELECT * FROM residents WHERE id = ?", (resident_id,)).fetchone()
    return _row_to_dict(row)


def delete_resident(resident_id: int, db_path: Path = DB_PATH) -> bool:
    with get_connection(db_path) as conn:
        cur = conn.execute("DELETE FROM residents WHERE id = ?", (resident_id,))
        conn.commit()
        return cur.rowcount > 0


def create_visitor_log(data: dict[str, Any], db_path: Path = DB_PATH) -> dict[str, Any]:
    now = _utc_now()
    with get_connection(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO visitor_logs (
                visitor_name, resident_id, resident_name, apartment, recipient_phone,
                message_mode, delivery_status, gate_status, meta_message_id,
                error_detail, notes, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                data["visitor_name"],
                data.get("resident_id"),
                data["resident_name"],
                data.get("apartment", ""),
                data["recipient_phone"],
                data["message_mode"],
                data["delivery_status"],
                data.get("gate_status", "awaiting_approval"),
                data.get("meta_message_id", ""),
                data.get("error_detail", ""),
                data.get("notes", ""),
                now,
            ),
        )
        conn.commit()
        row = conn.execute("SELECT * FROM visitor_logs WHERE id = ?", (cur.lastrowid,)).fetchone()
    return dict(row)


def list_visitor_logs(limit: int = 50, db_path: Path = DB_PATH) -> list[dict[str, Any]]:
    with get_connection(db_path) as conn:
        rows = conn.execute(
            "SELECT * FROM visitor_logs ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
    return [dict(r) for r in rows]


def get_visitor_log(log_id: int, db_path: Path | None = None) -> dict[str, Any] | None:
    with get_connection(db_path) as conn:
        row = conn.execute("SELECT * FROM visitor_logs WHERE id = ?", (log_id,)).fetchone()
    return _row_to_dict(row)


def update_visitor_log_delivery(
    log_id: int,
    delivery_status: str,
    gate_status: str,
    meta_message_id: str = "",
    error_detail: str = "",
    db_path: Path = DB_PATH,
) -> dict[str, Any] | None:
    with get_connection(db_path) as conn:
        conn.execute(
            """
            UPDATE visitor_logs
               SET delivery_status = ?,
                   gate_status = ?,
                   meta_message_id = ?,
                   error_detail = ?
             WHERE id = ?
            """,
            (delivery_status, gate_status, meta_message_id, error_detail, log_id),
        )
        conn.commit()
        row = conn.execute("SELECT * FROM visitor_logs WHERE id = ?", (log_id,)).fetchone()
    return _row_to_dict(row)


def find_latest_pending_log_by_phone(
    phone: str, db_path: Path | None = None
) -> dict[str, Any] | None:
    clean = sanitize_phone(phone)
    if not clean:
        return None
    with get_connection(db_path) as conn:
        row = conn.execute(
            """
            SELECT * FROM visitor_logs
             WHERE recipient_phone = ?
               AND gate_status = 'awaiting_approval'
             ORDER BY id DESC
             LIMIT 1
            """,
            (clean,),
        ).fetchone()
    return _row_to_dict(row)


def update_gate_status(
    log_id: int, gate_status: str, db_path: Path | None = None
) -> dict[str, Any] | None:
    if gate_status not in {"awaiting_approval", "approved", "denied"}:
        raise ValueError("Invalid gate status.")
    with get_connection(db_path) as conn:
        cur = conn.execute(
            "UPDATE visitor_logs SET gate_status = ? WHERE id = ?", (gate_status, log_id)
        )
        conn.commit()
        if cur.rowcount == 0:
            return None
        row = conn.execute("SELECT * FROM visitor_logs WHERE id = ?", (log_id,)).fetchone()
    return _row_to_dict(row)


def get_stats(db_path: Path | None = None) -> dict[str, int]:
    with get_connection(db_path) as conn:
        residents_total = conn.execute("SELECT COUNT(*) FROM residents").fetchone()[0]
        alerts_total = conn.execute("SELECT COUNT(*) FROM visitor_logs").fetchone()[0]
        alerts_sent = conn.execute(
            "SELECT COUNT(*) FROM visitor_logs WHERE delivery_status = 'sent'"
        ).fetchone()[0]
        awaiting = conn.execute(
            "SELECT COUNT(*) FROM visitor_logs WHERE gate_status = 'awaiting_approval'"
        ).fetchone()[0]
    return {
        "residents": residents_total,
        "alerts_total": alerts_total,
        "alerts_sent": alerts_sent,
        "awaiting_approval": awaiting,
    }


def enqueue_gate_open(
    source: str = "dashboard", duration_ms: int = 1500, db_path: Path | None = None
) -> dict[str, Any]:
    """Queue a gate open command for standalone Wi-Fi ESP-01 relay polling."""
    now = _utc_now()
    with get_connection(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO gate_commands (source, duration_ms, status, created_at)
            VALUES (?, ?, 'pending', ?)
            """,
            (source, int(duration_ms), now),
        )
        conn.commit()
        row = conn.execute(
            "SELECT * FROM gate_commands WHERE id = ?", (cur.lastrowid,)
        ).fetchone()
    return dict(row)


def claim_next_gate_command(
    device_id: str = "esp01-main", db_path: Path | None = None
) -> dict[str, Any] | None:
    """Record device heartbeat and atomically claim the oldest pending gate open command."""
    now = _utc_now()
    with get_connection(db_path) as conn:
        conn.execute(
            """
            INSERT INTO device_state (device_id, last_seen) VALUES (?, ?)
            ON CONFLICT(device_id) DO UPDATE SET last_seen = excluded.last_seen
            """,
            (device_id, now),
        )
        row = conn.execute(
            """
            SELECT * FROM gate_commands
             WHERE status = 'pending'
             ORDER BY id ASC
             LIMIT 1
            """
        ).fetchone()
        if not row:
            conn.commit()
            return None
        conn.execute(
            "UPDATE gate_commands SET status = 'dispatched', dispatched_at = ? WHERE id = ?",
            (now, row["id"]),
        )
        conn.commit()
        updated = conn.execute(
            "SELECT * FROM gate_commands WHERE id = ?", (row["id"],)
        ).fetchone()
    return _row_to_dict(updated)


def get_wifi_relay_heartbeat(
    device_id: str = "esp01-main", db_path: Path | None = None
) -> dict[str, Any]:
    """Return whether a standalone Wi-Fi relay polled within the last 15 seconds."""
    with get_connection(db_path) as conn:
        row = conn.execute(
            "SELECT last_seen FROM device_state WHERE device_id = ?", (device_id,)
        ).fetchone()
    if not row:
        return {"online": False, "last_seen": ""}
    try:
        seen_dt = datetime.fromisoformat(row["last_seen"])
        age = (datetime.now(timezone.utc) - seen_dt).total_seconds()
        return {"online": age <= 15, "last_seen": row["last_seen"], "age_seconds": round(age, 1)}
    except Exception:
        return {"online": False, "last_seen": row["last_seen"]}
