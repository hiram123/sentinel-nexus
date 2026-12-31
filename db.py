"""Dual-backend storage layer for Sentinel Nexus (PostgreSQL via DATABASE_URL, or local SQLite)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

DB_PATH = Path(__file__).with_name("sentinel_nexus.db")


def sanitize_phone(raw: str) -> str:
    """Keep digits only (Meta expects country code + subscriber digits, no '+')."""
    return re.sub(r"\D", "", raw or "")


def normalize_notify_channels(raw: Any) -> str:
    """Normalize selected resident channels into comma-separated list (whatsapp,sms,email)."""
    valid = ("whatsapp", "sms", "email")
    if isinstance(raw, list):
        items = [str(x).strip().lower() for x in raw]
    elif isinstance(raw, str):
        items = [x.strip().lower() for x in raw.split(",")]
    else:
        items = []
    chosen = [c for c in valid if c in items]
    return ",".join(chosen) if chosen else "whatsapp"


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _get_postgres_url(db_path: Path | None = None) -> str:
    """Return normalized PostgreSQL URL when DATABASE_URL is configured and no custom SQLite path was forced."""
    if db_path is not None:
        return ""
    raw = os.getenv("DATABASE_URL", "").strip()
    if raw.startswith("postgres://"):
        return "postgresql://" + raw[len("postgres://") :]
    if raw.startswith("postgresql://"):
        return raw
    return ""


def get_backend_info(db_path: Path | None = None) -> dict[str, Any]:
    pg_url = _get_postgres_url(db_path)
    if pg_url:
        return {"engine": "postgres", "persistent": True}
    return {"engine": "sqlite", "persistent": False, "path": str(db_path or DB_PATH)}


class _DBSession:
    """Thin uniform wrapper over sqlite3 and psycopg connections."""

    def __init__(self, conn: Any, is_pg: bool) -> None:
        self._conn = conn
        self.is_pg = is_pg

    def __enter__(self) -> "_DBSession":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        try:
            if exc_type is not None:
                self._conn.rollback()
        finally:
            self._conn.close()

    def _sql(self, query: str) -> str:
        return query.replace("?", "%s") if self.is_pg else query

    def execute(self, query: str, params: tuple[Any, ...] = ()) -> Any:
        if self.is_pg:
            cur = self._conn.cursor()
            cur.execute(self._sql(query), params)
            return cur
        return self._conn.execute(query, params)

    def fetchone(self, query: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        cur = self.execute(query, params)
        row = cur.fetchone()
        if self.is_pg:
            cur.close()
        return dict(row) if row is not None else None

    def fetchall(self, query: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        cur = self.execute(query, params)
        rows = cur.fetchall()
        if self.is_pg:
            cur.close()
        return [dict(r) for r in rows]

    def fetchval(self, query: str, params: tuple[Any, ...] = ()) -> Any:
        cur = self.execute(query, params)
        row = cur.fetchone()
        if self.is_pg:
            cur.close()
        if row is None:
            return None
        if isinstance(row, dict):
            return next(iter(row.values()))
        return row[0]

    def insert_and_fetch(
        self, table: str, columns: list[str], values: tuple[Any, ...]
    ) -> dict[str, Any]:
        col_list = ", ".join(columns)
        placeholders = ", ".join(["%s" if self.is_pg else "?"] * len(columns))
        if self.is_pg:
            cur = self._conn.cursor()
            cur.execute(
                f"INSERT INTO {table} ({col_list}) VALUES ({placeholders}) RETURNING *",
                values,
            )
            row = cur.fetchone()
            cur.close()
            self._conn.commit()
            return dict(row)
        cur = self._conn.execute(
            f"INSERT INTO {table} ({col_list}) VALUES ({placeholders})",
            values,
        )
        self._conn.commit()
        row = self._conn.execute(f"SELECT * FROM {table} WHERE id = ?", (cur.lastrowid,)).fetchone()
        return dict(row)

    def commit(self) -> None:
        self._conn.commit()


def get_connection(db_path: Path | None = None) -> _DBSession:
    pg_url = _get_postgres_url(db_path)
    if pg_url:
        import psycopg  # type: ignore
        from psycopg.rows import dict_row  # type: ignore

        conn = psycopg.connect(pg_url, row_factory=dict_row, connect_timeout=10)
        return _DBSession(conn, is_pg=True)

    conn = sqlite3.connect(str(db_path or DB_PATH))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    return _DBSession(conn, is_pg=False)


def init_db(db_path: Path | None = None, default_phone: str | None = None) -> None:
    """Create tables if needed and seed one starter resident on a brand-new database."""
    with get_connection(db_path) as db:
        id_col = "SERIAL PRIMARY KEY" if db.is_pg else "INTEGER PRIMARY KEY AUTOINCREMENT"
        statements = [
            f"""
            CREATE TABLE IF NOT EXISTS residents (
                id {id_col},
                first_name TEXT NOT NULL,
                last_name TEXT NOT NULL DEFAULT '',
                address TEXT NOT NULL DEFAULT '',
                apartment TEXT NOT NULL DEFAULT '',
                phone TEXT NOT NULL,
                email TEXT NOT NULL DEFAULT '',
                notes TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS visitor_logs (
                id {id_col},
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
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS gate_commands (
                id {id_col},
                source TEXT NOT NULL DEFAULT 'dashboard',
                duration_ms INTEGER NOT NULL DEFAULT 1500,
                status TEXT NOT NULL DEFAULT 'pending',
                created_at TEXT NOT NULL,
                dispatched_at TEXT NOT NULL DEFAULT ''
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS device_state (
                device_id TEXT PRIMARY KEY,
                last_seen TEXT NOT NULL
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS face_profiles (
                id {id_col},
                label TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'visitor',
                resident_id INTEGER REFERENCES residents(id) ON DELETE SET NULL,
                phone TEXT NOT NULL DEFAULT '',
                notes TEXT NOT NULL DEFAULT '',
                descriptor_json TEXT NOT NULL,
                photo_data TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS face_attachments (
                id {id_col},
                face_profile_id INTEGER NOT NULL REFERENCES face_profiles(id) ON DELETE CASCADE,
                filename TEXT NOT NULL,
                mime_type TEXT NOT NULL DEFAULT 'application/octet-stream',
                size_bytes INTEGER NOT NULL DEFAULT 0,
                file_b64 TEXT NOT NULL,
                note TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS gate_cameras (
                id {id_col},
                name TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'lpr',
                source_type TEXT NOT NULL DEFAULT 'ip',
                stream_url TEXT NOT NULL DEFAULT '',
                username TEXT NOT NULL DEFAULT '',
                password TEXT NOT NULL DEFAULT '',
                location TEXT NOT NULL DEFAULT 'Main Entrance Gate',
                enabled INTEGER NOT NULL DEFAULT 1,
                auto_open INTEGER NOT NULL DEFAULT 1,
                last_capture_at TEXT NOT NULL DEFAULT '',
                last_result TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS plate_records (
                id {id_col},
                plate_number TEXT NOT NULL,
                owner_name TEXT NOT NULL DEFAULT '',
                resident_id INTEGER REFERENCES residents(id) ON DELETE SET NULL,
                role TEXT NOT NULL DEFAULT 'resident',
                vehicle_desc TEXT NOT NULL DEFAULT '',
                notes TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS plate_logs (
                id {id_col},
                camera_id INTEGER REFERENCES gate_cameras(id) ON DELETE SET NULL,
                plate_number TEXT NOT NULL,
                match_status TEXT NOT NULL DEFAULT 'unknown',
                owner_name TEXT NOT NULL DEFAULT '',
                gate_opened INTEGER NOT NULL DEFAULT 0,
                photo_data TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS face_captures (
                id {id_col},
                camera_id INTEGER REFERENCES gate_cameras(id) ON DELETE SET NULL,
                person_name TEXT NOT NULL DEFAULT 'Desconocido',
                match_status TEXT NOT NULL DEFAULT 'unknown',
                confidence INTEGER NOT NULL DEFAULT 0,
                photo_data TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS staff_users (
                id {id_col},
                username TEXT NOT NULL UNIQUE,
                full_name TEXT NOT NULL DEFAULT '',
                password_hash TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'employee',
                status TEXT NOT NULL DEFAULT 'active',
                created_at TEXT NOT NULL,
                last_login_at TEXT NOT NULL DEFAULT ''
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS user_sessions (
                token TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL REFERENCES staff_users(id) ON DELETE CASCADE,
                created_at TEXT NOT NULL,
                expires_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS app_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL DEFAULT ''
            )
            """,
        ]
        for stmt in statements:
            cur = db.execute(stmt)
            if db.is_pg:
                cur.close()

        # Safe column migrations for existing tables (Postgres + SQLite)
        migrations = {
            "residents": (
                ("notify_channels", "TEXT NOT NULL DEFAULT 'whatsapp'"),
                ("is_active", "INTEGER NOT NULL DEFAULT 1"),
            ),
            "visitor_logs": (
                ("photo_data", "TEXT NOT NULL DEFAULT ''"),
                ("face_status", "TEXT NOT NULL DEFAULT ''"),
                ("face_detail", "TEXT NOT NULL DEFAULT ''"),
            ),
            "face_profiles": (
                ("phone", "TEXT NOT NULL DEFAULT ''"),
                ("notes", "TEXT NOT NULL DEFAULT ''"),
                ("visitor_status", "TEXT NOT NULL DEFAULT 'normal'"),
            ),
            "plate_logs": (
                ("full_photo_data", "TEXT NOT NULL DEFAULT ''"),
            ),
        }
        if db.is_pg:
            for tbl, cols in migrations.items():
                for col_name, col_def in cols:
                    cur = db.execute(
                        f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS {col_name} {col_def}"
                    )
                    cur.close()
        else:
            for tbl, cols in migrations.items():
                existing_cols = {
                    row["name"] for row in db.fetchall(f"PRAGMA table_info({tbl})")
                }
                for col_name, col_def in cols:
                    if col_name not in existing_cols:
                        db.execute(f"ALTER TABLE {tbl} ADD COLUMN {col_name} {col_def}")
        db.commit()

        cam_count = db.fetchval("SELECT COUNT(*) FROM gate_cameras") or 0
        if int(cam_count) == 0:
            now = _utc_now()
            db.insert_and_fetch(
                "gate_cameras",
                ["name", "role", "source_type", "stream_url", "location", "enabled", "auto_open", "created_at"],
                ("Gate Camera 1 — License Plates (LPR)", "lpr", "ip", "", "Main Entrance Lane", 1, 1, now),
            )
            db.insert_and_fetch(
                "gate_cameras",
                ["name", "role", "source_type", "stream_url", "location", "enabled", "auto_open", "created_at"],
                ("Gate Camera 2 — Facial Recognition", "face", "browser", "", "Main Entrance Kiosk", 1, 1, now),
            )

        admin_count = db.fetchval("SELECT COUNT(*) FROM staff_users WHERE role = 'admin'") or 0
        if int(admin_count) == 0:
            seed_user = normalize_username(os.getenv("ADMIN_USERNAME", "admin")) or "admin"
            seed_pass = os.getenv("ADMIN_PASSWORD", "").strip() or "Admin@2026"
            now = _utc_now()
            db.insert_and_fetch(
                "staff_users",
                ["username", "full_name", "password_hash", "role", "status", "created_at", "last_login_at"],
                (seed_user, "Administrator", hash_password(seed_pass), "admin", "active", now, ""),
            )

        count = db.fetchval("SELECT COUNT(*) FROM residents") or 0
        if int(count) == 0:
            seed_phone = sanitize_phone(
                default_phone or os.getenv("DEFAULT_RECIPIENT", "17879090700")
            )
            now = _utc_now()
            db.insert_and_fetch(
                "residents",
                [
                    "first_name",
                    "last_name",
                    "address",
                    "apartment",
                    "phone",
                    "email",
                    "notes",
                    "created_at",
                    "updated_at",
                ],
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


def list_residents(
    search: str = "", active_only: bool = False, db_path: Path | None = None
) -> list[dict[str, Any]]:
    query = search.strip().lower()
    active_clause = "COALESCE(is_active, 1) = 1"
    with get_connection(db_path) as db:
        if query:
            like = f"%{query}%"
            where = (
                "(lower(first_name || ' ' || last_name) LIKE ? "
                "OR lower(apartment) LIKE ? "
                "OR lower(address) LIKE ? "
                "OR lower(phone) LIKE ? "
                "OR lower(email) LIKE ?)"
            )
            if active_only:
                where = f"{active_clause} AND {where}"
            return db.fetchall(
                f"""
                SELECT * FROM residents
                WHERE {where}
                ORDER BY apartment ASC, first_name ASC, last_name ASC
                """,
                (like, like, like, like, like),
            )
        if active_only:
            return db.fetchall(
                f"SELECT * FROM residents WHERE {active_clause} ORDER BY apartment ASC, first_name ASC, last_name ASC"
            )
        return db.fetchall(
            "SELECT * FROM residents ORDER BY apartment ASC, first_name ASC, last_name ASC"
        )


def get_resident(resident_id: int, db_path: Path | None = None) -> dict[str, Any] | None:
    with get_connection(db_path) as db:
        return db.fetchone("SELECT * FROM residents WHERE id = ?", (resident_id,))


def create_resident(data: dict[str, Any], db_path: Path | None = None) -> dict[str, Any]:
    first_name = (data.get("first_name") or "").strip()
    last_name = (data.get("last_name") or "").strip()
    address = (data.get("address") or "").strip()
    apartment = (data.get("apartment") or "").strip()
    phone = sanitize_phone(data.get("phone") or "")
    email = (data.get("email") or "").strip()
    notes = (data.get("notes") or "").strip()
    notify_channels = normalize_notify_channels(data.get("notify_channels", "whatsapp"))
    is_active = 1 if bool(data.get("is_active", True)) else 0

    if not first_name:
        raise ValueError("First name is required.")
    if ("whatsapp" in notify_channels or "sms" in notify_channels) and len(phone) < 10:
        raise ValueError("Phone number must include country code and digits (e.g. 17875551234) for WhatsApp/SMS.")
    if "email" in notify_channels and "@" not in email:
        raise ValueError("Valid email address is required when Email notifications are enabled.")

    now = _utc_now()
    with get_connection(db_path) as db:
        return db.insert_and_fetch(
            "residents",
            [
                "first_name",
                "last_name",
                "address",
                "apartment",
                "phone",
                "email",
                "notes",
                "notify_channels",
                "is_active",
                "created_at",
                "updated_at",
            ],
            (
                first_name,
                last_name,
                address,
                apartment,
                phone,
                email,
                notes,
                notify_channels,
                is_active,
                now,
                now,
            ),
        )


def update_resident(
    resident_id: int, data: dict[str, Any], db_path: Path | None = None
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
    notify_channels = normalize_notify_channels(
        data.get("notify_channels", existing.get("notify_channels", "whatsapp"))
    )
    is_active = 1 if bool(data.get("is_active", existing.get("is_active", 1))) else 0

    if not first_name:
        raise ValueError("First name is required.")
    if ("whatsapp" in notify_channels or "sms" in notify_channels) and len(phone) < 10:
        raise ValueError("Phone number must include country code and digits (e.g. 17875551234) for WhatsApp/SMS.")
    if "email" in notify_channels and "@" not in email:
        raise ValueError("Valid email address is required when Email notifications are enabled.")

    now = _utc_now()
    with get_connection(db_path) as db:
        cur = db.execute(
            """
            UPDATE residents
               SET first_name = ?,
                   last_name = ?,
                   address = ?,
                   apartment = ?,
                   phone = ?,
                   email = ?,
                   notes = ?,
                   notify_channels = ?,
                   is_active = ?,
                   updated_at = ?
             WHERE id = ?
            """,
            (
                first_name,
                last_name,
                address,
                apartment,
                phone,
                email,
                notes,
                notify_channels,
                is_active,
                now,
                resident_id,
            ),
        )
        if db.is_pg:
            cur.close()
        db.commit()
        return db.fetchone("SELECT * FROM residents WHERE id = ?", (resident_id,))


def set_resident_active(
    resident_id: int, is_active: bool, db_path: Path | None = None
) -> dict[str, Any] | None:
    now = _utc_now()
    val = 1 if is_active else 0
    with get_connection(db_path) as db:
        cur = db.execute(
            "UPDATE residents SET is_active = ?, updated_at = ? WHERE id = ?",
            (val, now, resident_id),
        )
        updated = cur.rowcount
        if db.is_pg:
            cur.close()
        db.commit()
        if updated == 0:
            return None
        return db.fetchone("SELECT * FROM residents WHERE id = ?", (resident_id,))


def delete_resident(resident_id: int, db_path: Path | None = None) -> bool:
    with get_connection(db_path) as db:
        cur = db.execute("DELETE FROM residents WHERE id = ?", (resident_id,))
        deleted = cur.rowcount > 0
        if db.is_pg:
            cur.close()
        db.commit()
        return deleted


def create_visitor_log(data: dict[str, Any], db_path: Path | None = None) -> dict[str, Any]:
    now = _utc_now()
    with get_connection(db_path) as db:
        return db.insert_and_fetch(
            "visitor_logs",
            [
                "visitor_name",
                "resident_id",
                "resident_name",
                "apartment",
                "recipient_phone",
                "message_mode",
                "delivery_status",
                "gate_status",
                "meta_message_id",
                "error_detail",
                "notes",
                "photo_data",
                "face_status",
                "face_detail",
                "created_at",
            ],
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
                data.get("photo_data", ""),
                data.get("face_status", ""),
                data.get("face_detail", ""),
                now,
            ),
        )


def list_visitor_logs(limit: int = 50, db_path: Path | None = None) -> list[dict[str, Any]]:
    with get_connection(db_path) as db:
        return db.fetchall(
            "SELECT * FROM visitor_logs ORDER BY id DESC LIMIT ?", (limit,)
        )


def get_visitor_log(log_id: int, db_path: Path | None = None) -> dict[str, Any] | None:
    with get_connection(db_path) as db:
        return db.fetchone("SELECT * FROM visitor_logs WHERE id = ?", (log_id,))


def update_visitor_log_delivery(
    log_id: int,
    delivery_status: str,
    gate_status: str,
    meta_message_id: str = "",
    error_detail: str = "",
    db_path: Path | None = None,
) -> dict[str, Any] | None:
    with get_connection(db_path) as db:
        cur = db.execute(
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
        if db.is_pg:
            cur.close()
        db.commit()
        return db.fetchone("SELECT * FROM visitor_logs WHERE id = ?", (log_id,))


def find_latest_pending_log_by_phone(
    phone: str, db_path: Path | None = None
) -> dict[str, Any] | None:
    clean = sanitize_phone(phone)
    if not clean:
        return None
    with get_connection(db_path) as db:
        return db.fetchone(
            """
            SELECT * FROM visitor_logs
             WHERE recipient_phone = ?
               AND gate_status = 'awaiting_approval'
             ORDER BY id DESC
             LIMIT 1
            """,
            (clean,),
        )


def update_visitor_log_notes(
    log_id: int, notes: str, db_path: Path | None = None
) -> dict[str, Any] | None:
    clean_notes = (notes or "").strip()[:2000]
    with get_connection(db_path) as db:
        cur = db.execute(
            "UPDATE visitor_logs SET notes = ? WHERE id = ?", (clean_notes, log_id)
        )
        updated = cur.rowcount
        if db.is_pg:
            cur.close()
        db.commit()
        if updated == 0:
            return None
        return db.fetchone("SELECT * FROM visitor_logs WHERE id = ?", (log_id,))


def update_visitor_log(
    log_id: int, data: dict[str, Any], db_path: Path | None = None
) -> dict[str, Any] | None:
    existing = get_visitor_log(log_id, db_path)
    if not existing:
        return None
    visitor_name = (data.get("visitor_name", existing["visitor_name"]) or "").strip()
    if not visitor_name:
        raise ValueError("Visitor name is required.")
    resident_name = (data.get("resident_name", existing["resident_name"]) or "").strip() or existing["resident_name"]
    apartment = (data.get("apartment", existing.get("apartment", "")) or "").strip()
    notes = (data.get("notes", existing.get("notes", "")) or "").strip()[:2000]
    gate_status = (data.get("gate_status", existing["gate_status"]) or "").strip()
    if gate_status not in {"awaiting_approval", "approved", "denied"}:
        gate_status = existing["gate_status"]
    with get_connection(db_path) as db:
        cur = db.execute(
            """
            UPDATE visitor_logs
               SET visitor_name = ?,
                   resident_name = ?,
                   apartment = ?,
                   notes = ?,
                   gate_status = ?
             WHERE id = ?
            """,
            (visitor_name, resident_name, apartment, notes, gate_status, log_id),
        )
        if db.is_pg:
            cur.close()
        db.commit()
        return db.fetchone("SELECT * FROM visitor_logs WHERE id = ?", (log_id,))


def delete_visitor_log(log_id: int, db_path: Path | None = None) -> bool:
    with get_connection(db_path) as db:
        cur = db.execute("DELETE FROM visitor_logs WHERE id = ?", (int(log_id),))
        deleted = cur.rowcount > 0
        if db.is_pg:
            cur.close()
        db.commit()
        return deleted


def clear_visitor_logs(db_path: Path | None = None) -> int:
    with get_connection(db_path) as db:
        cur = db.execute("DELETE FROM visitor_logs")
        count = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        if db.is_pg:
            cur.close()
        db.commit()
        return count


def update_gate_status(
    log_id: int, gate_status: str, db_path: Path | None = None
) -> dict[str, Any] | None:
    if gate_status not in {"awaiting_approval", "approved", "denied"}:
        raise ValueError("Invalid gate status.")
    with get_connection(db_path) as db:
        cur = db.execute(
            "UPDATE visitor_logs SET gate_status = ? WHERE id = ?", (gate_status, log_id)
        )
        updated = cur.rowcount
        if db.is_pg:
            cur.close()
        db.commit()
        if updated == 0:
            return None
        return db.fetchone("SELECT * FROM visitor_logs WHERE id = ?", (log_id,))


def get_stats(db_path: Path | None = None) -> dict[str, int]:
    with get_connection(db_path) as db:
        residents_total = int(db.fetchval("SELECT COUNT(*) FROM residents") or 0)
        alerts_total = int(db.fetchval("SELECT COUNT(*) FROM visitor_logs") or 0)
        alerts_sent = int(
            db.fetchval("SELECT COUNT(*) FROM visitor_logs WHERE delivery_status = 'sent'") or 0
        )
        awaiting = int(
            db.fetchval(
                "SELECT COUNT(*) FROM visitor_logs WHERE gate_status = 'awaiting_approval'"
            )
            or 0
        )
    return {
        "residents": residents_total,
        "alerts_total": alerts_total,
        "alerts_sent": alerts_sent,
        "awaiting_approval": awaiting,
    }


def enqueue_gate_open(
    source: str = "dashboard", duration_ms: int = 1500, db_path: Path | None = None
) -> dict[str, Any]:
    """Queue a gate open command for Mac bridge or standalone Wi-Fi ESP-01 relay polling."""
    now = _utc_now()
    with get_connection(db_path) as db:
        return db.insert_and_fetch(
            "gate_commands",
            ["source", "duration_ms", "status", "created_at"],
            (source, int(duration_ms), "pending", now),
        )


def claim_next_gate_command(
    device_id: str = "esp01-main", db_path: Path | None = None
) -> dict[str, Any] | None:
    """Record device heartbeat and atomically claim the oldest pending gate open command."""
    now = _utc_now()
    with get_connection(db_path) as db:
        cur = db.execute(
            """
            INSERT INTO device_state (device_id, last_seen) VALUES (?, ?)
            ON CONFLICT(device_id) DO UPDATE SET last_seen = excluded.last_seen
            """,
            (device_id, now),
        )
        if db.is_pg:
            cur.close()
        row = db.fetchone(
            """
            SELECT * FROM gate_commands
             WHERE status = 'pending'
             ORDER BY id ASC
             LIMIT 1
            """
        )
        if not row:
            db.commit()
            return None
        cur2 = db.execute(
            "UPDATE gate_commands SET status = 'dispatched', dispatched_at = ? WHERE id = ?",
            (now, row["id"]),
        )
        if db.is_pg:
            cur2.close()
        db.commit()
        return db.fetchone("SELECT * FROM gate_commands WHERE id = ?", (row["id"],))


def get_wifi_relay_heartbeat(
    device_id: str | None = None, db_path: Path | None = None
) -> dict[str, Any]:
    """Return whether any cloud-polling gate relay (ESP-01 or Mac bridge) polled within 15 seconds."""
    with get_connection(db_path) as db:
        if device_id:
            row = db.fetchone(
                "SELECT device_id, last_seen FROM device_state WHERE device_id = ?",
                (device_id,),
            )
        else:
            row = db.fetchone(
                "SELECT device_id, last_seen FROM device_state ORDER BY last_seen DESC LIMIT 1"
            )
    if not row:
        return {"online": False, "last_seen": "", "device_id": ""}
    try:
        seen_dt = datetime.fromisoformat(row["last_seen"])
        age = (datetime.now(timezone.utc) - seen_dt).total_seconds()
        return {
            "online": age <= 15,
            "last_seen": row["last_seen"],
            "device_id": row["device_id"],
            "age_seconds": round(age, 1),
        }
    except Exception:
        return {"online": False, "last_seen": row["last_seen"], "device_id": row.get("device_id", "")}


# ===================== FACIAL RECOGNITION PROFILES =====================

def _normalize_descriptor(raw: Any) -> list[float]:
    if not isinstance(raw, list) or len(raw) < 32 or len(raw) > 512:
        raise ValueError("Face descriptor must be a numeric vector (e.g. 128 floats).")
    vec = [float(x) for x in raw]
    if not all(math.isfinite(x) for x in vec):
        raise ValueError("Face descriptor contains invalid numbers.")
    return vec


def _euclidean_distance(a: list[float], b: list[float]) -> float:
    if len(a) != len(b):
        return 99.0
    return math.sqrt(sum((x - y) * (x - y) for x, y in zip(a, b)))


def _sanitize_photo_data(raw: str | None) -> str:
    val = (raw or "").strip()
    if not val:
        return ""
    if not val.startswith("data:image/") or len(val) > 220_000:
        return ""
    return val


VALID_VISITOR_STATUSES = (
    "normal",
    "recurring",
    "watchlist",
    "suspicious",
    "theft",
    "detained",
    "wanted",
)


def normalize_visitor_status(raw: Any) -> str:
    val = str(raw or "normal").strip().lower()
    return val if val in VALID_VISITOR_STATUSES else "normal"


def create_face_profile(
    label: str,
    descriptor: list[float],
    role: str = "visitor",
    resident_id: int | None = None,
    photo_data: str = "",
    phone: str = "",
    notes: str = "",
    visitor_status: str = "normal",
    db_path: Path | None = None,
) -> dict[str, Any]:
    clean_label = (label or "").strip()
    if not clean_label:
        raise ValueError("Person name/label is required.")
    clean_role = role if role in {"resident", "visitor"} else "visitor"
    vec = _normalize_descriptor(descriptor)
    clean_photo = _sanitize_photo_data(photo_data)
    clean_phone = sanitize_phone(phone) if phone else ""
    clean_notes = (notes or "").strip()[:2000]
    clean_status = normalize_visitor_status(visitor_status)
    now = _utc_now()
    with get_connection(db_path) as db:
        row = db.insert_and_fetch(
            "face_profiles",
            [
                "label",
                "role",
                "resident_id",
                "phone",
                "notes",
                "visitor_status",
                "descriptor_json",
                "photo_data",
                "created_at",
            ],
            (
                clean_label,
                clean_role,
                resident_id,
                clean_phone,
                clean_notes,
                clean_status,
                json.dumps(vec),
                clean_photo,
                now,
            ),
        )
    row.pop("descriptor_json", None)
    return row


def get_face_profile(
    profile_id: int, include_descriptor: bool = False, db_path: Path | None = None
) -> dict[str, Any] | None:
    with get_connection(db_path) as db:
        row = db.fetchone("SELECT * FROM face_profiles WHERE id = ?", (profile_id,))
    if row and not include_descriptor:
        row.pop("descriptor_json", None)
    return row


def update_face_profile(
    profile_id: int, data: dict[str, Any], db_path: Path | None = None
) -> dict[str, Any] | None:
    existing = get_face_profile(profile_id, include_descriptor=True, db_path=db_path)
    if not existing:
        return None

    clean_label = (data.get("label", existing["label"]) or "").strip()
    if not clean_label:
        raise ValueError("Person name/label is required.")

    raw_role = data.get("role", existing["role"])
    clean_role = raw_role if raw_role in {"resident", "visitor"} else existing["role"]

    if "resident_id" in data:
        rid = data.get("resident_id")
        clean_rid = int(rid) if rid not in (None, "") else None
    else:
        clean_rid = existing.get("resident_id")

    if "phone" in data:
        clean_phone = sanitize_phone(data.get("phone") or "")
    else:
        clean_phone = existing.get("phone", "")

    if "notes" in data:
        clean_notes = (data.get("notes") or "").strip()[:2000]
    else:
        clean_notes = existing.get("notes", "")

    if "visitor_status" in data:
        clean_status = normalize_visitor_status(data.get("visitor_status"))
    else:
        clean_status = normalize_visitor_status(existing.get("visitor_status", "normal"))

    descriptor_json = existing["descriptor_json"]
    if data.get("descriptor") is not None:
        descriptor_json = json.dumps(_normalize_descriptor(data["descriptor"]))

    photo_data = existing.get("photo_data", "")
    if data.get("photo_data"):
        sanitized = _sanitize_photo_data(data["photo_data"])
        if sanitized:
            photo_data = sanitized

    with get_connection(db_path) as db:
        cur = db.execute(
            """
            UPDATE face_profiles
               SET label = ?,
                   role = ?,
                   resident_id = ?,
                   phone = ?,
                   notes = ?,
                   visitor_status = ?,
                   descriptor_json = ?,
                   photo_data = ?
             WHERE id = ?
            """,
            (
                clean_label,
                clean_role,
                clean_rid,
                clean_phone,
                clean_notes,
                clean_status,
                descriptor_json,
                photo_data,
                profile_id,
            ),
        )
        if db.is_pg:
            cur.close()
        db.commit()
        updated = db.fetchone("SELECT * FROM face_profiles WHERE id = ?", (profile_id,))
    if updated:
        updated.pop("descriptor_json", None)
    return updated


def set_face_visitor_status(
    profile_id: int, visitor_status: str, db_path: Path | None = None
) -> dict[str, Any] | None:
    clean_status = normalize_visitor_status(visitor_status)
    with get_connection(db_path) as db:
        cur = db.execute(
            "UPDATE face_profiles SET visitor_status = ? WHERE id = ?",
            (clean_status, profile_id),
        )
        updated = cur.rowcount
        if db.is_pg:
            cur.close()
        db.commit()
        if updated == 0:
            return None
        row = db.fetchone("SELECT * FROM face_profiles WHERE id = ?", (profile_id,))
    if row:
        row.pop("descriptor_json", None)
    return row


def update_face_notes(
    profile_id: int, notes: str, db_path: Path | None = None
) -> dict[str, Any] | None:
    clean_notes = (notes or "").strip()[:2000]
    with get_connection(db_path) as db:
        cur = db.execute(
            "UPDATE face_profiles SET notes = ? WHERE id = ?",
            (clean_notes, profile_id),
        )
        updated = cur.rowcount
        if db.is_pg:
            cur.close()
        db.commit()
        if updated == 0:
            return None
        row = db.fetchone("SELECT * FROM face_profiles WHERE id = ?", (profile_id,))
    if row:
        row.pop("descriptor_json", None)
    return row


def list_face_profiles(
    include_descriptors: bool = False, db_path: Path | None = None
) -> list[dict[str, Any]]:
    with get_connection(db_path) as db:
        rows = db.fetchall("SELECT * FROM face_profiles ORDER BY role ASC, id DESC")
    if not include_descriptors:
        for r in rows:
            r.pop("descriptor_json", None)
    return rows


def delete_face_profile(profile_id: int, db_path: Path | None = None) -> bool:
    with get_connection(db_path) as db:
        cur = db.execute("DELETE FROM face_profiles WHERE id = ?", (profile_id,))
        deleted = cur.rowcount > 0
        if db.is_pg:
            cur.close()
        db.commit()
        return deleted


MAX_ATTACHMENT_BYTES = 15 * 1024 * 1024  # 15 MB per file


def _sanitize_filename(raw: str) -> str:
    base = Path(str(raw or "evidence")).name.strip()
    clean = re.sub(r"[^A-Za-z0-9._\-\s()]", "_", base)[:140].strip(" .")
    return clean or "evidence_file"


def create_face_attachment(
    face_profile_id: int,
    filename: str,
    mime_type: str,
    raw_bytes: bytes,
    note: str = "",
    db_path: Path | None = None,
) -> dict[str, Any]:
    if not raw_bytes:
        raise ValueError("Uploaded file is empty.")
    if len(raw_bytes) > MAX_ATTACHMENT_BYTES:
        raise ValueError("File exceeds maximum size of 15 MB.")
    prof = get_face_profile(face_profile_id, include_descriptor=False, db_path=db_path)
    if not prof:
        raise ValueError("Visitor/face profile not found.")
    clean_name = _sanitize_filename(filename)
    clean_mime = (mime_type or "application/octet-stream").strip()[:120]
    clean_note = (note or "").strip()[:500]
    encoded = base64.b64encode(raw_bytes).decode("ascii")
    now = _utc_now()
    with get_connection(db_path) as db:
        row = db.insert_and_fetch(
            "face_attachments",
            [
                "face_profile_id",
                "filename",
                "mime_type",
                "size_bytes",
                "file_b64",
                "note",
                "created_at",
            ],
            (
                int(face_profile_id),
                clean_name,
                clean_mime,
                len(raw_bytes),
                encoded,
                clean_note,
                now,
            ),
        )
    row.pop("file_b64", None)
    return row


def list_face_attachments(
    face_profile_id: int | None = None, db_path: Path | None = None
) -> list[dict[str, Any]]:
    with get_connection(db_path) as db:
        if face_profile_id is not None:
            return db.fetchall(
                """
                SELECT id, face_profile_id, filename, mime_type, size_bytes, note, created_at
                  FROM face_attachments
                 WHERE face_profile_id = ?
                 ORDER BY id DESC
                """,
                (int(face_profile_id),),
            )
        return db.fetchall(
            """
            SELECT id, face_profile_id, filename, mime_type, size_bytes, note, created_at
              FROM face_attachments
             ORDER BY id DESC
            """
        )


def get_face_attachment_bytes(
    attachment_id: int, db_path: Path | None = None
) -> tuple[dict[str, Any], bytes] | None:
    with get_connection(db_path) as db:
        row = db.fetchone("SELECT * FROM face_attachments WHERE id = ?", (int(attachment_id),))
    if not row:
        return None
    raw_b64 = row.pop("file_b64", "")
    try:
        raw = base64.b64decode(raw_b64)
    except Exception:
        return None
    return row, raw


def delete_face_attachment(attachment_id: int, db_path: Path | None = None) -> bool:
    with get_connection(db_path) as db:
        cur = db.execute("DELETE FROM face_attachments WHERE id = ?", (int(attachment_id),))
        deleted = cur.rowcount > 0
        if db.is_pg:
            cur.close()
        db.commit()
        return deleted


def match_face_descriptor(
    descriptor: list[float],
    claimed_name: str = "",
    threshold: float = 0.42,
    db_path: Path | None = None,
) -> dict[str, Any]:
    """Compare a 128-D face embedding against all saved faces in Postgres/SQLite.

    Also checks whether `claimed_name` already exists in the face database with a
    DIFFERENT face (catching the 'two different Pedros' scenario!).
    """
    vec = _normalize_descriptor(descriptor)
    profiles = list_face_profiles(include_descriptors=True, db_path=db_path)

    best_profile: dict[str, Any] | None = None
    best_dist = 99.0

    claim_norm = (claimed_name or "").strip().lower()
    same_name_profiles: list[tuple[float, dict[str, Any]]] = []

    for prof in profiles:
        try:
            saved_vec = json.loads(prof.get("descriptor_json") or "[]")
        except Exception:
            continue
        dist = _euclidean_distance(vec, saved_vec)
        if dist < best_dist:
            best_dist = dist
            best_profile = prof

        if claim_norm:
            prof_name = (prof.get("label") or "").strip().lower()
            if prof_name and (
                prof_name == claim_norm
                or claim_norm in prof_name.split()
                or prof_name in claim_norm.split()
            ):
                same_name_profiles.append((dist, prof))

    matched = best_profile is not None and best_dist <= threshold
    confidence = max(0, min(99, round((1.0 - best_dist / 1.15) * 100))) if best_profile else 0

    # Detect if someone claims a name already on file, yet NONE of the stored faces for that name match!
    name_mismatch = False
    mismatch_label = ""
    if same_name_profiles and not any(d <= threshold for d, _ in same_name_profiles):
        name_mismatch = True
        mismatch_label = same_name_profiles[0][1].get("label", "")

    clean_best = None
    if matched and best_profile:
        clean_best = {
            "id": best_profile["id"],
            "label": best_profile["label"],
            "role": best_profile["role"],
            "resident_id": best_profile.get("resident_id"),
            "visitor_status": normalize_visitor_status(best_profile.get("visitor_status", "normal")),
        }

    return {
        "matched": matched,
        "profile": clean_best,
        "distance": round(best_dist, 4) if best_profile else None,
        "confidence": confidence,
        "name_mismatch": name_mismatch,
        "mismatch_label": mismatch_label,
        "total_profiles": len(profiles),
    }


# ===================== GATE CAMERAS & LICENSE PLATE RECOGNITION (LPR) =====================

def normalize_plate(raw: str) -> str:
    return re.sub(r"[^A-Z0-9]", "", (raw or "").strip().upper())[:16]


def list_cameras(db_path: Path | None = None) -> list[dict[str, Any]]:
    with get_connection(db_path) as db:
        return db.fetchall("SELECT * FROM gate_cameras ORDER BY id ASC")


def get_camera(camera_id: int, db_path: Path | None = None) -> dict[str, Any] | None:
    with get_connection(db_path) as db:
        return db.fetchone("SELECT * FROM gate_cameras WHERE id = ?", (int(camera_id),))


def create_camera(data: dict[str, Any], db_path: Path | None = None) -> dict[str, Any]:
    name = (data.get("name") or "").strip()
    if not name:
        raise ValueError("Camera name is required.")
    role = (data.get("role") or "lpr").strip().lower()
    if role not in {"lpr", "face"}:
        role = "lpr"
    source_type = (data.get("source_type") or "ip").strip().lower()
    if source_type not in {"ip", "browser"}:
        source_type = "ip"
    now = _utc_now()
    with get_connection(db_path) as db:
        return db.insert_and_fetch(
            "gate_cameras",
            [
                "name",
                "role",
                "source_type",
                "stream_url",
                "username",
                "password",
                "location",
                "enabled",
                "auto_open",
                "created_at",
            ],
            (
                name[:100],
                role,
                source_type,
                (data.get("stream_url") or "").strip()[:500],
                (data.get("username") or "").strip()[:100],
                (data.get("password") or "").strip()[:120],
                (data.get("location") or "Main Entrance Gate").strip()[:120],
                1 if bool(data.get("enabled", True)) else 0,
                1 if bool(data.get("auto_open", True)) else 0,
                now,
            ),
        )


def update_camera(
    camera_id: int, data: dict[str, Any], db_path: Path | None = None
) -> dict[str, Any] | None:
    existing = get_camera(camera_id, db_path)
    if not existing:
        return None
    name = (data.get("name", existing["name"]) or "").strip() or existing["name"]
    role = (data.get("role", existing["role"]) or existing["role"]).strip().lower()
    if role not in {"lpr", "face"}:
        role = existing["role"]
    source_type = (data.get("source_type", existing["source_type"]) or existing["source_type"]).strip().lower()
    if source_type not in {"ip", "browser"}:
        source_type = existing["source_type"]
    stream_url = (data.get("stream_url", existing.get("stream_url", "")) or "").strip()[:500]
    username = (data.get("username", existing.get("username", "")) or "").strip()[:100]
    password = (data.get("password", existing.get("password", "")) or "").strip()[:120]
    location = (data.get("location", existing.get("location", "")) or "").strip()[:120]
    enabled = 1 if bool(data.get("enabled", existing.get("enabled", 1))) else 0
    auto_open = 1 if bool(data.get("auto_open", existing.get("auto_open", 1))) else 0
    last_capture_at = str(data.get("last_capture_at", existing.get("last_capture_at", "")) or "")
    last_result = str(data.get("last_result", existing.get("last_result", "")) or "")[:200]
    with get_connection(db_path) as db:
        cur = db.execute(
            """
            UPDATE gate_cameras
               SET name = ?,
                   role = ?,
                   source_type = ?,
                   stream_url = ?,
                   username = ?,
                   password = ?,
                   location = ?,
                   enabled = ?,
                   auto_open = ?,
                   last_capture_at = ?,
                   last_result = ?
             WHERE id = ?
            """,
            (
                name[:100],
                role,
                source_type,
                stream_url,
                username,
                password,
                location,
                enabled,
                auto_open,
                last_capture_at,
                last_result,
                int(camera_id),
            ),
        )
        if db.is_pg:
            cur.close()
        db.commit()
        return db.fetchone("SELECT * FROM gate_cameras WHERE id = ?", (int(camera_id),))


def delete_camera(camera_id: int, db_path: Path | None = None) -> bool:
    with get_connection(db_path) as db:
        cur = db.execute("DELETE FROM gate_cameras WHERE id = ?", (int(camera_id),))
        deleted = cur.rowcount > 0
        if db.is_pg:
            cur.close()
        db.commit()
        return deleted


def list_plate_records(db_path: Path | None = None) -> list[dict[str, Any]]:
    with get_connection(db_path) as db:
        return db.fetchall("SELECT * FROM plate_records ORDER BY id DESC")


def create_plate_record(data: dict[str, Any], db_path: Path | None = None) -> dict[str, Any]:
    plate = normalize_plate(data.get("plate_number") or "")
    if len(plate) < 2:
        raise ValueError("Valid license plate number is required (e.g. ABC123).")
    role = (data.get("role") or "resident").strip().lower()
    if role not in {"resident", "visitor", "watchlist", "blocked"}:
        role = "resident"
    rid = data.get("resident_id")
    clean_rid = int(rid) if rid not in (None, "") else None
    now = _utc_now()
    with get_connection(db_path) as db:
        return db.insert_and_fetch(
            "plate_records",
            ["plate_number", "owner_name", "resident_id", "role", "vehicle_desc", "notes", "created_at"],
            (
                plate,
                (data.get("owner_name") or "").strip()[:120],
                clean_rid,
                role,
                (data.get("vehicle_desc") or "").strip()[:120],
                (data.get("notes") or "").strip()[:500],
                now,
            ),
        )


def delete_plate_record(record_id: int, db_path: Path | None = None) -> bool:
    with get_connection(db_path) as db:
        cur = db.execute("DELETE FROM plate_records WHERE id = ?", (int(record_id),))
        deleted = cur.rowcount > 0
        if db.is_pg:
            cur.close()
        db.commit()
        return deleted


def match_plate_number(raw_plate: str, db_path: Path | None = None) -> dict[str, Any] | None:
    norm = normalize_plate(raw_plate)
    if not norm:
        return None
    with get_connection(db_path) as db:
        return db.fetchone(
            "SELECT * FROM plate_records WHERE plate_number = ? ORDER BY id DESC LIMIT 1",
            (norm,),
        )


def create_plate_log(data: dict[str, Any], db_path: Path | None = None) -> dict[str, Any]:
    now = _utc_now()
    with get_connection(db_path) as db:
        return db.insert_and_fetch(
            "plate_logs",
            [
                "camera_id",
                "plate_number",
                "match_status",
                "owner_name",
                "gate_opened",
                "photo_data",
                "full_photo_data",
                "created_at",
            ],
            (
                data.get("camera_id"),
                normalize_plate(data.get("plate_number") or "") or (data.get("plate_number") or "").strip()[:16],
                (data.get("match_status") or "unknown").strip(),
                (data.get("owner_name") or "").strip()[:120],
                1 if bool(data.get("gate_opened")) else 0,
                _sanitize_photo_data(data.get("photo_data")),
                _sanitize_photo_data(data.get("full_photo_data")),
                now,
            ),
        )


def list_plate_logs(limit: int = 40, db_path: Path | None = None) -> list[dict[str, Any]]:
    with get_connection(db_path) as db:
        return db.fetchall("SELECT * FROM plate_logs ORDER BY id DESC LIMIT ?", (int(limit),))


def delete_plate_log(log_id: int, db_path: Path | None = None) -> bool:
    with get_connection(db_path) as db:
        cur = db.execute("DELETE FROM plate_logs WHERE id = ?", (int(log_id),))
        deleted = cur.rowcount > 0
        if db.is_pg:
            cur.close()
        db.commit()
        return deleted


def create_face_capture(data: dict[str, Any], db_path: Path | None = None) -> dict[str, Any]:
    now = _utc_now()
    with get_connection(db_path) as db:
        return db.insert_and_fetch(
            "face_captures",
            [
                "camera_id",
                "person_name",
                "match_status",
                "confidence",
                "photo_data",
                "created_at",
            ],
            (
                data.get("camera_id"),
                (data.get("person_name") or "Desconocido").strip()[:120] or "Desconocido",
                (data.get("match_status") or "unknown").strip()[:40] or "unknown",
                int(data.get("confidence") or 0),
                _sanitize_photo_data(data.get("photo_data")),
                now,
            ),
        )


def list_face_captures(limit: int = 40, db_path: Path | None = None) -> list[dict[str, Any]]:
    with get_connection(db_path) as db:
        return db.fetchall("SELECT * FROM face_captures ORDER BY id DESC LIMIT ?", (int(limit),))


def delete_face_capture(capture_id: int, db_path: Path | None = None) -> bool:
    with get_connection(db_path) as db:
        cur = db.execute("DELETE FROM face_captures WHERE id = ?", (int(capture_id),))
        deleted = cur.rowcount > 0
        if db.is_pg:
            cur.close()
        db.commit()
        return deleted


# ================= STAFF ACCOUNTS & ROLE-BASED AUTH =================

VALID_USER_ROLES = {"admin", "employee"}
VALID_USER_STATUSES = {"active", "pending", "disabled"}


def normalize_username(raw: str) -> str:
    cleaned = re.sub(r"[^a-z0-9._-]", "", (raw or "").strip().lower())
    return cleaned[:40]


def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120000).hex()
    return f"pbkdf2_sha256$120000${salt}${dk}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        scheme, iters_s, salt, dk_hex = stored_hash.split("$", 3)
        if scheme != "pbkdf2_sha256":
            return False
        dk = hashlib.pbkdf2_hmac(
            "sha256", password.encode("utf-8"), salt.encode("utf-8"), int(iters_s)
        ).hex()
        return hmac.compare_digest(dk, dk_hex)
    except Exception:
        return False


def _public_user(row: dict[str, Any] | None) -> dict[str, Any] | None:
    if not row:
        return None
    return {
        "id": row["id"],
        "username": row["username"],
        "full_name": row.get("full_name", ""),
        "role": row.get("role", "employee"),
        "status": row.get("status", "active"),
        "created_at": row.get("created_at", ""),
        "last_login_at": row.get("last_login_at", ""),
    }


def get_setting(key: str, default: str = "", db_path: Path | None = None) -> str:
    with get_connection(db_path) as db:
        val = db.fetchval("SELECT value FROM app_settings WHERE key = ?", (key,))
        return default if val is None else str(val)


def set_setting(key: str, value: str, db_path: Path | None = None) -> None:
    with get_connection(db_path) as db:
        existing = db.fetchval("SELECT key FROM app_settings WHERE key = ?", (key,))
        if existing is not None:
            cur = db.execute("UPDATE app_settings SET value = ? WHERE key = ?", (str(value), key))
        else:
            cur = db.execute("INSERT INTO app_settings (key, value) VALUES (?, ?)", (key, str(value)))
        if db.is_pg:
            cur.close()
        db.commit()


def list_users(db_path: Path | None = None) -> list[dict[str, Any]]:
    with get_connection(db_path) as db:
        rows = db.fetchall(
            "SELECT id, username, full_name, role, status, created_at, last_login_at "
            "FROM staff_users ORDER BY CASE WHEN role = 'admin' THEN 0 ELSE 1 END, id ASC"
        )
        return [_public_user(r) for r in rows if r]  # type: ignore[misc]


def get_user(user_id: int, db_path: Path | None = None) -> dict[str, Any] | None:
    with get_connection(db_path) as db:
        row = db.fetchone("SELECT * FROM staff_users WHERE id = ?", (int(user_id),))
        return _public_user(row)


def create_user(
    username: str,
    password: str,
    full_name: str = "",
    role: str = "employee",
    status: str = "active",
    db_path: Path | None = None,
) -> dict[str, Any]:
    uname = normalize_username(username)
    if len(uname) < 3:
        raise ValueError("Username must be at least 3 characters (letters, numbers, ., _, -).")
    pwd = (password or "").strip()
    if len(pwd) < 6:
        raise ValueError("Password must be at least 6 characters.")
    clean_role = role if role in VALID_USER_ROLES else "employee"
    clean_status = status if status in VALID_USER_STATUSES else "active"
    now = _utc_now()
    with get_connection(db_path) as db:
        exists = db.fetchone("SELECT id FROM staff_users WHERE username = ?", (uname,))
        if exists:
            raise ValueError(f"Username '{uname}' is already taken.")
        row = db.insert_and_fetch(
            "staff_users",
            ["username", "full_name", "password_hash", "role", "status", "created_at", "last_login_at"],
            (uname, (full_name or uname).strip()[:120], hash_password(pwd), clean_role, clean_status, now, ""),
        )
        return _public_user(row) or {}


def authenticate_user(
    username: str, password: str, db_path: Path | None = None
) -> tuple[dict[str, Any] | None, str]:
    uname = normalize_username(username)
    if not uname or not password:
        return None, "Please enter your username and password."
    with get_connection(db_path) as db:
        row = db.fetchone("SELECT * FROM staff_users WHERE username = ?", (uname,))
        if not row or not verify_password(password, row.get("password_hash", "")):
            return None, "Invalid username or password."
        st = (row.get("status") or "active").lower()
        if st == "pending":
            return None, "Your employee account is awaiting Administrator approval."
        if st != "active":
            return None, "This account has been disabled by an Administrator."
        now = _utc_now()
        cur = db.execute("UPDATE staff_users SET last_login_at = ? WHERE id = ?", (now, int(row["id"])))
        if db.is_pg:
            cur.close()
        db.commit()
        row["last_login_at"] = now
        return _public_user(row), ""


def update_user(user_id: int, data: dict[str, Any], db_path: Path | None = None) -> dict[str, Any] | None:
    with get_connection(db_path) as db:
        existing = db.fetchone("SELECT * FROM staff_users WHERE id = ?", (int(user_id),))
        if not existing:
            return None
        new_username = existing["username"]
        if "username" in data and str(data["username"]).strip():
            cand = normalize_username(str(data["username"]))
            if len(cand) < 3:
                raise ValueError("Username must be at least 3 characters.")
            if cand != existing["username"]:
                clash = db.fetchone("SELECT id FROM staff_users WHERE username = ?", (cand,))
                if clash:
                    raise ValueError(f"Username '{cand}' is already taken.")
                new_username = cand
        new_full_name = (
            str(data["full_name"]).strip()[:120]
            if "full_name" in data and data["full_name"] is not None
            else existing.get("full_name", "")
        )
        new_role = existing.get("role", "employee")
        if "role" in data and str(data["role"]).strip().lower() in VALID_USER_ROLES:
            new_role = str(data["role"]).strip().lower()
        new_status = existing.get("status", "active")
        if "status" in data and str(data["status"]).strip().lower() in VALID_USER_STATUSES:
            new_status = str(data["status"]).strip().lower()
        # Prevent demoting or disabling the last active admin
        if existing.get("role") == "admin" and (new_role != "admin" or new_status != "active"):
            other_admins = db.fetchval(
                "SELECT COUNT(*) FROM staff_users WHERE role = 'admin' AND status = 'active' AND id != ?",
                (int(user_id),),
            ) or 0
            if int(other_admins) == 0:
                raise ValueError("Cannot disable or demote the last active Administrator.")
        new_hash = existing["password_hash"]
        if data.get("password"):
            pwd = str(data["password"]).strip()
            if len(pwd) < 6:
                raise ValueError("Password must be at least 6 characters.")
            new_hash = hash_password(pwd)
        cur = db.execute(
            "UPDATE staff_users SET username = ?, full_name = ?, password_hash = ?, role = ?, status = ? WHERE id = ?",
            (new_username, new_full_name, new_hash, new_role, new_status, int(user_id)),
        )
        if db.is_pg:
            cur.close()
        if new_status != "active":
            cur2 = db.execute("DELETE FROM user_sessions WHERE user_id = ?", (int(user_id),))
            if db.is_pg:
                cur2.close()
        db.commit()
        updated = db.fetchone("SELECT * FROM staff_users WHERE id = ?", (int(user_id),))
        return _public_user(updated)


def delete_user(user_id: int, db_path: Path | None = None) -> bool:
    with get_connection(db_path) as db:
        existing = db.fetchone("SELECT * FROM staff_users WHERE id = ?", (int(user_id),))
        if not existing:
            return False
        if existing.get("role") == "admin":
            other_admins = db.fetchval(
                "SELECT COUNT(*) FROM staff_users WHERE role = 'admin' AND status = 'active' AND id != ?",
                (int(user_id),),
            ) or 0
            if int(other_admins) == 0:
                raise ValueError("Cannot delete the last active Administrator.")
        cur = db.execute("DELETE FROM staff_users WHERE id = ?", (int(user_id),))
        deleted = cur.rowcount > 0
        if db.is_pg:
            cur.close()
        db.commit()
        return deleted


def create_session(user_id: int, days: int = 30, db_path: Path | None = None) -> str:
    token = secrets.token_urlsafe(32)
    now_dt = datetime.now(timezone.utc)
    now = now_dt.isoformat(timespec="seconds")
    expires = (now_dt + timedelta(days=days)).isoformat(timespec="seconds")
    with get_connection(db_path) as db:
        cur = db.execute(
            "INSERT INTO user_sessions (token, user_id, created_at, expires_at) VALUES (?, ?, ?, ?)",
            (token, int(user_id), now, expires),
        )
        if db.is_pg:
            cur.close()
        db.commit()
    return token


def get_session_user(token: str, db_path: Path | None = None) -> dict[str, Any] | None:
    if not token:
        return None
    now = _utc_now()
    with get_connection(db_path) as db:
        row = db.fetchone(
            "SELECT u.*, s.expires_at FROM user_sessions s "
            "JOIN staff_users u ON u.id = s.user_id "
            "WHERE s.token = ?",
            (token,),
        )
        if not row:
            return None
        if (row.get("expires_at") or "") < now or (row.get("status") or "") != "active":
            cur = db.execute("DELETE FROM user_sessions WHERE token = ?", (token,))
            if db.is_pg:
                cur.close()
            db.commit()
            return None
        return _public_user(row)


def delete_session(token: str, db_path: Path | None = None) -> None:
    if not token:
        return
    with get_connection(db_path) as db:
        cur = db.execute("DELETE FROM user_sessions WHERE token = ?", (token,))
        if db.is_pg:
            cur.close()
        db.commit()

