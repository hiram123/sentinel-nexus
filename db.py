"""Dual-backend storage layer for Sentinel Nexus (PostgreSQL via DATABASE_URL, or local SQLite)."""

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
        ]
        for stmt in statements:
            cur = db.execute(stmt)
            if db.is_pg:
                cur.close()
        db.commit()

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


def list_residents(search: str = "", db_path: Path | None = None) -> list[dict[str, Any]]:
    query = search.strip().lower()
    with get_connection(db_path) as db:
        if query:
            like = f"%{query}%"
            return db.fetchall(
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

    if not first_name:
        raise ValueError("First name is required.")
    if len(phone) < 10:
        raise ValueError("WhatsApp phone number must include country code and digits (e.g. 17875551234).")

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
                "created_at",
                "updated_at",
            ],
            (first_name, last_name, address, apartment, phone, email, notes, now, now),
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

    if not first_name:
        raise ValueError("First name is required.")
    if len(phone) < 10:
        raise ValueError("WhatsApp phone number must include country code and digits (e.g. 17875551234).")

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
                   updated_at = ?
             WHERE id = ?
            """,
            (first_name, last_name, address, apartment, phone, email, notes, now, resident_id),
        )
        if db.is_pg:
            cur.close()
        db.commit()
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
