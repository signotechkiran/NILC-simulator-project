"""SQLite persistence and demo authentication for the Phase 1 digital twin."""

from __future__ import annotations

import hashlib
import hmac
import json
import re
import secrets
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


PASSWORD_ITERATIONS = 240_000
DEMO_STATION = "STN-DEMO-01"
DEMO_GATE = "LC-SIM-001"


def timestamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def hash_password(password: str, salt: bytes | None = None) -> tuple[str, str]:
    if len(password) < 8:
        raise ValueError("Password must be at least 8 characters")
    salt = salt or secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, PASSWORD_ITERATIONS)
    return salt.hex(), digest.hex()


class AppStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=5)
        db.row_factory = sqlite3.Row
        return db

    def _initialize(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS stations (
                    station_id TEXT PRIMARY KEY, name TEXT NOT NULL, zone TEXT NOT NULL,
                    place TEXT NOT NULL, adjacent_a TEXT NOT NULL, adjacent_b TEXT NOT NULL,
                    timezone TEXT NOT NULL, max_gates INTEGER NOT NULL DEFAULT 1,
                    sm_device_enabled INTEGER NOT NULL DEFAULT 1
                );
                CREATE TABLE IF NOT EXISTS users (
                    username TEXT PRIMARY KEY, display_name TEXT NOT NULL,
                    role TEXT NOT NULL, station_id TEXT, gate_id TEXT,
                    password_salt TEXT NOT NULL, password_hash TEXT NOT NULL,
                    active INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL,
                    employee_id TEXT NOT NULL DEFAULT ''
                );
                CREATE TABLE IF NOT EXISTS gates (
                    gate_id TEXT PRIMARY KEY, station_id TEXT NOT NULL,
                    gate_number TEXT NOT NULL, gate_name TEXT NOT NULL,
                    chainage TEXT NOT NULL, kilometer TEXT NOT NULL,
                    gateman_username TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL, gateman_device_enabled INTEGER NOT NULL DEFAULT 1
                );
                CREATE TABLE IF NOT EXISTS gate_runtime (
                    gate_id TEXT PRIMARY KEY, train_number TEXT NOT NULL DEFAULT '',
                    train_name TEXT NOT NULL DEFAULT '', updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS messages (
                    message_id TEXT PRIMARY KEY, gate_id TEXT NOT NULL,
                    sender_username TEXT NOT NULL, sender_name TEXT NOT NULL,
                    sender_role TEXT NOT NULL, recipient_role TEXT NOT NULL,
                    kind TEXT NOT NULL, message TEXT NOT NULL, pulse_id TEXT NOT NULL,
                    created_at TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'PENDING',
                    acknowledged_at TEXT, acknowledged_by TEXT
                );
                CREATE TABLE IF NOT EXISTS app_settings (
                    setting_key TEXT PRIMARY KEY, setting_value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS gate_gatemen (
                    gate_id TEXT NOT NULL, username TEXT NOT NULL,
                    PRIMARY KEY (gate_id, username)
                );
                CREATE TABLE IF NOT EXISTS device_heartbeats (
                    endpoint_id TEXT PRIMARY KEY, role TEXT NOT NULL, station_id TEXT NOT NULL,
                    gate_id TEXT, username TEXT NOT NULL, last_pulse_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS device_preferences (
                    username TEXT PRIMARY KEY, role TEXT NOT NULL, station_id TEXT NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1
                );
                """
            )
            self._ensure_column(db, "stations", "sm_device_enabled", "INTEGER NOT NULL DEFAULT 1")
            self._ensure_column(db, "users", "employee_id", "TEXT NOT NULL DEFAULT ''")
            self._ensure_column(db, "gates", "gateman_device_enabled", "INTEGER NOT NULL DEFAULT 1")
            db.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_users_employee_id ON users(employee_id) WHERE employee_id<>''")
            if db.execute("SELECT 1 FROM stations LIMIT 1").fetchone() is None:
                db.execute(
                    "INSERT INTO stations (station_id,name,zone,place,adjacent_a,adjacent_b,timezone,max_gates) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (DEMO_STATION, "Demo Station", "Not configured", "Not configured", "Not configured", "Not configured", "Asia/Kolkata", 3),
                )
            if db.execute("SELECT 1 FROM users WHERE role='admin' LIMIT 1").fetchone() is None:
                self._insert_user(db, "admin", "Twin Administrator", "admin", None, None, "admin123", "DEMO-ADM-001")
            if db.execute("SELECT 1 FROM users WHERE role='station_master' LIMIT 1").fetchone() is None:
                self._insert_user(db, "sm1", "Demo Station Master", "station_master", DEMO_STATION, None, "sm123456", "DEMO-SM-001")
            if db.execute("SELECT 1 FROM gates WHERE gate_id=?", (DEMO_GATE,)).fetchone() is None:
                db.execute(
                    "INSERT INTO gates (gate_id,station_id,gate_number,gate_name,chainage,kilometer,gateman_username,active,created_at) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)",
                    (DEMO_GATE, DEMO_STATION, "LC-001", "NILC Demo Crossing", "Not configured", "Not configured", "gate1", timestamp()),
                )
                db.execute("INSERT OR IGNORE INTO gate_runtime (gate_id, updated_at) VALUES (?, ?)", (DEMO_GATE, timestamp()))
            if db.execute("SELECT 1 FROM users WHERE username='gate1'").fetchone() is None:
                self._insert_user(db, "gate1", "Demo Gateman", "gateman", DEMO_STATION, DEMO_GATE, "gate12345", "DEMO-GT-001")
            db.execute("UPDATE users SET employee_id='DEMO-EMP-' || upper(username) WHERE role IN ('station_master','gateman') AND employee_id='' ")
            if db.execute("SELECT 1 FROM stations WHERE station_id=?", (DEMO_STATION,)).fetchone():
                db.execute("UPDATE users SET station_id=?, gate_id=NULL WHERE username='sm1' AND role='station_master'", (DEMO_STATION,))
                db.execute("UPDATE users SET station_id=?, gate_id=? WHERE username='gate1' AND role='gateman'", (DEMO_STATION, DEMO_GATE))
                db.execute("UPDATE gates SET station_id=?, gateman_username='gate1' WHERE gate_id=?", (DEMO_STATION, DEMO_GATE))
                # Only seed the demo Gateman relationship when that account already belongs to this station.
                if db.execute("SELECT 1 FROM users WHERE username='gate1' AND role='gateman' AND station_id=?", (DEMO_STATION,)).fetchone():
                    db.execute("INSERT OR IGNORE INTO gate_gatemen (gate_id,username) VALUES (?,?)", (DEMO_GATE,"gate1"))
            db.execute("INSERT OR IGNORE INTO gate_gatemen (gate_id,username) SELECT g.gate_id,g.gateman_username FROM gates g JOIN users u ON u.username=g.gateman_username AND u.station_id=g.station_id WHERE u.role='gateman' AND g.gateman_username<>''")
            db.execute("INSERT OR IGNORE INTO app_settings VALUES ('features', ?)", (json.dumps(["Gate indication", "Incident history", "Pulse messaging"]),))

    @staticmethod
    def _ensure_column(db: sqlite3.Connection, table: str, column: str, definition: str) -> None:
        columns = {row["name"] for row in db.execute(f"PRAGMA table_info({table})").fetchall()}
        if column not in columns:
            db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")

    @staticmethod
    def _insert_user(db: sqlite3.Connection, username: str, display_name: str, role: str,
                     station_id: str | None, gate_id: str | None, password: str,
                     employee_id: str = "") -> None:
        salt, digest = hash_password(password)
        db.execute(
            "INSERT INTO users (username,display_name,role,station_id,gate_id,password_salt,password_hash,active,created_at,employee_id) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?)",
            (username, display_name, role, station_id, gate_id, salt, digest, timestamp(), employee_id),
        )

    @staticmethod
    def _user(row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        return {key: row[key] for key in ("username", "display_name", "employee_id", "role", "station_id", "gate_id", "active", "created_at")}

    @staticmethod
    def _station(row: sqlite3.Row | None) -> dict[str, Any] | None:
        return dict(row) if row is not None else None

    @staticmethod
    def _gate(row: sqlite3.Row | None) -> dict[str, Any] | None:
        return dict(row) if row is not None else None

    def authenticate(self, username: str, password: str) -> dict[str, Any] | None:
        with self._connect() as db:
            row = db.execute("SELECT * FROM users WHERE username=? AND active=1", (username,)).fetchone()
        if row is None:
            return None
        calculated = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(row["password_salt"]), PASSWORD_ITERATIONS).hex()
        if not hmac.compare_digest(calculated, row["password_hash"]):
            return None
        return self._user(row)

    def user(self, username: str) -> dict[str, Any] | None:
        with self._connect() as db:
            return self._user(db.execute("SELECT * FROM users WHERE username=?", (username,)).fetchone())

    def users(self, role: str | None = None) -> list[dict[str, Any]]:
        with self._connect() as db:
            if role:
                rows = db.execute("SELECT * FROM users WHERE role=? ORDER BY display_name", (role,)).fetchall()
            else:
                rows = db.execute("SELECT * FROM users ORDER BY role, display_name").fetchall()
        return [self._user(row) for row in rows if self._user(row) is not None]

    def stations(self) -> list[dict[str, Any]]:
        with self._connect() as db:
            return [dict(row) for row in db.execute("SELECT * FROM stations ORDER BY name").fetchall()]

    def station(self, station_id: str) -> dict[str, Any] | None:
        with self._connect() as db:
            return self._station(db.execute("SELECT * FROM stations WHERE station_id=?", (station_id,)).fetchone())

    def gates(self, station_id: str | None = None, active_only: bool = True) -> list[dict[str, Any]]:
        clauses, params = [], []
        if station_id:
            clauses.append("station_id=?")
            params.append(station_id)
        if active_only:
            clauses.append("active=1")
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        with self._connect() as db:
            gates = [dict(row) for row in db.execute("SELECT * FROM gates" + where + " ORDER BY gate_number", params).fetchall()]
        for gate in gates:
            gate["gatemen"] = self.gatemen_for_gate(gate["gate_id"])
        return gates

    def gate(self, gate_id: str) -> dict[str, Any] | None:
        with self._connect() as db:
            gate = self._gate(db.execute("SELECT * FROM gates WHERE gate_id=?", (gate_id,)).fetchone())
        if gate:
            gate["gatemen"] = self.gatemen_for_gate(gate_id)
        return gate

    def gatemen_for_gate(self, gate_id: str) -> list[dict[str, Any]]:
        with self._connect() as db:
            rows = db.execute("SELECT u.* FROM users u JOIN gate_gatemen gg ON gg.username=u.username WHERE gg.gate_id=? AND u.role='gateman' AND u.active=1 ORDER BY u.display_name", (gate_id,)).fetchall()
            if not rows:
                legacy = db.execute("SELECT u.* FROM users u JOIN gates g ON g.gateman_username=u.username WHERE g.gate_id=? AND u.role='gateman' AND u.active=1", (gate_id,)).fetchall()
                rows = legacy
        return [self._user(row) for row in rows if self._user(row) is not None]

    def gatemen_for_station(self, station_id: str, active_only: bool = True) -> list[dict[str, Any]]:
        active_clause = " AND u.active=1" if active_only else ""
        with self._connect() as db:
            rows = db.execute(f"SELECT DISTINCT u.* FROM users u LEFT JOIN gates g ON g.gateman_username=u.username LEFT JOIN gate_gatemen gg ON gg.username=u.username WHERE u.role='gateman' AND (u.station_id=? OR g.station_id=? OR gg.gate_id IN (SELECT gate_id FROM gates WHERE station_id=?)){active_clause} ORDER BY u.display_name", (station_id,station_id,station_id)).fetchall()
        result = []
        for row in rows:
            user = self._user(row)
            user["gates"] = self.assigned_gate_ids(user["username"])
            result.append(user)
        return result

    def station_masters_for_station(self, station_id: str, active_only: bool = True) -> list[dict[str, Any]]:
        clause = " AND active=1" if active_only else ""
        with self._connect() as db:
            rows = db.execute(f"SELECT * FROM users WHERE role='station_master' AND station_id=?{clause} ORDER BY display_name", (station_id,)).fetchall()
        return [self._user(row) for row in rows if self._user(row) is not None]

    def assigned_gate_ids(self, username: str) -> list[str]:
        with self._connect() as db:
            rows = db.execute("SELECT gate_id FROM gate_gatemen WHERE username=? ORDER BY gate_id", (username,)).fetchall()
            if rows:
                return [row[0] for row in rows]
            row = db.execute("SELECT gate_id FROM users WHERE username=? AND role='gateman'", (username,)).fetchone()
        return [row[0]] if row and row[0] else []

    def save_station(self, payload: dict[str, Any]) -> dict[str, Any]:
        name = str(payload.get("name", "")).strip()
        if not name:
            raise ValueError("Station name is required")
        station_id = str(payload.get("station_id") or "").strip()
        max_gates = int(payload.get("max_gates", 1))
        if not 1 <= max_gates <= 100:
            raise ValueError("Configured gate count must be between 1 and 100")
        with self._connect() as db:
            if not station_id:
                index = db.execute("SELECT COUNT(*) AS total FROM stations").fetchone()["total"] + 1
                station_id = f"STN-{index:03d}"
            gate_count = db.execute("SELECT COUNT(*) AS total FROM gates WHERE station_id=? AND active=1", (station_id,)).fetchone()["total"]
            if gate_count > max_gates:
                raise ValueError(f"This station already has {gate_count} active gates; increase the configured limit first")
            values = (
                name, str(payload.get("zone", "Not configured")).strip() or "Not configured",
                str(payload.get("place", "Not configured")).strip() or "Not configured",
                str(payload.get("adjacent_a", "Not configured")).strip() or "Not configured",
                str(payload.get("adjacent_b", "Not configured")).strip() or "Not configured",
                str(payload.get("timezone", "Asia/Kolkata")).strip() or "Asia/Kolkata", max_gates,
            )
            db.execute(
                "INSERT INTO stations (station_id,name,zone,place,adjacent_a,adjacent_b,timezone,max_gates) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(station_id) DO UPDATE SET name=excluded.name, zone=excluded.zone, place=excluded.place, adjacent_a=excluded.adjacent_a, adjacent_b=excluded.adjacent_b, timezone=excluded.timezone, max_gates=excluded.max_gates",
                (station_id, *values),
            )
            row = db.execute("SELECT * FROM stations WHERE station_id=?", (station_id,)).fetchone()
        return dict(row)

    def save_station_master(self, payload: dict[str, Any]) -> dict[str, Any]:
        username = str(payload.get("username", "")).strip()
        display_name = str(payload.get("display_name", "")).strip()
        employee_id = str(payload.get("employee_id", "")).strip().upper()
        station_id = str(payload.get("station_id", "")).strip()
        password = str(payload.get("password", ""))
        if not re.fullmatch(r"[A-Za-z0-9._-]{3,32}", username):
            raise ValueError("Username must be 3–32 letters, numbers, dots, underscores, or hyphens")
        if not display_name or not employee_id:
            raise ValueError("Station Master name and employee ID are required")
        if not self.station(station_id):
            raise ValueError("Select a configured station")
        with self._connect() as db:
            old = db.execute("SELECT * FROM users WHERE username=?", (username,)).fetchone()
            if old and old["role"] != "station_master":
                raise ValueError("That username belongs to another role")
            duplicate = db.execute("SELECT username FROM users WHERE employee_id=? AND username<>?", (employee_id, username)).fetchone()
            if duplicate:
                raise ValueError("Employee ID is already assigned to another account")
            if old:
                db.execute("UPDATE users SET display_name=?, employee_id=?, station_id=?, active=1 WHERE username=?", (display_name, employee_id, station_id, username))
                if password:
                    salt, digest = hash_password(password)
                    db.execute("UPDATE users SET password_salt=?, password_hash=? WHERE username=?", (salt, digest, username))
            else:
                if not password:
                    raise ValueError("Set an initial password for the new account")
                self._insert_user(db, username, display_name, "station_master", station_id, None, password, employee_id)
            return self._user(db.execute("SELECT * FROM users WHERE username=?", (username,)).fetchone()) or {}

    def set_station_master_active(self, username: str, active: bool) -> None:
        with self._connect() as db:
            cursor = db.execute("UPDATE users SET active=? WHERE username=? AND role='station_master'", (int(active), username))
            if cursor.rowcount == 0:
                raise ValueError("Station Master account not found")

    def delete_station_master(self, username: str) -> None:
        with self._connect() as db:
            cursor = db.execute("DELETE FROM users WHERE username=? AND role='station_master'", (username,))
            if cursor.rowcount == 0:
                raise ValueError("Station Master account not found")

    def reset_station_master_password(self, username: str, password: str) -> None:
        salt, digest = hash_password(password)
        with self._connect() as db:
            cursor = db.execute("UPDATE users SET password_salt=?, password_hash=? WHERE username=? AND role='station_master'", (salt, digest, username))
            if cursor.rowcount == 0:
                raise ValueError("Station Master account not found")

    def save_gateman(self, payload: dict[str, Any]) -> dict[str, Any]:
        username = str(payload.get("username", "")).strip()
        display_name = str(payload.get("display_name", "")).strip()
        employee_id = str(payload.get("employee_id", "")).strip().upper()
        station_id = str(payload.get("station_id", "")).strip()
        password = str(payload.get("password", ""))
        if not re.fullmatch(r"[A-Za-z0-9._-]{3,32}", username):
            raise ValueError("Username must be 3–32 letters, numbers, dots, underscores, or hyphens")
        if not display_name or len(employee_id) < 3:
            raise ValueError("Gateman name and employee ID are required")
        if not self.station(station_id):
            raise ValueError("Select a configured station")
        with self._connect() as db:
            old = db.execute("SELECT * FROM users WHERE username=?", (username,)).fetchone()
            if old and old["role"] != "gateman":
                raise ValueError("That username belongs to another role")
            duplicate = db.execute("SELECT username FROM users WHERE employee_id=? AND username<>?", (employee_id, username)).fetchone()
            if duplicate:
                raise ValueError("Employee ID is already assigned to another account")
            if old:
                db.execute("UPDATE users SET display_name=?, employee_id=?, station_id=?, active=1 WHERE username=?", (display_name, employee_id, station_id, username))
                if password:
                    salt, digest = hash_password(password)
                    db.execute("UPDATE users SET password_salt=?, password_hash=? WHERE username=?", (salt, digest, username))
            else:
                if not password:
                    raise ValueError("Set an initial password for the new Gateman")
                self._insert_user(db, username, display_name, "gateman", station_id, None, password, employee_id)
            return self._user(db.execute("SELECT * FROM users WHERE username=?", (username,)).fetchone()) or {}

    def reset_gateman_password(self, username: str, station_id: str, password: str) -> None:
        salt, digest = hash_password(password)
        with self._connect() as db:
            cursor = db.execute("UPDATE users SET password_salt=?, password_hash=? WHERE username=? AND role='gateman' AND station_id=?", (salt, digest, username, station_id))
            if cursor.rowcount == 0:
                raise ValueError("Gateman account is not assigned to your station")

    def change_password(self, username: str, current_password: str, new_password: str) -> None:
        if len(new_password) < 8:
            raise ValueError("New password must be at least 8 characters")
        user = self.authenticate(username, current_password)
        if not user:
            raise ValueError("Current password is incorrect")
        salt, digest = hash_password(new_password)
        with self._connect() as db:
            db.execute("UPDATE users SET password_salt=?, password_hash=? WHERE username=?", (salt, digest, username))

    def save_gate(self, payload: dict[str, Any]) -> dict[str, Any]:
        gate_id = str(payload.get("gate_id", "")).strip().upper()
        station_id = str(payload.get("station_id", "")).strip()
        gate_number = str(payload.get("gate_number", "")).strip()
        gate_name = str(payload.get("gate_name", "")).strip()
        assigned = payload.get("gateman_usernames")
        if assigned is None:
            legacy = str(payload.get("gateman_username", "")).strip()
            assigned = [legacy] if legacy else []
        if not isinstance(assigned, list):
            raise ValueError("Assigned Gatemans must be a list")
        assigned = list(dict.fromkeys(str(username).strip() for username in assigned if str(username).strip()))
        if not re.fullmatch(r"[A-Z0-9-]{3,24}", gate_id):
            raise ValueError("LC gate ID must use 3–24 uppercase letters, numbers, or hyphens")
        station = self.station(station_id)
        if not station:
            raise ValueError("Select a configured Station Master station")
        if not gate_number or not gate_name:
            raise ValueError("LC number and gate name are required")
        with self._connect() as db:
            existing = db.execute("SELECT * FROM gates WHERE gate_id=?", (gate_id,)).fetchone()
            active_count = db.execute("SELECT COUNT(*) AS total FROM gates WHERE station_id=? AND active=1 AND gate_id<>?", (station_id, gate_id)).fetchone()["total"]
            if not existing and active_count >= station["max_gates"]:
                raise ValueError(f"Station is configured for {station['max_gates']} gates; raise its limit before adding another")
            for username in assigned:
                user = db.execute("SELECT role, station_id, active FROM users WHERE username=?", (username,)).fetchone()
                if not user or user["role"] != "gateman" or not user["active"]:
                    raise ValueError(f"Gateman account {username} is missing or inactive")
                if user["station_id"] != station_id:
                    raise ValueError(f"Gateman {username} belongs to a different station")
            primary_gateman = assigned[0] if assigned else ""
            values = (station_id, gate_number, gate_name, str(payload.get("chainage", "Not configured")).strip() or "Not configured", str(payload.get("kilometer", "Not configured")).strip() or "Not configured", primary_gateman)
            db.execute(
                "INSERT INTO gates (gate_id,station_id,gate_number,gate_name,chainage,kilometer,gateman_username,active,created_at) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?) ON CONFLICT(gate_id) DO UPDATE SET station_id=excluded.station_id, gate_number=excluded.gate_number, gate_name=excluded.gate_name, chainage=excluded.chainage, kilometer=excluded.kilometer, gateman_username=excluded.gateman_username, active=1",
                (gate_id, *values, timestamp()),
            )
            db.execute("DELETE FROM gate_gatemen WHERE gate_id=?", (gate_id,))
            db.executemany("INSERT INTO gate_gatemen (gate_id,username) VALUES (?,?)", [(gate_id, username) for username in assigned])
            db.execute("INSERT OR IGNORE INTO gate_runtime (gate_id, updated_at) VALUES (?, ?)", (gate_id, timestamp()))
            return dict(db.execute("SELECT * FROM gates WHERE gate_id=?", (gate_id,)).fetchone())

    def set_gate_active(self, gate_id: str, active: bool) -> None:
        with self._connect() as db:
            cursor = db.execute("UPDATE gates SET active=? WHERE gate_id=?", (int(active), gate_id))
            if cursor.rowcount == 0:
                raise ValueError("LC gate not found")

    def set_station_device_enabled(self, station_id: str, enabled: bool) -> None:
        with self._connect() as db:
            cursor = db.execute("UPDATE stations SET sm_device_enabled=? WHERE station_id=?", (int(enabled), station_id))
            if cursor.rowcount == 0:
                raise ValueError("Station not found")
            if not enabled:
                db.execute("DELETE FROM device_heartbeats WHERE endpoint_id=?", (f"sm:{station_id}",))

    def set_gate_device_enabled(self, gate_id: str, enabled: bool) -> None:
        with self._connect() as db:
            cursor = db.execute("UPDATE gates SET gateman_device_enabled=? WHERE gate_id=?", (int(enabled), gate_id))
            if cursor.rowcount == 0:
                raise ValueError("LC gate not found")
            if not enabled:
                db.execute("DELETE FROM device_heartbeats WHERE endpoint_id=?", (f"gateman:{gate_id}",))

    def clear_heartbeats(self, role: str, station_id: str, username: str | None = None) -> None:
        with self._connect() as db:
            if role == "station_master":
                db.execute("DELETE FROM device_heartbeats WHERE endpoint_id=?", (f"sm:{station_id}",))
            elif role == "gateman" and username:
                db.execute("DELETE FROM device_heartbeats WHERE username=? AND role='gateman'", (username,))

    def set_device_enabled(self, username: str, role: str, station_id: str, enabled: bool) -> None:
        with self._connect() as db:
            db.execute("INSERT INTO device_preferences (username,role,station_id,enabled) VALUES (?,?,?,?) ON CONFLICT(username) DO UPDATE SET enabled=excluded.enabled", (username,role,station_id,int(enabled)))
            if not enabled:
                db.execute("DELETE FROM device_heartbeats WHERE username=?", (username,))

    def device_enabled(self, username: str) -> bool:
        with self._connect() as db:
            row=db.execute("SELECT enabled FROM device_preferences WHERE username=?",(username,)).fetchone()
        return bool(row[0]) if row else True

    def heartbeat_status(self, station_id: str, gate_id: str, username: str | None = None) -> dict[str, Any]:
        station, gate = self.station(station_id), self.gate(gate_id)
        if not station or not gate:
            raise ValueError("Station or gate not found")
        with self._connect() as db:
            sm_users=[row[0] for row in db.execute("SELECT username FROM users WHERE role='station_master' AND station_id=? AND active=1",(station_id,)).fetchall()]
            gt_users=[row[0] for row in db.execute("SELECT username FROM gate_gatemen WHERE gate_id=?",(gate_id,)).fetchall()]
            pulses={row["username"]:row["last_pulse_at"] for row in db.execute("SELECT username,last_pulse_at FROM device_heartbeats WHERE station_id=? AND gate_id IN (?, '')",(station_id,gate_id)).fetchall()}
        sm_at=max((pulses.get(u) for u in sm_users if pulses.get(u)),default=None)
        gt_at=max((pulses.get(u) for u in gt_users if pulses.get(u)),default=None)
        now = datetime.now(timezone.utc)
        def fresh(value: str | None) -> bool:
            if not value:
                return False
            try:
                return (now - datetime.fromisoformat(value)).total_seconds() <= 15
            except ValueError:
                return False
        sm_enabled=[u for u in sm_users if self.device_enabled(u)]
        gt_enabled=[u for u in gt_users if self.device_enabled(u)]
        enabled = bool(station["sm_device_enabled"] and gate["gateman_device_enabled"] and sm_enabled and gt_enabled)
        if username:
            own_enabled=self.device_enabled(username)
            if username in sm_users: enabled=enabled and own_enabled
            if username in gt_users: enabled=enabled and own_enabled
        up = enabled and fresh(sm_at) and fresh(gt_at)
        if not enabled:
            state = "SYSTEM OFF"
        elif up:
            state = "CONNECTED"
        else:
            state = "WAITING FOR PULSES"
        return {
            "up": up, "system_enabled": enabled, "state": state,
            "station_device_enabled": bool(station["sm_device_enabled"]),
            "gateman_device_enabled": bool(gate["gateman_device_enabled"]),
            "interval_seconds": 5, "timeout_seconds": 15,
            "station_last_pulse_at": sm_at, "gateman_last_pulse_at": gt_at,
        }

    def record_heartbeat(self, role: str, station_id: str, gate_id: str, username: str) -> dict[str, Any]:
        status = self.heartbeat_status(station_id, gate_id, username)
        if not status["system_enabled"]:
            return status
        if role == "station_master":
            endpoint_id = f"sm:{station_id}:{username}"
        elif role == "gateman":
            endpoint_id = f"gateman:{gate_id}:{username}"
        else:
            raise ValueError("Only Station Master and Gateman devices send heartbeats")
        with self._connect() as db:
            db.execute(
                "INSERT INTO device_heartbeats (endpoint_id,role,station_id,gate_id,username,last_pulse_at) VALUES (?,?,?,?,?,?) ON CONFLICT(endpoint_id) DO UPDATE SET username=excluded.username,last_pulse_at=excluded.last_pulse_at",
                (endpoint_id, role, station_id, gate_id, username, timestamp()),
            )
        return self.heartbeat_status(station_id, gate_id, username)

    def features(self) -> list[str]:
        with self._connect() as db:
            row = db.execute("SELECT setting_value FROM app_settings WHERE setting_key='features'").fetchone()
        return json.loads(row[0]) if row else []

    def add_feature(self, name: str) -> list[str]:
        name = name.strip()
        if not name or len(name) > 80:
            raise ValueError("Feature name must be 1–80 characters")
        features = self.features()
        if name not in features:
            features.append(name)
            with self._connect() as db:
                db.execute("UPDATE app_settings SET setting_value=? WHERE setting_key='features'", (json.dumps(features),))
        return features

    def runtime(self, gate_id: str) -> dict[str, Any]:
        with self._connect() as db:
            row = db.execute("SELECT * FROM gate_runtime WHERE gate_id=?", (gate_id,)).fetchone()
        return dict(row) if row else {"gate_id": gate_id, "train_number": "", "train_name": "", "updated_at": None}

    def set_train(self, gate_id: str, train_number: str, train_name: str) -> dict[str, Any]:
        train_number, train_name = train_number.strip(), train_name.strip()
        if not train_number and not train_name:
            raise ValueError("Enter a train number or train name")
        with self._connect() as db:
            db.execute(
                "INSERT INTO gate_runtime (gate_id, train_number, train_name, updated_at) VALUES (?, ?, ?, ?) ON CONFLICT(gate_id) DO UPDATE SET train_number=excluded.train_number, train_name=excluded.train_name, updated_at=excluded.updated_at",
                (gate_id, train_number, train_name, timestamp()),
            )
        return self.runtime(gate_id)

    def send_message(self, gate_id: str, actor: dict[str, Any], recipient_role: str, kind: str, message: str,
                     requires_ack: bool = True) -> dict[str, Any]:
        message_id, pulse_id, created_at = str(uuid.uuid4()), secrets.token_hex(4), timestamp()
        status = "PENDING" if requires_ack else "ACKNOWLEDGED"
        acknowledged_at = None if requires_ack else created_at
        acknowledged_by = None if requires_ack else actor["username"]
        with self._connect() as db:
            db.execute(
                "INSERT INTO messages (message_id, gate_id, sender_username, sender_name, sender_role, recipient_role, kind, message, pulse_id, created_at, status, acknowledged_at, acknowledged_by) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (message_id, gate_id, actor["username"], actor["display_name"], actor["role"], recipient_role, kind, message, pulse_id, created_at, status, acknowledged_at, acknowledged_by),
            )
            row = db.execute("SELECT * FROM messages WHERE message_id=?", (message_id,)).fetchone()
        return dict(row)

    def acknowledge_message(self, message_id: str, actor: dict[str, Any]) -> dict[str, Any]:
        with self._connect() as db:
            row = db.execute("SELECT * FROM messages WHERE message_id=?", (message_id,)).fetchone()
            if row is None:
                raise ValueError("Message not found")
            if row["recipient_role"] != actor["role"]:
                raise ValueError("This message is not addressed to your role")
            if row["status"] != "PENDING":
                raise ValueError("Message has already been acknowledged")
            db.execute("UPDATE messages SET status='ACKNOWLEDGED', acknowledged_at=?, acknowledged_by=? WHERE message_id=?", (timestamp(), actor["username"], message_id))
            updated = db.execute("SELECT * FROM messages WHERE message_id=?", (message_id,)).fetchone()
        return dict(updated)

    def messages(self, gate_ids: list[str], limit_per_gate: int = 20) -> list[dict[str, Any]]:
        if not gate_ids:
            return []
        placeholders = ",".join("?" for _ in gate_ids)
        with self._connect() as db:
            rows = db.execute(f"SELECT * FROM messages WHERE gate_id IN ({placeholders}) ORDER BY created_at DESC LIMIT ?", (*gate_ids, max(limit_per_gate, 1) * len(gate_ids))).fetchall()
        return [dict(row) for row in rows]

