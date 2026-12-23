"""Hardware-free NILC digital twin for local learning and behavior simulation.

No AWS, MQTT, sensors, router, or railway-control equipment is used here.
The simulated operator controls are available only on the local development
server. This twin is not suitable for train operation or field control.
"""

from __future__ import annotations

import json
import secrets
import sqlite3
import threading
import time
from http.cookies import SimpleCookie
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from app_store import AppStore


ROOT = Path(__file__).resolve().parent
WEB_ROOT = ROOT / "web"
DB_PATH = ROOT / "data" / "simulation.sqlite3"
FAIL_SAFE_DELAY_SECONDS = 3.0
SIMULATED_SCAN_INTERVAL_MS = 20


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class EventStore:
    """Small local SQLite event log standing in for the future cloud log."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.execute(
                """CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    occurred_at TEXT NOT NULL,
                    category TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    message TEXT NOT NULL,
                    details TEXT NOT NULL
                )"""
            )

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=5)
        db.row_factory = sqlite3.Row
        return db

    def add(self, category: str, severity: str, message: str, details: dict[str, Any] | None = None) -> None:
        with self._connect() as db:
            db.execute(
                "INSERT INTO events (occurred_at, category, severity, message, details) VALUES (?, ?, ?, ?, ?)",
                (utc_now(), category, severity, message, json.dumps(details or {})),
            )

    def latest(self, limit: int = 40) -> list[dict[str, Any]]:
        with self._connect() as db:
            rows = db.execute(
                "SELECT id, occurred_at, category, severity, message, details FROM events ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [
            {
                "id": row["id"],
                "occurred_at": row["occurred_at"],
                "category": row["category"],
                "severity": row["severity"],
                "message": row["message"],
                "details": json.loads(row["details"]),
            }
            for row in rows
        ]


class GateTwin:
    """Deterministic virtual gate, sensor channels, communication, and displays."""

    def __init__(self, event_store: EventStore, gate_id: str) -> None:
        self.events = event_store
        self.gate_id = gate_id
        self.lock = threading.RLock()
        self.booms: dict[str, dict[str, Any]] = {
            side: {
                "position": "CLOSED",
                "sensors": {
                    "primary": {"healthy": True, "forced_position": None},
                    "redundant": {"healthy": True, "forced_position": None},
                },
            }
            for side in ("UP", "DN")
        }
        self.lever_locked = True
        self.lever_sensor_healthy = True
        self.communication_up = True
        self.communication_lost_at: float | None = None
        self.confirmed = False
        self.confirmed_at: str | None = None
        self.temperature_c = 25.0
        self.ac_available = True
        self.battery_capacity_hours = 6.0
        self.battery_remaining_hours = 6.0
        self._battery_last_tick = time.monotonic()
        self.started_at = utc_now()
        self.last_physical_code: str | None = None
        self.last_issue_signature: tuple[str, ...] = ()
        self.station_held_status: dict[str, str] = {
            "code": "PENDING_CONFIRMATION",
            "label": "Awaiting Gateman confirmation",
            "color": "neutral",
            "reason": "No closure confirmation has been sent",
            "booms": {"UP": "UNKNOWN", "DN": "UNKNOWN"},
            "lever": "UNKNOWN",
            "health": "UNKNOWN",
        }
        self._record("SYSTEM", "INFO", "Digital twin started", {"mode": "simulation-only"})
        self._watchdog = threading.Thread(target=self._scan_loop, name="twin-scan", daemon=True)
        self._watchdog.start()

    def _record(self, category: str, severity: str, message: str, details: dict[str, Any] | None = None) -> None:
        self.events.add(category, severity, message, {"gate_id": self.gate_id, **(details or {})})

    def _resolve_boom(self, side: str) -> tuple[str, list[str], bool]:
        boom = self.booms[side]
        values: list[tuple[str, str]] = []
        unavailable: list[str] = []
        for channel, sensor in boom["sensors"].items():
            if not sensor["healthy"]:
                unavailable.append(channel)
                continue
            value = sensor["forced_position"] or boom["position"]
            values.append((channel, value))
        if not values:
            return "UNKNOWN", unavailable, False
        if len(values) == 2 and values[0][1] != values[1][1]:
            return "UNKNOWN", ["sensor disagreement"], False
        return values[0][1], unavailable, len(unavailable) > 0

    def _physical_status(self) -> dict[str, Any]:
        self._update_power_locked()
        resolved: dict[str, str] = {}
        issues: list[str] = []
        degraded = False
        for side in ("UP", "DN"):
            position, side_issues, side_degraded = self._resolve_boom(side)
            resolved[side] = position
            if position == "UNKNOWN":
                issues.append(f"{side} boom: " + ", ".join(side_issues))
            elif side_degraded:
                degraded = True
                issues.append(f"{side} boom redundant channel unavailable: " + ", ".join(side_issues))

        if not self.lever_sensor_healthy:
            issues.append("Gateman lever sensor unavailable")

        if not -10.0 <= self.temperature_c <= 70.0:
            issues.append("Simulated temperature outside the specified operating range")
        if not self.ac_available and self.battery_remaining_hours <= 0:
            issues.append("Simulated battery backup exhausted")

        if any(position == "UNKNOWN" for position in resolved.values()) or not self.lever_sensor_healthy:
            code, label, color = "UNHEALTHY", "System unhealthy", "black"
            reason = "; ".join(issues) or "Sensor input unavailable"
        elif not -10.0 <= self.temperature_c <= 70.0 or (not self.ac_available and self.battery_remaining_hours <= 0):
            code, label, color = "UNHEALTHY", "System unhealthy", "black"
            reason = "; ".join(issues)
        elif any(position == "OPEN" for position in resolved.values()) and self.lever_locked:
            code, label, color = "UNHEALTHY", "System unhealthy", "black"
            reason = "Boom open while lever sensor reports locked; check simulated inputs"
        elif any(position == "OPEN" for position in resolved.values()):
            code, label, color = "GATE_OPEN", "Gate open", "red"
            reason = "At least one boom is open and the lever is unlocked"
        elif self.lever_locked:
            code, label, color = "CLOSED_LOCKED", "Boom closed · lever locked", "green"
            reason = "Both booms are closed and the lever is locked"
        else:
            code, label, color = "CLOSED_UNLOCKED", "Boom closed · lever unlocked", "orange"
            reason = "Both booms are closed and the lever is unlocked"

        health = "DEGRADED" if degraded and code != "UNHEALTHY" else ("UNHEALTHY" if code == "UNHEALTHY" else "HEALTHY")
        if degraded and code != "UNHEALTHY":
            reason += " · redundant sensing degraded"
        return {
            "code": code,
            "label": label,
            "color": color,
            "reason": reason,
            "booms": resolved,
            "lever": "LOCKED" if self.lever_locked else "UNLOCKED",
            "health": health,
            "issues": issues,
        }

    def _station_status(self, physical: dict[str, Any], now: float | None = None) -> dict[str, Any]:
        if not self.communication_up:
            elapsed = max(0.0, (now if now is not None else time.monotonic()) - (self.communication_lost_at or time.monotonic()))
            if elapsed >= FAIL_SAFE_DELAY_SECONDS:
                result = {
                    "code": "GATE_OPEN",
                    "label": "Gate open · communication lost",
                    "color": "red",
                    "reason": "Communication has been interrupted for at least 3 seconds; restrictive indication applied",
                }
                result.update({key: self.station_held_status[key] for key in ("booms", "lever", "health")})
                return result
            held = dict(self.station_held_status)
            held["reason"] = f"Communication interrupted · fail-safe Gate Open in {FAIL_SAFE_DELAY_SECONDS - elapsed:.1f}s if not restored"
            return held

        if physical["code"] == "UNHEALTHY":
            status = {key: physical[key] for key in ("code", "label", "color", "reason")}
        elif physical["code"] == "GATE_OPEN":
            status = {key: physical[key] for key in ("code", "label", "color", "reason")}
        elif self.confirmed:
            status = {key: physical[key] for key in ("code", "label", "color", "reason")}
        else:
            status = {
                "code": "PENDING_CONFIRMATION",
                "label": "Awaiting Gateman confirmation",
                "color": "neutral",
                "reason": "Gate status is not displayed to the Station Master until the Gateman confirms closure and locking",
            }
        status.update({key: physical[key] for key in ("booms", "lever", "health")})
        self.station_held_status = dict(status)
        return status

    def _refresh_locked(self) -> tuple[dict[str, Any], dict[str, Any]]:
        physical = self._physical_status()
        issue_signature = tuple(physical["issues"])
        if issue_signature != self.last_issue_signature:
            if issue_signature:
                severity = "CRITICAL" if physical["code"] == "UNHEALTHY" else "WARN"
                self._record("NMS", severity, "NMS alert: " + "; ".join(issue_signature), {"active": True})
            elif self.last_issue_signature:
                self._record("NMS", "INFO", "All monitored sensor and environment alerts cleared", {"active": False})
            self.last_issue_signature = issue_signature
        if physical["code"] != self.last_physical_code:
            self.last_physical_code = physical["code"]
            self._record("STATUS", "INFO" if physical["code"] != "UNHEALTHY" else "CRITICAL", physical["label"], {"code": physical["code"], "reason": physical["reason"]})
        station = self._station_status(physical)
        return physical, station

    def _snapshot_locked(self, include_events: bool = True) -> dict[str, Any]:
        physical, station = self._refresh_locked()
        result = {
            "schema_version": 1,
            "simulation": True,
            "gate_id": self.gate_id,
            "started_at": self.started_at,
            "observed_at": utc_now(),
            "scan_interval_ms": SIMULATED_SCAN_INTERVAL_MS,
            "fail_safe_delay_seconds": FAIL_SAFE_DELAY_SECONDS,
            "physical": physical,
            "gateman_display": physical,
            "station_master_display": station,
            "gateman_confirmation": {"confirmed": self.confirmed, "confirmed_at": self.confirmed_at},
            "communication": {
                "up": self.communication_up,
                "state": "CONNECTED" if self.communication_up else "DISCONNECTED",
                "lost_for_seconds": 0 if self.communication_up or self.communication_lost_at is None else round(time.monotonic() - self.communication_lost_at, 2),
            },
            "temperature_c": self.temperature_c,
            "temperature_in_range": -10.0 <= self.temperature_c <= 70.0,
            "power": {
                "ac_available": self.ac_available,
                "source": "AC" if self.ac_available else ("BATTERY" if self.battery_remaining_hours > 0 else "NO POWER"),
                "battery_capacity_hours": self.battery_capacity_hours,
                "battery_remaining_hours": round(self.battery_remaining_hours, 3),
                "battery_percent": round(100 * self.battery_remaining_hours / self.battery_capacity_hours),
                "six_hour_backup_requirement_met": self.battery_capacity_hours >= 6.0,
            },
            "sensor_channels": {
                side: {
                    channel: {
                        "healthy": sensor["healthy"],
                        "reported_position": sensor["forced_position"] or self.booms[side]["position"],
                        "simulated_physical_position": self.booms[side]["position"],
                        "forced_position": sensor["forced_position"],
                    }
                    for channel, sensor in self.booms[side]["sensors"].items()
                }
                for side in ("UP", "DN")
            },
            "lever_sensor_healthy": self.lever_sensor_healthy,
        }
        if include_events:
            result["events"] = self.events.latest(40)
        return result

    def snapshot(self, include_events: bool = True) -> dict[str, Any]:
        with self.lock:
            return self._snapshot_locked(include_events)

    def _scan_loop(self) -> None:
        while True:
            with self.lock:
                self._refresh_locked()
            time.sleep(SIMULATED_SCAN_INTERVAL_MS / 1000)

    def set_boom(self, side: str, position: str) -> None:
        if not isinstance(side, str) or not isinstance(position, str):
            raise ValueError("Boom side and position must be text values")
        side, position = side.upper(), position.upper()
        if side not in self.booms or position not in ("OPEN", "CLOSED"):
            raise ValueError("Boom side must be UP or DN and position must be OPEN or CLOSED")
        with self.lock:
            old = self.booms[side]["position"]
            if old != position:
                self.booms[side]["position"] = position
                for sensor in self.booms[side]["sensors"].values():
                    sensor["forced_position"] = None
                self.confirmed = False
                self.confirmed_at = None
                self._record("SIMULATION", "INFO", f"{side} boom changed to {position}", {"side": side, "position": position})

    def set_lever(self, locked: bool) -> None:
        if not isinstance(locked, bool):
            raise ValueError("locked must be a boolean")
        with self.lock:
            value = "LOCKED" if locked else "UNLOCKED"
            changed = self.lever_locked != locked
            self.lever_locked = locked
            if changed:
                self._record("SIMULATION", "INFO", f"Gateman lever changed to {value}", {"lever": value})

    def set_sensor(self, side: str, channel: str, healthy: bool | None = None, forced_position: str | None = None) -> None:
        if not isinstance(side, str) or not isinstance(channel, str):
            raise ValueError("Sensor side and channel must be text values")
        side, channel = side.upper(), channel.lower()
        if side not in self.booms or channel not in self.booms[side]["sensors"]:
            raise ValueError("Use UP or DN and primary or redundant")
        if healthy is not None and not isinstance(healthy, bool):
            raise ValueError("healthy must be a boolean")
        if forced_position is not None:
            forced_position = forced_position.upper()
            if forced_position not in ("OPEN", "CLOSED"):
                raise ValueError("forced_position must be OPEN or CLOSED")
        with self.lock:
            sensor = self.booms[side]["sensors"][channel]
            if healthy is not None and sensor["healthy"] != healthy:
                sensor["healthy"] = healthy
                severity = "WARN" if not healthy else "INFO"
                self._record("NMS", severity, f"{side} {channel} boom sensor " + ("failed" if not healthy else "recovered"), {"side": side, "channel": channel, "healthy": healthy})
            sensor["forced_position"] = forced_position
            self._record("SIMULATION", "WARN", f"{side} {channel} sensor value set to {forced_position or 'follow physical boom'}", {"side": side, "channel": channel, "forced_position": forced_position})

    def set_lever_sensor(self, healthy: bool) -> None:
        if not isinstance(healthy, bool):
            raise ValueError("healthy must be a boolean")
        with self.lock:
            if self.lever_sensor_healthy != healthy:
                self.lever_sensor_healthy = healthy
                self._record("NMS", "WARN" if not healthy else "INFO", "Lever sensor " + ("failed" if not healthy else "recovered"), {"healthy": healthy})

    def set_communication(self, up: bool) -> None:
        if not isinstance(up, bool):
            raise ValueError("up must be a boolean")
        with self.lock:
            if self.communication_up == up:
                return
            self.communication_up = up
            if up:
                duration = round(time.monotonic() - (self.communication_lost_at or time.monotonic()), 2)
                self.communication_lost_at = None
                self._record("NMS", "INFO", "Simulated communication restored", {"duration_seconds": duration})
            else:
                self.communication_lost_at = time.monotonic()
                self._record("NMS", "WARN", "Simulated communication lost; 3-second fail-safe timer started", {})

    def set_temperature(self, celsius: float) -> None:
        value = float(celsius)
        if not -50 <= value <= 100:
            raise ValueError("Simulation temperature must be between -50 and 100 °C")
        with self.lock:
            old_in_range = -10 <= self.temperature_c <= 70
            self.temperature_c = value
            new_in_range = -10 <= value <= 70
            if old_in_range != new_in_range:
                self._record("NMS", "WARN" if not new_in_range else "INFO", "Simulated temperature " + ("outside" if not new_in_range else "back within") + " the -10 to +70 °C range", {"temperature_c": value})

    def _update_power_locked(self) -> None:
        now = time.monotonic()
        if not self.ac_available:
            elapsed_hours = max(0.0, now - self._battery_last_tick) / 3600
            self.battery_remaining_hours = max(0.0, self.battery_remaining_hours - elapsed_hours)
        self._battery_last_tick = now

    def set_ac_power(self, available: bool) -> None:
        if not isinstance(available, bool):
            raise ValueError("available must be a boolean")
        with self.lock:
            self._update_power_locked()
            if self.ac_available == available:
                return
            self.ac_available = available
            self._battery_last_tick = time.monotonic()
            self._record("NMS", "WARN" if not available else "INFO", "Simulated AC power " + ("lost; battery backup active" if not available else "restored"), {"battery_remaining_hours": round(self.battery_remaining_hours, 3)})

    def set_battery_remaining(self, hours: float) -> None:
        value = float(hours)
        if not 0 <= value <= self.battery_capacity_hours:
            raise ValueError("Battery remaining must be between 0 and 6 hours")
        with self.lock:
            self._update_power_locked()
            self.battery_remaining_hours = value
            self._battery_last_tick = time.monotonic()
            self._record("SIMULATION", "WARN" if value < 6 else "INFO", f"Simulated battery runtime set to {value:.2f} hours", {"battery_remaining_hours": value})

    def confirm(self) -> None:
        with self.lock:
            physical = self._physical_status()
            if physical["code"] != "CLOSED_LOCKED":
                raise ValueError("Confirmation is allowed only when both booms are closed, the lever is locked, and all required inputs are healthy")
            if not self.communication_up:
                raise ValueError("Cannot confirm while simulated communication is down")
            self.confirmed = True
            self.confirmed_at = utc_now()
            self._record("OPERATOR", "INFO", "Gateman consciously confirmed gate closed and lever locked", {"display": "simulated"})

    def security_event(self, kind: str = "unknown_login") -> None:
        with self.lock:
            if kind == "suspicious_access":
                message = "Simulated suspicious data access activity detected"
            else:
                message = "Simulated unauthorized login attempt detected"
            self._record("SECURITY", "CRITICAL", message, {"source": "security simulation", "notification": "local alert generated"})

    def surge_event(self) -> None:
        with self.lock:
            self._record("NMS", "WARN", "Simulated surge event recorded; physical protection and earthing are not validated by this software model", {"source": "simulated lightning/power-line/OHE event"})

    def reset(self) -> None:
        with self.lock:
            for side in self.booms:
                self.booms[side]["position"] = "CLOSED"
                for sensor in self.booms[side]["sensors"].values():
                    sensor["healthy"] = True
                    sensor["forced_position"] = None
            self.lever_locked = True
            self.lever_sensor_healthy = True
            self.communication_up = True
            self.communication_lost_at = None
            self.confirmed = False
            self.confirmed_at = None
            self.temperature_c = 25.0
            self.ac_available = True
            self.battery_remaining_hours = self.battery_capacity_hours
            self._battery_last_tick = time.monotonic()
            self._record("SIMULATION", "INFO", "Twin reset to nominal state; Gateman confirmation cleared", {})


class TwinFleet:
    """Runtime collection of virtual LCs; each gate has independent state."""

    def __init__(self, event_store: EventStore, gate_ids: list[str] | None = None) -> None:
        self.event_store = event_store
        self.lock = threading.Lock()
        self.twins: dict[str, GateTwin] = {}
        for gate_id in gate_ids or ["LC-SIM-001"]:
            self.add_gate(gate_id)

    def add_gate(self, requested_id: str | None = None) -> GateTwin:
        with self.lock:
            if requested_id and requested_id in self.twins:
                return self.twins[requested_id]
            index = len(self.twins) + 1
            while not requested_id and f"LC-SIM-{index:03d}" in self.twins:
                index += 1
            gate_id = requested_id or f"LC-SIM-{index:03d}"
            twin = GateTwin(self.event_store, gate_id)
            self.twins[gate_id] = twin
            return twin

    def get(self, gate_id: str | None = None) -> GateTwin:
        with self.lock:
            key = gate_id or "LC-SIM-001"
            if key not in self.twins:
                raise ValueError(f"Unknown gate: {key}")
            return self.twins[key]

    def summaries(self) -> list[dict[str, Any]]:
        with self.lock:
            twins = list(self.twins.values())
        summaries = []
        for twin in twins:
            state = twin.snapshot(include_events=False)
            summaries.append({
                "gate_id": state["gate_id"],
                "physical": state["physical"],
                "gateman_display": state["gateman_display"],
                "station_master_display": state["station_master_display"],
                "communication": state["communication"],
            })
        return summaries


EVENT_STORE = EventStore(DB_PATH)
APP_STORE = AppStore(DB_PATH)
FLEET = TwinFleet(EVENT_STORE, [gate["gate_id"] for gate in APP_STORE.gates()])
SESSIONS: dict[str, tuple[str, float, float]] = {}
SESSION_LOCK = threading.Lock()
SESSION_TTL_SECONDS = 8 * 60 * 60
ACTIVE_SESSION_WINDOW_SECONDS = 20


def _session_user(handler: BaseHTTPRequestHandler) -> dict[str, Any] | None:
    cookie = SimpleCookie()
    try:
        cookie.load(handler.headers.get("Cookie", ""))
        session_cookie = cookie.get("nilc_session")
    except Exception:
        return None
    if not session_cookie:
        return None
    token = session_cookie.value
    with SESSION_LOCK:
        entry = SESSIONS.get(token)
        now = time.monotonic()
        if entry is None or entry[1] <= now:
            SESSIONS.pop(token, None)
            return None
        username = entry[0]
    user = APP_STORE.user(username)
    if not user or not user["active"]:
        with SESSION_LOCK:
            SESSIONS.pop(token, None)
        return None
    return user


def _station_gate_bundle(gate: dict[str, Any]) -> dict[str, Any]:
    twin = FLEET.add_gate(gate["gate_id"])
    station = APP_STORE.station(gate["station_id"])
    communication = APP_STORE.heartbeat_status(gate["station_id"], gate["gate_id"])
    twin.set_communication(communication["up"])
    gatemen = gate.get("gatemen", APP_STORE.gatemen_for_gate(gate["gate_id"]))
    active_gatemen = {user["username"] for user in _active_users("gateman", gate["station_id"], gate["gate_id"])}
    station_masters = APP_STORE.station_masters_for_station(gate["station_id"])
    active_masters = {user["username"] for user in _active_users("station_master", gate["station_id"])}
    for gateman in gatemen:
        gateman["logged_in"] = gateman["username"] in active_gatemen
    for master in station_masters:
        master["logged_in"] = master["username"] in active_masters
    return {
        "config": gate,
        "station": station,
        "state": twin.snapshot(),
        "runtime": APP_STORE.runtime(gate["gate_id"]),
        "messages": APP_STORE.messages([gate["gate_id"]]),
        "communication": communication,
        "gatemen": gatemen,
        "station_masters": station_masters,
    }


def _log_user_event(category: str, severity: str, message: str, gate_id: str | None,
                    actor: dict[str, Any], details: dict[str, Any] | None = None) -> None:
    info = {"actor_username": actor["username"], "actor_name": actor["display_name"], "actor_role": actor["role"]}
    if gate_id:
        info["gate_id"] = gate_id
    info.update(details or {})
    EVENT_STORE.add(category, severity, message, info)


def _authorized_gate(actor: dict[str, Any], gate_id: str) -> dict[str, Any]:
    gate = APP_STORE.gate(gate_id)
    if not gate or not gate["active"]:
        raise ValueError("LC gate is not active")
    if actor["role"] == "station_master" and gate["station_id"] != actor["station_id"]:
        raise PermissionError("This gate is not assigned to your station")
    if actor["role"] == "gateman" and gate_id not in APP_STORE.assigned_gate_ids(actor["username"]):
        raise PermissionError("This gate is not assigned to your Gateman account")
    return gate


def _session_gate_ids(actor: dict[str, Any]) -> list[str]:
    if actor["role"] == "station_master":
        return [gate["gate_id"] for gate in APP_STORE.gates(actor["station_id"])]
    if actor["role"] == "gateman":
        return [gate_id for gate_id in APP_STORE.assigned_gate_ids(actor["username"]) if APP_STORE.gate(gate_id) and APP_STORE.gate(gate_id)["active"]]
    return []


def _active_users(role: str, station_id: str, gate_id: str | None = None) -> list[dict[str, Any]]:
    now = time.monotonic()
    with SESSION_LOCK:
        usernames = {entry[0] for entry in SESSIONS.values() if entry[1] > now}
    users = [user for username in usernames if (user := APP_STORE.user(username)) and user["active"] and user["role"] == role and user["station_id"] == station_id]
    if role == "gateman" and gate_id:
        users = [user for user in users if gate_id in APP_STORE.assigned_gate_ids(user["username"])]
    users = [user for user in users if APP_STORE.device_enabled(user["username"])]
    with APP_STORE._connect() as db:
        pulses={row["username"]:row["last_pulse_at"] for row in db.execute("SELECT username,last_pulse_at FROM device_heartbeats WHERE station_id=?",(station_id,)).fetchall()}
    def recent_pulse(user: dict[str,Any]) -> bool:
        value=pulses.get(user["username"])
        if not value:return False
        try:return (datetime.now(timezone.utc)-datetime.fromisoformat(value)).total_seconds()<=ACTIVE_SESSION_WINDOW_SECONDS
        except ValueError:return False
    users = [user for user in users if recent_pulse(user)]
    return users


class TwinHandler(BaseHTTPRequestHandler):
    def _host_role(self) -> str | None:
        return {
            "127.0.0.1": "admin",
            "127.0.0.2": "station_master",
            "127.0.0.3": "gateman",
        }.get(self.server.server_address[0])

    def _require(self, role: str) -> dict[str, Any] | None:
        if self._host_role() != role:
            self._send_json({"error": "This interface is not served on this address"}, 404)
            return None
        user = _session_user(self)
        if user is None:
            self._send_json({"error": "Sign in to continue"}, 401)
            return None
        if user["role"] != role:
            self._send_json({"error": "You do not have permission for this interface"}, 403)
            return None
        return user

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        path = urlparse(self.path).path
        if path == "/api/auth/me":
            user = _session_user(self)
            self._send_json({"authenticated": user is not None, "user": user, "expected_role": self._host_role()})
            return
        if path == "/api/admin/dashboard":
            user = self._require("admin")
            if user is None:
                return
            stations = APP_STORE.stations()
            for station in stations:
                station["station_masters"] = APP_STORE.station_masters_for_station(station["station_id"], active_only=False)
                station["gatemen"] = APP_STORE.gatemen_for_station(station["station_id"], active_only=False)
            self._send_json({
                "user": user,
                "stations": stations,
                "station_masters": APP_STORE.users("station_master"),
                "gatemen": APP_STORE.users("gateman"),
                "gates": APP_STORE.gates(active_only=False),
                "events": EVENT_STORE.latest(120),
            })
            return
        if path == "/api/sm/dashboard":
            user = self._require("station_master")
            if user is None:
                return
            station = APP_STORE.station(user["station_id"])
            gates = APP_STORE.gates(user["station_id"])
            bundles = [_station_gate_bundle(gate) for gate in gates]
            gatemen = APP_STORE.gatemen_for_station(user["station_id"])
            active_gatemen = {member["username"] for gate in gates for member in _active_users("gateman", user["station_id"], gate["gate_id"])}
            for member in gatemen:
                member["logged_in"] = member["username"] in active_gatemen
            for bundle in bundles:
                status = bundle["communication"]
                bundle["communication"] = {**status, "up": bool(status["up"] or APP_STORE.heartbeat_status(user["station_id"], bundle["config"]["gate_id"]).get("up")), "station_device_enabled": APP_STORE.device_enabled(user["username"])}
            self._send_json({"user": user, "station": station, "gates": bundles, "gatemen": gatemen})
            return
        if path == "/api/gateman/dashboard":
            user = self._require("gateman")
            if user is None:
                return
            assigned_ids = _session_gate_ids(user)
            gates = [APP_STORE.gate(gate_id) for gate_id in assigned_ids]
            gates = [gate for gate in gates if gate and gate["active"]]
            if not gates:
                self._send_json({"error": "No active LC gate is assigned to this account"}, 403)
                return
            bundles = [_station_gate_bundle(gate) for gate in gates]
            for bundle in bundles:
                bundle["communication"]["gateman_device_enabled"] = APP_STORE.device_enabled(user["username"])
            station = APP_STORE.station(user["station_id"])
            self._send_json({"user": user, "gates": bundles, "station": station})
            return
        if path in ("/api/state", "/api/gates") and self._host_role() != "admin":
            self.send_error(404, "Not found")
            return
        if path == "/api/state":
            gate_id = parse_qs(urlparse(self.path).query).get("gate_id", [None])[0]
            try:
                self._send_json(FLEET.get(gate_id).snapshot())
            except ValueError as exc:
                self._send_json({"error": str(exc)}, 404)
            return
        if path == "/api/gates":
            self._send_json({"gates": FLEET.summaries()})
            return
        login_paths = ("/", "/login")
        role_pages = {
            "admin": {"/admin": "admin.html"},
            "station_master": {"/sm": "sm.html", "/station-master": "sm.html"},
            "gateman": {"/gateman": "gateman.html"},
        }
        if path in login_paths:
            self._send_file(WEB_ROOT / "login.html", "text/html; charset=utf-8")
            return
        if path in role_pages.get(self._host_role(), {}):
            self._send_file(WEB_ROOT / role_pages[self._host_role()][path], "text/html; charset=utf-8")
            return
        if path == "/simulator" and self._host_role() == "admin":
            self._send_file(WEB_ROOT / "index.html", "text/html; charset=utf-8")
            return
        if path.startswith("/assets/"):
            asset = (WEB_ROOT / path.removeprefix("/")).resolve()
            if asset.parent != (WEB_ROOT / "assets").resolve():
                self.send_error(404, "Not found")
                return
            content_type = "text/css; charset=utf-8" if asset.suffix == ".css" else "text/javascript; charset=utf-8"
            self._send_file(asset, content_type)
            return
        self.send_error(404, "Not found")

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        path = urlparse(self.path).path
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length > 4096:
                self._send_json({"error": "Request body too large"}, 413)
                return
            payload = json.loads(self.rfile.read(length) or b"{}")
            if not isinstance(payload, dict):
                raise ValueError("JSON body must be an object")
            if path == "/api/auth/login":
                username = str(payload.get("username", "")).strip()
                password = str(payload.get("password", ""))
                user = APP_STORE.authenticate(username, password)
                if user is None:
                    EVENT_STORE.add("SECURITY", "WARN", "Failed simulated login attempt", {"username_attempted": username, "client": self.client_address[0]})
                    self._send_json({"error": "Username or password is incorrect"}, 401)
                    return
                expected_role = self._host_role()
                if user["role"] != expected_role:
                    self._send_json({"error": f"This address is reserved for the {expected_role.replace('_', ' ').title()} interface"}, 403)
                    return
                requested_role = payload.get("role")
                if requested_role and requested_role != user["role"]:
                    self._send_json({"error": "Choose the interface assigned to this account"}, 403)
                    return
                token = secrets.token_urlsafe(32)
                with SESSION_LOCK:
                    now = time.monotonic()
                    SESSIONS[token] = (user["username"], now + SESSION_TTL_SECONDS, now)
                EVENT_STORE.add("AUTH", "INFO", "User signed in", {"actor_username": username, "actor_name": user["display_name"], "actor_role": user["role"], "station_id": user["station_id"], "gate_id": user["gate_id"]})
                self._send_json({"user": user, "redirect": {"admin": "/admin", "station_master": "/sm", "gateman": "/gateman"}[user["role"]]}, headers=[("Set-Cookie", f"nilc_session={token}; HttpOnly; SameSite=Strict; Path=/; Max-Age={SESSION_TTL_SECONDS}")])
                return
            if path == "/api/auth/logout":
                user = _session_user(self)
                cookie = SimpleCookie()
                cookie.load(self.headers.get("Cookie", ""))
                session_cookie = cookie.get("nilc_session")
                if session_cookie:
                    with SESSION_LOCK:
                        SESSIONS.pop(session_cookie.value, None)
                if user:
                    EVENT_STORE.add("AUTH", "INFO", "User signed out", {"actor_username": user["username"], "actor_name": user["display_name"], "actor_role": user["role"]})
                self._send_json({"ok": True}, headers=[("Set-Cookie", "nilc_session=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0")])
                return

            if path.startswith("/api/admin/"):
                actor = self._require("admin")
                if actor is None:
                    return
                if path == "/api/admin/stations/save":
                    result = APP_STORE.save_station(payload)
                    _log_user_event("ADMIN", "INFO", "Station dashboard configuration saved", None, actor, {"station_id": result["station_id"]})
                elif path == "/api/admin/station-masters/save":
                    result = APP_STORE.save_station_master(payload)
                    _log_user_event("ADMIN", "INFO", "Station Master account created or updated", None, actor, {"target_username": result["username"], "station_id": result["station_id"]})
                elif path == "/api/admin/gatemen/save":
                    result = APP_STORE.save_gateman(payload)
                    _log_user_event("ADMIN", "INFO", "Gateman account created or updated", None, actor, {"target_username": result["username"], "employee_id": result["employee_id"], "station_id": result["station_id"]})
                elif path == "/api/admin/station-masters/active":
                    username, active = str(payload.get("username", "")), payload.get("active")
                    if not isinstance(active, bool):
                        raise ValueError("active must be true or false")
                    APP_STORE.set_station_master_active(username, active)
                    result = {"username": username, "active": active}
                    _log_user_event("ADMIN", "WARN" if not active else "INFO", "Station Master account " + ("deactivated" if not active else "reactivated"), None, actor, {"target_username": username})
                elif path == "/api/admin/station-masters/delete":
                    username = str(payload.get("username", ""))
                    APP_STORE.delete_station_master(username)
                    result = {"username": username, "deleted": True}
                    _log_user_event("ADMIN", "WARN", "Station Master account deleted", None, actor, {"target_username": username})
                elif path == "/api/admin/station-masters/reset":
                    username = str(payload.get("username", ""))
                    APP_STORE.reset_station_master_password(username, str(payload.get("password", "")))
                    result = {"username": username, "password_reset": True}
                    _log_user_event("ADMIN", "WARN", "Station Master credentials reset", None, actor, {"target_username": username})
                elif path == "/api/admin/gates/save":
                    result = APP_STORE.save_gate(payload)
                    FLEET.add_gate(result["gate_id"])
                    _log_user_event("ADMIN", "INFO", "LC gate configuration saved", result["gate_id"], actor, {"gate_name": result["gate_name"], "station_id": result["station_id"]})
                elif path == "/api/admin/gates/active":
                    gate_id, active = str(payload.get("gate_id", "")), payload.get("active")
                    if not isinstance(active, bool):
                        raise ValueError("active must be true or false")
                    APP_STORE.set_gate_active(gate_id, active)
                    result = {"gate_id": gate_id, "active": active}
                    _log_user_event("ADMIN", "WARN" if not active else "INFO", "LC gate " + ("deactivated" if not active else "reactivated"), gate_id, actor)
                else:
                    self._send_json({"error": "Not found"}, 404)
                    return
                self._send_json({"result": result})
                return

            if path.startswith("/api/sm/"):
                actor = self._require("station_master")
                if actor is None:
                    return
                gate_id = str(payload.get("gate_id", ""))
                gate = _authorized_gate(actor, gate_id)
                if path == "/api/sm/communication":
                    enabled = payload.get("enabled")
                    if not isinstance(enabled, bool):
                        raise ValueError("enabled must be true or false")
                    APP_STORE.set_device_enabled(actor["username"], "station_master", actor["station_id"], enabled)
                    for station_gate in APP_STORE.gates(actor["station_id"]):
                        status = APP_STORE.heartbeat_status(actor["station_id"], station_gate["gate_id"])
                        FLEET.add_gate(station_gate["gate_id"]).set_communication(status["up"])
                    result = APP_STORE.heartbeat_status(actor["station_id"], gate_id, actor["username"])
                    _log_user_event("COMMUNICATION", "WARN" if not enabled else "INFO", "Station Master communication " + ("switched OFF" if not enabled else "switched ON"), gate_id, actor, {"enabled": enabled})
                elif path == "/api/sm/heartbeat":
                    if not APP_STORE.device_enabled(actor["username"]):
                        result = APP_STORE.heartbeat_status(actor["station_id"], gate_id, actor["username"])
                        self._send_json({"result": result})
                        return
                    gate_ids = [gate["gate_id"] for gate in APP_STORE.gates(actor["station_id"])]
                    with SESSION_LOCK:
                        for token, entry in list(SESSIONS.items()):
                            if entry[0] == actor["username"]:
                                SESSIONS[token] = (entry[0], entry[1], time.monotonic())
                    result = None
                    for heartbeat_gate_id in gate_ids:
                        result = APP_STORE.record_heartbeat("station_master", actor["station_id"], heartbeat_gate_id, actor["username"])
                        FLEET.add_gate(heartbeat_gate_id).set_communication(result["up"])
                    result = result or APP_STORE.heartbeat_status(actor["station_id"], gate_id, actor["username"])
                elif path == "/api/sm/gatemen/reset":
                    username, new_password = str(payload.get("username", "")), str(payload.get("password", ""))
                    APP_STORE.reset_gateman_password(username, actor["station_id"], new_password)
                    result = {"username": username, "password_reset": True}
                    _log_user_event("CREDENTIALS", "WARN", "Station Master reset Gateman credentials", gate_id, actor, {"target_username": username})
                elif path == "/api/sm/password":
                    APP_STORE.change_password(actor["username"], str(payload.get("current_password", "")), str(payload.get("new_password", "")))
                    result = {"password_changed": True}
                    _log_user_event("CREDENTIALS", "INFO", "Station Master changed own credentials", gate_id, actor)
                elif path == "/api/sm/train":
                    if not APP_STORE.heartbeat_status(actor["station_id"], gate_id)["up"]:
                        raise ValueError("Station/Gateman communication is OFF or waiting for heartbeat")
                    result = APP_STORE.set_train(gate_id, str(payload.get("train_number", "")), str(payload.get("train_name", "")))
                    _log_user_event("TRAIN", "INFO", "Train information updated", gate_id, actor, {"train_number": result["train_number"], "train_name": result["train_name"]})
                elif path == "/api/sm/attention":
                    if not APP_STORE.heartbeat_status(actor["station_id"], gate_id)["up"]:
                        raise ValueError("Station/Gateman communication is OFF or waiting for heartbeat")
                    message = str(payload.get("message", "Station Master requests Gateman attention")).strip() or "Station Master requests Gateman attention"
                    result = APP_STORE.send_message(gate_id, actor, "gateman", "ATTENTION", message)
                    _log_user_event("PULSE", "WARN", "Station Master attention pulse sent to Gateman", gate_id, actor, {"message_id": result["message_id"], "pulse_id": result["pulse_id"]})
                elif path == "/api/sm/ack":
                    if not APP_STORE.heartbeat_status(actor["station_id"], gate_id)["up"]:
                        raise ValueError("Station/Gateman communication is OFF or waiting for heartbeat")
                    message_id = str(payload.get("message_id", ""))
                    visible = next((m for m in APP_STORE.messages([gate_id]) if m["message_id"] == message_id), None)
                    if visible is None:
                        raise ValueError("Message not found for this gate")
                    result = APP_STORE.acknowledge_message(message_id, actor)
                    pulse = APP_STORE.send_message(gate_id, actor, "gateman", "ACKNOWLEDGEMENT", f"{actor['display_name']} acknowledged your message", requires_ack=False)
                    _log_user_event("ACK", "INFO", "Gateman message acknowledged; return pulse sent", gate_id, actor, {"message_id": message_id, "pulse_id": pulse["pulse_id"]})
                else:
                    self._send_json({"error": "Not found"}, 404)
                    return
                self._send_json({"result": result})
                return

            if path.startswith("/api/gateman/"):
                actor = self._require("gateman")
                if actor is None:
                    return
                gate_id = str(payload.get("gate_id") or actor["gate_id"] or "")
                gate = _authorized_gate(actor, gate_id)
                twin = FLEET.add_gate(gate_id)
                if path == "/api/gateman/communication":
                    enabled = payload.get("enabled")
                    if not isinstance(enabled, bool):
                        raise ValueError("enabled must be true or false")
                    APP_STORE.set_device_enabled(actor["username"], "gateman", actor["station_id"], enabled)
                    status = APP_STORE.heartbeat_status(gate["station_id"], gate_id)
                    twin.set_communication(status["up"])
                    result = status
                    _log_user_event("COMMUNICATION", "WARN" if not enabled else "INFO", "Gateman communication " + ("switched OFF" if not enabled else "switched ON"), gate_id, actor, {"enabled": enabled})
                elif path == "/api/gateman/heartbeat":
                    if not APP_STORE.device_enabled(actor["username"]):
                        result = APP_STORE.heartbeat_status(gate["station_id"], gate_id, actor["username"])
                        self._send_json({"result": result})
                        return
                    result = None
                    with SESSION_LOCK:
                        for token, entry in list(SESSIONS.items()):
                            if entry[0] == actor["username"]:
                                SESSIONS[token] = (entry[0], entry[1], time.monotonic())
                    for heartbeat_gate_id in APP_STORE.assigned_gate_ids(actor["username"]):
                        assigned_gate = APP_STORE.gate(heartbeat_gate_id)
                        if assigned_gate and assigned_gate["active"]:
                            result = APP_STORE.record_heartbeat("gateman", assigned_gate["station_id"], heartbeat_gate_id, actor["username"])
                            FLEET.add_gate(heartbeat_gate_id).set_communication(result["up"])
                    result = result or APP_STORE.heartbeat_status(gate["station_id"], gate_id, actor["username"])
                elif path == "/api/gateman/password":
                    APP_STORE.change_password(actor["username"], str(payload.get("current_password", "")), str(payload.get("new_password", "")))
                    result = {"password_changed": True}
                    _log_user_event("CREDENTIALS", "INFO", "Gateman changed own credentials", gate_id, actor)
                elif path == "/api/gateman/action":
                    action = str(payload.get("action", ""))
                    actions = {
                        "up_open": lambda: twin.set_boom("UP", "OPEN"),
                        "up_close": lambda: twin.set_boom("UP", "CLOSED"),
                        "dn_open": lambda: twin.set_boom("DN", "OPEN"),
                        "dn_close": lambda: twin.set_boom("DN", "CLOSED"),
                        "lever_lock": lambda: twin.set_lever(True),
                        "lever_unlock": lambda: twin.set_lever(False),
                    }
                    if action not in actions:
                        raise ValueError("Unknown Gateman action")
                    actions[action]()
                    _log_user_event("OPERATOR", "INFO", f"Gateman performed simulated action: {action}", gate_id, actor, {"action": action})
                    result = {"action": action, "state": twin.snapshot()["physical"]}
                elif path == "/api/gateman/confirm":
                    if not APP_STORE.heartbeat_status(gate["station_id"], gate_id)["up"]:
                        raise ValueError("Station/Gateman communication is OFF or waiting for heartbeat")
                    twin.confirm()
                    result = APP_STORE.send_message(gate_id, actor, "station_master", "GATE_STATUS", "Gateman confirms both booms closed and lever locked")
                    _log_user_event("GATE_CONFIRMATION", "INFO", "Gateman confirmation pulse sent to Station Master", gate_id, actor, {"message_id": result["message_id"], "pulse_id": result["pulse_id"]})
                elif path == "/api/gateman/attention":
                    if not APP_STORE.heartbeat_status(gate["station_id"], gate_id)["up"]:
                        raise ValueError("Station/Gateman communication is OFF or waiting for heartbeat")
                    message = str(payload.get("message", "Gateman requests Station Master attention")).strip() or "Gateman requests Station Master attention"
                    result = APP_STORE.send_message(gate_id, actor, "station_master", "ATTENTION", message)
                    _log_user_event("PULSE", "WARN", "Gateman attention pulse sent to Station Master", gate_id, actor, {"message_id": result["message_id"], "pulse_id": result["pulse_id"]})
                elif path == "/api/gateman/ack":
                    if not APP_STORE.heartbeat_status(gate["station_id"], gate_id)["up"]:
                        raise ValueError("Station/Gateman communication is OFF or waiting for heartbeat")
                    message_id = str(payload.get("message_id", ""))
                    visible = next((m for m in APP_STORE.messages([gate_id]) if m["message_id"] == message_id), None)
                    if visible is None:
                        raise ValueError("Message not found for this gate")
                    result = APP_STORE.acknowledge_message(message_id, actor)
                    pulse = APP_STORE.send_message(gate_id, actor, "station_master", "ACKNOWLEDGEMENT", f"{actor['display_name']} acknowledged your message", requires_ack=False)
                    _log_user_event("ACK", "INFO", "Station Master message acknowledged; return pulse sent", gate_id, actor, {"message_id": message_id, "pulse_id": pulse["pulse_id"]})
                else:
                    self._send_json({"error": "Not found"}, 404)
                    return
                self._send_json({"result": result})
                return

            if path.startswith("/api/sim/") and self._host_role() != "admin":
                self._send_json({"error": "Not found"}, 404)
                return

            if path == "/api/sim/add-gate":
                twin = FLEET.add_gate()
                self._send_json(twin.snapshot())
                return
            twin = FLEET.get(payload.get("gate_id"))
            if path == "/api/sim/boom":
                twin.set_boom(payload.get("side", ""), payload.get("position", ""))
            elif path == "/api/sim/lever":
                twin.set_lever(payload.get("locked"))
            elif path == "/api/sim/sensor":
                twin.set_sensor(payload.get("side", ""), payload.get("channel", ""), payload.get("healthy"), payload.get("forced_position"))
            elif path == "/api/sim/lever-sensor":
                twin.set_lever_sensor(payload.get("healthy"))
            elif path == "/api/sim/communication":
                twin.set_communication(payload.get("up"))
            elif path == "/api/sim/temperature":
                twin.set_temperature(payload.get("celsius"))
            elif path == "/api/sim/ac-power":
                twin.set_ac_power(payload.get("available"))
            elif path == "/api/sim/battery":
                twin.set_battery_remaining(payload.get("hours"))
            elif path == "/api/gateman/confirm":
                twin.confirm()
            elif path == "/api/sim/security-event":
                twin.security_event(payload.get("kind", "unknown_login"))
            elif path == "/api/sim/surge-event":
                twin.surge_event()
            elif path == "/api/sim/reset":
                twin.reset()
            else:
                self._send_json({"error": "Not found"}, 404)
                return
            self._send_json(twin.snapshot())
        except ValueError as exc:
            status = 404 if str(exc).startswith("Unknown gate:") else 400
            self._send_json({"error": str(exc)}, status)
        except PermissionError as exc:
            self._send_json({"error": str(exc)}, 403)
        except (TypeError, json.JSONDecodeError) as exc:
            self._send_json({"error": str(exc)}, 400)

    def _send_json(self, value: dict[str, Any], status: int = 200, headers: list[tuple[str, str]] | None = None) -> None:
        body = json.dumps(value).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        for name, header_value in headers or []:
            self.send_header(name, header_value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path: Path, content_type: str) -> None:
        try:
            body = path.read_bytes()
        except OSError:
            self.send_error(500, "UI file unavailable")
            return
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt: str, *args: object) -> None:
        print("[digital-twin] " + fmt % args)


if __name__ == "__main__":
    addresses = ("127.0.0.1", "127.0.0.2", "127.0.0.3")
    role_names = {"127.0.0.1": "Admin", "127.0.0.2": "Station Master", "127.0.0.3": "Gateman"}
    servers: list[ThreadingHTTPServer] = []
    try:
        for host in addresses:
            server = ThreadingHTTPServer((host, 8000), TwinHandler)
            server.daemon_threads = True
            servers.append(server)
            threading.Thread(target=server.serve_forever, name=f"http-{host}", daemon=True).start()
            print(f"{role_names[host]} interface: http://{host}:8000", flush=True)
        print("Shared local twin: one process, one runtime, one SQLite database; simulation only.", flush=True)
        threading.Event().wait()
    except KeyboardInterrupt:
        print("\nStopping digital twin servers…", flush=True)
    finally:
        for server in servers:
            server.shutdown()
            server.server_close()
