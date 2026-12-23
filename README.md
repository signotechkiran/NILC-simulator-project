# NILC Twin Sim

Phase 1 is a local, hardware-free digital twin of the NILC gate-status system. It uses Python's standard library, HTML/CSS/JavaScript, and SQLite. AWS, MQTT, router, physical sensors, and railway controls are intentionally not connected yet.

## Start the simulation

Requires Python 3.10 or newer. From this folder run:

```powershell
python .\app.py
```

Open the Admin portal at `http://127.0.0.1:8000`. The simulation event log and station records are stored in `data/simulation.sqlite3`.

The role-separated application is served from three loopback addresses by one Python process. Each address has its own browser login cookie; all share the same simulated gates, messages, and SQLite history:

- Admin: `http://127.0.0.1:8000`
- Station Master: `http://127.0.0.2:8000`
- Gateman: `http://127.0.0.3:8000`

Role routes are `/admin`, `/sm`, and `/gateman` on their respective addresses.

- Admin: `admin` / `admin123`
- Station Master: `sm1` / `sm123456`
- Gateman: `gate1` / `gate12345`

Admin can configure stations and LC limits, manage multiple Station Masters and Gatemen per station, assign Gatemen to multiple gates, set employee IDs, reset Station Master passwords, and review the audit log. Station Masters see station-wide Gateman login status, send train details and alerts, acknowledge messages, reset Gateman passwords, and change their own passwords. Gatemans see Station Masters logged into their station, can operate virtual boom/lever state, confirm closure, and send alerts. Both operator interfaces send a software heartbeat every five seconds; their ON/OFF switches control it. Pending alerts blink until acknowledged.

The twin starts with both virtual booms closed and the lever locked. The Gateman display shows green; the Station Master sees no closure status until the Gateman presses the confirmation button. Use the controls to explore boom changes, sensor redundancy/faults, communication loss, temperature, power, and security alerts.

Heartbeats and alerts are simulated software events; they do not produce electrical outputs. Accounts and metadata are local demo data. **Simulation only:** never use this application for train operation. Read [the Phase 1 guide](docs/phase-one.md) and [the architecture and learning plan](docs/architecture.md) for modeled behaviors, limits, and next integration stages.
