import sqlite3
import json
from datetime import datetime, timezone
from pathlib import Path

from app.models.events import AlarmEvent


class EventStore:
    def __init__(self, db_path: str) -> None:
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_tables()

    def _init_tables(self) -> None:
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                fingerprint TEXT NOT NULL,
                site_id TEXT NOT NULL,
                inverter_id TEXT,
                event_code TEXT NOT NULL,
                fault_type TEXT NOT NULL DEFAULT 'fault',
                severity TEXT NOT NULL,
                status TEXT NOT NULL,
                message TEXT NOT NULL,
                detected_at TEXT NOT NULL,
                cleared_at TEXT,
                raw_payload TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )
        self._ensure_events_fault_type_column()
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS active_faults (
                fingerprint TEXT PRIMARY KEY,
                site_id TEXT NOT NULL,
                inverter_id TEXT,
                event_code TEXT NOT NULL,
                fault_type TEXT NOT NULL,
                severity TEXT NOT NULL,
                message TEXT NOT NULL,
                opened_at TEXT NOT NULL,
                last_seen_at TEXT NOT NULL
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                fingerprint TEXT NOT NULL,
                channel TEXT NOT NULL,
                recipient TEXT NOT NULL,
                sent_at TEXT NOT NULL,
                success INTEGER NOT NULL,
                error TEXT
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS generation_points (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                site_id TEXT NOT NULL,
                collected_at TEXT NOT NULL,
                power_w REAL NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(site_id, collected_at)
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS packets (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                endpoint TEXT NOT NULL,
                status_code INTEGER NOT NULL,
                latency_ms INTEGER NOT NULL,
                received_at TEXT NOT NULL,
                payload_json TEXT,
                created_at TEXT NOT NULL
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS poll_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                fetched_at TEXT NOT NULL,
                success INTEGER NOT NULL,
                error TEXT,
                latency_ms INTEGER,
                events_count INTEGER NOT NULL,
                open_events_count INTEGER NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )
        self.conn.commit()

    def _ensure_events_fault_type_column(self) -> None:
        cols = self.conn.execute("PRAGMA table_info(events)").fetchall()
        names = {c[1] for c in cols}
        if "fault_type" not in names:
            self.conn.execute("ALTER TABLE events ADD COLUMN fault_type TEXT NOT NULL DEFAULT 'fault'")

    def save_event(self, event: AlarmEvent) -> None:
        existing = self.conn.execute(
            """
            SELECT id FROM events
            WHERE fingerprint = ? AND status = ? AND detected_at = ?
            LIMIT 1
            """,
            (
                event.fingerprint,
                event.status,
                event.detected_at.isoformat(),
            ),
        ).fetchone()
        if existing:
            return

        self.conn.execute(
            """
            INSERT INTO events (
                fingerprint, site_id, inverter_id, event_code, fault_type, severity, status,
                message, detected_at, cleared_at, raw_payload, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event.fingerprint,
                event.site_id,
                event.inverter_id,
                event.event_code,
                event.fault_type,
                event.severity,
                event.status,
                event.message,
                event.detected_at.isoformat(),
                event.cleared_at.isoformat() if event.cleared_at else None,
                str(event.raw_payload),
                datetime.now(timezone.utc).isoformat(),
            ),
        )
        self.conn.commit()

    def is_fault_active(self, fingerprint: str) -> bool:
        row = self.conn.execute(
            "SELECT fingerprint FROM active_faults WHERE fingerprint = ? LIMIT 1",
            (fingerprint,),
        ).fetchone()
        return row is not None

    def upsert_active_fault(self, event: AlarmEvent, seen_at: str) -> None:
        self.conn.execute(
            """
            INSERT INTO active_faults (
                fingerprint, site_id, inverter_id, event_code, fault_type, severity,
                message, opened_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(fingerprint) DO UPDATE SET
                severity=excluded.severity,
                message=excluded.message,
                last_seen_at=excluded.last_seen_at
            """,
            (
                event.fingerprint,
                event.site_id,
                event.inverter_id,
                event.event_code,
                event.fault_type,
                event.severity,
                event.message,
                event.detected_at.isoformat(),
                seen_at,
            ),
        )
        self.conn.commit()

    def recover_missing_faults(self, active_fingerprints: set[str], recovered_at: str) -> list[dict]:
        rows = self.conn.execute(
            """
            SELECT * FROM active_faults
            """
        ).fetchall()
        recovered: list[dict] = []
        for row in rows:
            item = dict(row)
            if item["fingerprint"] in active_fingerprints:
                continue
            recovered.append(item)

        if not recovered:
            return []

        self.conn.executemany(
            "DELETE FROM active_faults WHERE fingerprint = ?",
            [(item["fingerprint"],) for item in recovered],
        )
        self.conn.commit()
        return recovered

    def active_faults(self, limit: int = 100) -> list[dict]:
        rows = self.conn.execute(
            """
            SELECT * FROM active_faults
            ORDER BY opened_at DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]

    def cleanup_placeholder_events(self) -> int:
        cursor = self.conn.execute(
            """
            DELETE FROM events
            WHERE event_code = 'UNKNOWN'
              AND message LIKE 'root.%'
            """
        )
        self.conn.commit()
        return cursor.rowcount or 0

    def get_last_notification_time(self, fingerprint: str, channel: str) -> datetime | None:
        row = self.conn.execute(
            """
            SELECT sent_at FROM notifications
            WHERE fingerprint = ? AND channel = ?
            ORDER BY id DESC
            LIMIT 1
            """,
            (fingerprint, channel),
        ).fetchone()
        if not row:
            return None
        return datetime.fromisoformat(row["sent_at"])

    def save_notification(self, fingerprint: str, channel: str, recipient: str, success: bool, error: str | None = None) -> None:
        self.conn.execute(
            """
            INSERT INTO notifications (fingerprint, channel, recipient, sent_at, success, error)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                fingerprint,
                channel,
                recipient,
                datetime.now(timezone.utc).isoformat(),
                1 if success else 0,
                error,
            ),
        )
        self.conn.commit()

    def recent_events(self, limit: int = 100) -> list[dict]:
        rows = self.conn.execute(
            """
            SELECT * FROM events
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]

    def all_events(self, limit: int = 5000) -> list[dict]:
        rows = self.conn.execute(
            """
            SELECT * FROM events
            ORDER BY detected_at DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]

    def fault_stats(self) -> list[dict]:
        """Get lifetime statistics per fault code with current status."""
        rows = self.conn.execute(
            """
            WITH latest_events AS (
                SELECT event_code, status, detected_at, cleared_at,
                       ROW_NUMBER() OVER (PARTITION BY event_code ORDER BY id DESC) as rn
                FROM events
            ),
            stats AS (
                SELECT
                    e.event_code,
                    e.fault_type,
                    e.severity,
                    MIN(e.detected_at) as first_occurred,
                    MAX(CASE WHEN e.status = 'recovered' THEN e.cleared_at END) as last_recovered,
                    MAX(e.detected_at) as last_occurred,
                    COUNT(*) as total_occurrences,
                    le.status as current_status
                FROM events e
                LEFT JOIN latest_events le ON e.event_code = le.event_code AND le.rn = 1
                GROUP BY e.event_code, e.fault_type, e.severity, le.status
            )
            SELECT * FROM stats
            ORDER BY first_occurred DESC
            """
        ).fetchall()
        return [dict(r) for r in rows]

    def all_fault_codes_history(self, limit: int = 500) -> list[dict]:
        """Get all unique fault codes from local database history, deduplicated and sorted by most recent."""
        rows = self.conn.execute(
            """
            SELECT
                event_code,
                fault_type,
                severity,
                message,
                MAX(detected_at) as last_detected,
                COUNT(*) as total_occurrences
            FROM events
            GROUP BY event_code
            ORDER BY last_detected DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        
        result = []
        for row in rows:
            result.append({
                "alarmCode": dict(row)["event_code"],
                "alarmName": dict(row)["message"],
                "gmtCreate": dict(row)["last_detected"],
                "fault_type": dict(row)["fault_type"],
                "severity": dict(row)["severity"],
                "total_occurrences": dict(row)["total_occurrences"],
            })
        
        return result

    def recent_fault_events(self, status: str, limit: int = 200) -> list[dict]:
        rows = self.conn.execute(
            """
            SELECT * FROM events
            WHERE status = ?
            ORDER BY id DESC
            LIMIT ?
            """,
            (status, limit),
        ).fetchall()
        return [dict(r) for r in rows]

    def get_ongoing_faults(self, limit: int = 300) -> list[dict]:
        """Get faults that are currently ONGOING (latest event status is 'occurred')."""
        rows = self.conn.execute(
            """
            WITH latest_events AS (
                SELECT event_code, fingerprint, site_id, inverter_id, 
                       fault_type, severity, message, status,
                       detected_at, cleared_at, id,
                       ROW_NUMBER() OVER (PARTITION BY event_code ORDER BY id DESC) as rn
                FROM events
            )
            SELECT event_code, fingerprint, site_id, inverter_id, 
                   fault_type, severity, message, status,
                   detected_at, cleared_at
            FROM latest_events
            WHERE rn = 1 AND status = 'occurred'
            ORDER BY detected_at DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]

    def get_recovered_faults(self, limit: int = 300) -> list[dict]:
        """Get faults that are RECOVERED (latest event status is 'recovered')."""
        rows = self.conn.execute(
            """
            WITH latest_events AS (
                SELECT event_code, fingerprint, site_id, inverter_id, 
                       fault_type, severity, message, status,
                       detected_at, cleared_at, id,
                       ROW_NUMBER() OVER (PARTITION BY event_code ORDER BY id DESC) as rn
                FROM events
            )
            SELECT event_code, fingerprint, site_id, inverter_id, 
                   fault_type, severity, message, status,
                   detected_at, cleared_at
            FROM latest_events
            WHERE rn = 1 AND status = 'recovered'
            ORDER BY cleared_at DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]

    def save_generation_points(self, points: list[dict]) -> None:
        if not points:
            return
        rows = []
        now = datetime.now(timezone.utc).isoformat()
        for point in points:
            rows.append(
                (
                    point["site_id"],
                    point["collected_at"],
                    point["power_w"],
                    now,
                )
            )
        self.conn.executemany(
            """
            INSERT OR IGNORE INTO generation_points (site_id, collected_at, power_w, created_at)
            VALUES (?, ?, ?, ?)
            """,
            rows,
        )
        self.conn.commit()

    def recent_generation_points(self, limit: int = 288) -> list[dict]:
        rows = self.conn.execute(
            """
            SELECT site_id, collected_at, power_w
            FROM generation_points
            ORDER BY collected_at DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in reversed(rows)]

    def has_generation_points(self) -> bool:
        row = self.conn.execute("SELECT COUNT(1) AS cnt FROM generation_points").fetchone()
        return bool(row and int(row["cnt"]) > 0)

    def save_packets(self, packets: list[dict]) -> None:
        if not packets:
            return
        rows = []
        now = datetime.now(timezone.utc).isoformat()
        for packet in packets:
            rows.append(
                (
                    packet.get("endpoint", "unknown"),
                    int(packet.get("status_code", 0)),
                    int(packet.get("latency_ms", 0)),
                    packet.get("received_at") or now,
                    json.dumps(packet.get("payload", {}), default=str),
                    now,
                )
            )
        self.conn.executemany(
            """
            INSERT INTO packets (endpoint, status_code, latency_ms, received_at, payload_json, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
        self.conn.commit()

    def recent_packets(self, limit: int = 20) -> list[dict]:
        rows = self.conn.execute(
            """
            SELECT endpoint, status_code, latency_ms, received_at, payload_json
            FROM packets
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        items = []
        for row in rows:
            item = dict(row)
            try:
                item["payload"] = json.loads(item.pop("payload_json") or "{}")
            except json.JSONDecodeError:
                item["payload"] = item.pop("payload_json")
            items.append(item)
        return items

    def save_poll_run(
        self,
        fetched_at: str,
        success: bool,
        error: str | None,
        latency_ms: int | None,
        events_count: int,
        open_events_count: int,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO poll_runs (fetched_at, success, error, latency_ms, events_count, open_events_count, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                fetched_at,
                1 if success else 0,
                error,
                latency_ms,
                events_count,
                open_events_count,
                datetime.now(timezone.utc).isoformat(),
            ),
        )
        self.conn.commit()

    def recent_poll_runs(self, limit: int = 60) -> list[dict]:
        rows = self.conn.execute(
            """
            SELECT fetched_at, success, error, latency_ms, events_count, open_events_count
            FROM poll_runs
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]
