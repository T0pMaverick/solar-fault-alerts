"""PostgreSQL-based event store with proper schema, indexing, and deduplication."""
import json
from datetime import datetime, timezone
from typing import Any

try:
    import psycopg2
    import psycopg2.extras
    import psycopg2.pool
    HAS_PSYCOPG2 = True
except ImportError:
    HAS_PSYCOPG2 = False

from app.models.events import AlarmEvent


class PostgresEventStore:
    """PostgreSQL event store with connection pooling and optimized queries."""
    
    def __init__(self, database_url: str) -> None:
        if not HAS_PSYCOPG2:
            raise RuntimeError("psycopg2 is required for PostgreSQL support. Install: pip install psycopg2-binary")
        
        self.database_url = database_url
        # Create connection pool
        self.pool = psycopg2.pool.SimpleConnectionPool(1, 5, database_url)
        self._init_schema()

    def _get_conn(self):
        """Get a connection from the pool."""
        return self.pool.getconn()

    def _put_conn(self, conn):
        """Return a connection to the pool."""
        self.pool.putconn(conn)

    def _init_schema(self) -> None:
        """Initialize PostgreSQL schema with proper indexing and constraints."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            
            # Events table with deduplication constraint
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    id BIGSERIAL PRIMARY KEY,
                    fingerprint VARCHAR(64) NOT NULL,
                    site_id VARCHAR(50) NOT NULL,
                    inverter_id VARCHAR(100),
                    event_code VARCHAR(50) NOT NULL,
                    fault_type VARCHAR(50) NOT NULL DEFAULT 'fault',
                    severity VARCHAR(20) NOT NULL,
                    status VARCHAR(20) NOT NULL,
                    message TEXT NOT NULL,
                    detected_at TIMESTAMP WITH TIME ZONE NOT NULL,
                    cleared_at TIMESTAMP WITH TIME ZONE,
                    raw_payload JSONB NOT NULL,
                    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
                    
                    -- Deduplication constraint: unique per fingerprint + status + detected_at
                    UNIQUE(fingerprint, status, detected_at)
                )
            """)
            
            # Active faults state table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS active_faults (
                    fingerprint VARCHAR(64) PRIMARY KEY,
                    site_id VARCHAR(50) NOT NULL,
                    inverter_id VARCHAR(100),
                    event_code VARCHAR(50) NOT NULL,
                    fault_type VARCHAR(50) NOT NULL,
                    severity VARCHAR(20) NOT NULL,
                    message TEXT NOT NULL,
                    opened_at TIMESTAMP WITH TIME ZONE NOT NULL,
                    last_seen_at TIMESTAMP WITH TIME ZONE NOT NULL,
                    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
                )
            """)
            
            # Generation history table
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS generation_points (
                    id BIGSERIAL PRIMARY KEY,
                    site_id VARCHAR(50) NOT NULL,
                    collected_at TIMESTAMP WITH TIME ZONE NOT NULL,
                    power_w REAL NOT NULL,
                    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
                    
                    UNIQUE(site_id, collected_at)
                )
            """)
            
            # Packet logs
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS packets (
                    id BIGSERIAL PRIMARY KEY,
                    endpoint VARCHAR(255) NOT NULL,
                    status_code INTEGER NOT NULL,
                    latency_ms INTEGER NOT NULL,
                    received_at TIMESTAMP WITH TIME ZONE NOT NULL,
                    payload_json JSONB,
                    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
                )
            """)
            
            # Poll runs
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS poll_runs (
                    id BIGSERIAL PRIMARY KEY,
                    fetched_at TIMESTAMP WITH TIME ZONE NOT NULL,
                    success BOOLEAN NOT NULL,
                    error TEXT,
                    latency_ms INTEGER,
                    events_count INTEGER NOT NULL DEFAULT 0,
                    open_events_count INTEGER NOT NULL DEFAULT 0,
                    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
                )
            """)
            
            # Notifications log
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS notifications (
                    id BIGSERIAL PRIMARY KEY,
                    fingerprint VARCHAR(64) NOT NULL,
                    channel VARCHAR(20) NOT NULL,
                    recipient VARCHAR(255) NOT NULL,
                    sent_at TIMESTAMP WITH TIME ZONE NOT NULL,
                    success BOOLEAN NOT NULL,
                    error TEXT,
                    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
                )
            """)
            
            # System settings (singleton table for runtime configuration)
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS system_settings (
                    id INTEGER PRIMARY KEY DEFAULT 1,
                    poll_interval_seconds INTEGER NOT NULL DEFAULT 60,
                    reminder_interval_seconds INTEGER NOT NULL DEFAULT 60,
                    ntfy_enabled BOOLEAN NOT NULL DEFAULT TRUE,
                    email_enabled BOOLEAN NOT NULL DEFAULT FALSE,
                    sms_enabled BOOLEAN NOT NULL DEFAULT FALSE,
                    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
                    CONSTRAINT only_one_row CHECK (id = 1)
                )
            """)
            
            # Ensure we have at least one row in system_settings
            cursor.execute("""
                INSERT INTO system_settings (id, poll_interval_seconds, reminder_interval_seconds, 
                                            ntfy_enabled, email_enabled, sms_enabled, updated_at) 
                VALUES (1, 60, 60, TRUE, FALSE, FALSE, NOW())
                ON CONFLICT (id) DO NOTHING
            """)
            
            # System metrics table - captures all metrics incrementally at each poll
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS system_metrics (
                    id BIGSERIAL PRIMARY KEY,
                    site_id VARCHAR(50) NOT NULL,
                    station_name VARCHAR(255),
                    pv_power_w REAL,
                    load_w REAL,
                    grid_w REAL,
                    battery_soc REAL,
                    inverter_temp_c REAL,
                    day_energy_kwh REAL,
                    total_energy_kwh REAL,
                    collected_at TIMESTAMP WITH TIME ZONE NOT NULL,
                    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
                    
                    -- Allow one entry per site per minute
                    UNIQUE(site_id, collected_at)
                )
            """)
            
            # Create indexes for common queries
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_fingerprint 
                ON events(fingerprint)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_event_code 
                ON events(event_code)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_status 
                ON events(status)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_detected_at 
                ON events(detected_at DESC)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_active_faults_event_code 
                ON active_faults(event_code)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_generation_collected_at 
                ON generation_points(collected_at DESC)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_packets_received_at 
                ON packets(received_at DESC)
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS idx_notifications_fingerprint 
                ON notifications(fingerprint, channel)
            """)
            
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            self._put_conn(conn)

    def save_event(self, event: AlarmEvent) -> None:
        """Save event with automatic deduplication."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO events (
                    fingerprint, site_id, inverter_id, event_code, fault_type, 
                    severity, status, message, detected_at, cleared_at, raw_payload, created_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (fingerprint, status, detected_at) DO NOTHING
            """, (
                event.fingerprint,
                event.site_id,
                event.inverter_id,
                event.event_code,
                event.fault_type,
                event.severity,
                event.status,
                event.message,
                event.detected_at,
                event.cleared_at,
                json.dumps(event.raw_payload, default=str),
                datetime.now(timezone.utc),
            ))
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            self._put_conn(conn)

    def upsert_active_fault(self, event: AlarmEvent, seen_at: str) -> None:
        """Update or insert active fault with timestamp."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO active_faults (
                    fingerprint, site_id, inverter_id, event_code, fault_type, 
                    severity, message, opened_at, last_seen_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT(fingerprint) DO UPDATE SET
                    severity=EXCLUDED.severity,
                    message=EXCLUDED.message,
                    last_seen_at=EXCLUDED.last_seen_at,
                    updated_at=NOW()
            """, (
                event.fingerprint,
                event.site_id,
                event.inverter_id,
                event.event_code,
                event.fault_type,
                event.severity,
                event.message,
                event.detected_at,
                seen_at,
            ))
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            self._put_conn(conn)

    def is_fault_active(self, fingerprint: str) -> bool:
        """Check if fault is currently active."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT 1 FROM active_faults WHERE fingerprint = %s LIMIT 1",
                (fingerprint,)
            )
            return cursor.fetchone() is not None
        finally:
            self._put_conn(conn)

    def has_recovered_event(self, fingerprint: str, detected_at: str) -> bool:
        """Check if a recovered event already exists for this fingerprint and detected_at time."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute(
                """SELECT 1 FROM events 
                   WHERE fingerprint = %s AND status = 'recovered' AND detected_at = %s 
                   LIMIT 1""",
                (fingerprint, detected_at)
            )
            return cursor.fetchone() is not None
        finally:
            self._put_conn(conn)

    def recover_missing_faults(self, active_fingerprints: set[str], recovered_at: str) -> list[dict]:
        """Mark faults not in active set as recovered."""
        import logging
        logger = logging.getLogger(__name__)
        
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            
            # First, try to get from active_faults table
            placeholders = ','.join(['%s'] * len(active_fingerprints)) if active_fingerprints else "'none'"
            query = f"""
                SELECT fingerprint, site_id, inverter_id, event_code, fault_type, 
                       severity, message, opened_at FROM active_faults
                WHERE fingerprint NOT IN ({placeholders})
            """
            cursor.execute(query, list(active_fingerprints) if active_fingerprints else [])
            recovered = [dict(zip([desc[0] for desc in cursor.description], row)) for row in cursor.fetchall()]
            
            # If active_faults is empty but we still have occurred events not in active set,
            # also get those from the events table (fallback for recovery consistency)
            if not recovered:
                cursor.execute("""
                    SELECT DISTINCT fingerprint, site_id, inverter_id, event_code, 
                           fault_type, severity, message, detected_at as opened_at
                    FROM events 
                    WHERE status = 'occurred' AND fingerprint IS NOT NULL
                    LIMIT 100
                """)
                potential_recovered = [dict(zip([desc[0] for desc in cursor.description], row)) for row in cursor.fetchall()]
                # Filter to only those NOT in the active set
                recovered = [f for f in potential_recovered if f['fingerprint'] not in active_fingerprints]
                
                logger.info(f"Fallback recovery: found {len(potential_recovered)} potential, {len(recovered)} not in active set")
            
            # Mark them as recovered:
            # 1. First check if a recovered event already exists for this fingerprint/detected_at
            # 2. If not, create one by updating status
            # 3. Delete from active_faults to mark as no longer active
            
            for fault in recovered:
                fingerprint = fault['fingerprint']
                opened_at = fault['opened_at']
                
                # Check if recovery event already exists
                cursor.execute("""
                    SELECT 1 FROM events
                    WHERE fingerprint = %s AND status = 'recovered' AND detected_at = %s
                """, (fingerprint, opened_at))
                
                recovery_exists = cursor.fetchone() is not None
                
                if not recovery_exists:
                    # Try to update occurred event to recovered
                    # Use ON CONFLICT DO NOTHING to silently ignore duplicate key errors
                    cursor.execute("""
                        UPDATE events 
                        SET status = 'recovered', cleared_at = %s
                        WHERE fingerprint = %s AND status = 'occurred'
                    """, (recovered_at, fingerprint))
                    
                    logger.debug(f"Updated recovery status for fingerprint {fingerprint}")
                else:
                    logger.debug(f"Recovery event already exists for fingerprint {fingerprint}")
                
                # Always delete from active_faults to mark as recovered
                cursor.execute("DELETE FROM active_faults WHERE fingerprint = %s", (fingerprint,))
            
            conn.commit()
            return recovered
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            self._put_conn(conn)

    def active_faults(self, limit: int = 100) -> list[dict]:
        """Get currently active faults."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            cursor.execute("""
                SELECT * FROM active_faults
                ORDER BY opened_at DESC
                LIMIT %s
            """, (limit,))
            return [dict(row) for row in cursor.fetchall()]
        finally:
            self._put_conn(conn)

    def recent_events(self, limit: int = 100) -> list[dict]:
        """Get recent events."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            cursor.execute("""
                SELECT * FROM events
                ORDER BY id DESC
                LIMIT %s
            """, (limit,))
            return [dict(row) for row in cursor.fetchall()]
        finally:
            self._put_conn(conn)

    def recent_fault_events(self, status: str, limit: int = 200) -> list[dict]:
        """Get fault events by status."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            cursor.execute("""
                SELECT * FROM events
                WHERE status = %s
                ORDER BY id DESC
                LIMIT %s
            """, (status, limit))
            return [dict(row) for row in cursor.fetchall()]
        finally:
            self._put_conn(conn)

    def get_ongoing_faults(self, limit: int = 300) -> list[dict]:
        """Get faults that are currently ONGOING (latest event status is 'occurred')."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            cursor.execute("""
                WITH latest_events AS (
                    SELECT DISTINCT ON (event_code)
                        event_code, fingerprint, site_id, inverter_id, 
                        fault_type, severity, message, status,
                        detected_at, cleared_at, id
                    FROM events
                    ORDER BY event_code, id DESC
                )
                SELECT * FROM latest_events
                WHERE status = 'occurred'
                ORDER BY detected_at DESC
                LIMIT %s
            """, (limit,))
            return [dict(row) for row in cursor.fetchall()]
        finally:
            self._put_conn(conn)

    def get_recovered_faults(self, limit: int = 300) -> list[dict]:
        """Get faults that are RECOVERED (latest event status is 'recovered')."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            cursor.execute("""
                WITH latest_events AS (
                    SELECT DISTINCT ON (event_code)
                        event_code, fingerprint, site_id, inverter_id, 
                        fault_type, severity, message, status,
                        detected_at, cleared_at, id
                    FROM events
                    ORDER BY event_code, id DESC
                )
                SELECT * FROM latest_events
                WHERE status = 'recovered'
                ORDER BY cleared_at DESC
                LIMIT %s
            """, (limit,))
            return [dict(row) for row in cursor.fetchall()]
        finally:
            self._put_conn(conn)

    def save_generation_points(self, points: list[dict]) -> None:
        """Save multiple generation points."""
        if not points:
            return
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            for point in points:
                cursor.execute("""
                    INSERT INTO generation_points (site_id, collected_at, power_w, created_at)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT(site_id, collected_at) DO NOTHING
                """, (
                    point["site_id"],
                    point["collected_at"],
                    point["power_w"],
                    datetime.now(timezone.utc),
                ))
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            self._put_conn(conn)

    def save_system_metrics(self, metrics: dict) -> None:
        """Save system metrics snapshot (all instantaneous readings from SEMS poll).
        
        Args:
            metrics: Dictionary with keys:
                - site_id, station_name
                - pv_power_w, load_w, grid_w
                - battery_soc, inverter_temp_c
                - day_energy_kwh, total_energy_kwh
                - collected_at (ISO timestamp)
        """
        if not metrics or not metrics.get("site_id"):
            return
        
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO system_metrics (
                    site_id, station_name, pv_power_w, load_w, grid_w,
                    battery_soc, inverter_temp_c, day_energy_kwh, total_energy_kwh,
                    collected_at, created_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT(site_id, collected_at) DO UPDATE SET
                    station_name = EXCLUDED.station_name,
                    pv_power_w = EXCLUDED.pv_power_w,
                    load_w = EXCLUDED.load_w,
                    grid_w = EXCLUDED.grid_w,
                    battery_soc = EXCLUDED.battery_soc,
                    inverter_temp_c = EXCLUDED.inverter_temp_c,
                    day_energy_kwh = EXCLUDED.day_energy_kwh,
                    total_energy_kwh = EXCLUDED.total_energy_kwh
            """, (
                metrics.get("site_id"),
                metrics.get("station_name"),
                metrics.get("pv_power_w"),
                metrics.get("load_w"),
                metrics.get("grid_w"),
                metrics.get("battery_soc"),
                metrics.get("inverter_temp_c"),
                metrics.get("day_energy_kwh"),
                metrics.get("total_energy_kwh"),
                metrics.get("collected_at"),
                datetime.now(timezone.utc),
            ))
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            self._put_conn(conn)

    def recent_system_metrics(self, site_id: str | None = None, limit: int = 1440) -> list[dict]:
        """Get recent system metrics (last 24 hours at 1-min intervals).
        
        Args:
            site_id: Optional specific site to filter by
            limit: Max records to return
            
        Returns:
            List of metrics dicts ordered by collected_at DESC
        """
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            if site_id:
                cursor.execute("""
                    SELECT site_id, station_name, pv_power_w, load_w, grid_w,
                           battery_soc, inverter_temp_c, day_energy_kwh, total_energy_kwh,
                           collected_at
                    FROM system_metrics
                    WHERE site_id = %s
                    ORDER BY collected_at DESC
                    LIMIT %s
                """, (site_id, limit))
            else:
                cursor.execute("""
                    SELECT site_id, station_name, pv_power_w, load_w, grid_w,
                           battery_soc, inverter_temp_c, day_energy_kwh, total_energy_kwh,
                           collected_at
                    FROM system_metrics
                    ORDER BY collected_at DESC
                    LIMIT %s
                """, (limit,))
            return [dict(row) for row in cursor.fetchall()]
        finally:
            self._put_conn(conn)

    def get_system_metrics_summary(self, site_id: str | None = None, hours: int = 24) -> dict:
        """Get min/max/avg of system metrics over the last N hours.
        
        Returns:
            Dict with min/max/avg for each metric
        """
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            if site_id:
                cursor.execute("""
                    SELECT
                        MIN(pv_power_w) as pv_power_w_min,
                        MAX(pv_power_w) as pv_power_w_max,
                        AVG(pv_power_w) as pv_power_w_avg,
                        MIN(grid_w) as grid_w_min,
                        MAX(grid_w) as grid_w_max,
                        AVG(grid_w) as grid_w_avg,
                        MIN(load_w) as load_w_min,
                        MAX(load_w) as load_w_max,
                        AVG(load_w) as load_w_avg,
                        MIN(battery_soc) as battery_soc_min,
                        MAX(battery_soc) as battery_soc_max,
                        AVG(battery_soc) as battery_soc_avg,
                        MAX(inverter_temp_c) as inverter_temp_c_max,
                        MIN(inverter_temp_c) as inverter_temp_c_min,
                        AVG(inverter_temp_c) as inverter_temp_c_avg,
                        MAX(day_energy_kwh) as day_energy_kwh_max
                    FROM system_metrics
                    WHERE site_id = %s
                    AND collected_at > NOW() - INTERVAL '%s hours'
                """, (site_id, hours))
            else:
                cursor.execute("""
                    SELECT
                        MIN(pv_power_w) as pv_power_w_min,
                        MAX(pv_power_w) as pv_power_w_max,
                        AVG(pv_power_w) as pv_power_w_avg,
                        MIN(grid_w) as grid_w_min,
                        MAX(grid_w) as grid_w_max,
                        AVG(grid_w) as grid_w_avg,
                        MIN(load_w) as load_w_min,
                        MAX(load_w) as load_w_max,
                        AVG(load_w) as load_w_avg,
                        MIN(battery_soc) as battery_soc_min,
                        MAX(battery_soc) as battery_soc_max,
                        AVG(battery_soc) as battery_soc_avg,
                        MAX(inverter_temp_c) as inverter_temp_c_max,
                        MIN(inverter_temp_c) as inverter_temp_c_min,
                        AVG(inverter_temp_c) as inverter_temp_c_avg,
                        MAX(day_energy_kwh) as day_energy_kwh_max
                    FROM system_metrics
                    WHERE collected_at > NOW() - INTERVAL '%s hours'
                """, (hours,))
            row = cursor.fetchone()
            return dict(row) if row else {}
        finally:
            self._put_conn(conn)

    def recent_generation_points(self, limit: int = 288) -> list[dict]:
        """Get recent generation history."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            cursor.execute("""
                SELECT site_id, collected_at, power_w
                FROM generation_points
                ORDER BY collected_at ASC
                LIMIT %s
            """, (limit,))
            return [dict(row) for row in cursor.fetchall()]
        finally:
            self._put_conn(conn)

    def save_packets(self, packets: list[dict]) -> None:
        """Save API packets."""
        if not packets:
            return
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            for packet in packets:
                cursor.execute("""
                    INSERT INTO packets (endpoint, status_code, latency_ms, received_at, payload_json, created_at)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, (
                    packet.get("endpoint", "unknown"),
                    int(packet.get("status_code", 0)),
                    int(packet.get("latency_ms", 0)),
                    packet.get("received_at", datetime.now(timezone.utc).isoformat()),
                    json.dumps(packet.get("payload", {}), default=str),
                    datetime.now(timezone.utc),
                ))
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            self._put_conn(conn)

    def recent_packets(self, limit: int = 20) -> list[dict]:
        """Get recent packets."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            cursor.execute("""
                SELECT endpoint, status_code, latency_ms, received_at, payload_json
                FROM packets
                ORDER BY id DESC
                LIMIT %s
            """, (limit,))
            items = []
            for row in cursor.fetchall():
                item = dict(row)
                payload_data = item.get("payload_json")
                if isinstance(payload_data, dict):
                    item["payload"] = payload_data
                else:
                    try:
                        item["payload"] = json.loads(payload_data or "{}")
                    except (json.JSONDecodeError, TypeError):
                        item["payload"] = {}
                items.append(item)
            return items
        finally:
            self._put_conn(conn)

    def recent_poll_runs(self, limit: int = 60) -> list[dict]:
        """Get recent poll run statistics."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            cursor.execute("""
                SELECT fetched_at, success, error, latency_ms, events_count, open_events_count
                FROM poll_runs
                ORDER BY id DESC
                LIMIT %s
            """, (limit,))
            return [dict(row) for row in cursor.fetchall()]
        finally:
            self._put_conn(conn)

    def save_poll_run(self, fetched_at: str, success: bool, error: str | None, latency_ms: int, events_count: int, open_events_count: int) -> None:
        """Save poll run statistics."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO poll_runs (fetched_at, success, error, latency_ms, events_count, open_events_count, created_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (
                fetched_at,
                success,
                error,
                latency_ms,
                events_count,
                open_events_count,
                datetime.now(timezone.utc),
            ))
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            self._put_conn(conn)

    def all_fault_codes_history(self, limit: int = 500) -> list[dict]:
        """Get all unique fault codes from history."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            cursor.execute("""
                SELECT
                    event_code,
                    fault_type,
                    severity,
                    message,
                    MAX(detected_at) as last_detected,
                    COUNT(*) as total_occurrences
                FROM events
                GROUP BY event_code, fault_type, severity, message
                ORDER BY last_detected DESC
                LIMIT %s
            """, (limit,))
            
            result = []
            for row in cursor.fetchall():
                result.append({
                    "alarmCode": row["event_code"],
                    "alarmName": row["message"],
                    "gmtCreate": row["last_detected"].isoformat() if row["last_detected"] else None,
                    "fault_type": row["fault_type"],
                    "severity": row["severity"],
                    "total_occurrences": row["total_occurrences"],
                })
            return result
        finally:
            self._put_conn(conn)

    def fault_stats(self) -> list[dict]:
        """Get lifetime statistics per fault code with proper active/recovered status."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            # Get comprehensive stats per fault code
            # The current_status is determined by whether it's in active_faults
            cursor.execute("""
                WITH fault_timeline AS (
                    SELECT
                        e.event_code,
                        e.fault_type,
                        e.severity,
                        e.fingerprint,
                        MIN(e.detected_at) as first_occurred,
                        MAX(CASE WHEN e.status = 'recovered' THEN e.cleared_at END) as last_recovered,
                        MAX(e.detected_at) as last_occurred,
                        COUNT(*) as total_occurrences,
                        -- If it's in active_faults, it's currently occurring. Otherwise, it's recovered
                        CASE 
                            WHEN af.fingerprint IS NOT NULL THEN 'occurring'
                            WHEN MAX(CASE WHEN e.status = 'recovered' THEN e.cleared_at END) IS NOT NULL THEN 'recovered'
                            ELSE 'occurred'
                        END as current_status
                    FROM events e
                    LEFT JOIN active_faults af ON e.fingerprint = af.fingerprint
                    GROUP BY e.event_code, e.fault_type, e.severity, e.fingerprint, af.fingerprint
                )
                SELECT DISTINCT
                    event_code, fault_type, severity, first_occurred, last_recovered, 
                    last_occurred, total_occurrences, current_status
                FROM fault_timeline
                ORDER BY first_occurred DESC
            """)
            return [dict(row) for row in cursor.fetchall()]
        finally:
            self._put_conn(conn)

    def close(self) -> None:
        """Close all connections in pool."""
        if hasattr(self, 'pool'):
            self.pool.closeall()

    def cleanup_placeholder_events(self) -> int:
        """Delete placeholder events (UNKNOWN codes with root.* paths)."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute("""
                DELETE FROM events
                WHERE event_code = 'UNKNOWN'
                  AND message LIKE 'root.%'
            """)
            count = cursor.rowcount
            conn.commit()
            return count or 0
        except Exception as e:
            conn.rollback()
            return 0
        finally:
            self._put_conn(conn)

    def has_generation_points(self) -> bool:
        """Check if there are any generation points in database."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT 1 FROM generation_points LIMIT 1")
            return cursor.fetchone() is not None
        finally:
            self._put_conn(conn)

    def all_events(self, limit: int = 5000) -> list[dict]:
        """Get all events."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            cursor.execute("""
                SELECT * FROM events
                ORDER BY detected_at DESC
                LIMIT %s
            """, (limit,))
            return [dict(row) for row in cursor.fetchall()]
        finally:
            self._put_conn(conn)

    def get_last_notification_time(self, fingerprint: str, channel: str):
        """Get last notification time for a fault/channel."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT sent_at FROM notifications
                WHERE fingerprint = %s AND channel = %s
                ORDER BY id DESC
                LIMIT 1
            """, (fingerprint, channel))
            row = cursor.fetchone()
            if row:
                from datetime import datetime
                return datetime.fromisoformat(row[0])
            return None
        finally:
            self._put_conn(conn)

    def save_notification(self, fingerprint: str, channel: str, recipient: str, success: bool, error: str | None = None) -> None:
        """Save notification log entry."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO notifications (fingerprint, channel, recipient, sent_at, success, error, created_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (
                fingerprint,
                channel,
                recipient,
                datetime.now(timezone.utc),
                success,
                error,
                datetime.now(timezone.utc),
            ))
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            self._put_conn(conn)

    def get_system_settings(self) -> dict:
        """Get current system settings from database."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            cursor.execute("""
                SELECT poll_interval_seconds, reminder_interval_seconds, 
                       ntfy_enabled, email_enabled, sms_enabled, updated_at
                FROM system_settings
                WHERE id = 1
            """)
            row = cursor.fetchone()
            if row:
                return dict(row)
            # Fallback to defaults if no row found
            return {
                "poll_interval_seconds": 60,
                "reminder_interval_seconds": 60,
                "ntfy_enabled": True,
                "email_enabled": False,
                "sms_enabled": False,
                "updated_at": datetime.now(timezone.utc)
            }
        finally:
            self._put_conn(conn)

    def update_system_settings(self, poll_interval: int, reminder_interval: int, 
                               ntfy_enabled: bool, email_enabled: bool, sms_enabled: bool) -> None:
        """Update system settings in database."""
        conn = self._get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute("""
                UPDATE system_settings
                SET poll_interval_seconds = %s,
                    reminder_interval_seconds = %s,
                    ntfy_enabled = %s,
                    email_enabled = %s,
                    sms_enabled = %s,
                    updated_at = %s
                WHERE id = 1
            """, (
                poll_interval,
                reminder_interval,
                ntfy_enabled,
                email_enabled,
                sms_enabled,
                datetime.now(timezone.utc)
            ))
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            self._put_conn(conn)
