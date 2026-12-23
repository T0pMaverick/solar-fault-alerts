from __future__ import annotations
import logging
from datetime import datetime, timezone

from app.config import settings
from app.integrations.sems_client import SemsClient
from app.models.events import AlarmEvent
from app.services.notifiers import EmailNotifier, SmsNotifier
from app.services.rules import severity_allowed, should_send
from app.services.store import EventStore
import psycopg2


logger = logging.getLogger(__name__)


class AlarmPollingService:
    def __init__(self, sems_client: SemsClient, store: EventStore, email: EmailNotifier, sms: SmsNotifier, ntfy=None, fault_tracker=None) -> None:
        self.sems_client = sems_client
        self.store = store
        self.email = email
        self.sms = sms
        self.ntfy = ntfy
        self.fault_tracker = fault_tracker
        self.last_poll_result: dict = {
            "fetched_at": None,
            "events": 0,
            "open_events_count": 0,
            "notifications_sent": 0,
            "latency_ms": None,
            "packet_count": 0,
        }
        self.last_summary: dict = {}
        self.last_error: str | None = None

    async def run_once(self) -> dict:
        try:
            result = await self.sems_client.fetch_events()
            sent = 0
            now_iso = datetime.now(timezone.utc).isoformat()

            active_fingerprints: set[str] = set()
            active_events_for_tracker = []

            for event in result.events:
                active_fingerprints.add(event.fingerprint)
                was_active = self.store.is_fault_active(event.fingerprint)
                self.store.upsert_active_fault(event, seen_at=now_iso)
                if not was_active:
                    event.status = "occurred"
                    self.store.save_event(event)
                    sent += await self._dispatch_notifications(event)
                
                # Track event for fault tracker
                active_events_for_tracker.append({
                    "fingerprint": event.fingerprint,
                    "event_code": event.event_code,
                    "fault_type": event.fault_type,
                    "inverter_id": event.inverter_id,
                    "message": event.message,
                })

            # Update fault tracker with current active events
            if self.fault_tracker:
                await self.fault_tracker.update_faults(active_events_for_tracker)
                # Send notifications for newly detected faults
                await self.fault_tracker.send_new_fault_notifications()
                self.fault_tracker.clear_newly_notified()

            recovered = []
            try:
                recovered = self.store.recover_missing_faults(active_fingerprints=active_fingerprints, recovered_at=now_iso)
                logger.info(f"Recovered missing faults: {len(recovered)} faults to process")
                for item in recovered:
                    logger.info(f"Processing recovered fault: {item.get('event_code')}")
                    recovered_event = AlarmEvent(
                        site_id=item["site_id"],
                        inverter_id=item.get("inverter_id"),
                        event_code=item["event_code"],
                        fault_type=item.get("fault_type", "fault"),
                        severity=item.get("severity", "warning"),
                        status="recovered",
                        detected_at=datetime.fromisoformat(item["opened_at"]) if isinstance(item["opened_at"], str) else item["opened_at"],
                        cleared_at=datetime.fromisoformat(now_iso),
                        message=item.get("message", item["event_code"]),
                        fingerprint=item["fingerprint"],
                        raw_payload={"lifecycle": "recovered", "opened_at": item["opened_at"], "recovered_at": now_iso},
                    )
                    # Try to save the recovered event, but ignore if it already exists (duplicate key)
                    try:
                        logger.debug(f"Attempting to save recovered event for {item['event_code']}")
                        self.store.save_event(recovered_event)
                        logger.info(f"Successfully saved recovery for {item['event_code']}")
                    except Exception as recovery_err:
                        # If it's a duplicate key error, that's OK - recovery event already exists
                        error_msg = str(recovery_err).lower()
                        if "duplicate key" in error_msg or "unique constraint" in error_msg:
                            logger.info(f"Recovery event already exists (expected) for {item['event_code']}")
                            # Continue without raising - this is expected
                        else:
                            logger.error(f"Unexpected error saving recovery for {item['event_code']}: {recovery_err}")
                            raise  # Re-raise if it's a different error
            except Exception as recovery_loop_err:
                # If ALL recovery events already exist, that's fine - system just had a recovery that already was recorded
                error_msg = str(recovery_loop_err).lower()
                if "duplicate key" in error_msg or "unique constraint" in error_msg:
                    logger.info(f"All recovery events already recorded (normal when re-polling after recovery)")
                    # Don't re-raise - this is expected normal behavior after a recovery happens
                else:
                    logger.error(f"Error in recovery processing: {recovery_loop_err}")
                    raise  # Re-raise unexpected errors

            self.store.save_generation_points(
                [
                    {
                        "site_id": point.site_id,
                        "collected_at": point.collected_at.isoformat(),
                        "power_w": point.power_w,
                    }
                    for point in result.generation_points
                ]
            )
            
            # Save complete system metrics snapshot for this poll
            self.store.save_system_metrics(
                {
                    "site_id": result.summary.site_id,
                    "station_name": result.summary.station_name,
                    "pv_power_w": result.summary.pv_power_w,
                    "load_w": result.summary.load_w,
                    "grid_w": result.summary.grid_w,
                    "battery_soc": result.summary.battery_soc,
                    "inverter_temp_c": result.summary.inverter_temp_c,
                    "day_energy_kwh": result.summary.day_energy_kwh,
                    "total_energy_kwh": result.summary.total_energy_kwh,
                    "collected_at": now_iso,
                }
            )
            
            self.store.save_packets([packet.model_dump(mode="json") for packet in result.packets])

            open_events_count = sum(1 for event in result.events if event.status == "open")
            self.last_summary = result.summary.model_dump(mode="json")
            self.last_error = None
            self.last_poll_result = {
                "fetched_at": result.fetched_at.isoformat(),
                "events": len(result.events),
                "open_events_count": open_events_count,
                "occurred_count": len(result.events),
                "recovered_count": len(recovered),
                "notifications_sent": sent,
                "latency_ms": result.connectivity.get("latency_ms"),
                "packet_count": result.connectivity.get("packet_count", 0),
            }
            self.store.save_poll_run(
                fetched_at=self.last_poll_result["fetched_at"],
                success=True,
                error=None,
                latency_ms=self.last_poll_result.get("latency_ms"),
                events_count=self.last_poll_result["events"],
                open_events_count=self.last_poll_result["open_events_count"],
            )
            return dict(self.last_poll_result)
        except Exception as exc:
            self.last_error = str(exc)
            self.store.save_poll_run(
                fetched_at=self.last_poll_result.get("fetched_at") or datetime.now(timezone.utc).isoformat(),
                success=False,
                error=self.last_error,
                latency_ms=None,
                events_count=0,
                open_events_count=0,
            )
            return {
                **self.last_poll_result,
                "error": self.last_error,
            }

    def get_dashboard_data(self, limit: int = 50, poll_interval_seconds: int = 60) -> dict:
        polls = self.store.recent_poll_runs(limit=60)
        success_count = sum(1 for item in polls if item.get("success") == 1)
        connectivity = {
            "recent_polls": len(polls),
            "success_count": success_count,
            "success_rate_pct": round((success_count / len(polls) * 100.0), 2) if polls else 0.0,
            "last_error": self.last_error,
        }
        
        # Get system metrics history and summary
        system_metrics_history = self.store.recent_system_metrics(limit=1440)  # 24 hours @ 1min intervals
        metrics_summary = self.store.get_system_metrics_summary(hours=24)
        
        return {
            "poll": self.last_poll_result,
            "summary": self.last_summary,
            "last_error": self.last_error,
            "recent_events": self.store.recent_events(limit=limit),
            "alarm_history": self.store.all_events(limit=5000),
            "ongoing_faults": self.store.get_ongoing_faults(limit=300),
            "recovered_faults": self.store.get_recovered_faults(limit=300),
            "active_faults": self.store.active_faults(limit=200),
            "generation_history": self.store.recent_generation_points(limit=720),
            "system_metrics_history": system_metrics_history,
            "metrics_summary": metrics_summary,
            "packets": self.store.recent_packets(limit=20),
            "poll_history": polls,
            "connectivity": connectivity,
            "poll_interval_seconds": poll_interval_seconds,
        }

    async def backfill_generation(self, days: int = 30) -> dict:
        points = await self.sems_client.fetch_generation_history(days=days)
        self.store.save_generation_points(
            [
                {
                    "site_id": point.site_id,
                    "collected_at": point.collected_at.isoformat(),
                    "power_w": point.power_w,
                }
                for point in points
            ]
        )
        return {
            "days": days,
            "points_added": len(points),
        }

    async def _dispatch_notifications(self, event: AlarmEvent) -> int:
        sent_count = 0

        if severity_allowed(event.severity, settings.severity_email_min):
            last_email = self.store.get_last_notification_time(event.fingerprint, "email")
            if should_send(last_email, settings.event_dedup_minutes):
                email_results = await self.email.send(
                    subject=f"[{event.severity.upper()}] SEMS Alarm {event.event_code}",
                    body=self._build_message(event),
                )
                for recipient, success, error in email_results:
                    self.store.save_notification(event.fingerprint, "email", recipient, success, error)
                    if success:
                        sent_count += 1

        if severity_allowed(event.severity, settings.severity_sms_min):
            last_sms = self.store.get_last_notification_time(event.fingerprint, "sms")
            if should_send(last_sms, settings.event_dedup_minutes):
                sms_results = await self.sms.send(body=self._build_sms(event))
                for recipient, success, error in sms_results:
                    self.store.save_notification(event.fingerprint, "sms", recipient, success, error)
                    if success:
                        sent_count += 1

        return sent_count

    @staticmethod
    def _build_message(event: AlarmEvent) -> str:
        return (
            f"Source: {event.source}\n"
            f"Site: {event.site_id}\n"
            f"Inverter: {event.inverter_id or 'N/A'}\n"
            f"Code: {event.event_code}\n"
            f"Severity: {event.severity}\n"
            f"Status: {event.status}\n"
            f"Detected: {event.detected_at.isoformat()}\n"
            f"Message: {event.message}\n"
        )

    @staticmethod
    def _build_sms(event: AlarmEvent) -> str:
        return f"SEMS {event.severity.upper()} {event.event_code} site={event.site_id} {event.message[:80]}"
