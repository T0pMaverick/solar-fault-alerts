from fastapi import APIRouter, HTTPException
from datetime import datetime, timezone

from app.main import state
from app.constants.error_codes import FAULT_CODE_MEANINGS
from app.models.settings import DynamicSettings, IntervalUpdateRequest, NtfyToggleRequest

router = APIRouter()


@router.get("/health")
async def health() -> dict:
    return {"status": "ok", "service": "solar-critical-warning"}


@router.get("/events")
async def recent_events(limit: int = 100) -> dict:
    return {"items": state.store.recent_events(limit=limit)}


@router.get("/dashboard")
async def dashboard(limit: int = 50) -> dict:
    poll_interval = state.settings_service.settings.poll_interval_seconds if state.settings_service else 60
    return state.poller.get_dashboard_data(limit=limit, poll_interval_seconds=poll_interval)


@router.post("/backfill-generation")
async def backfill_generation(days: int = 30) -> dict:
    return await state.poller.backfill_generation(days=days)


@router.post("/poll-now")
async def poll_now() -> dict:
    return await state.poller.run_once()


@router.get("/fault-stats")
async def fault_stats() -> dict:
    """Get lifetime statistics per fault code."""
    return {"items": state.store.fault_stats()}


@router.get("/fault-codes")
async def fault_codes() -> dict:
    """Get meanings and descriptions for all known fault codes."""
    return {
        "total_codes": len(FAULT_CODE_MEANINGS),
        "fault_codes": FAULT_CODE_MEANINGS
    }


@router.get("/fault-codes/{code}")
async def fault_code_detail(code: str) -> dict:
    """Get detailed information for a specific fault code."""
    if code in FAULT_CODE_MEANINGS:
        return {
            "code": code,
            "info": FAULT_CODE_MEANINGS[code]
        }
    else:
        return {
            "code": code,
            "info": {
                "name": f"Unknown Fault Code",
                "description": f"No documentation available for code: {code}",
                "category": "Unknown",
                "severity": "warning",
                "action": "Check GoodWe documentation or support"
            }
        }


@router.get("/history/events")
async def history_events(days: int = 30, limit: int = 500) -> dict:
    """Fetch historical alarm/fault events from SEMS API."""
    try:
        events = await state.sems_client.fetch_events_history(days=days, limit=limit)
        return {"success": True, "count": len(events), "events": events}
    except Exception as e:
        return {"success": False, "error": str(e), "events": []}


@router.get("/history/generation")
async def history_generation(days: int = 30) -> dict:
    """Fetch historical power generation data from SEMS API."""
    try:
        points = await state.sems_client.fetch_generation_history(days=days)
        # Convert GenerationPoint to dict for JSON serialization
        data = [
            {
                "site_id": p.site_id,
                "collected_at": p.collected_at.isoformat(),
                "power_w": p.power_w,
            }
            for p in points
        ]
        return {"success": True, "count": len(data), "points": data}
    except Exception as e:
        return {"success": False, "error": str(e), "points": []}


@router.get("/metrics/history")
async def metrics_history(hours: int = 24, limit: int = 1440) -> dict:
    """Get historical system metrics (PV power, grid, load, temp, battery SOC, energy).
    
    Args:
        hours: Look back how many hours (default 24)
        limit: Max records to return (default 1440 = 24 hours @ 1-min intervals)
    """
    try:
        metrics = state.store.recent_system_metrics(limit=limit)
        return {"success": True, "count": len(metrics), "metrics": metrics}
    except Exception as e:
        return {"success": False, "error": str(e), "metrics": []}


@router.get("/metrics/summary")
async def metrics_summary(hours: int = 24) -> dict:
    """Get min/max/avg summary of system metrics over the last N hours.
    
    Returns statistics for:
    - PV Power (W)
    - Grid Power (W)
    - Load Power (W)
    - Battery SOC (%)
    - Inverter Temperature (°C)
    - Daily Energy (kWh)
    """
    try:
        summary = state.store.get_system_metrics_summary(hours=hours)
        return {"success": True, "hours": hours, "summary": summary}
    except Exception as e:
        return {"success": False, "error": str(e), "summary": {}}


@router.get("/metrics/latest")
async def metrics_latest() -> dict:
    """Get the most recent system metrics snapshot."""
    try:
        metrics = state.store.recent_system_metrics(limit=1)
        if metrics:
            return {"success": True, "metric": metrics[0]}
        else:
            return {"success": False, "error": "No metrics available yet", "metric": None}
    except Exception as e:
        return {"success": False, "error": str(e), "metric": None}



@router.get("/history/daily-energy")
async def history_daily_energy(days: int = 30) -> dict:
    """Fetch daily energy statistics from SEMS API."""
    try:
        energy_data = await state.sems_client.fetch_daily_energy(days=days)
        return {"success": True, "count": len(energy_data), "data": energy_data}
    except Exception as e:
        return {"success": False, "error": str(e), "data": []}


@router.get("/history/all-faults")
async def history_all_faults(limit: int = 500) -> dict:
    """
    Fetch ALL historical faults from local database (since inception).
    Database is built up continuously from real-time polling.
    Deduplicated by fault code, sorted by most recent detection.
    """
    try:
        faults = state.store.all_fault_codes_history(limit=limit)
        return {
            "success": True,
            "source": "local_database",
            "note": "Continuously built from real-time polling. History grows over time.",
            "total_unique_codes": len(faults),
            "faults": faults,
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e),
            "total_unique_codes": 0,
            "faults": [],
        }


# ==================== DYNAMIC SETTINGS ENDPOINTS ====================

@router.get("/settings")
async def get_settings() -> dict:
    """Get current dynamic settings (notification intervals, enabled services, etc.)."""
    settings = state.settings_service.get_settings()
    return {
        "status": "ok",
        "settings": settings.model_dump()
    }


@router.put("/settings")
async def update_settings(new_settings: DynamicSettings) -> dict:
    """Update dynamic settings and reschedule jobs."""
    try:
        # Update settings service
        updated = state.settings_service.update_settings(new_settings)
        
        # Reschedule jobs if intervals changed
        old_settings = state.last_settings or DynamicSettings()
        
        if old_settings.poll_interval_seconds != new_settings.poll_interval_seconds:
            state.scheduler.reschedule_job(
                "poll-sems-alarms",
                trigger="interval",
                seconds=new_settings.poll_interval_seconds
            )
        
        if old_settings.reminder_interval_seconds != new_settings.reminder_interval_seconds:
            state.scheduler.reschedule_job(
                "send-fault-reminders",
                trigger="interval",
                seconds=new_settings.reminder_interval_seconds
            )
        
        # Store old settings for comparison
        state.last_settings = updated
        
        return {
            "status": "ok",
            "message": "Settings updated successfully",
            "settings": updated.model_dump()
        }
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to update settings: {str(e)}")


@router.post("/settings/poll-interval")
async def update_poll_interval(request: IntervalUpdateRequest) -> dict:
    """Update polling interval (seconds)."""
    try:
        seconds = request.seconds
        if seconds < 10 or seconds > 3600:
            raise ValueError("Poll interval must be between 10 and 3600 seconds")
        
        state.settings_service.update_poll_interval(seconds)
        
        # Reschedule polling job
        state.scheduler.reschedule_job(
            "poll-sems-alarms",
            trigger="interval",
            seconds=seconds
        )
        
        return {
            "status": "ok",
            "message": f"Polling interval updated to {seconds} seconds",
            "poll_interval_seconds": seconds
        }
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to update polling interval: {str(e)}")


@router.post("/settings/reminder-interval")
async def update_reminder_interval(request: IntervalUpdateRequest) -> dict:
    """Update reminder notification interval (seconds)."""
    try:
        seconds = request.seconds
        if seconds < 10 or seconds > 3600:
            raise ValueError("Reminder interval must be between 10 and 3600 seconds")
        
        state.settings_service.update_reminder_interval(seconds)
        
        # Reschedule reminder job
        state.scheduler.reschedule_job(
            "send-fault-reminders",
            trigger="interval",
            seconds=seconds
        )
        
        return {
            "status": "ok",
            "message": f"Reminder interval updated to {seconds} seconds",
            "reminder_interval_seconds": seconds
        }
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to update reminder interval: {str(e)}")


@router.post("/settings/ntfy-toggle")
async def toggle_ntfy(request: NtfyToggleRequest) -> dict:
    """Enable or disable ntfy.sh notifications."""
    try:
        enabled = request.enabled
        state.settings_service.toggle_ntfy(enabled)
        return {
            "status": "ok",
            "message": f"Ntfy notifications {'enabled' if enabled else 'disabled'}",
            "ntfy_enabled": enabled
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
