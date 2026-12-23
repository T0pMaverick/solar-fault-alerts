from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from pathlib import Path

from app.config import settings
from app.integrations.sems_client import SemsClient
from app.services.notifiers import EmailNotifier, SmsNotifier
from app.services.ntfy_notifier import NtfyNotifier
from app.services.fault_tracker import OngoingFaultTracker
from app.services.poller import AlarmPollingService
from app.services.postgres_store import PostgresEventStore
from app.services.settings_service import SettingsService


def _init_store():
    """Initialize PostgreSQL database store (required)."""
    db_url = settings.database_url
    
    if not db_url:
        raise ValueError(
            "DATABASE_URL environment variable is required. "
            "Set it to a PostgreSQL connection string (e.g., postgresql://user:pass@host/db)"
        )
    
    if not (db_url.startswith("postgresql://") or db_url.startswith("postgres://")):
        raise ValueError(
            f"Only PostgreSQL is supported. Got: {db_url[:50]}... "
            "Use a PostgreSQL connection string like postgresql://user:pass@host/db"
        )
    
    try:
        print(f"🗄️  Connecting to PostgreSQL: {db_url.split('@')[1] if '@' in db_url else 'database'}")
        store = PostgresEventStore(db_url)
        print("✅ PostgreSQL connection successful")
        return store
    except Exception as e:
        print(f"❌ PostgreSQL connection failed: {e}")
        raise


class AppState:
    def __init__(self) -> None:
        self.store = _init_store()

        self.sems_client = SemsClient(
            username=settings.sems_username,
            password=settings.sems_password,
            power_station_id=settings.sems_power_station_id,
            login_url=settings.sems_login_url,
            api_url=settings.sems_api_url,
        )

        self.email_notifier = EmailNotifier(
            enabled=settings.smtp_enabled,
            host=settings.smtp_host,
            port=settings.smtp_port,
            username=settings.smtp_username,
            password=settings.smtp_password,
            sender=settings.smtp_from,
            recipients=[x.strip() for x in settings.smtp_to.split(",") if x.strip()],
            use_tls=settings.smtp_use_tls,
        )

        self.sms_notifier = SmsNotifier(
            enabled=settings.twilio_enabled,
            account_sid=settings.twilio_account_sid,
            auth_token=settings.twilio_auth_token,
            from_number=settings.twilio_from_number,
            to_numbers=[x.strip() for x in settings.twilio_to_numbers.split(",") if x.strip()],
        )

        self.ntfy_notifier = NtfyNotifier(
            enabled=settings.ntfy_enabled,
            topic=settings.ntfy_topic,
            ntfy_url=settings.ntfy_url,
        )

        self.fault_tracker = OngoingFaultTracker(ntfy=self.ntfy_notifier)

        self.poller = AlarmPollingService(
            sems_client=self.sems_client,
            store=self.store,
            email=self.email_notifier,
            sms=self.sms_notifier,
            ntfy=self.ntfy_notifier,
            fault_tracker=self.fault_tracker,
        )

        # Initialize dynamic settings service (with database persistence)
        self.settings_service = SettingsService(store=self.store)
        self.last_settings = None  # Used to track setting changes

        self.scheduler = AsyncIOScheduler(timezone="UTC")


state = AppState()
app = FastAPI(title=settings.app_name)
BASE_DIR = Path(__file__).resolve().parent


@app.on_event("startup")
async def startup_event() -> None:
    state.store.cleanup_placeholder_events()
    if not state.store.has_generation_points():
        await state.poller.backfill_generation(days=30)
    
    # Get current dynamic settings
    current_settings = state.settings_service.get_settings()
    state.last_settings = current_settings
    
    # Main polling job (uses dynamic poll_interval_seconds from settings)
    state.scheduler.add_job(
        state.poller.run_once,
        "interval",
        seconds=current_settings.poll_interval_seconds,
        id="poll-sems-alarms",
        max_instances=1,
        coalesce=True,
        misfire_grace_time=15,
    )
    
    # Reminder notification job (uses dynamic reminder_interval_seconds from settings)
    state.scheduler.add_job(
        state.fault_tracker.send_reminder_notifications,
        "interval",
        seconds=current_settings.reminder_interval_seconds,
        id="send-fault-reminders",
        max_instances=1,
        coalesce=True,
        misfire_grace_time=5,
    )
    
    state.scheduler.start()
    await state.poller.run_once()


@app.on_event("shutdown")
async def shutdown_event() -> None:
    if state.scheduler.running:
        state.scheduler.shutdown(wait=False)


@app.get("/")
async def root() -> HTMLResponse:
    dashboard_file = BASE_DIR / "static" / "dashboard.html"
    return HTMLResponse(dashboard_file.read_text(encoding="utf-8"))


@app.get("/api/service")
async def service_info() -> dict:
    return {
        "name": settings.app_name,
        "env": settings.app_env,
        "poll_interval_seconds": settings.poll_interval_seconds,
    }


# Import router after app is fully initialized to avoid circular imports
def _setup_routes() -> None:
    from app.api.routes import router as api_router
    app.include_router(api_router, prefix="/api")


_setup_routes()
