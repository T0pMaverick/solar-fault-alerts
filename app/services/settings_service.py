"""Service for managing dynamic runtime settings."""

from datetime import datetime, timezone
from app.models.settings import DynamicSettings
import logging

logger = logging.getLogger(__name__)


class SettingsService:
    """Manage dynamic runtime settings with optional database persistence."""
    
    def __init__(self, store=None):
        """Initialize with default settings or load from database."""
        self.store = store
        
        # Load from database if store is available
        if store:
            try:
                db_settings = store.get_system_settings()
                self.settings = DynamicSettings(
                    poll_interval_seconds=db_settings.get("poll_interval_seconds", 60),
                    reminder_interval_seconds=db_settings.get("reminder_interval_seconds", 60),
                    ntfy_enabled=db_settings.get("ntfy_enabled", True),
                    email_enabled=db_settings.get("email_enabled", False),
                    sms_enabled=db_settings.get("sms_enabled", False),
                    updated_at=db_settings.get("updated_at", datetime.now(timezone.utc))
                )
                logger.info(f"Settings loaded from database: poll={self.settings.poll_interval_seconds}s, reminder={self.settings.reminder_interval_seconds}s")
            except Exception as e:
                logger.warning(f"Failed to load settings from database, using defaults: {e}")
                self.settings = DynamicSettings()
        else:
            self.settings = DynamicSettings()
        
        logger.info(f"Settings service initialized: poll={self.settings.poll_interval_seconds}s, reminder={self.settings.reminder_interval_seconds}s")
    
    def _save_to_db(self) -> None:
        """Persist settings to database if store is available."""
        if not self.store:
            return
        
        try:
            self.store.update_system_settings(
                poll_interval=self.settings.poll_interval_seconds,
                reminder_interval=self.settings.reminder_interval_seconds,
                ntfy_enabled=self.settings.ntfy_enabled,
                email_enabled=self.settings.email_enabled,
                sms_enabled=self.settings.sms_enabled
            )
        except Exception as e:
            logger.error(f"Failed to save settings to database: {e}")
    
    def get_settings(self) -> DynamicSettings:
        """Get current settings."""
        return self.settings
    
    def update_settings(self, new_settings: DynamicSettings) -> DynamicSettings:
        """Update settings and return updated version."""
        old_poll = self.settings.poll_interval_seconds
        old_reminder = self.settings.reminder_interval_seconds
        old_ntfy = self.settings.ntfy_enabled
        
        self.settings = new_settings
        self.settings.updated_at = datetime.now(timezone.utc)
        
        # Log changes
        if old_poll != new_settings.poll_interval_seconds:
            logger.info(f"Poll interval changed: {old_poll}s → {new_settings.poll_interval_seconds}s")
        
        if old_reminder != new_settings.reminder_interval_seconds:
            logger.info(f"Reminder interval changed: {old_reminder}s → {new_settings.reminder_interval_seconds}s")
        
        if old_ntfy != new_settings.ntfy_enabled:
            logger.info(f"Ntfy notifications {'enabled' if new_settings.ntfy_enabled else 'disabled'}")
        
        # Persist to database
        self._save_to_db()
        return self.settings
    
    def update_poll_interval(self, seconds: int) -> None:
        """Update only poll interval."""
        if seconds < 10 or seconds > 3600:
            raise ValueError("Poll interval must be between 10 and 3600 seconds")
        
        old_value = self.settings.poll_interval_seconds
        self.settings.poll_interval_seconds = seconds
        self.settings.updated_at = datetime.now(timezone.utc)
        logger.info(f"Poll interval updated: {old_value}s → {seconds}s")
        
        # Persist to database
        self._save_to_db()
    
    def update_reminder_interval(self, seconds: int) -> None:
        """Update only reminder interval."""
        if seconds < 10 or seconds > 3600:
            raise ValueError("Reminder interval must be between 10 and 3600 seconds")
        
        old_value = self.settings.reminder_interval_seconds
        self.settings.reminder_interval_seconds = seconds
        self.settings.updated_at = datetime.now(timezone.utc)
        logger.info(f"Reminder interval updated: {old_value}s → {seconds}s")
        
        # Persist to database
        self._save_to_db()
    
    def toggle_ntfy(self, enabled: bool) -> None:
        """Enable/disable ntfy notifications."""
        self.settings.ntfy_enabled = enabled
        self.settings.updated_at = datetime.now(timezone.utc)
        logger.info(f"Ntfy notifications {'enabled' if enabled else 'disabled'}")
        
        # Persist to database
        self._save_to_db()
