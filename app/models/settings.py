"""Dynamic runtime settings model."""

from datetime import datetime, timezone
from pydantic import BaseModel, Field


class IntervalUpdateRequest(BaseModel):
    """Request model for updating intervals via JSON body."""
    seconds: int = Field(..., ge=10, le=3600, description="Interval in seconds (10-3600)")


class NtfyToggleRequest(BaseModel):
    """Request model for toggling notifications via JSON body."""
    enabled: bool = Field(..., description="Enable or disable ntfy notifications")


class DynamicSettings(BaseModel):
    """Runtime settings that can be changed via dashboard."""
    
    poll_interval_seconds: int = Field(
        default=60,
        ge=10,  # Minimum 10 seconds
        le=3600,  # Maximum 1 hour
        description="How often to poll SEMS API for events (seconds)"
    )
    
    reminder_interval_seconds: int = Field(
        default=60,
        ge=10,  # Minimum 10 seconds
        le=3600,  # Maximum 1 hour
        description="How often to send reminder notifications (seconds)"
    )
    
    ntfy_enabled: bool = Field(
        default=True,
        description="Enable/disable ntfy.sh notifications"
    )
    
    email_enabled: bool = Field(
        default=False,
        description="Enable/disable email notifications"
    )
    
    sms_enabled: bool = Field(
        default=False,
        description="Enable/disable SMS notifications"
    )
    
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="When these settings were last updated"
    )
    
    class Config:
        json_schema_extra = {
            "example": {
                "poll_interval_seconds": 60,
                "reminder_interval_seconds": 60,
                "ntfy_enabled": True,
                "email_enabled": False,
                "sms_enabled": False,
                "updated_at": "2026-03-30T15:00:00Z"
            }
        }
