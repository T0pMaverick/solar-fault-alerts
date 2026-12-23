from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = Field(default="Solar Critical Warning Detection API", alias="APP_NAME")
    app_env: str = Field(default="dev", alias="APP_ENV")

    poll_interval_seconds: int = Field(default=60, alias="POLL_INTERVAL_SECONDS")
    event_dedup_minutes: int = Field(default=10, alias="EVENT_DEDUP_MINUTES")
    severity_sms_min: str = Field(default="critical", alias="SEVERITY_SMS_MIN")
    severity_email_min: str = Field(default="warning", alias="SEVERITY_EMAIL_MIN")

    sems_username: str = Field(default="", alias="SEMS_USERNAME")
    sems_password: str = Field(default="", alias="SEMS_PASSWORD")
    sems_power_station_id: str = Field(default="", alias="SEMS_POWER_STATION_ID")
    sems_login_url: str = Field(default="https://www.semsportal.com/api/v2/Common/CrossLogin", alias="SEMS_LOGIN_URL")
    sems_api_url: str = Field(default="https://eu.semsportal.com/api/", alias="SEMS_API_URL")

    smtp_enabled: bool = Field(default=False, alias="SMTP_ENABLED")
    smtp_host: str = Field(default="", alias="SMTP_HOST")
    smtp_port: int = Field(default=587, alias="SMTP_PORT")
    smtp_username: str = Field(default="", alias="SMTP_USERNAME")
    smtp_password: str = Field(default="", alias="SMTP_PASSWORD")
    smtp_from: str = Field(default="", alias="SMTP_FROM")
    smtp_to: str = Field(default="", alias="SMTP_TO")
    smtp_use_tls: bool = Field(default=True, alias="SMTP_USE_TLS")

    twilio_enabled: bool = Field(default=False, alias="TWILIO_ENABLED")
    twilio_account_sid: str = Field(default="", alias="TWILIO_ACCOUNT_SID")
    twilio_auth_token: str = Field(default="", alias="TWILIO_AUTH_TOKEN")
    twilio_from_number: str = Field(default="", alias="TWILIO_FROM_NUMBER")
    twilio_to_numbers: str = Field(default="", alias="TWILIO_TO_NUMBERS")

    # ntfy.sh push notifications
    ntfy_enabled: bool = Field(default=False, alias="NTFY_ENABLED")
    ntfy_topic: str = Field(default="", alias="NTFY_TOPIC")
    ntfy_url: str = Field(default="https://ntfy.sh", alias="NTFY_URL")

    # Database: PostgreSQL only (required)
    database_url: str = Field(default="", alias="DATABASE_URL")


settings = Settings()
