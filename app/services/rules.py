from datetime import datetime, timedelta, timezone


SEVERITY_RANK = {
    "info": 0,
    "warning": 1,
    "major": 2,
    "critical": 3,
}


def normalize_severity(value: str | None) -> str:
    if not value:
        return "warning"
    value = value.strip().lower()
    if value in SEVERITY_RANK:
        return value
    if value in {"alarm", "minor"}:
        return "warning"
    if value in {"fault", "error", "high"}:
        return "major"
    return "warning"


def severity_allowed(actual: str, minimum: str) -> bool:
    return SEVERITY_RANK.get(normalize_severity(actual), 1) >= SEVERITY_RANK.get(normalize_severity(minimum), 1)


def should_send(last_sent_at: datetime | None, dedup_minutes: int) -> bool:
    if last_sent_at is None:
        return True
    return datetime.now(timezone.utc) - last_sent_at >= timedelta(minutes=dedup_minutes)
