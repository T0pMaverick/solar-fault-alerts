"""The rules that stop one power cut from sending ten messages. No network needed."""
import asyncio
from datetime import datetime, timedelta, timezone

from app.constants.error_codes import FAULT_CODE_MEANINGS, FAULT_GROUPS, group_faults
from app.services.fault_tracker import OngoingFaultTracker
from app.services.rules import normalize_severity, severity_allowed, should_send


class FakePhone:
    def __init__(self):
        self.sent = []

    async def send_fault_group_detected(self, group, codes, faults):
        self.sent.append(("new", group))

    async def send_group_status_reminder(self, groups):
        self.sent.append(("reminder", groups[0]["group_id"]))

    async def send_group_recovery(self, group, codes):
        self.sent.append(("cleared", group))


def fault(code):
    return {"event_code": code, "fault_type": "test", "message": "test", "fingerprint": code}


def by_priority():
    return sorted(FAULT_GROUPS, key=lambda g: FAULT_GROUPS[g].get("priority", 0))


def codes_in(group):
    return [c for c, info in FAULT_CODE_MEANINGS.items() if info["group"] == group]


def run(tracker, codes):
    async def go():
        await tracker.update_faults([fault(c) for c in codes])
        await tracker.send_new_fault_notifications()
    asyncio.run(go())


def test_every_code_has_plain_words_and_steps():
    for info in FAULT_CODE_MEANINGS.values():
        assert info["layman_explanation"] and info["simple_actions"]
        assert info["group"] in FAULT_GROUPS


def test_codes_from_one_event_become_one_group():
    group = max(FAULT_GROUPS, key=lambda g: len(codes_in(g)))
    assert len(codes_in(group)) > 1
    assert list(group_faults([fault(c) for c in codes_in(group)])) == [group]


def test_only_the_most_serious_group_is_sent():
    phone = FakePhone()
    run(OngoingFaultTracker(phone), list(FAULT_CODE_MEANINGS))
    assert phone.sent == [("new", by_priority()[-1])]


def test_the_same_fault_is_not_announced_twice():
    phone = FakePhone()
    tracker = OngoingFaultTracker(phone)
    code = next(iter(FAULT_CODE_MEANINGS))
    run(tracker, [code])
    run(tracker, [code])
    assert len(phone.sent) == 1


def test_reminder_then_all_clear():
    phone = FakePhone()
    tracker = OngoingFaultTracker(phone)
    run(tracker, [next(iter(FAULT_CODE_MEANINGS))])
    asyncio.run(tracker.send_reminder_notifications())
    run(tracker, [])
    assert [kind for kind, _ in phone.sent] == ["new", "reminder", "cleared"]
    assert tracker.get_ongoing_faults() == []


def test_unknown_words_count_as_a_warning():
    assert normalize_severity("something new") == "warning"
    assert severity_allowed("critical", "warning") and not severity_allowed("info", "warning")


def test_no_repeat_inside_the_quiet_period():
    now = datetime.now(timezone.utc)
    assert should_send(None, 10)
    assert not should_send(now - timedelta(minutes=5), 10)
    assert should_send(now - timedelta(minutes=11), 10)
