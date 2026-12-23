"""Service for tracking ongoing faults and sending reminder notifications."""

import logging
from datetime import datetime, timezone
from app.services.ntfy_notifier import NtfyNotifier
from app.constants.error_codes import group_faults, get_highest_priority_group

logger = logging.getLogger(__name__)


class OngoingFaultTracker:
    """Track ongoing faults and manage reminder notifications."""
    
    def __init__(self, ntfy: NtfyNotifier):
        """
        Initialize the tracker.
        
        Args:
            ntfy: NtfyNotifier instance for sending notifications
        """
        self.ntfy = ntfy
        # Dictionary to track ongoing fault groups: {group_id: {codes: [...], first_detected, notified_new, times_reminded}}
        self.ongoing_fault_groups: dict[str, dict] = {}
        # Set of groups that were notified as new in current poll cycle
        self.newly_notified: set[str] = set()
    
    async def update_faults(self, active_events: list[dict]) -> None:
        """
        Update tracked faults based on current active events.
        Groups semantically similar faults together.
        
        Args:
            active_events: List of currently active event dictionaries with:
                - fingerprint: unique identifier
                - event_code: fault code
                - fault_type: type of fault
                - inverter_id: optional inverter ID
                - message: fault message
        """
        # Group faults by semantic group
        grouped = group_faults(active_events)
        active_groups = set(grouped.keys())
        
        # Create/update ongoing fault groups
        for group_id, faults_in_group in grouped.items():
            if group_id not in self.ongoing_fault_groups:
                # New fault group detected
                self.ongoing_fault_groups[group_id] = {
                    "codes": [f["event_code"] for f in faults_in_group],
                    "faults": faults_in_group,
                    "first_detected": datetime.now(timezone.utc),
                    "notified_new": False,
                    "times_reminded": 0,
                }
                logger.info(f"New fault group tracked: {group_id} with codes: {self.ongoing_fault_groups[group_id]['codes']}")
            else:
                # Update existing group with new codes
                self.ongoing_fault_groups[group_id]["codes"] = [f["event_code"] for f in faults_in_group]
                self.ongoing_fault_groups[group_id]["faults"] = faults_in_group
        
        # Mark recovered fault groups for cleanup
        recovered_groups = set(self.ongoing_fault_groups.keys()) - active_groups
        for group_id in recovered_groups:
            group_info = self.ongoing_fault_groups[group_id]
            logger.info(f"Fault group recovered: {group_id} (codes: {group_info['codes']})")
            # Send recovery notification for the group
            await self.ntfy.send_group_recovery(group_id, group_info["codes"])
            del self.ongoing_fault_groups[group_id]
    
    async def send_new_fault_notifications(self) -> None:
        """Send notifications for newly detected fault groups (highest priority only)."""
        # Find all newly detected groups (not yet notified)
        new_groups = [
            group_id for group_id, group_info in self.ongoing_fault_groups.items()
            if not group_info["notified_new"]
        ]
        
        if not new_groups:
            return
        
        # Only notify for the highest priority group
        highest_priority_group = get_highest_priority_group(new_groups)
        if highest_priority_group:
            group_info = self.ongoing_fault_groups[highest_priority_group]
            logger.info(f"Sending new fault group notification (highest priority): {highest_priority_group}")
            await self.ntfy.send_fault_group_detected(highest_priority_group, group_info["codes"], group_info["faults"])
            group_info["notified_new"] = True
            self.newly_notified.add(highest_priority_group)
            
            # Mark other groups as notified without sending (to prevent duplicate notifications)
            for group_id in new_groups:
                if group_id != highest_priority_group:
                    self.ongoing_fault_groups[group_id]["notified_new"] = True
                    logger.info(f"Suppressed notification for lower priority group: {group_id}")
    
    async def send_reminder_notifications(self) -> None:
        """Send reminder notifications for the highest priority ongoing fault group only."""
        if not self.ongoing_fault_groups:
            return
        
        # Find all notified groups (that should receive reminders)
        notified_groups = [
            gid for gid, g in self.ongoing_fault_groups.items()
            if g["notified_new"]
        ]
        
        if not notified_groups:
            return
        
        # Only send reminder for the highest priority group
        highest_priority_group = get_highest_priority_group(notified_groups)
        if highest_priority_group:
            group_info = self.ongoing_fault_groups[highest_priority_group]
            logger.info(f"Sending reminder for highest priority fault group: {highest_priority_group}")
            
            # Send reminder for only the highest priority group
            ongoing_list = [{
                "group_id": highest_priority_group,
                "codes": group_info["codes"],
                "faults": group_info["faults"],
            }]
            
            await self.ntfy.send_group_status_reminder(ongoing_list)
            # Increment reminder counter
            group_info["times_reminded"] += 1
    
    def get_ongoing_faults(self) -> list[dict]:
        """Get list of currently tracked ongoing faults/groups."""
        return [
            {
                "group_id": gid,
                "codes": g["codes"],
                "first_detected": g["first_detected"].isoformat(),
                "times_reminded": g["times_reminded"],
            }
            for gid, g in self.ongoing_fault_groups.items()
        ]
    
    def clear_newly_notified(self) -> None:
        """Clear the set of newly notified fault groups (called after notification cycle)."""
        self.newly_notified.clear()
