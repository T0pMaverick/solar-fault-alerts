"""ntfy.sh push notification service for sending alerts to mobile devices."""

import httpx
import logging
from datetime import datetime, timezone
from app.constants.error_codes import FAULT_CODE_MEANINGS, FAULT_GROUPS, get_fault_group

logger = logging.getLogger(__name__)


class NtfyNotifier:
    """Send push notifications via ntfy.sh to mobile devices."""
    
    def __init__(self, enabled: bool = False, topic: str = "", ntfy_url: str = "https://ntfy.sh"):
        """
        Initialize ntfy notifier.
        
        Args:
            enabled: Whether ntfy notifications are enabled
            topic: ntfy.sh topic name (e.g., "solar_inverter_alerts")
            ntfy_url: Base URL for ntfy service (default: https://ntfy.sh)
        """
        self.enabled = enabled and bool(topic)
        self.topic = topic
        self.ntfy_url = ntfy_url.rstrip("/")
        self.client = httpx.AsyncClient(timeout=5.0)
    
    async def send_fault_detected(self, event_code: str, fault_type: str, message: str, inverter_id: str | None = None) -> bool:
        """
        Send notification for newly detected fault.
        
        Args:
            event_code: The fault code (e.g., 'E-G2-9-17-ET')
            fault_type: Type of fault
            message: Fault message
            inverter_id: Optional inverter ID
            
        Returns:
            True if notification sent successfully, False otherwise
        """
        if not self.enabled:
            return False
        
        try:
            fault_info = FAULT_CODE_MEANINGS.get(event_code, {})
            fault_name = fault_info.get("name", event_code)
            
            title = f"CRITICAL: {fault_name}"
            body = f"[NEW FAULT DETECTED]\n\nCode: {event_code}\nType: {fault_type}\nMessage: {message}"
            if inverter_id:
                body = f"Inverter: {inverter_id}\n" + body
            
            # Add recommended action
            if fault_info.get("action"):
                body += f"\n\nRECOMMENDED ACTION:\n{fault_info['action']}"
            
            await self._send_message(
                title=title,
                body=body,
                priority="high",
                tags=["warning", "fault"]
            )
            return True
        except Exception as e:
            logger.error(f"Failed to send fault detected notification: {e}")
            return False
    
    async def send_status_reminder(self, ongoing_faults: list[dict]) -> bool:
        """
        Send reminder notification about ongoing faults.
        
        Args:
            ongoing_faults: List of ongoing fault dictionaries with 'event_code', 'fault_type', etc.
            
        Returns:
            True if notification sent successfully, False otherwise
        """
        if not self.enabled or not ongoing_faults:
            return False
        
        try:
            # Create summary
            if len(ongoing_faults) == 1:
                fault = ongoing_faults[0]
                fault_info = FAULT_CODE_MEANINGS.get(fault.get("event_code"), {})
                fault_name = fault_info.get("name", fault.get("event_code", "Unknown"))
                title = f"REMINDER: {fault_name}"
                body = f"[STILL ACTIVE]\nStill ongoing since last poll\nCode: {fault['event_code']}"
            else:
                title = f"REMINDER: {len(ongoing_faults)} Active Faults"
                body = "[STILL ACTIVE]\nFaults still occurring:\n" + "\n".join([
                    f"  {i+1}. {f.get('event_code', 'Unknown')}: {FAULT_CODE_MEANINGS.get(f.get('event_code'), {}).get('name', f.get('event_code', 'Unknown'))}"
                    for i, f in enumerate(ongoing_faults[:5])
                ])
                if len(ongoing_faults) > 5:
                    body += f"\n  ... and {len(ongoing_faults) - 5} more"
            
            await self._send_message(
                title=title,
                body=body,
                priority="default",
                tags=["alert"]
            )
            return True
        except Exception as e:
            logger.error(f"Failed to send status reminder notification: {e}")
            return False
    
    async def send_recovery(self, event_code: str) -> bool:
        """
        Send notification when fault is recovered.
        
        Args:
            event_code: The fault code that recovered
            
        Returns:
            True if notification sent successfully, False otherwise
        """
        if not self.enabled:
            return False
        
        try:
            fault_info = FAULT_CODE_MEANINGS.get(event_code, {})
            fault_name = fault_info.get("name", event_code)
            
            title = f"RESOLVED: {fault_name}"
            body = f"[FAULT RECOVERED]\n\nCode: {event_code}\nStatus: No longer detected\nThe inverter should return to normal operation."
            
            await self._send_message(
                title=title,
                body=body,
                priority="low",
                tags=["resolved"]
            )
            return True
        except Exception as e:
            logger.error(f"Failed to send recovery notification: {e}")
            return False
    
    async def send_fault_group_detected(self, group_id: str, fault_codes: list[str], faults: list[dict]) -> bool:
        """
        Send user-friendly notification for newly detected fault group.
        
        Args:
            group_id: The fault group ID (e.g., 'ac_grid_issues')
            fault_codes: List of fault codes in this group
            faults: List of fault event dictionaries
            
        Returns:
            True if notification sent successfully, False otherwise
        """
        if not self.enabled:
            return False
        
        try:
            # Get the first code for layman explanation
            first_code = fault_codes[0]
            fault_info = FAULT_CODE_MEANINGS.get(first_code, {})
            fault_name = fault_info.get("name", first_code)
            layman_explanation = fault_info.get("layman_explanation", "A fault has been detected.")
            simple_actions = fault_info.get("simple_actions", [])
            
            group_info = FAULT_GROUPS.get(group_id, {})
            
            # Build user-friendly title
            title = fault_name
            priority = "high" if group_info.get("priority", 0) >= 2 else "default"
            
            # Build user-friendly body
            body = f"{layman_explanation}\n"
            body += "\n" + "="*40 + "\n"
            body += "WHAT TO DO:\n"
            body += "="*40 + "\n\n"
            
            # Add simple actions with nice formatting
            for action in simple_actions:
                body += f"{action}\n"
            
            # Add technical codes at the bottom for reference
            if len(fault_codes) > 1:
                body += f"\n(Detected codes: {', '.join(fault_codes)})"
            else:
                body += f"\n(Code: {first_code})"
            
            await self._send_message(
                title=title,
                body=body,
                priority=priority,
                tags=["warning", "fault"]
            )
            return True
        except Exception as e:
            logger.error(f"Failed to send fault group detected notification: {e}")
            return False
    
    async def send_group_status_reminder(self, ongoing_groups: list[dict]) -> bool:
        """
        Send user-friendly reminder notification about ongoing fault groups.
        
        Args:
            ongoing_groups: List of ongoing fault group dictionaries with:
                - group_id: fault group ID
                - codes: list of fault codes in group
                - faults: list of fault events
                
        Returns:
            True if notification sent successfully, False otherwise
        """
        if not self.enabled or not ongoing_groups:
            return False
        
        try:
            # For reminders, just use the first code's simple actions
            group = ongoing_groups[0]
            codes = group["codes"]
            first_code = codes[0]
            fault_info = FAULT_CODE_MEANINGS.get(first_code, {})
            fault_name = fault_info.get("name", first_code)
            layman_explanation = fault_info.get("layman_explanation", "A fault is still active.")
            simple_actions = fault_info.get("simple_actions", [])
            
            # Build reminder message
            title = f"REMINDER: {fault_name}"
            body = f"This issue is still happening:\n\n{layman_explanation}\n"
            body += "\n" + "="*40 + "\n"
            body += "SUGGESTED NEXT STEPS:\n"
            body += "="*40 + "\n\n"
            
            # Add simple actions
            for action in simple_actions:
                body += f"{action}\n"
            
            await self._send_message(
                title=title,
                body=body,
                priority="default",
                tags=["alert", "reminder"]
            )
            return True
        except Exception as e:
            logger.error(f"Failed to send group status reminder notification: {e}")
            return False
    
    async def send_group_recovery(self, group_id: str, fault_codes: list[str]) -> bool:
        """
        Send user-friendly notification when a fault group is recovered.
        
        Args:
            group_id: The fault group ID that recovered
            fault_codes: List of fault codes that were in the group
            
        Returns:
            True if notification sent successfully, False otherwise
        """
        if not self.enabled:
            return False
        
        try:
            # Get the fault name from the first code
            first_code = fault_codes[0]
            fault_info = FAULT_CODE_MEANINGS.get(first_code, {})
            fault_name = fault_info.get("name", first_code)
            
            title = f"RESOLVED: {fault_name}"
            body = f"Good news! The issue has been fixed.\n\n"
            body += f"Your solar system is back to normal operation.\n"
            body += f"The {fault_name.lower()} is no longer detected.\n\n"
            body += "Your solar panels should now be generating power normally again."
            
            await self._send_message(
                title=title,
                body=body,
                priority="low",
                tags=["resolved", "good-news"]
            )
            return True
        except Exception as e:
            logger.error(f"Failed to send group recovery notification: {e}")
            return False
    
    async def _send_message(self, title: str, body: str, priority: str = "default", tags: list[str] | None = None) -> None:
        """
        Send raw message to ntfy.sh topic.
        
        Args:
            title: Message title
            body: Message body
            priority: Message priority (low, default, high, urgent)
            tags: Optional list of tags
        """
        try:
            headers = {
                "Title": title,
                "Priority": priority,
                "Content-Type": "text/plain; charset=utf-8",
            }
            
            if tags:
                headers["Tags"] = ",".join(tags)
            
            url = f"{self.ntfy_url}/{self.topic}"
            
            # Send with UTF-8 encoding
            await self.client.post(url, content=body, headers=headers)
            logger.info(f"Notification sent to {self.topic}: {title}")
        except Exception as e:
            logger.error(f"Failed to send ntfy message: {e}")
            raise
    
    async def close(self) -> None:
        """Close the HTTP client."""
        await self.client.aclose()
