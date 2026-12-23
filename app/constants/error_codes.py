# GoodWe Inverter Error Code Reference
# Based on GoodWe inverter fault code standards (E-G2 series)
# All codes in this set relate to AC Grid / Utility issues

FAULT_CODE_MEANINGS = {
    # E-G2-2-30: AC Grid parameter warning
    "E-G2-2-30": {
        "name": "Grid Connection Unstable",
        "description": "Companion grid-signal warning. Part of AC-side event - inverter's internal checks flagged inconsistent grid parameters (voltage/frequency/connection).",
        "category": "AC Grid",
        "group": "ac_grid_issues",
        "severity": "warning",
        "layman_explanation": "Your solar system detected that the electrical grid went a bit wobbly. The voltage or frequency from the utility company is acting up, which is pretty normal and usually fixes itself quickly.",
        "simple_actions": [
            "[1] Wait a few minutes - this usually fixes itself automatically",
            "[2] Check if your power lines are loose or damaged",
            "[3] Look at your AC breaker panel - make sure all switches are in the ON position"
        ]
    },
    
    # E-G2-4-29: AC grid parameter check failure
    "E-G2-4-29": {
        "name": "Grid Signal Weak",
        "description": "Temporary AC-side grid parameter check failed. Inverter detected unstable or missing grid signal (voltage, frequency, or connection issue). Self-recovers when grid stabilises.",
        "category": "AC Grid",
        "group": "ac_grid_issues",
        "severity": "warning",
        "layman_explanation": "Your solar system couldn't find a strong signal from the electrical grid. This is usually temporary and happens when the grid is unstable or there's a loose connection.",
        "simple_actions": [
            "[1] This should auto-recover - give it a moment",
            "[2] Verify all AC cables from the inverter to your breaker box are firmly connected",
            "[3] Check your electrical breaker panel for any tripped breakers"
        ]
    },
    
    # E-G2-9-9-EI: Grid disturbance on EI-series
    "E-G2-9-9-EI": {
        "name": "Grid Disturbance Detected",
        "description": "Variant of grid disturbance warning on EI-series monitoring channel. Indicates short grid disturbance or AC connection glitch on single-phase or retrofit models.",
        "category": "AC Grid",
        "group": "ac_grid_issues",
        "severity": "warning",
        "layman_explanation": "Your solar system detected a brief hiccup in the electrical grid. This is common during power fluctuations and usually resolves on its own.",
        "simple_actions": [
            "[1] Monitor the system - it should recover automatically",
            "[2] Check that all connections between the inverter and AC panel are tight",
            "[3] Verify there's no visible damage to the AC wiring"
        ]
    },
    
    # E-G2-9-17-ET: Utility loss / grid failure (code 09 17 29)
    "E-G2-9-17-ET": {
        "name": "CRITICAL: Grid Power Lost",
        "description": "Official GoodWe code (09 17 29): Inverter could not detect stable grid power. Caused by brief grid outage, loose AC wiring/terminals, tripped breaker, or frequency (FAC) / voltage out of allowed range. Common during utility flicker or dip.",
        "category": "AC Grid",
        "group": "ac_grid_critical",
        "severity": "error",
        "layman_explanation": "Your solar system lost connection with the electrical grid. This could be because the power company's service went down, a circuit breaker tripped, or there's a loose cable connection.",
        "simple_actions": [
            "[URGENT] Check if the power is out in your area - contact your utility company if needed",
            "[1] Walk to your electrical panel and check all breakers - reset any that are tripped (switch OFF then back ON)",
            "[2] Go to the inverter and verify all AC cables are securely plugged in (tug each one gently)",
            "[3] If breakers keep tripping, there may be a fault - call a licensed electrician"
        ]
    },
}


# Group definitions for deduplication
# Higher priority number = more critical, higher priority in notifications
FAULT_GROUPS = {
    "ac_grid_issues": {
        "name": "AC Grid Connection Issues",
        "color": "#f59e0b",  # Amber
        "priority": 1,  # Medium priority (numeric for comparison)
    },
    "ac_grid_critical": {
        "name": "Grid Power Lost",
        "color": "#ef4444",  # Red
        "priority": 2,  # Critical priority (higher = more critical)
    },
}


def get_fault_group(event_code: str) -> dict | None:
    """Get the group information for a fault code."""
    fault_info = FAULT_CODE_MEANINGS.get(event_code)
    if not fault_info:
        return None
    
    group_id = fault_info.get("group")
    if not group_id:
        return None
    
    return {
        "group_id": group_id,
        "group_info": FAULT_GROUPS.get(group_id, {}),
        "fault_code": event_code,
        "severity": fault_info.get("severity"),
    }


def get_highest_priority_group(group_ids: list[str]) -> str | None:
    """
    Get the group ID with highest priority from a list of group IDs.
    Higher priority number means more critical.
    Returns the most critical group ID, or None if list is empty.
    
    Args:
        group_ids: List of fault group IDs
        
    Returns:
        Group ID with highest priority, or None if empty list
    """
    if not group_ids:
        return None
    
    highest_group = group_ids[0]
    highest_priority = FAULT_GROUPS.get(highest_group, {}).get("priority", 0)
    
    for group_id in group_ids[1:]:
        group_priority = FAULT_GROUPS.get(group_id, {}).get("priority", 0)
        if group_priority > highest_priority:
            highest_priority = group_priority
            highest_group = group_id
    
    return highest_group


def group_faults(fault_list: list[dict]) -> dict[str, list[dict]]:
    """
    Group faults by their semantic group to avoid duplicate notifications.
    
    Args:
        fault_list: List of fault dictionaries with 'event_code' field
        
    Returns:
        Dictionary mapping group_id to list of faults in that group
    """
    grouped = {}
    
    for fault in fault_list:
        event_code = fault.get("event_code")
        fault_info = FAULT_CODE_MEANINGS.get(event_code)
        
        if fault_info:
            group_id = fault_info.get("group", event_code)
            if group_id not in grouped:
                grouped[group_id] = []
            grouped[group_id].append(fault)
        else:
            # If no group, use event code as group
            if event_code not in grouped:
                grouped[event_code] = []
            grouped[event_code].append(fault)
    
    return grouped
