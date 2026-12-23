from __future__ import annotations

import hashlib
import json
import re
import logging
from datetime import datetime, timezone
from datetime import date, timedelta
from typing import Any
import time

import httpx

from app.models.events import AlarmEvent, GenerationPoint, PacketLog, PollResult, SolarSummary
from app.services.rules import normalize_severity

logger = logging.getLogger(__name__)


class SemsClient:
    def __init__(self, username: str, password: str, power_station_id: str, login_url: str, api_url: str) -> None:
        self.username = username
        self.password = password
        self.power_station_id = power_station_id
        self.current_station_id = power_station_id
        self.login_url = login_url
        self.api_url = api_url.rstrip("/") + "/"
        self.token_header = {"version": "v2.1.0", "client": "ios", "language": "en"}
        self.token_state: dict[str, Any] | None = None

    async def _login(self, client: httpx.AsyncClient) -> None:
        resp = await client.post(
            self.login_url,
            headers={"Content-Type": "application/json", "Token": json.dumps(self.token_header)},
            json={"account": self.username, "pwd": self.password},
            timeout=20,
        )
        resp.raise_for_status()
        data = self._as_dict(resp.json())
        if data.get("code") != 0:
            raise RuntimeError(f"SEMS login failed: {data.get('msg')}")

        token_data = data.get("data", {})
        self.token_state = {
            "version": "v2.1.0",
            "client": "ios",
            "language": "en",
            "timestamp": str(token_data.get("timestamp", "")),
            "uid": str(token_data.get("uid", "")),
            "token": str(token_data.get("token", "")),
        }

        discovered_api = data.get("api")
        if discovered_api:
            self.api_url = discovered_api.rstrip("/") + "/"

    async def fetch_events(self) -> PollResult:
        packets: list[PacketLog] = []
        started = time.perf_counter()
        async with httpx.AsyncClient() as client:
            if not self.token_state:
                await self._login(client)

            headers = {
                "Content-Type": "application/json",
                "Token": json.dumps(self.token_state),
            }
            endpoint = self.api_url + "v2/PowerStation/GetMonitorDetailByPowerstationId"
            monitor_t0 = time.perf_counter()
            resp = await client.post(
                endpoint,
                headers=headers,
                json={"powerStationId": self.current_station_id},
                timeout=20,
            )
            monitor_ms = int((time.perf_counter() - monitor_t0) * 1000)
            resp.raise_for_status()
            payload = self._as_dict(resp.json())
            packets.append(
                PacketLog(
                    endpoint="v2/PowerStation/GetMonitorDetailByPowerstationId",
                    status_code=resp.status_code,
                    latency_ms=monitor_ms,
                    payload=payload,
                )
            )

            code = payload.get("code")
            code_text = str(code)
            has_error = bool(payload.get("hasError"))
            if code in (100001, 100005) or code_text in {"100001", "100005"}:
                await self._login(client)
                headers["Token"] = json.dumps(self.token_state)
                retry_t0 = time.perf_counter()
                retry = await client.post(
                    endpoint,
                    headers=headers,
                    json={"powerStationId": self.current_station_id},
                    timeout=20,
                )
                retry_ms = int((time.perf_counter() - retry_t0) * 1000)
                retry.raise_for_status()
                payload = self._as_dict(retry.json())
                packets.append(
                    PacketLog(
                        endpoint="v2/PowerStation/GetMonitorDetailByPowerstationId:retry",
                        status_code=retry.status_code,
                        latency_ms=retry_ms,
                        payload=payload,
                    )
                )

            code = payload.get("code")
            code_text = str(code)
            has_error = bool(payload.get("hasError"))
            if has_error or code_text not in {"0", "None"}:
                discovered = await self._discover_station_id(client, headers, packets)
                if discovered and discovered != self.current_station_id:
                    self.current_station_id = discovered
                    retry2_t0 = time.perf_counter()
                    retry2 = await client.post(
                        endpoint,
                        headers=headers,
                        json={"powerStationId": self.current_station_id},
                        timeout=20,
                    )
                    retry2_ms = int((time.perf_counter() - retry2_t0) * 1000)
                    retry2.raise_for_status()
                    payload = self._as_dict(retry2.json())
                    packets.append(
                        PacketLog(
                            endpoint="v2/PowerStation/GetMonitorDetailByPowerstationId:station-id-retry",
                            status_code=retry2.status_code,
                            latency_ms=retry2_ms,
                            payload=payload,
                        )
                    )

            chart_points = await self._fetch_generation_chart(client, headers, packets, date.today().strftime("%Y-%m-%d"))

        total_ms = int((time.perf_counter() - started) * 1000)

        events = self._extract_alarm_events(payload)
        summary = self._extract_summary(payload)
        connectivity = {
            "success": True,
            "latency_ms": total_ms,
            "packet_count": len(packets),
            "polled_at": datetime.now(timezone.utc).isoformat(),
        }
        return PollResult(events=events, summary=summary, generation_points=chart_points, packets=packets, connectivity=connectivity)

    async def _discover_station_id(
        self,
        client: httpx.AsyncClient,
        headers: dict[str, str],
        packets: list[PacketLog],
    ) -> str | None:
        url = self.api_url + "v2/PlantManage/GetPlantList"
        t0 = time.perf_counter()
        resp = await client.post(url, headers=headers, json={"pager": {"data": {}}}, timeout=20)
        ms = int((time.perf_counter() - t0) * 1000)
        try:
            payload = self._as_dict(resp.json())
        except ValueError:
            payload = {"raw": resp.text[:400]}
        packets.append(
            PacketLog(
                endpoint="v2/PlantManage/GetPlantList",
                status_code=resp.status_code,
                latency_ms=ms,
                payload=payload,
            )
        )
        if resp.status_code >= 400 or not isinstance(payload, dict):
            return None
        data = payload.get("data", {})
        rows = data.get("rows", []) if isinstance(data, dict) else []
        if not rows or not isinstance(rows, list):
            return None
        first = rows[0] if isinstance(rows[0], dict) else {}
        plant_id = (
            first.get("plantId")
            or first.get("powerStationId")
            or first.get("pw_id")
            or first.get("id")
        )
        return str(plant_id) if plant_id else None

    async def _fetch_generation_chart(
        self,
        client: httpx.AsyncClient,
        headers: dict[str, str],
        packets: list[PacketLog],
        date_str: str,
    ) -> list[GenerationPoint]:
        chart_url = self.api_url + "v2/Charts/GetPlantPowerChart"
        chart_t0 = time.perf_counter()
        chart_resp = await client.post(
            chart_url,
            headers=headers,
            json={"id": self.current_station_id, "date": date_str, "full_script": True},
            timeout=20,
        )
        chart_ms = int((time.perf_counter() - chart_t0) * 1000)
        if chart_resp.status_code >= 400:
            packets.append(
                PacketLog(
                    endpoint="v2/Charts/GetPlantPowerChart",
                    status_code=chart_resp.status_code,
                    latency_ms=chart_ms,
                    payload={"error": chart_resp.text[:400]},
                )
            )
            return []

        chart_payload = self._as_dict(chart_resp.json())
        packets.append(
            PacketLog(
                endpoint="v2/Charts/GetPlantPowerChart",
                status_code=chart_resp.status_code,
                latency_ms=chart_ms,
                payload=chart_payload,
            )
        )

        chart_code = str(chart_payload.get("code"))
        if chart_payload.get("hasError") or chart_code not in {"0", "None"}:
            return []

        chart_data = chart_payload.get("data")
        if not isinstance(chart_data, dict):
            return []

        lines = chart_data.get("lines", [])
        xy = []
        if lines and isinstance(lines, list):
            first = lines[0]
            xy = first.get("xy", []) if isinstance(first, dict) else []

        points: list[GenerationPoint] = []
        for item in xy:
            if not isinstance(item, dict):
                continue
            x = item.get("x")
            y = self._to_float(item.get("y"))
            if not x or y is None:
                continue
            ts_text = f"{date_str} {str(x)}:00"
            try:
                collected = datetime.strptime(ts_text, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
            except ValueError:
                continue
            points.append(GenerationPoint(site_id=self.current_station_id, collected_at=collected, power_w=y))
        return points

    async def fetch_generation_history(self, days: int = 7) -> list[GenerationPoint]:
        days = max(1, min(days, 365))
        packets: list[PacketLog] = []
        all_points: list[GenerationPoint] = []
        async with httpx.AsyncClient() as client:
            if not self.token_state:
                await self._login(client)
            headers = {
                "Content-Type": "application/json",
                "Token": json.dumps(self.token_state),
            }
            for offset in range(days):
                target = date.today() - timedelta(days=offset)
                try:
                    points = await self._fetch_generation_chart(client, headers, packets, target.strftime("%Y-%m-%d"))
                    all_points.extend(points)
                except Exception as e:
                    logger.debug(f"Failed to fetch generation chart for {target.strftime('%Y-%m-%d')}: {e}")
                    continue
        return all_points

    async def fetch_events_history(self, days: int = 30, limit: int = 500) -> list[dict]:
        """Fetch historical alarm/fault events from SEMS API."""
        async with httpx.AsyncClient() as client:
            if not self.token_state:
                await self._login(client)
            headers = {
                "Content-Type": "application/json",
                "Token": json.dumps(self.token_state),
            }
            
            # Try multiple endpoints for alarm history
            all_events = []
            
            # Endpoint 1: GetAlarmListByPlantId (common SEMS endpoint)
            try:
                url = self.api_url + "v2/Alarm/GetAlarmListByPlantId"
                payload = {
                    "id": self.current_station_id,
                    "pageNo": 1,
                    "pageSize": limit,
                    "date": (date.today() - timedelta(days=days)).strftime("%Y-%m-%d"),
                }
                resp = await client.post(url, headers=headers, json=payload, timeout=20)
                if resp.status_code < 400:
                    data = self._as_dict(resp.json())
                    if data.get("code") == 0 or data.get("code") == "0":
                        records = data.get("data", {}).get("rows", [])
                        if isinstance(records, list):
                            all_events.extend(records)
            except Exception as e:
                logger.debug(f"GetAlarmListByPlantId endpoint failed, trying alternative: {e}")
                pass
            
            # Endpoint 2: GetAlarmList (alternative endpoint)
            try:
                url = self.api_url + "v2/Alarm/GetAlarmList"
                payload = {
                    "powerStationId": self.current_station_id,
                    "pageNo": 1,
                    "pageSize": limit,
                }
                resp = await client.post(url, headers=headers, json=payload, timeout=20)
                if resp.status_code < 400:
                    data = self._as_dict(resp.json())
                    if data.get("code") == 0 or data.get("code") == "0":
                        records = data.get("data", {}).get("records", []) or data.get("data", {}).get("rows", [])
                        if isinstance(records, list):
                            for rec in records:
                                if isinstance(rec, dict) and rec not in all_events:
                                    all_events.append(rec)
            except Exception as e:
                logger.debug(f"GetAlarmList endpoint failed, trying alternative: {e}")
                pass
            
            # Endpoint 3: QueryAlarmList (another common variant)
            try:
                url = self.api_url + "v2/Alarm/QueryAlarmList"
                payload = {
                    "powerStationId": self.current_station_id,
                    "pageNo": 1,
                    "pageSize": limit,
                    "startTime": (date.today() - timedelta(days=days)).strftime("%Y-%m-%d 00:00:00"),
                    "endTime": date.today().strftime("%Y-%m-%d 23:59:59"),
                }
                resp = await client.post(url, headers=headers, json=payload, timeout=20)
                if resp.status_code < 400:
                    data = self._as_dict(resp.json())
                    if data.get("code") == 0 or data.get("code") == "0":
                        records = data.get("data", {}).get("rows", [])
                        if isinstance(records, list):
                            for rec in records:
                                if isinstance(rec, dict) and rec not in all_events:
                                    all_events.append(rec)
            except Exception as e:
                logger.debug(f"QueryAlarmList endpoint failed: {e}")
                pass
            
            return all_events

    async def fetch_all_events_history(self, limit: int = 1000) -> list[dict]:
        """Fetch ALL historical alarm/fault events from SEMS API (since inception, ~5 years back)."""
        async with httpx.AsyncClient() as client:
            if not self.token_state:
                await self._login(client)
            headers = {
                "Content-Type": "application/json",
                "Token": json.dumps(self.token_state),
            }
            
            all_events = []
            
            # Endpoint 1: GetAlarmListByPlantId with very old start date (5 years)
            try:
                url = self.api_url + "v2/Alarm/GetAlarmListByPlantId"
                start_date = date.today() - timedelta(days=1825)  # ~5 years
                payload = {
                    "id": self.current_station_id,
                    "pageNo": 1,
                    "pageSize": limit,
                    "date": start_date.strftime("%Y-%m-%d"),
                }
                resp = await client.post(url, headers=headers, json=payload, timeout=30)
                if resp.status_code < 400:
                    data = self._as_dict(resp.json())
                    if data.get("code") == 0 or data.get("code") == "0":
                        records = data.get("data", {}).get("rows", [])
                        if isinstance(records, list):
                            all_events.extend(records)
            except Exception as e:
                logger.debug(f"GetAlarmListByPlantId (fetch_all_events) failed: {e}")
                pass
            
            # Endpoint 2: GetAlarmList (often returns all available)
            try:
                url = self.api_url + "v2/Alarm/GetAlarmList"
                payload = {
                    "powerStationId": self.current_station_id,
                    "pageNo": 1,
                    "pageSize": limit,
                }
                resp = await client.post(url, headers=headers, json=payload, timeout=30)
                if resp.status_code < 400:
                    data = self._as_dict(resp.json())
                    if data.get("code") == 0 or data.get("code") == "0":
                        records = data.get("data", {}).get("records", []) or data.get("data", {}).get("rows", [])
                        if isinstance(records, list):
                            for rec in records:
                                if isinstance(rec, dict) and rec not in all_events:
                                    all_events.append(rec)
            except Exception as e:
                logger.debug(f"GetAlarmList (fetch_all_events) failed: {e}")
                pass
            
            # Endpoint 3: QueryAlarmList with wide date range
            try:
                url = self.api_url + "v2/Alarm/QueryAlarmList"
                start_date = date.today() - timedelta(days=1825)
                payload = {
                    "powerStationId": self.current_station_id,
                    "pageNo": 1,
                    "pageSize": limit,
                    "startTime": start_date.strftime("%Y-%m-%d 00:00:00"),
                    "endTime": date.today().strftime("%Y-%m-%d 23:59:59"),
                }
                resp = await client.post(url, headers=headers, json=payload, timeout=30)
                if resp.status_code < 400:
                    data = self._as_dict(resp.json())
                    if data.get("code") == 0 or data.get("code") == "0":
                        records = data.get("data", {}).get("rows", [])
                        if isinstance(records, list):
                            for rec in records:
                                if isinstance(rec, dict) and rec not in all_events:
                                    all_events.append(rec)
            except Exception as e:
                logger.debug(f"QueryAlarmList (fetch_all_events wide date) failed: {e}")
                pass
            
            return all_events

    async def fetch_daily_energy(self, days: int = 30) -> list[dict]:
        """Fetch daily energy statistics from SEMS API."""
        async with httpx.AsyncClient() as client:
            if not self.token_state:
                await self._login(client)
            headers = {
                "Content-Type": "application/json",
                "Token": json.dumps(self.token_state),
            }
            
            all_data = []
            
            # Try to fetch monthly/daily energy data
            try:
                url = self.api_url + "v2/Statistic/GetMonthDataByPowerStationId"
                today = date.today()
                start = today - timedelta(days=days)
                
                payload = {
                    "powerStationId": self.current_station_id,
                    "year": start.year,
                    "month": start.month,
                }
                resp = await client.post(url, headers=headers, json=payload, timeout=20)
                if resp.status_code < 400:
                    data = self._as_dict(resp.json())
                    if data.get("code") == 0 or data.get("code") == "0":
                        records = data.get("data", [])
                        if isinstance(records, list):
                            all_data.extend(records)
            except Exception as e:
                logger.debug(f"GetMonthEnergyByPlantId failed for {start.year}-{start.month}: {e}")
                pass
            
            return all_data

    def _extract_summary(self, payload: dict[str, Any]) -> SolarSummary:
        data = payload.get("data", payload)
        if not isinstance(data, dict):
            data = payload if isinstance(payload, dict) else {}
        info = data.get("info", {}) if isinstance(data, dict) else {}
        if not isinstance(info, dict):
            info = {}
        kpi = data.get("kpi", {}) if isinstance(data, dict) else {}
        if not isinstance(kpi, dict):
            kpi = {}
        powerflow = data.get("powerflow", {}) if isinstance(data, dict) else {}
        if not isinstance(powerflow, dict):
            powerflow = {}

        inverter = data.get("inverter", {}) if isinstance(data, dict) else {}
        if isinstance(inverter, list):
            inverter = inverter[0] if inverter else {}
        invert_full = inverter.get("invert_full", {}) if isinstance(inverter, dict) else {}

        return SolarSummary(
            site_id=str(info.get("powerstation_id") or info.get("powerStationId") or self.current_station_id),
            station_name=info.get("stationname") or info.get("powerstation_name") or info.get("name"),
            pv_power_w=self._to_float(kpi.get("pac") or powerflow.get("pv")),
            load_w=self._to_float(powerflow.get("load") or invert_full.get("pload")),
            grid_w=self._to_float(powerflow.get("grid") or invert_full.get("pgrid")),
            battery_soc=self._to_float((data.get("soc") or {}).get("power") if isinstance(data.get("soc"), dict) else None),
            day_energy_kwh=self._to_float(kpi.get("power")),
            total_energy_kwh=self._to_float(kpi.get("total_power")),
            inverter_temp_c=self._to_float(invert_full.get("tempperature") or invert_full.get("temperature")),
        )

    def _extract_alarm_events(self, payload: dict[str, Any]) -> list[AlarmEvent]:
        data = payload.get("data", payload)
        if not isinstance(data, dict):
            data = payload if isinstance(payload, dict) else {}
        info = data.get("info", {}) if isinstance(data, dict) else {}
        if not isinstance(info, dict):
            info = {}
        station_id = str(
            info.get("powerstation_id")
            or info.get("powerStationId")
            or self.current_station_id
        )

        candidates = []
        keys = {"alarm", "alarms", "fault", "faults", "warning", "warnings", "error", "errors"}

        def walk(node: Any, path: str = "root") -> None:
            if isinstance(node, dict):
                for k, v in node.items():
                    key_lower = str(k).lower()
                    if key_lower in keys and isinstance(v, list):
                        for item in v:
                            if isinstance(item, dict):
                                candidates.append((path + "." + str(k), item))
                    walk(v, path + "." + str(k))
            elif isinstance(node, list):
                for idx, item in enumerate(node):
                    walk(item, path + f"[{idx}]")

        walk(data)

        events: list[AlarmEvent] = []
        for source_path, item in candidates:
            event_code = str(
                item.get("error_code")
                or item.get("code")
                or item.get("alarmCode")
                or item.get("faultCode")
                or item.get("error_id")
                or "UNKNOWN"
            )
            message = str(
                item.get("fault_message")
                or item.get("msg")
                or item.get("message")
                or item.get("name")
                or item.get("error_code")
                or source_path
            )
            status = str(item.get("status") or item.get("state") or "open").lower()
            if status not in {"open", "cleared", "acknowledged"}:
                status = "open"
            if item.get("show") is False:
                status = "cleared"

            inverter_id = str(item.get("sn") or item.get("inverterSn") or item.get("deviceId") or "") or None
            if not inverter_id:
                inverter_id = self._resolve_inverter_from_path(data, source_path)
            severity = normalize_severity(str(item.get("severity") or item.get("level") or item.get("type") or "warning"))
            fault_type = str(item.get("error_type") or item.get("type") or "fault")

            detected_raw = item.get("time") or item.get("timestamp") or item.get("detectedAt") or item.get("createTime")
            detected_at = self._parse_datetime(detected_raw) if detected_raw else datetime.now(timezone.utc)

            # Skip parser artifacts that have neither a usable code nor message.
            if event_code == "UNKNOWN" and message == source_path:
                continue

            fingerprint = hashlib.sha256(
                f"{station_id}|{inverter_id or ''}|{event_code}|{message}".encode("utf-8")
            ).hexdigest()

            events.append(
                AlarmEvent(
                    site_id=station_id,
                    inverter_id=inverter_id,
                    event_code=event_code,
                    fault_type=fault_type,
                    severity=severity,
                    status=status,
                    detected_at=detected_at,
                    message=message,
                    fingerprint=fingerprint,
                    raw_payload=item,
                )
            )

        return events

    @staticmethod
    def _resolve_inverter_from_path(data: dict[str, Any], source_path: str) -> str | None:
        match = re.search(r"inverter\[(\d+)\]", source_path)
        if not match:
            return None
        idx = int(match.group(1))
        inverter_list = data.get("inverter")
        if not isinstance(inverter_list, list) or idx >= len(inverter_list):
            return None
        inverter = inverter_list[idx]
        if not isinstance(inverter, dict):
            return None
        sn = inverter.get("sn")
        return str(sn) if sn else None

    @staticmethod
    def _parse_datetime(value: Any) -> datetime:
        if value is None:
            return datetime.now(timezone.utc)

        if isinstance(value, (int, float)):
            if value > 1_000_000_000_000:
                return datetime.fromtimestamp(value / 1000, tz=timezone.utc)
            return datetime.fromtimestamp(value, tz=timezone.utc)

        text = str(value).strip()
        for fmt in ("%Y-%m-%d %H:%M:%S", "%m/%d/%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S.%fZ"):
            try:
                return datetime.strptime(text, fmt).replace(tzinfo=timezone.utc)
            except ValueError:
                continue

        try:
            return datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            return datetime.now(timezone.utc)

    @staticmethod
    def _to_float(value: Any) -> float | None:
        if value is None:
            return None
        if isinstance(value, (int, float)):
            return float(value)

        text = str(value).strip()
        if not text:
            return None

        cleaned = []
        decimal_seen = False
        for ch in text:
            if ch.isdigit() or ch == "-":
                cleaned.append(ch)
                continue
            if ch == "." and not decimal_seen:
                cleaned.append(ch)
                decimal_seen = True

        number = "".join(cleaned)
        if number in {"", "-", ".", "-."}:
            return None
        try:
            return float(number)
        except ValueError:
            return None

    @staticmethod
    def _as_dict(value: Any) -> dict[str, Any]:
        if isinstance(value, dict):
            return value
        return {}
