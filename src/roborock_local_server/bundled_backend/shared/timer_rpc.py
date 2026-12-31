"""Answer the vacuum's legacy and summary/detail timer RPCs from the schedule store.

get/set/upd/del_server_timer always go to the robot, which owns those entries; the server runs them from their /jobs record.
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import Callable, Collection
from datetime import datetime
from typing import TYPE_CHECKING, Any, NamedTuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from roborock.protocol import create_mqtt_decoder, create_mqtt_encoder
from roborock.roborock_message import RoborockMessage, RoborockMessageProtocol

from .schedule_runner import CronError, parse_cron, server_timezone
from .schedule_store import (
    JOB_SETTING_KEYS,
    SettingsError,
    delete_job,
    has_native_timer,
    job_settings,
    list_jobs,
    merge_job_settings,
    set_enabled,
    upsert_job,
)

if TYPE_CHECKING:
    from .context import ServerContext

_LOGGER = logging.getLogger(__name__)

_TIMER_READS = frozenset({"get_timer", "get_timer_summary", "get_timer_detail"})
TIMER_METHODS = _TIMER_READS | {"set_timer", "upd_timer", "del_timer"}
_OK = ["ok"]


class TimerRequestError(ValueError):
    """The request used a shape this handler cannot interpret."""


class ForwardToRobot(Exception):
    """The request is about a timer the store does not own; the robot must answer it."""


# Timers the robot runs itself; the store cannot start a patrol, so these always go to the robot.
_PATROL_ACTIONS = frozenset({"app_start_patrol", "start_patrol"})
_STATUS_WORDS = frozenset({"on", "off", "disable"})
_PENDING_SECONDS = 30.0
# How long a forwarded timer read waits for the robot before the store answers alone.
FALLBACK_SECONDS = 6.0
_NAME_RE = re.compile(r"[A-Za-z]{3}")
_MONTH_NUMBERS = {name: number for number, name in enumerate(
    ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"), 1)}
_DAY_NUMBERS = {name: number for number, name in enumerate(("SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"))}


class _SetTimer(NamedTuple):
    job_id: str
    enabled: bool
    cron: str
    settings: dict[str, Any]
    action: str


def device_cron(cron: str) -> str | None:
    """Cron in the robot's 'm h dom month dow' form ('?' as '*'), or None when it has no such form.

    A one-time schedule pins day and month ('15 23 18 10 *'); a job pinning only one of them has no form.
    """
    fields = str(cron or "").split()
    if len(fields) != 5:
        return None
    minute, hour, dom, month, dow = (field if field != "?" else "*" for field in fields)
    if (dom == "*") != (month == "*"):
        return None
    # Robot clients read digits, so day and month names (MON-FRI) are written out as numbers.
    try:
        month = _NAME_RE.sub(lambda m: str(_MONTH_NUMBERS[m.group(0).upper()]), month)
        dow = _NAME_RE.sub(lambda m: str(_DAY_NUMBERS[m.group(0).upper()]), dow)
        if "7" in dow or any(int(a) > int(b) for a, b in re.findall(r"(\d)-(\d)", dow)):
            # Clients that only know 0-6 get Sunday as 0 and no wrapping ranges.
            dow = ",".join(str(day) for day in sorted(parse_cron(f"0 0 * * {dow}").days_of_week))
    except (KeyError, CronError):
        return None
    return f"{minute} {hour} {dom} {month} {dow}"


def _timer_entry(job: dict[str, Any]) -> list[Any] | None:
    # Captured a15/a27 cloud jobs have native server timers while get_timer is
    # empty. Do not fabricate a second legacy timer for the same native job.
    if has_native_timer(job):
        return None
    cron = device_cron(str(job.get("cron") or ""))
    if cron is None:
        _LOGGER.debug("Schedule %s has a cron get_timer cannot show: %r", job.get("id"), job.get("cron"))
        return None
    enabled = job.get("enabled", True)
    on = enabled not in (False, 0, "0", "false", "False")
    return [str(job.get("id")), "on" if on else "off", [cron, ["start_clean", job_settings(job)]]]


def _timer_recurrence(
    cron: str, zone: str, existing: dict[str, Any] | None,
) -> tuple[bool | None, int | None]:
    """Return recurrence and local year for a new or rescheduled cleaning timer."""
    if existing is not None:
        if has_native_timer(existing):
            return None, None
        # The device renders '?' as '*'. A settings-only edit must preserve explicit recurrence.
        if device_cron(str(existing.get("cron") or "")) == device_cron(cron):
            return None, existing.get("_timerYear")
        zone = existing.get("timeZoneId") or zone
    minute, hour, day, month, weekdays = cron.split()
    if not (minute.isdecimal() and hour.isdecimal()):
        return None, None
    if day in ("*", "?") and month == "*":
        return True, None
    if day.isdecimal() and month.isdecimal() and weekdays in ("*", "?"):
        # The device omits the year. Pin the next local calendar date at save time so
        # missing the dispatch window cannot turn this into a clean a year later.
        try:
            today = datetime.now(ZoneInfo(zone)).date()
        except (ValueError, ZoneInfoNotFoundError) as exc:
            raise TimerRequestError(f"invalid timer timezone {zone!r}") from exc
        year = today.year + ((int(month), int(day)) < (today.month, today.day))
        return False, year
    return None, None


def _parse_set_timer(params: Any) -> _SetTimer:
    entry = params[0] if isinstance(params, list) and params and isinstance(params[0], list) else params
    if not isinstance(entry, list) or len(entry) < 2:
        raise TimerRequestError("set_timer needs [id, [status, [cron, action]]]")
    job_id = str(entry[0])
    status: Any = None
    if len(entry) >= 3 and isinstance(entry[1], str):
        status, detail = entry[1], entry[2]
    else:
        spec = entry[1]
        if not isinstance(spec, list) or len(spec) < 2:
            raise TimerRequestError("set_timer spec must be [status, [cron, action]] or [cron, action]")
        if isinstance(spec[0], str) and spec[0].lower() in _STATUS_WORDS and isinstance(spec[1], list):
            status, detail = spec[0], spec[1]
        else:
            # The official app's layout has no status element: [id, [cron, [action, {...}]]].
            detail = spec
    if not isinstance(detail, list) or not detail:
        raise TimerRequestError("set_timer is missing its cron")
    action = detail[1] if len(detail) > 1 else None
    action_name = str(action[0]) if isinstance(action, list) and action else ""
    settings = action[1] if isinstance(action, list) and len(action) > 1 and isinstance(action[1], dict) else {}
    if action_name == "start_clean" and len(action) > 1 and not isinstance(action[1], dict):
        settings = _positional_settings(action)
    # A timer written without a status starts on, as the official app's own timers do.
    enabled = True if status is None else str(status).lower() == "on"
    return _SetTimer(job_id, enabled, str(detail[0]), settings, action_name)


def _positional_settings(action: list[Any]) -> dict[str, Any]:
    # Robots without order-segment clean get ["start_clean", fan_power, segments(, map_id)] from the app.
    fan_power, rest = action[1], action[2:]
    if len(rest) > 1 or isinstance(fan_power, (bool, list, dict)) or fan_power is None:
        # A map id (multi-map timers) or an unknown shape: the store cannot place it, so the robot answers.
        raise ForwardToRobot("positional start_clean the store cannot place")
    settings: dict[str, Any] = {"fan_power": fan_power}
    if rest:
        settings["segments"] = rest[0]
    return settings


def _id_and_status(params: Any) -> tuple[str, str]:
    entry = params[0] if isinstance(params, list) and params and isinstance(params[0], list) else params
    if not isinstance(entry, list) or len(entry) < 2:
        raise TimerRequestError("upd_timer needs [id, status]")
    return str(entry[0]), str(entry[1]).lower()


def _single_id(params: Any) -> str:
    if isinstance(params, list) and params:
        first = params[0]
        return str(first[0]) if isinstance(first, list) and first else str(first)
    if params is None or params == []:
        raise TimerRequestError("del_timer needs a timer id")
    return str(params)


def _detail_ids(params: Any) -> tuple[str, ...]:
    # The app sends [id] once per summary ID. Keep request order for a flat list of IDs too.
    if isinstance(params, dict):
        params = params.get("data")
    if not isinstance(params, list) or not all(isinstance(item, str) for item in params):
        raise ForwardToRobot("unrecognized get_timer_detail parameters")
    return tuple(dict.fromkeys(params))


def handle_timer_request(
    ctx: ServerContext,
    duid: str,
    method: str,
    params: Any,
    *,
    default_timezone: str = "",
    robot_timers: Collection[str] = (),
) -> Any:
    """Apply one timer RPC to the store and return the RPC ``result`` value."""
    if method in _TIMER_READS:
        jobs = list_jobs(ctx, duid)
        if method == "get_timer_detail":
            by_id = {str(job.get("id")): job for job in jobs}
            jobs = [by_id[key] for key in _detail_ids(params) if key in by_id]
        entries = [entry for job in jobs if (entry := _timer_entry(job)) is not None]
        if method == "get_timer_summary":
            return list(dict.fromkeys(entry[0] for entry in entries))
        return entries

    if isinstance(params, dict) and "data" in params:
        # Some app plugins (e.g. Saros 20) wrap the list: {"data": [...], "need_retry": 1}.
        params = params["data"]

    if method == "set_timer":
        job_id, enabled, cron, action_settings, action_name = _parse_set_timer(params)
        if action_name in _PATROL_ACTIONS:
            raise ForwardToRobot(f"{action_name} timers are run by the robot")
        try:
            parse_cron(cron)
        except CronError as exc:
            raise TimerRequestError(str(exc)) from exc
        existing = next((job for job in list_jobs(ctx, duid) if str(job.get("id")) == job_id), None)
        if job_id in robot_timers and existing is None:
            # Editing a timer the robot listed: a copy in the store would run beside the original.
            raise ForwardToRobot(f"timer {job_id} is owned by the robot")
        # An empty action object (what older clients send) leaves the job's settings alone;
        # keys it does carry are merged in, so a client can change one option at a time.
        settings = {key: value for key, value in action_settings.items() if key in JOB_SETTING_KEYS}
        param = None
        if settings:
            try:
                param = merge_job_settings(existing.get("param") if existing else None, settings)
            except SettingsError as exc:
                raise TimerRequestError(str(exc)) from exc
        zone = str(getattr(ctx, "timezone", "") or default_timezone or server_timezone(ctx))
        repeated = timer_year = None
        if action_name == "start_clean":
            repeated, timer_year = _timer_recurrence(cron, zone, existing)
        upsert_job(ctx, duid, job_id=job_id, cron=cron, enabled=enabled, time_zone=zone,
                   param=param, repeated=repeated, timer_year=timer_year)
        return list(_OK)

    if method == "upd_timer":
        job_id, status = _id_and_status(params)
        if status not in ("on", "off"):
            raise TimerRequestError(f"unknown timer status {status!r}")
        if not set_enabled(ctx, duid, job_id, status == "on"):
            raise ForwardToRobot(f"timer {job_id} is not in the schedule store")
        return list(_OK)

    if method == "del_timer":
        if not delete_job(ctx, duid, _single_id(params)):
            raise ForwardToRobot("timer is not in the schedule store")
        return list(_OK)

    raise TimerRequestError(f"not a timer method: {method!r}")


class _Pending(NamedTuple):
    expires: float
    method: str
    entries: list[Any]
    requested: tuple[str, ...]


class TimerRpcInterceptor:
    """Bridge hook: turn an encrypted timer request into an encrypted reply, or None to forward."""

    def __init__(self, context: ServerContext, *, default_timezone: str = "") -> None:
        self._context = context
        self._default_timezone = default_timezone
        # Forwarded reads whose replies may need the store's entries added.
        self._pending: dict[tuple[str, Any], _Pending] = {}
        # IDs from the robot's last full list or summary, before adding local timers.
        self._robot_timers: dict[str, set[str]] = {}

    def _localkey(self, duid: str) -> str:
        creds = self._context.runtime_credentials
        device = creds.resolve_device(duid=duid) if creds is not None else None
        key = str((device or {}).get("localkey") or "").strip()
        return key or str(getattr(self._context, "localkey", "") or "").strip()

    def __call__(self, duid: str, payload: bytes) -> bytes | None:
        localkey = self._localkey(duid)
        if not localkey:
            return None
        try:
            messages = create_mqtt_decoder(localkey)(payload)
        except Exception:  # noqa: BLE001
            return None
        if len(messages) != 1:
            return None
        message = messages[0]
        protocol = int(getattr(message.protocol, "value", message.protocol))
        if protocol != RoborockMessageProtocol.RPC_REQUEST.value or not message.payload:
            return None
        request = _dps_body(message, RoborockMessageProtocol.RPC_REQUEST)
        if request is None or request.get("method") not in TIMER_METHODS:
            return None

        request_id = request.get("id")
        method = str(request["method"])
        try:
            result = handle_timer_request(
                self._context, duid, method, request.get("params"), default_timezone=self._default_timezone,
                robot_timers=self._robot_timers.get(duid, ()),
            )
            body: dict[str, Any] = {"id": request_id, "result": result}
        except ForwardToRobot:
            return None
        except TimerRequestError as exc:
            _LOGGER.warning("Rejected %s for %s: %s", method, duid, exc)
            body = {"id": request_id, "error": {"code": -1, "message": str(exc)}}
        except OSError as exc:
            # A save that failed must be reported, not passed on to the robot as if it were fine.
            _LOGGER.warning("Could not save %s for %s: %s", method, duid, exc)
            body = {"id": request_id, "error": {"code": -1, "message": "unable to save the schedule"}}
        if method in _TIMER_READS and "result" in body:
            requested = ()
            if method == "get_timer_detail":
                requested = _detail_ids(request.get("params"))
                robot_ids = self._robot_timers.get(duid, set())
                if len(requested) == len(result) and robot_ids.isdisjoint(requested):
                    return _encode_reply(localkey, message, body)
            self._remember_pending(duid, request_id, method, result, requested)
            return None
        return _encode_reply(localkey, message, body)

    def _remember_pending(
        self, duid: str, request_id: Any, method: str, entries: list[Any], requested: tuple[str, ...],
    ) -> None:
        now = time.monotonic()
        self._pending = {key: value for key, value in self._pending.items() if value.expires > now}
        self._pending[(duid, request_id)] = _Pending(now + _PENDING_SECONDS, method, entries, requested)

    def request_fallback(self, duid: str, payload: bytes) -> tuple[float, Callable[[], bytes | None]] | None:
        """Return a delayed store-only reply for a forwarded read if the robot stays silent."""
        localkey = self._localkey(duid)
        try:
            (message,) = create_mqtt_decoder(localkey)(payload)
            request = _dps_body(message, RoborockMessageProtocol.RPC_REQUEST)
        except Exception:  # noqa: BLE001
            return None
        key = (duid, request.get("id") if request else None)
        pending = self._pending.get(key)
        if pending is None or not pending.entries or request is None or request.get("method") != pending.method:
            return None

        def reply() -> bytes | None:
            if self._pending.get(key) is not pending:
                return None
            del self._pending[key]
            return _encode_reply(localkey, message, {"id": key[1], "result": pending.entries})

        return FALLBACK_SECONDS, reply

    def merge_response(self, duid: str, payload: bytes) -> bytes | None:
        """Merge a robot timer read with local entries, or return None to pass it on unchanged."""
        if not self._pending:
            return None
        localkey = self._localkey(duid)
        if not localkey:
            return None
        try:
            messages = create_mqtt_decoder(localkey)(payload)
        except Exception:  # noqa: BLE001
            return None
        if len(messages) != 1:
            return None
        message = messages[0]
        if int(getattr(message.protocol, "value", message.protocol)) != RoborockMessageProtocol.RPC_RESPONSE.value:
            return None
        body = _dps_body(message, RoborockMessageProtocol.RPC_RESPONSE)
        if body is None:
            return None
        pending = self._pending.get((duid, body.get("id")))
        if pending is None or pending.expires <= time.monotonic():
            return None
        self._pending.pop((duid, body.get("id")), None)
        failed = body.get("error") is not None
        if failed and not pending.entries:
            return None
        theirs = body.get("result") if not failed and isinstance(body.get("result"), list) else []
        if pending.method == "get_timer_summary":
            ids = [item for item in theirs if isinstance(item, str)]
            if not failed:
                self._robot_timers[duid] = set(ids)
            merged = list(dict.fromkeys([*ids, *pending.entries]))
        elif pending.method == "get_timer_detail":
            # A partial read must not replace the robot's full list. Robot entries win ID collisions.
            by_id = {entry[0]: entry for entry in pending.entries}
            by_id.update((str(entry[0]), entry) for entry in theirs if isinstance(entry, list) and entry)
            merged = [by_id[key] for key in pending.requested if key in by_id]
        else:
            known = {str(entry[0]) for entry in theirs if isinstance(entry, list) and entry}
            if not failed:
                self._robot_timers[duid] = known
            merged = theirs + [entry for entry in pending.entries if entry[0] not in known]
        if merged == theirs:
            return None
        return _encode_reply(localkey, message, {"id": body.get("id"), "result": merged})


def _encode_reply(localkey: str, request: RoborockMessage, body: dict[str, Any]) -> bytes:
    reply = RoborockMessage(
        protocol=RoborockMessageProtocol.RPC_RESPONSE,
        payload=json.dumps(
            {
                "t": int(time.time()),
                "dps": {str(RoborockMessageProtocol.RPC_RESPONSE.value): json.dumps(body)},
            },
            separators=(",", ":"),
        ).encode(),
        seq=request.seq,
        version=request.version,
    )
    return create_mqtt_encoder(localkey)(reply)


def _dps_body(message: RoborockMessage, protocol: RoborockMessageProtocol) -> dict[str, Any] | None:
    try:
        outer = json.loads(message.payload)
        inner = outer["dps"][str(protocol.value)]
        body = json.loads(inner) if isinstance(inner, str) else inner
    except (ValueError, KeyError, TypeError):
        return None
    return body if isinstance(body, dict) else None


def _request_body(message: RoborockMessage) -> dict[str, Any] | None:
    return _dps_body(message, RoborockMessageProtocol.RPC_REQUEST)
