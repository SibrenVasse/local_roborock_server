import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Barrier
from types import SimpleNamespace

import pytest

import roborock_local_server.backend  # noqa: F401  (puts the bundled `shared` package on sys.path)
from shared import routine_runner as rr, schedule_runner as sr, schedule_store, timer_rpc
from shared.routine_runner import RoutineExecutionError

NEW_YORK = "America/New_York"


def _job(**overrides):
    job = {
        "id": 3549431,
        "cron": "00 11 ? * 1,3,5",
        "timeZoneId": NEW_YORK,
        "repeated": True,
        "enabled": True,
        "param": {
            "id": 1,
            "method": "server_scheduled_start",
            "params": [
                {
                    "repeat": 1,
                    "water_box_mode": 203,
                    "segments": "0",
                    "fan_power": 104,
                    "mop_mode": 300,
                    "clean_mop": 1,
                    "map_index": -1,
                }
            ],
        },
    }
    job.update(overrides)
    return job


def _utc(*args):
    return datetime(*args, tzinfo=timezone.utc)


def test_next_fire_matches_the_cloud_reported_fire_times():
    # Values taken from a real cloud snapshot: Monday 2026-09-28 for MWF 11:00 New York.
    spec = sr.parse_cron("00 11 ? * 1,3,5")
    zone = sr._zone(NEW_YORK, "")
    after = _utc(2026, 9, 28, 12, 0).astimezone(zone)
    assert sr.next_fire(spec, after).astimezone(timezone.utc) == _utc(2026, 9, 28, 15, 0)

    tue_thu = sr.parse_cron("00 11 ? * 2,4")
    assert sr.next_fire(tue_thu, after).astimezone(timezone.utc) == _utc(2026, 9, 29, 15, 0)


def test_next_fire_is_strictly_after_and_skips_to_next_matching_day():
    spec = sr.parse_cron("00 11 ? * 1,3,5")
    zone = sr._zone(NEW_YORK, "")
    on_the_minute = _utc(2026, 9, 28, 15, 0).astimezone(zone)
    assert sr.next_fire(spec, on_the_minute).astimezone(timezone.utc) == _utc(2026, 9, 30, 15, 0)


def test_weekend_cron_uses_sunday_zero():
    spec = sr.parse_cron("00 11 ? * 0,6")
    zone = sr._zone(NEW_YORK, "")
    monday = _utc(2026, 9, 28, 12, 0).astimezone(zone)
    assert sr.next_fire(spec, monday).astimezone(timezone.utc) == _utc(2026, 10, 3, 15, 0)


@pytest.mark.parametrize("expression", ["", "* * * *", "61 * * * *", "* 25 * * *", "a b c d e", "*/0 * * * *"])
def test_invalid_cron_is_rejected(expression):
    with pytest.raises(sr.CronError):
        sr.parse_cron(expression)


def test_whole_house_job_becomes_an_app_start_step_carrying_vac_and_mop_settings():
    steps = sr.steps_for_job(_job())
    assert len(steps) == 1
    step = steps[0]
    assert step.method == "schedule_app_start"
    assert step.params == [
        {"repeat": 1, "water_box_mode": 203, "segments": "0", "fan_power": 104, "mop_mode": 300, "clean_mop": 1, "map_index": -1}
    ]
    assert step.name == "Schedule 3549431"


def test_job_with_a_robot_side_timer_id_is_run_by_asking_the_robot_to_start_it():
    # The official app saves every schedule on the robot too and records its timer id as "name" in
    # the cloud job's settings; the cloud runs such a job with server_scheduled_start (confirmed
    # live: the robot records "Schedules" for it, for rooms and whole-home alike).
    job = _job()
    job["param"]["params"][0]["name"] = "1759965417864"
    step = sr.steps_for_job(job)[0]
    assert step.method == "schedule_server_start"
    assert step.params == [
        {
            "repeat": 1, "water_box_mode": 203, "segments": "0", "fan_power": 104, "mop_mode": 300,
            "clean_mop": 1, "map_index": -1, "name": "1759965417864",
        }
    ]


def test_room_job_with_a_robot_side_timer_id_carries_its_rooms_in_the_same_step():
    job = _job()
    job["param"]["params"][0].update({"name": "1759965417864", "segments": "16,17", "map_index": 0})
    step = sr.steps_for_job(job)[0]
    assert step.method == "schedule_server_start"
    assert step.params[0]["segments"] == "16,17"
    assert step.params[0]["map_index"] == 0


def test_segment_job_becomes_a_segment_clean_step():
    job = _job()
    job["param"]["params"][0]["segments"] = "16,17"
    step = sr.steps_for_job(job)[0]
    assert step.method == "do_scenes_segments"
    assert step.params["data"][0]["segs"] == [16, 17]
    assert step.params["data"][0]["fan_power"] == 104


def test_unsupported_method_is_refused():
    job = _job()
    job["param"]["method"] = "something_else"
    with pytest.raises(RoutineExecutionError):
        sr.steps_for_job(job)


class _FakeRunner:
    def __init__(self):
        self.started = []

    def start_job(self, **kwargs):
        self.started.append(kwargs)
        return {"accepted": True, "status": "started", "deviceId": kwargs["device_id"]}


def _runner_with_inventory(tmp_path, monkeypatch, jobs):
    inventory = {"schedules": {"duid-1": jobs}}
    (tmp_path / "web_api_inventory.json").write_text(json.dumps(inventory), encoding="utf-8")
    ctx = SimpleNamespace(http_jsonl=tmp_path / "http.jsonl", loggers={})
    fake = _FakeRunner()
    monkeypatch.setattr(sr, "get_routine_runner", lambda _ctx: fake)
    return sr.ScheduleRunner(ctx), ctx, fake


def test_tick_fires_a_job_that_came_due_since_the_previous_tick(tmp_path, monkeypatch):
    runner, _ctx, fake = _runner_with_inventory(tmp_path, monkeypatch, [_job()])
    assert runner.tick(_utc(2026, 9, 28, 14, 59, 40)) == []  # first tick only sets the baseline
    results = runner.tick(_utc(2026, 9, 28, 15, 0, 5))
    assert [r["status"] for r in results] == ["started"]
    assert fake.started[0]["device_id"] == "duid-1"
    assert fake.started[0]["steps"][0].method == "schedule_app_start"


def test_tick_does_not_fire_twice_or_when_disabled(tmp_path, monkeypatch):
    runner, _ctx, fake = _runner_with_inventory(
        tmp_path, monkeypatch, [_job(), _job(id=2, enabled=False)]
    )
    runner.tick(_utc(2026, 9, 28, 14, 59, 40))
    runner.tick(_utc(2026, 9, 28, 15, 0, 5))
    runner.tick(_utc(2026, 9, 28, 15, 0, 25))
    runner.tick(_utc(2026, 9, 28, 15, 0, 45) + timedelta(minutes=5))
    assert len(fake.started) == 1


def _save_timer(ctx, monkeypatch, cron, when):
    ctx.timezone = "Europe/Amsterdam"
    monkeypatch.setattr(timer_rpc, "datetime", SimpleNamespace(now=lambda zone: when.astimezone(zone)))
    params = [["42", [cron, ["start_clean", {"segments": "1", "repeat": 1}]]]]
    assert timer_rpc.handle_timer_request(ctx, "duid-1", "set_timer", params) == ["ok"]


def test_one_time_timer_survives_restart_and_is_disabled_while_queued(tmp_path, monkeypatch):
    _, ctx, fake = _runner_with_inventory(tmp_path, monkeypatch, [])
    # Amsterdam midnight on Jan 1 is still Dec 31 UTC.
    saved_at = _utc(2026, 12, 31, 22, 30)
    due = _utc(2026, 12, 31, 23)
    _save_timer(ctx, monkeypatch, "0 0 1 1 *", saved_at)
    job = sr.load_inventory(ctx)["schedules"]["duid-1"][0]
    assert sr.next_fire_time_utc(job, now=saved_at) == due

    restarted = sr.ScheduleRunner(ctx)
    restarted.tick(due - timedelta(seconds=10))
    restarted.tick(due + timedelta(seconds=5))
    assert len(fake.started) == 1
    saved = sr.load_inventory(ctx)
    assert saved["schedule_occurrences"]["duid-1"]["42"] == int(due.timestamp())
    assert saved["schedules"]["duid-1"][0]["enabled"] is False
    following = due.replace(year=2027)
    restarted = sr.ScheduleRunner(ctx)
    restarted.tick(following - timedelta(seconds=10))
    assert restarted.tick(following + timedelta(seconds=5)) == []
    assert len(fake.started) == 1


def _dispatch_timer(tmp_path, monkeypatch, *, outcome, segments="1", repeated=False, native=False, on_start=None):
    """Run the real queue and claim path at Amsterdam midnight with only MQTT stubbed."""
    due = _utc(2026, 12, 31, 23)
    job = _job(id=42, cron="0 0 1 1 *", timeZoneId="Europe/Amsterdam", repeated=repeated)
    job["param"]["params"][0]["segments"] = segments
    if native:
        job["param"]["params"][0]["name"] = "robot-timer"
    disabled = _job(id=43, cron=job["cron"], timeZoneId=job["timeZoneId"], enabled=False, repeated=False)
    runner, ctx, _ = _runner_with_inventory(tmp_path, monkeypatch, [job, disabled])
    ctx.runtime_credentials = None
    ctx.localkey = "fake"
    routines = rr.RoutineRunner(ctx)
    monkeypatch.setattr(sr, "get_routine_runner", lambda _: routines)
    monkeypatch.setattr(rr, "datetime", SimpleNamespace(now=lambda zone: due.astimezone(zone)))
    starts = []

    class Client:
        def __init__(self, *args): pass
        async def connect(self): pass
        async def close(self): pass

        async def get_status(self):
            if outcome == "offline":
                raise RoutineExecutionError("offline")
            if outcome == "expired":
                monkeypatch.setattr(rr, "datetime", SimpleNamespace(now=lambda zone: due + timedelta(minutes=2)))

        async def send_command(self, command, params=None):
            if command == rr.SchedulerCommand.GET_SERVER_TIMER:
                return [["robot-timer", "on", 1]]
            if command not in rr._STEP_START_COMMANDS:
                return ["ok"]  # Settings acknowledgements alone must never delete the timer.
            starts.append(command.value)
            if outcome == "fallback" and params is not None:
                raise RoutineExecutionError({"code": -10005, "message": "invalid params"})
            if on_start:
                on_start(ctx)
            if isinstance(outcome, Exception):
                raise outcome
            return ["ok"] if outcome == "fallback" else outcome

    monkeypatch.setattr(rr, "_RoutineMqttClient", Client)

    async def run():
        runner.tick(due - timedelta(seconds=10))
        result, = runner.tick(due)
        assert result["accepted"]
        # The task has only been queued. A restart here cannot send the same start.
        assert schedule_store.list_jobs(ctx, "duid-1")[0]["enabled"] is repeated
        task = routines._tasks_by_device["duid-1"].task
        restarted = sr.ScheduleRunner(ctx)
        restarted.tick(due - timedelta(seconds=10))
        assert restarted.tick(due) == []
        if outcome == "cancel":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        elif outcome == "offline" or isinstance(outcome, Exception):
            with pytest.raises(RoutineExecutionError):
                await task
        else:
            await task

    asyncio.run(run())
    saved = sr.load_inventory(ctx)
    assert saved["schedule_occurrences"]["duid-1"] == {"42": int(due.timestamp())}
    assert saved["schedules"]["duid-1"][-1] == disabled
    return ctx, starts, due


@pytest.mark.parametrize("segments, command", [("1", "app_segment_clean"), ("0", "app_start")])
def test_acknowledged_one_time_start_removes_only_the_dispatched_job(tmp_path, monkeypatch, segments, command):
    ctx, starts, due = _dispatch_timer(tmp_path, monkeypatch, outcome=["ok"], segments=segments)
    assert starts == [command]
    assert [job["id"] for job in schedule_store.list_jobs(ctx, "duid-1")] == [43]
    assert [row[0] for row in timer_rpc.handle_timer_request(ctx, "duid-1", "get_timer", [])] == ["43"]
    restarted = sr.ScheduleRunner(ctx)
    restarted.tick(due - timedelta(seconds=10))
    assert restarted.tick(due) == []
    following = due.replace(year=2027)
    restarted.tick(following - timedelta(seconds=10))
    assert restarted.tick(following) == []


def test_restoring_removed_timer_cannot_replay_its_occurrence(tmp_path, monkeypatch):
    ctx, starts, due = _dispatch_timer(tmp_path, monkeypatch, outcome="ok")
    # Simulate re-import of an enabled row with the same ID after cleanup.
    _save_timer(ctx, monkeypatch, "0 0 1 1 *", due - timedelta(minutes=5))
    restored = next(job for job in schedule_store.list_jobs(ctx, "duid-1") if job["id"] == 42)
    assert restored["enabled"] is True
    restarted = sr.ScheduleRunner(ctx)
    restarted.tick(due - timedelta(seconds=10))
    assert restarted.tick(due) == []
    assert starts == ["app_segment_clean"]


@pytest.mark.parametrize("outcome", [
    "cancel", RoutineExecutionError("timed out"),
    ["retry"], [], {}, None, ["ok", "unexpected"],
])
def test_unconfirmed_one_time_start_keeps_disabled_job_and_claim(tmp_path, monkeypatch, outcome):
    ctx, starts, due = _dispatch_timer(tmp_path, monkeypatch, outcome=outcome)
    assert len(starts) == (0 if outcome == "cancel" else 1)
    job = schedule_store.list_jobs(ctx, "duid-1")[0]
    assert job["id"] == 42 and job["enabled"] is False
    restarted = sr.ScheduleRunner(ctx)
    restarted.tick(due - timedelta(seconds=10))
    assert restarted.tick(due) == []


@pytest.mark.parametrize("outcome", ["offline", "expired", RoutineExecutionError({"code": -1, "message": "refused"})])
def test_definite_failure_removes_one_time_job_but_keeps_claim(tmp_path, monkeypatch, outcome):
    ctx, starts, due = _dispatch_timer(tmp_path, monkeypatch, outcome=outcome)
    assert len(starts) == (0 if outcome in ("offline", "expired") else 1)
    assert [job["id"] for job in schedule_store.list_jobs(ctx, "duid-1")] == [43]
    assert sr.load_inventory(ctx)["schedule_occurrences"]["duid-1"]["42"] == int(due.timestamp())


@pytest.mark.parametrize("native, repeated", [(True, False), (False, True)])
@pytest.mark.parametrize("outcome", [["ok"], RoutineExecutionError({"code": -1, "message": "refused"})])
def test_dispatch_does_not_remove_native_or_recurring_jobs(tmp_path, monkeypatch, native, repeated, outcome):
    ctx, starts, _ = _dispatch_timer(tmp_path, monkeypatch, outcome=outcome, native=native, repeated=repeated)
    assert starts == (["server_scheduled_start"] if native else ["app_segment_clean"])
    job = schedule_store.list_jobs(ctx, "duid-1")[0]
    assert job["id"] == 42 and job["enabled"] is repeated


@pytest.mark.parametrize("outcome", [["ok"], RoutineExecutionError({"code": -1, "message": "refused"})])
def test_reply_after_edit_cannot_delete_a_replacement(tmp_path, monkeypatch, outcome):
    def edit(ctx):
        schedule_store.upsert_job(ctx, "duid-1", job_id=42, cron="0 9 2 1 *", enabled=False)

    ctx, _, _ = _dispatch_timer(tmp_path, monkeypatch, outcome=outcome, on_start=edit)
    assert schedule_store.list_jobs(ctx, "duid-1")[0]["cron"] == "0 9 2 1 *"


def test_acknowledged_whole_home_fallback_removes_one_time_job(tmp_path, monkeypatch):
    ctx, starts, _ = _dispatch_timer(tmp_path, monkeypatch, outcome="fallback", segments="0")
    assert starts == ["app_start", "app_start"]
    assert [job["id"] for job in schedule_store.list_jobs(ctx, "duid-1")] == [43]


def test_cleanup_failure_leaves_the_disabled_job_and_replay_guard(tmp_path, monkeypatch):
    def fail_cleanup(ctx):
        monkeypatch.setattr(schedule_store, "write_inventory", lambda *args: False)

    with pytest.raises(OSError, match="persist schedule"):
        _dispatch_timer(tmp_path, monkeypatch, outcome=["ok"], on_start=fail_cleanup)
    saved = json.loads((tmp_path / "web_api_inventory.json").read_text())
    assert saved["schedules"]["duid-1"][0]["enabled"] is False
    assert "42" in saved["schedule_occurrences"]["duid-1"]


def test_late_ack_cannot_remove_an_identical_job_without_the_original_claim(tmp_path, monkeypatch):
    due = _utc(2026, 9, 28, 15)
    job = _job(repeated=False, type="clean")
    _, ctx, _ = _runner_with_inventory(tmp_path, monkeypatch, [job])
    assert schedule_store.claim_occurrence(ctx, "duid-1", job, due)
    assert schedule_store.delete_job(ctx, "duid-1", job["id"])
    replacement = schedule_store.upsert_job(
        ctx, "duid-1", job_id=job["id"], cron=job["cron"], enabled=False,
        repeated=False, time_zone=NEW_YORK, param=job["param"],
    )
    assert replacement == {**job, "enabled": False}
    assert not schedule_store.remove_dispatched_one_time_job(ctx, "duid-1", job, due)
    assert schedule_store.list_jobs(ctx, "duid-1") == [replacement]


def test_concurrent_ticks_claim_one_time_timer_only_once(tmp_path, monkeypatch):
    first, ctx, fake = _runner_with_inventory(tmp_path, monkeypatch, [_job(repeated=False)])
    second = sr.ScheduleRunner(ctx)
    due = _utc(2026, 9, 28, 15)
    ready = Barrier(2, timeout=5)

    def synchronized_claim(*args):
        ready.wait()  # Both runners have already read the same enabled row.
        return schedule_store.claim_occurrence(*args)

    monkeypatch.setattr(sr, "claim_occurrence", synchronized_claim)
    for runner in (first, second):
        runner.tick(due - timedelta(seconds=10))
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda runner: runner.tick(due), (first, second)))
    assert sum(map(len, results)) == len(fake.started) == 1


def test_missed_one_time_timer_never_rolls_to_another_year(tmp_path, monkeypatch):
    _, ctx, fake = _runner_with_inventory(tmp_path, monkeypatch, [])
    due = _utc(2026, 12, 31, 7)
    _save_timer(ctx, monkeypatch, "0 8 31 12 *", due - timedelta(hours=1))
    restarted = sr.ScheduleRunner(ctx)
    after = due + timedelta(minutes=2)
    assert restarted.tick(after) == []
    job = sr.load_inventory(ctx)["schedules"]["duid-1"][0]
    assert sr.next_fire_time_utc(job, now=after) is None
    following = due.replace(year=2027)
    restarted.tick(following - timedelta(seconds=10))
    assert restarted.tick(following + timedelta(seconds=5)) == []
    assert fake.started == []


@pytest.mark.parametrize("busy", [True, False])
def test_claim_consumes_one_time_timer_even_when_dispatch_fails(tmp_path, monkeypatch, busy):
    runner, ctx, fake = _runner_with_inventory(tmp_path, monkeypatch, [])
    due = _utc(2026, 12, 31, 7)
    _save_timer(ctx, monkeypatch, "0 8 31 12 *", due - timedelta(hours=1))

    def refuse(**kwargs):
        if busy:
            return {"accepted": False, "status": "routine_in_progress"}
        raise RoutineExecutionError("robot unavailable")

    monkeypatch.setattr(fake, "start_job", refuse)
    runner.tick(due - timedelta(seconds=10))
    result, = runner.tick(due + timedelta(seconds=5))
    assert result["accepted"] is False
    saved = sr.load_inventory(ctx)
    assert saved["schedules"]["duid-1"] == []
    assert saved["schedule_occurrences"]["duid-1"] == {"42": int(due.timestamp())}


def test_weekly_timer_continues_across_new_year_and_restart(tmp_path, monkeypatch):
    runner, ctx, fake = _runner_with_inventory(tmp_path, monkeypatch, [])
    thursday = _utc(2026, 12, 31, 7)
    _save_timer(ctx, monkeypatch, "0 8 * * 4", thursday - timedelta(hours=1))
    for due in (thursday, thursday + timedelta(days=7)):
        runner.tick(due - timedelta(seconds=10))
        runner.tick(due + timedelta(seconds=5))
        runner = sr.ScheduleRunner(ctx)
    assert len(fake.started) == 2
    job = sr.load_inventory(ctx)["schedules"]["duid-1"][0]
    assert job["enabled"] is True
    assert job["repeated"] is True


def test_one_shot_job_disables_itself_after_firing(tmp_path, monkeypatch):
    runner, _ctx, _fake = _runner_with_inventory(tmp_path, monkeypatch, [_job(repeated=False)])
    runner.tick(_utc(2026, 9, 28, 14, 59, 40))
    runner.tick(_utc(2026, 9, 28, 15, 0, 5))
    saved = json.loads((tmp_path / "web_api_inventory.json").read_text(encoding="utf-8"))
    assert saved["schedules"]["duid-1"][0]["enabled"] is False


@pytest.mark.parametrize("disabled_value", [False, 0, "false", "0"])
def test_string_typed_disabled_flag_is_respected(tmp_path, monkeypatch, disabled_value):
    # Imported inventory stores booleans loosely ("false", 0); "false" must not read as enabled.
    runner, _ctx, fake = _runner_with_inventory(tmp_path, monkeypatch, [_job(enabled=disabled_value)])
    runner.tick(_utc(2026, 9, 28, 14, 59, 40))
    runner.tick(_utc(2026, 9, 28, 15, 0, 5))
    assert fake.started == []


def test_next_fire_time_utc_is_none_when_disabled():
    now = _utc(2026, 9, 28, 12, 0)
    assert sr.next_fire_time_utc(_job(), now=now) == _utc(2026, 9, 28, 15, 0)
    assert sr.next_fire_time_utc(_job(enabled=False), now=now) is None


def test_native_settings_survive_dispatch_preparation_without_filtering_or_mutation():
    job = _job()
    entry = job["param"]["params"][0]
    entry.update(name="timer-42", clean_order_mode=0, mop_template_id=7, future_option={"x": [1, 2]})
    step = sr.steps_for_job(job)[0]
    assert step.params == [entry]
    step.params[0]["future_option"]["x"].append(3)
    assert entry["future_option"] == {"x": [1, 2]}


@pytest.mark.parametrize("timer_name", [None, "", "   ", 123])
def test_invalid_native_timer_name_cannot_turn_into_an_ordinary_start(timer_name):
    job = _job()
    job["param"]["params"][0]["name"] = timer_name
    with pytest.raises(RoutineExecutionError, match="timer name"):
        sr.steps_for_job(job)


def test_observed_weekday_next_fire_advances_to_monday_after_offline_occurrence():
    job = _job(cron="09 14 ? * 1,2,3,4,5", timeZoneId="America/Los_Angeles")
    assert sr.next_fire_time_utc(job, now=_utc(2026, 10, 23, 21, 7)) == _utc(2026, 10, 23, 21, 9)
    assert sr.next_fire_time_utc(job, now=_utc(2026, 10, 23, 21, 10)) == _utc(2026, 10, 26, 21, 9)


@pytest.mark.parametrize("cron,after,expected", [
    ("30 2 * * *", _utc(2026, 3, 8, 9, 59), _utc(2026, 3, 9, 9, 30)),
    ("30 1 * * *", _utc(2026, 11, 1, 8, 29), _utc(2026, 11, 1, 8, 30)),
    ("30 1 * * *", _utc(2026, 11, 1, 8, 30), _utc(2026, 11, 2, 9, 30)),
    ("30 1 * * *", _utc(2026, 11, 1, 9, 20), _utc(2026, 11, 2, 9, 30)),
    ("0 0 * * 0", _utc(2026, 10, 25, 6, 59), _utc(2026, 10, 25, 7, 0)),
    ("0 0 29 2 ?", _utc(2024, 3, 1), _utc(2028, 2, 29, 8, 0)),
])
def test_timezone_and_provisional_dst_policy(cron, after, expected):
    job = _job(cron=cron, timeZoneId="America/Los_Angeles")
    assert sr.next_fire_time_utc(job, now=after) == expected


def test_invalid_explicit_timezone_never_runs_in_a_fallback_zone(tmp_path, monkeypatch):
    job = _job(timeZoneId="Invalid/Zone")
    assert sr.next_fire_time_utc(job, default_timezone="UTC", now=_utc(2026, 9, 28, 14)) is None
    runner, _, fake = _runner_with_inventory(tmp_path, monkeypatch, [job])
    runner.tick(_utc(2026, 9, 28, 14, 59, 40))
    runner.tick(_utc(2026, 9, 28, 15, 0, 5))
    assert fake.started == []


def test_missed_occurrence_is_skipped_and_future_schedule_stays_enabled(tmp_path, monkeypatch):
    runner, ctx, fake = _runner_with_inventory(tmp_path, monkeypatch, [_job()])
    runner.tick(_utc(2026, 9, 28, 14, 59, 40))
    assert runner.tick(_utc(2026, 9, 28, 15, 2)) == []
    restarted = sr.ScheduleRunner(ctx)
    assert restarted.tick(_utc(2026, 9, 28, 15, 3)) == []
    assert fake.started == []
    runner.tick(_utc(2026, 9, 30, 14, 59, 40))
    runner.tick(_utc(2026, 9, 30, 15, 0, 5))
    assert len(fake.started) == 1
    assert sr.load_inventory(ctx)["schedules"]["duid-1"][0]["enabled"] is True


def test_persisted_claim_prevents_replay_after_restart_and_clock_rollback(tmp_path, monkeypatch):
    runner, ctx, fake = _runner_with_inventory(tmp_path, monkeypatch, [_job()])
    runner.tick(_utc(2026, 9, 28, 14, 59, 40))
    runner.tick(_utc(2026, 9, 28, 15, 0, 5))
    runner.tick(_utc(2026, 9, 28, 14, 59, 40))
    runner.tick(_utc(2026, 9, 28, 15, 0, 10))
    restarted = sr.ScheduleRunner(ctx)
    restarted.tick(_utc(2026, 9, 28, 14, 59, 40))
    restarted.tick(_utc(2026, 9, 28, 15, 0, 5))
    assert len(fake.started) == 1


def test_failed_persistence_prevents_robot_dispatch(tmp_path, monkeypatch):
    from shared import schedule_store
    runner, _, fake = _runner_with_inventory(tmp_path, monkeypatch, [_job()])
    monkeypatch.setattr(schedule_store, "write_inventory", lambda *args: False)
    runner.tick(_utc(2026, 9, 28, 14, 59, 40))
    result = runner.tick(_utc(2026, 9, 28, 15, 0, 5))
    assert result[0]["accepted"] is False
    assert fake.started == []


def test_job_edit_between_tick_and_claim_cancels_stale_occurrence(tmp_path, monkeypatch):
    from shared import schedule_store
    runner, ctx, fake = _runner_with_inventory(tmp_path, monkeypatch, [_job()])
    original_steps = sr.steps_for_job
    def edit_then_prepare(job):
        schedule_store.set_enabled(ctx, "duid-1", job["id"], False)
        return original_steps(job)
    monkeypatch.setattr(sr, "steps_for_job", edit_then_prepare)
    runner.tick(_utc(2026, 9, 28, 14, 59, 40))
    runner.tick(_utc(2026, 9, 28, 15, 0, 5))
    assert fake.started == []


def test_malformed_import_does_not_block_other_jobs(tmp_path, monkeypatch):
    runner, _, fake = _runner_with_inventory(tmp_path, monkeypatch, [_job(id=None), _job()])
    runner.tick(_utc(2026, 9, 28, 14, 59, 40))
    runner.tick(_utc(2026, 9, 28, 15, 0, 5))
    assert len(fake.started) == 1


def test_ticks_do_not_reload_an_unchanged_inventory(tmp_path, monkeypatch):
    from shared import inventory_io

    runner, ctx, _ = _runner_with_inventory(tmp_path, monkeypatch, [_job()])
    loads = []
    real_load = inventory_io.load_inventory
    monkeypatch.setattr(inventory_io, "load_inventory", lambda c: loads.append(1) or real_load(c))
    for second in range(5):
        runner.tick(_utc(2026, 9, 28, 14, 0, second * 10))
    assert len(loads) == 1


@pytest.mark.parametrize(
    ("named", "numbered"),
    [
        ("00 11 ? * MON", "00 11 ? * 1"),
        ("00 11 ? * mon-fri", "00 11 ? * 1-5"),
        ("00 11 ? * SUN,SAT", "00 11 ? * 0,6"),
        ("00 11 ? * MON,WED,FRI", "00 11 ? * 1,3,5"),
        ("00 11 1 JAN,JUL ?", "00 11 1 1,7 ?"),
        ("00 11 ? * MON-FRI/2", "00 11 ? * 1-5/2"),
    ],
)
def test_day_and_month_names_mean_the_same_as_numbers(named, numbered):
    assert sr.parse_cron(named) == sr.parse_cron(numbered)


@pytest.mark.parametrize("expression", ["00 11 ? * FUNDAY", "00 11 ? * MON-XYZ", "00 11 1 JANE ?"])
def test_unknown_day_or_month_names_are_rejected(expression):
    with pytest.raises(sr.CronError):
        sr.parse_cron(expression)


@pytest.mark.parametrize(
    ("expression", "weekdays"),
    [
        ("0 8 * * MON-SUN", {0, 1, 2, 3, 4, 5, 6}),
        ("0 8 * * FRI-SUN", {5, 6, 0}),
        ("0 8 * * SUN-SUN", {0}),
        ("0 8 * * 6-0", {6, 0}),
        ("0 8 * * SAT-MON", {6, 0, 1}),
        ("0 8 * * 1-7", {0, 1, 2, 3, 4, 5, 6}),
        ("0 8 * * 7", {0}),
    ],
)
def test_weekday_ranges_that_reach_or_wrap_past_sunday(expression, weekdays):
    assert sr.parse_cron(expression).days_of_week == frozenset(weekdays)


def test_a_day_of_month_step_starting_with_star_is_unrestricted_like_vixie_cron():
    spec = sr.parse_cron("0 8 */2 * MON")
    assert spec.dom_restricted is False and spec.dow_restricted is True


def test_server_timezone_prefers_the_configured_zone():
    assert sr.server_timezone(SimpleNamespace(timezone="Europe/Vienna", region="us")) == "Europe/Vienna"


def test_server_timezone_without_the_region_helper_falls_back_to_new_york(monkeypatch):
    # Covers a data_helpers without default_timezone.
    monkeypatch.delattr(sr.data_helpers, "default_timezone", raising=False)
    assert sr.server_timezone(SimpleNamespace(timezone="", region="eu")) == NEW_YORK


def test_server_timezone_without_a_configured_zone_uses_the_region_zone():
    assert sr.server_timezone(SimpleNamespace(timezone="", region="eu")) == "Europe/Berlin"


def test_server_timezone_uses_the_region_helper_when_present(monkeypatch):
    monkeypatch.setattr(sr.data_helpers, "default_timezone", lambda ctx: "Europe/Berlin", raising=False)
    assert sr.server_timezone(SimpleNamespace(timezone="", region="eu")) == "Europe/Berlin"


def test_server_timezone_survives_a_context_the_region_helper_cannot_read(monkeypatch):
    def region_default(ctx):
        return ctx.timezone

    monkeypatch.setattr(sr.data_helpers, "default_timezone", region_default, raising=False)
    assert sr.server_timezone(SimpleNamespace()) == NEW_YORK
