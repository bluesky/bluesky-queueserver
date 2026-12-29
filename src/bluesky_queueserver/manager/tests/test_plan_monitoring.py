import asyncio
import uuid
from unittest.mock import AsyncMock, Mock

import pytest

from bluesky_queueserver.manager.manager import MState, RunEngineManager
from bluesky_queueserver.manager.plan_monitoring import CallbackRegisterRun, RunList, WatcherStreamManager
from bluesky_queueserver.manager.profile_ops import (
    get_default_startup_dir,
    load_profile_collection,
    load_script_into_existing_nspace,
)
from bluesky_queueserver.manager.worker import RunEngineWorker


def test_re_runs_cached_snapshot_keeps_original_owner():
    worker = RunEngineWorker.__new__(RunEngineWorker)
    runs = worker._active_run_list = RunList()
    runs.enable(item_uid="A")
    runs.add_run(uid="run-A", scan_id=1, plan_name="count")
    runs.set_run_closed(uid="run-A", exit_status="success")
    # Worker status can advance before the manager has fetched the previous collection.
    worker._running_plan_info = {"item_uid": "B"}
    manager = RunEngineManager.__new__(RunEngineManager)
    manager._environment_generation = 0
    manager._environment_exists = True
    manager._manager_state = MState.EXECUTING_QUEUE
    manager._worker_request_run_list = AsyncMock(return_value=(worker._request_run_list_handler(), ""))
    manager._status_update = Mock()
    asyncio.run(manager._download_run_list(0))

    runs.clear(disable=True)
    runs.add_run(uid="unmanaged", scan_id=2, plan_name="count")
    assert worker._request_run_list_handler() == {"item_uid": None, "run_list": []}
    runs.enable(item_uid="B")
    assert runs.is_changed()
    assert worker._request_run_list_handler() == {"item_uid": "B", "run_list": []}
    runs.add_run(uid="run-B", scan_id=3, plan_name="count")
    manager._worker_state_info = {"running_item_uid": "B"}
    for option, expected in [("active", ["run-A"]), ("open", []), ("closed", ["run-A"])]:
        response = asyncio.run(manager._re_runs_handler({"option": option}))
        assert response["success"], response["msg"]
        assert response["item_uid"] == "A"
        assert [run["uid"] for run in response["run_list"]] == expected

    manager._worker_request_run_list.return_value = worker._request_run_list_handler(), ""
    asyncio.run(manager._download_run_list(0))
    response = asyncio.run(manager._re_runs_handler({}))
    assert response["item_uid"] == "B"
    assert [run["uid"] for run in response["run_list"]] == ["run-B"]


def test_RunList_1():
    """
    Full functionality test: ``RunList`` class.
    """
    uids = [str(uuid.uuid4()) for _ in range(3)]
    scan_ids = list(range(1, 4))
    plan_names = ["count", None, "scan"]
    is_open = [True] * 3
    exit_code = [None] * 3
    expected_run_list = [
        {"uid": _[0], "scan_id": _[1], "plan_name": _[2], "is_open": _[3], "exit_status": _[4]}
        for _ in zip(uids, scan_ids, plan_names, is_open, exit_code)
    ]

    # Create run list
    run_list = RunList()
    assert run_list.is_changed() is False
    assert run_list.get_run_list() == []

    run_list.enable(item_uid="item-1")

    # Add one object
    run_list.add_run(uid=uids[0], scan_id=scan_ids[0], plan_name=plan_names[0])
    assert run_list.is_changed() is True
    assert run_list.get_run_list() == expected_run_list[0:1]
    assert run_list.is_changed() is True
    assert run_list.get_run_list(clear_state=True) == expected_run_list[0:1]
    assert run_list.is_changed() is False

    # Add two more objects
    run_list.add_run(uid=uids[1], scan_id=scan_ids[1], plan_name=plan_names[1])
    run_list.add_run(uid=uids[2], scan_id=scan_ids[2], plan_name=plan_names[2])
    assert run_list.is_changed() is True
    assert run_list.get_run_list(clear_state=True) == expected_run_list
    assert run_list.is_changed() is False

    # Set the second object as completed
    expected_run_list[1]["is_open"] = False
    expected_run_list[1]["exit_status"] = "success"
    run_list.set_run_closed(uid=uids[1], exit_status="success")
    assert run_list.is_changed() is True
    assert run_list.get_run_list(clear_state=True) == expected_run_list
    assert run_list.is_changed() is False

    # Fail case: non-existing UID
    with pytest.raises(Exception, match="Run with UID .* was not found in the list"):
        run_list.set_run_closed(uid="non-existing-uid", exit_status="success")
    assert run_list.is_changed() is False

    assert run_list.get_uids() == uids
    assert run_list.get_scan_ids() == scan_ids

    run_list.clear()
    assert run_list.is_changed() is True
    assert run_list.get_run_list(clear_state=True) == []
    assert run_list.is_changed() is False


def test_RunList_2():
    """
    Additional tests: ``RunList`` class.
    """

    uids = [str(uuid.uuid4()) for _ in range(2)]
    scan_ids = list(range(1, 3))

    # Create run list
    run_list = RunList()
    assert run_list.is_changed() is False
    assert run_list.get_run_list() == []

    assert run_list.is_enabled() is False
    run_list.enable(item_uid="item-1")
    assert run_list.is_enabled() is True

    # List is enabled, add one run
    run_list.add_run(uid=uids[0], scan_id=scan_ids[0], plan_name="count")
    assert run_list.is_changed() is True
    assert run_list.nruns == 1
    run_list.get_run_list(clear_state=True)
    assert run_list.is_changed() is False

    run_list.set_run_closed(uid=uids[0], exit_status="success")
    assert run_list.is_changed() is True
    assert run_list.nruns == 1

    # Disable the list
    run_list.disable()
    assert run_list.is_enabled() is False

    # The state can still be cleared
    assert run_list.is_changed() is True
    run_list.get_run_list(clear_state=True)
    assert run_list.is_changed() is False

    # But no plans can be added to the list
    run_list.add_run(uid=uids[1], scan_id=scan_ids[1], plan_name="count")
    assert run_list.is_changed() is False
    assert run_list.nruns == 1
    run_list.get_run_list(clear_state=True)
    assert run_list.is_changed() is False
    run_list.set_run_closed(uid=uids[1], exit_status="success")
    assert run_list.is_changed() is False
    assert run_list.nruns == 1

    assert run_list.get_uids() == uids[:1]
    assert run_list.get_scan_ids() == scan_ids[:1]

    # The disabled list can be cleared
    run_list.clear()
    assert run_list.nruns == 0


# fmt: off
@pytest.mark.parametrize("scan_id", [101, None, []])
# fmt: on
def test_CallbackRegisterRun_1(scan_id):
    """
    Basic test: ``CallbackRegisterRun`` class.
    """
    run_list = RunList()
    run_list.enable(item_uid="item-1")
    cb = CallbackRegisterRun(run_list=run_list)
    uid = str(uuid.uuid4())

    param = {"scan_id": scan_id} if scan_id is not None else {}
    param_expected = {"scan_id": scan_id} if isinstance(scan_id, int) else {"scan_id": None}
    cb("start", {"uid": uid, **param})
    expected = {"uid": uid, "plan_name": None, **param_expected}
    assert run_list.get_run_list() == [{**expected, "is_open": True, "exit_status": None}]
    cb("stop", {"run_start": uid, "exit_status": "success"})
    assert run_list.get_run_list() == [{**expected, "is_open": False, "exit_status": "success"}]


class _NotConvertibleToStr:
    def __str__(self):
        raise RuntimeError("Object can not be converted to str")


# fmt: off
@pytest.mark.parametrize("plan_name, plan_name_expected", [
    ("count", "count"),
    (None, None),
    (10, "10"),
    (["a", "b"], "['a', 'b']"),
    (_NotConvertibleToStr(), None),
])
# fmt: on
def test_CallbackRegisterRun_2(plan_name, plan_name_expected):
    """
    ``CallbackRegisterRun``: ``plan_name`` is taken from the start doc, ``None`` if missing.
    Non-string values are converted to ``str`` (or set to ``None`` if conversion fails).
    """
    run_list = RunList()
    run_list.enable(item_uid="item-1")
    cb = CallbackRegisterRun(run_list=run_list)
    uid = str(uuid.uuid4())

    param = {"plan_name": plan_name} if plan_name is not None else {}
    cb("start", {"uid": uid, "scan_id": 1, **param})
    expected = {"uid": uid, "scan_id": 1, "plan_name": plan_name_expected, "is_open": True, "exit_status": None}
    assert run_list.get_run_list() == [expected]



class _MockQueue:
    """A simple list-backed mock for multiprocessing.Queue."""

    def __init__(self):
        self.messages = []

    def put(self, msg):
        self.messages.append(msg)


class _MockStatus:
    """A mock Status object that supports watch()."""

    def __init__(self, *, name="motor1", done=False, supports_watch=True):
        self._name = name
        self.done = done
        self._supports_watch = supports_watch
        self._watchers = []

    def watch(self, func):
        if not self._supports_watch:
            raise AttributeError("watch not supported")
        self._watchers.append(func)

    def simulate_update(self, **kwargs):
        """Simulate a watcher callback from the status object."""
        defaults = dict(
            name=self._name,
            current=None,
            initial=None,
            target=None,
            unit=None,
            precision=None,
            fraction=None,
            time_elapsed=None,
            time_remaining=None,
        )
        defaults.update(kwargs)
        for w in self._watchers:
            w(**defaults)


def _get_progress_messages(mock_queue):
    """Extract only progress payloads from the mock queue (info channel, 'device_progress' key)."""
    results = []
    for msg in mock_queue.messages:
        if msg.get("channel") == "info" and isinstance(msg.get("msg"), dict):
            payload = msg["msg"].get("device_progress")
            if isinstance(payload, dict):
                results.append(payload)
    return results


def test_WatcherStreamManager_basic():
    """
    WatcherStreamManager subscribes to status objects and publishes progress updates.
    """
    mq = _MockQueue()
    wsm = WatcherStreamManager(msg_queue=mq, min_update_period=0)

    st = _MockStatus(name="motor1")
    wsm({st})

    # Simulate an update
    st.simulate_update(current=1.0, initial=0.0, target=5.0, unit="mm", precision=3, fraction=0.2)

    msgs = _get_progress_messages(mq)
    assert len(msgs) == 1
    assert msgs[0]["name"] == "motor1"
    assert msgs[0]["current"] == 1.0
    assert msgs[0]["target"] == 5.0
    assert msgs[0]["unit"] == "mm"
    assert msgs[0]["done"] is False

    # Simulate completion
    st.done = True
    st.simulate_update(current=5.0, initial=0.0, target=5.0, fraction=1.0)

    msgs = _get_progress_messages(mq)
    assert len(msgs) == 2
    assert msgs[1]["done"] is True
    assert msgs[1]["current"] == 5.0


def test_WatcherStreamManager_none_clears():
    """
    Calling with None sends a completed message and resets state.
    """
    mq = _MockQueue()
    wsm = WatcherStreamManager(msg_queue=mq, min_update_period=0)

    st = _MockStatus(name="motor1")
    wsm({st})
    st.simulate_update(current=1.0)

    # Signal end of waiting
    wsm(None)

    msgs = _get_progress_messages(mq)
    # Last message should be the completion indicator
    assert msgs[-1] == {"completed": True}


def test_WatcherStreamManager_no_resubscribe():
    """
    Calling with the same status object multiple times does not re-subscribe.
    """
    mq = _MockQueue()
    wsm = WatcherStreamManager(msg_queue=mq, min_update_period=0)

    st = _MockStatus(name="motor1")
    wsm({st})
    wsm({st})
    wsm({st})

    # Should have exactly one watcher registered
    assert len(st._watchers) == 1


def test_WatcherStreamManager_throttling():
    """
    Updates that arrive faster than min_update_period are suppressed,
    except for the final (done) update.
    """
    mq = _MockQueue()
    # Set a very long throttle period so all non-final updates are suppressed
    wsm = WatcherStreamManager(msg_queue=mq, min_update_period=9999)

    st = _MockStatus(name="motor1")
    wsm({st})

    # First update always goes through (last_sent starts at 0)
    st.simulate_update(current=1.0)
    # Second update should be throttled
    st.simulate_update(current=2.0)
    # Third update should be throttled
    st.simulate_update(current=3.0)

    msgs = _get_progress_messages(mq)
    assert len(msgs) == 1  # Only the first one

    # Final update (done=True) must always go through
    st.done = True
    st.simulate_update(current=5.0)

    msgs = _get_progress_messages(mq)
    assert len(msgs) == 2
    assert msgs[1]["done"] is True


def test_WatcherStreamManager_no_watch_support():
    """
    Status objects without watch() are silently ignored.
    """
    mq = _MockQueue()
    wsm = WatcherStreamManager(msg_queue=mq, min_update_period=0)

    st = _MockStatus(supports_watch=False)
    # Should not raise
    wsm({st})

    msgs = _get_progress_messages(mq)
    assert len(msgs) == 0


def test_WatcherStreamManager_already_done():
    """
    Status objects that are already done are not subscribed to.
    """
    mq = _MockQueue()
    wsm = WatcherStreamManager(msg_queue=mq, min_update_period=0)

    st = _MockStatus(done=True)
    wsm({st})

    assert len(st._watchers) == 0


def test_WatcherStreamManager_no_watch_attr():
    """
    Objects without a watch attribute at all are ignored.
    """
    mq = _MockQueue()
    wsm = WatcherStreamManager(msg_queue=mq, min_update_period=0)

    class _BareStatus:
        done = False

    wsm({_BareStatus()})
    msgs = _get_progress_messages(mq)
    assert len(msgs) == 0


def test_WatcherStreamManager_multiple_statuses():
    """
    Multiple concurrent status objects each get their own progress stream.
    """
    mq = _MockQueue()
    wsm = WatcherStreamManager(msg_queue=mq, min_update_period=0)

    st1 = _MockStatus(name="motor1")
    st2 = _MockStatus(name="motor2")
    wsm({st1, st2})

    st1.simulate_update(current=1.0, target=5.0)
    st2.simulate_update(current=10.0, target=20.0)

    msgs = _get_progress_messages(mq)
    assert len(msgs) == 2
    names = {m["name"] for m in msgs}
    assert names == {"motor1", "motor2"}


def test_WatcherStreamManager_name_none():
    """
    If the watch callback receives name=None, a generated label is used.
    """
    mq = _MockQueue()
    wsm = WatcherStreamManager(msg_queue=mq, min_update_period=0)

    st = _MockStatus(name=None)
    wsm({st})
    st.simulate_update(name=None, current=1.0)

    msgs = _get_progress_messages(mq)
    assert len(msgs) == 1
    assert msgs[0]["name"].startswith("Status ")


def test_WatcherStreamManager_json_safe_coercion():
    """
    Non-JSON-safe values for current/initial/target are coerced.
    """
    import numpy as np

    mq = _MockQueue()
    wsm = WatcherStreamManager(msg_queue=mq, min_update_period=0)

    st = _MockStatus(name="motor1")
    wsm({st})
    st.simulate_update(current=np.float64(3.14), initial=np.int32(0), target=np.float64(10.0))

    msgs = _get_progress_messages(mq)
    assert len(msgs) == 1
    assert isinstance(msgs[0]["current"], float)
    assert isinstance(msgs[0]["initial"], float)
    assert isinstance(msgs[0]["target"], float)


def test_WatcherStreamManager_sim_motor_move():
    """
    Integration test: load the simulated profile collection, append a script
    that creates a slow motor, attach WatcherStreamManager to the RunEngine,
    move the motor, and verify that progress updates were published to the queue.
    """

    # Load the simulated profile collection
    startup_dir = get_default_startup_dir()
    nspace = load_profile_collection(startup_dir, patch_profiles=True)

    # Append a script that creates a slow motor (non-zero delay so watch fires)
    script = """
from ophyd.sim import SynAxis
slow_motor = SynAxis(name="slow_motor", labels={"motors"})
slow_motor.delay = 0.3
"""
    load_script_into_existing_nspace(
        script=script,
        nspace=nspace,
        script_root_path=startup_dir,
    )

    RE = nspace["RE"]
    slow_motor = nspace["slow_motor"]

    # Attach WatcherStreamManager
    mq = _MockQueue()
    wsm = WatcherStreamManager(msg_queue=mq, min_update_period=0)
    RE.waiting_hook = wsm

    # Move the motor from 0 to 1 — this triggers waiting_hook with a MoveStatus
    RE(nspace["mv"](slow_motor, 1))

    msgs = _get_progress_messages(mq)

    # We should have received at least one progress update and one completed message
    progress_updates = [m for m in msgs if "completed" not in m]
    completed_msgs = [m for m in msgs if m.get("completed") is True]

    assert len(progress_updates) > 0, "Expected at least one progress update during motor move"
    assert len(completed_msgs) >= 1, "Expected a 'completed' message after motor move"

    # Verify the structure of a progress update
    update = progress_updates[0]
    assert "name" in update
    assert "current" in update
    assert "target" in update
    assert update["done"] in (True, False)
    assert update["name"] == "slow_motor"

    # The target should be 1 (where we moved the motor)
    assert update["target"] == 1
