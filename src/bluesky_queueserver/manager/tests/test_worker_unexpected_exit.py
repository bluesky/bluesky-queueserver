import asyncio
import os
import subprocess
import time as ttime

import pytest

from bluesky_queueserver.manager.comms import CommTimeoutError
from bluesky_queueserver.manager.manager import RunEngineManager, _format_worker_exit_msg

from .common import (  # noqa: F401
    _user,
    _user_group,
    append_code_to_last_startup_file,
    condition_environment_closed,
    condition_environment_created,
    condition_manager_idle,
    copy_default_profile_collection,
    get_manager_status,
    re_manager,
    re_manager_cmd,
    re_manager_factory,
    wait_for_condition,
    zmq_request,
)

timeout_env_open = 10
# Time allowed for RE Manager to detect that the worker process was killed.
timeout_detect = 10

err_msg_terminated = "RE Worker process terminated unexpectedly"
# The message reported if the worker process is killed with SIGKILL
err_msg_killed = f"{err_msg_terminated} (exit code -9, SIGKILL)"

# The script kills the worker process with a delay, so that the request to upload the script
#   is completed before the process is killed.
_script_kill_worker = """
import os
import signal
import threading

threading.Timer(1, lambda: os.kill(os.getpid(), signal.SIGKILL)).start()
"""

_script_kill_worker_now = """
import os
import signal
import time

time.sleep(1)
os.kill(os.getpid(), signal.SIGKILL)
"""

_plan_long = {"name": "count", "args": [["det1"]], "kwargs": {"num": 20, "delay": 1}, "item_type": "plan"}


def _open_environment():
    resp, _ = zmq_request("environment_open")
    assert resp["success"] is True, f"resp={resp}"
    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)


def _check_environment_reopens():
    _open_environment()
    resp, _ = zmq_request("environment_close")
    assert resp["success"] is True, f"resp={resp}"
    assert wait_for_condition(time=10, condition=condition_environment_closed)


def test_worker_unexpected_exit_01_idle(re_manager):  # noqa: F811
    """
    The worker process is killed while the environment is idle. RE Manager detects that the
    environment is closed and the environment can be opened again. Autostart is not disabled,
    because no plan was running.
    """
    _open_environment()

    resp, _ = zmq_request("queue_autostart", params={"enable": True})
    assert resp["success"] is True, f"resp={resp}"

    resp, _ = zmq_request("script_upload", params={"script": _script_kill_worker, "run_in_background": True})
    assert resp["success"] is True, f"resp={resp}"

    assert wait_for_condition(time=timeout_detect, condition=condition_environment_closed)
    status = get_manager_status()
    assert status["worker_environment_state"] == "closed"
    assert status["re_state"] is None
    assert status["items_in_history"] == 0
    assert status["queue_autostart_enabled"] is True

    _check_environment_reopens()


def test_worker_unexpected_exit_02_plan(re_manager):  # noqa: F811
    """
    The worker process is killed while a plan is running. The plan is added to history with
    an error message and the list of started runs and pushed back into the queue. Autostart is disabled.
    """
    resp, _ = zmq_request("queue_item_add", {"item": _plan_long, "user": _user, "user_group": _user_group})
    assert resp["success"] is True, f"resp={resp}"

    _open_environment()

    resp, _ = zmq_request("queue_autostart", params={"enable": True})
    assert resp["success"] is True, f"resp={resp}"

    def condition_plan_running(msg):
        return msg["running_item_uid"] is not None and msg["re_state"] == "running"

    assert wait_for_condition(time=10, condition=condition_plan_running)
    ttime.sleep(2)  # Wait for the run to be started and the run list downloaded by the manager

    status = get_manager_status()
    assert status["queue_autostart_enabled"] is True

    resp, _ = zmq_request("re_runs")
    assert resp["success"] is True, f"resp={resp}"
    assert len(resp["run_list"]) == 1
    assert resp["item_uid"] == status["running_item_uid"]
    run_list_uid = resp["run_list_uid"]

    resp, _ = zmq_request("script_upload", params={"script": _script_kill_worker, "run_in_background": True})
    assert resp["success"] is True, f"resp={resp}"

    t_start = ttime.time()
    assert wait_for_condition(time=timeout_detect, condition=condition_environment_closed)
    print(f"Unexpected exit of the worker detected in {ttime.time() - t_start:.1f} s")

    status = get_manager_status()
    assert status["running_item_uid"] is None
    assert status["items_in_queue"] == 1
    assert status["items_in_history"] == 1
    assert status["queue_autostart_enabled"] is False
    assert status["queue_stop_pending"] is False
    assert status["pause_pending"] is False

    resp, _ = zmq_request("history_get")
    assert resp["success"] is True
    result = resp["items"][0]["result"]
    assert result["exit_status"] == "failed"
    assert result["msg"] == err_msg_killed
    assert len(result["run_uids"]) == 1
    assert len(result["scan_ids"]) == 1

    # The runs of the interrupted plan are no longer reported
    resp, _ = zmq_request("re_runs")
    assert resp["success"] is True, f"resp={resp}"
    assert resp["run_list"] == []
    assert resp["item_uid"] is None
    assert resp["run_list_uid"] != run_list_uid
    assert status["run_list_uid"] == resp["run_list_uid"]

    _check_environment_reopens()


def test_worker_unexpected_exit_03_task(re_manager):  # noqa: F811
    """
    The worker process is killed while a foreground task is executed.
    """
    _open_environment()

    resp, _ = zmq_request("script_upload", params={"script": _script_kill_worker_now})
    assert resp["success"] is True, f"resp={resp}"
    task_uid = resp["task_uid"]

    status = get_manager_status()
    assert status["manager_state"] == "executing_task"

    assert wait_for_condition(time=timeout_detect, condition=condition_environment_closed)

    resp, _ = zmq_request("task_status", params={"task_uid": task_uid})
    assert resp["success"] is True, f"resp={resp}"
    assert resp["status"] != "running"

    _check_environment_reopens()


def test_worker_unexpected_exit_04_opening(tmp_path, re_manager_cmd):  # noqa: F811
    """
    The worker process is killed while the environment is opened (startup code kills the process).
    RE Manager returns to 'idle' state instead of waiting in 'creating_environment' state.
    """
    code = """
import os
import signal

os.kill(os.getpid(), signal.SIGKILL)
"""
    pc_path = copy_default_profile_collection(tmp_path)
    append_code_to_last_startup_file(pc_path, code)
    re_manager_cmd(["--startup-dir", pc_path])

    resp, _ = zmq_request("environment_open")
    assert resp["success"] is True, f"resp={resp}"

    assert wait_for_condition(time=timeout_detect, condition=condition_environment_closed)
    ttime.sleep(2)
    status = get_manager_status()
    assert status["manager_state"] == "idle"
    assert status["worker_environment_exists"] is False


def test_worker_unexpected_exit_05_closing(tmp_path, re_manager_cmd):  # noqa: F811
    """
    The worker process is killed while the environment is closed (exit handler kills the process).
    RE Manager returns to 'idle' state instead of waiting in 'closing_environment' state.
    """
    code = """
import atexit
import os
import signal
import time

def _exit_handler():
    time.sleep(1)
    os.kill(os.getpid(), signal.SIGKILL)

atexit.register(_exit_handler)
"""
    pc_path = copy_default_profile_collection(tmp_path)
    append_code_to_last_startup_file(pc_path, code)
    re_manager_cmd(["--startup-dir", pc_path])

    _open_environment()

    resp, _ = zmq_request("environment_close")
    assert resp["success"] is True, f"resp={resp}"

    assert wait_for_condition(time=timeout_detect, condition=condition_environment_closed)
    ttime.sleep(2)
    status = get_manager_status()
    assert status["manager_state"] == "idle"
    assert status["worker_environment_exists"] is False

    _open_environment()


def test_worker_unexpected_exit_06_output_lock(tmp_path, re_manager_cmd):  # noqa: F811
    """
    The worker process is killed while holding the lock of the queue used for streaming its
    console output. The lock is never released. The output of RE Manager and of the new worker
    process must not be blocked, and RE Manager must be able to exit.

    The scenario is reproduced deterministically: the worker acquires the write lock of its output
    queue (private attribute of ``multiprocessing.Queue``) and kills itself. The test verifies that
    the messages printed by RE Manager after the incident ('RE Worker process terminated unexpectedly')
    and by the new worker are present in the console output and that RE Manager is stopped in
    orderly way.
    """
    marker = "OUTPUT_OF_THE_NEW_WORKER_IS_NOT_BLOCKED"

    # The output of RE Manager is saved to file: the pipe may fill up and block RE Manager.
    stdout_path = os.path.join(tmp_path, "re_manager_stdout.txt")
    pc_path = copy_default_profile_collection(tmp_path)

    script_lock_and_kill = """
import os
import signal
import sys
import threading

def _lock_and_kill():
    sys.__stdout__._msg_queue._wlock.acquire()
    os.kill(os.getpid(), signal.SIGKILL)

threading.Timer(1, _lock_and_kill).start()
"""

    with open(stdout_path, "w") as f_stdout:
        re_manager = re_manager_cmd(["--startup-dir", pc_path], stdout=f_stdout, stderr=f_stdout)
        try:
            _open_environment()

            resp, _ = zmq_request("script_upload", params={"script": script_lock_and_kill})
            assert resp["success"] is True, f"resp={resp}"
            assert wait_for_condition(time=timeout_detect, condition=condition_environment_closed)

            _open_environment()
            resp, _ = zmq_request("script_upload", params={"script": f"print({marker!r})"})
            assert resp["success"] is True, f"resp={resp}"
            ttime.sleep(2)

            stopped = True
            try:
                re_manager.stop_manager()
            except BaseException:
                stopped = False
        finally:
            # The processes may not respond to SIGTERM if output is blocked. Kill all processes
            #   started for this test, so that they don't interfere with the following tests.
            subprocess.run(["pkill", "-KILL", "-f", pc_path])

    assert stopped, "RE Manager failed to stop"

    with open(stdout_path) as f:
        output = f.read()
    assert err_msg_killed in output
    assert marker in output


@pytest.mark.parametrize("plan_running", [True, False])
def test_environment_destroy_cleanup(re_manager, plan_running):  # noqa: F811
    """
    The environment is destroyed with the same cleanup as after unexpected termination of
    the worker process. If a plan is running, it is added to history with the list of started runs
    and pushed back into the queue, and autostart is disabled. Otherwise autostart remains enabled.
    The pending request to stop the queue is cleared in both cases.
    """
    _open_environment()

    if plan_running:
        resp, _ = zmq_request("queue_item_add", {"item": _plan_long, "user": _user, "user_group": _user_group})
        assert resp["success"] is True, f"resp={resp}"

    resp, _ = zmq_request("queue_autostart", params={"enable": True})
    assert resp["success"] is True, f"resp={resp}"

    if plan_running:

        def condition_plan_running(msg):
            return msg["running_item_uid"] is not None and msg["re_state"] == "running"

        assert wait_for_condition(time=10, condition=condition_plan_running)
        ttime.sleep(2)  # Wait for the run to be started and the run list downloaded by the manager

        resp, _ = zmq_request("queue_stop")
        assert resp["success"] is True, f"resp={resp}"
        status = get_manager_status()
        assert status["queue_stop_pending"] is True

    resp, _ = zmq_request("environment_destroy")
    assert resp["success"] is True, f"resp={resp}"
    assert wait_for_condition(time=timeout_detect, condition=condition_environment_closed)

    status = get_manager_status()
    assert status["manager_state"] == "idle"
    assert status["running_item_uid"] is None
    assert status["queue_stop_pending"] is False
    assert status["pause_pending"] is False
    assert status["queue_autostart_enabled"] is (not plan_running)
    assert status["items_in_queue"] == (1 if plan_running else 0)
    assert status["items_in_history"] == (1 if plan_running else 0)

    if plan_running:
        resp, _ = zmq_request("history_get")
        assert resp["success"] is True
        result = resp["items"][0]["result"]
        assert result["exit_status"] == "failed"
        assert result["msg"] == "RE Worker environment was destroyed"
        assert len(result["run_uids"]) == 1
        assert len(result["scan_ids"]) == 1

    resp, _ = zmq_request("re_runs")
    assert resp["success"] is True, f"resp={resp}"
    assert resp["run_list"] == []

    resp, _ = zmq_request("queue_autostart", params={"enable": False})
    assert resp["success"] is True, f"resp={resp}"

    _check_environment_reopens()


@pytest.mark.parametrize(
    "response, expected, expected_exitcode",
    [
        ({"worker_alive": True, "exitcode": None}, True, None),
        ({"worker_alive": False, "exitcode": -9}, False, -9),
        ({"worker_alive": False}, False, None),  # 'exitcode' is missing in the response
        (CommTimeoutError("timeout"), None, None),
    ],
)
def test_watchdog_is_worker_alive(response, expected, expected_exitcode):
    """
    ``_watchdog_is_worker_alive`` and ``_watchdog_worker_status`` report unknown state (``None``)
    if Watchdog does not respond, so that the worker is never considered dead because of
    a communication timeout. ``_watchdog_worker_status`` also returns the exit code.
    """

    class _Comm:
        async def send_msg(self, method, *args, **kwargs):
            assert method == "is_worker_alive"
            if isinstance(response, Exception):
                raise response
            return response

    class _Manager:
        _comm_to_watchdog = _Comm()
        _watchdog_worker_status = RunEngineManager._watchdog_worker_status

    result = asyncio.run(RunEngineManager._watchdog_is_worker_alive(_Manager()))
    assert result is expected

    worker_alive, exitcode = asyncio.run(RunEngineManager._watchdog_worker_status(_Manager()))
    assert worker_alive is expected
    assert exitcode == expected_exitcode


# fmt: off
@pytest.mark.parametrize("exitcode, expected", [
    (-9, f"{err_msg_terminated} (exit code -9, SIGKILL)"),
    (-11, f"{err_msg_terminated} (exit code -11, SIGSEGV)"),
    (-6, f"{err_msg_terminated} (exit code -6, SIGABRT)"),
    (1, f"{err_msg_terminated} (exit code 1)"),
    (0, f"{err_msg_terminated} (exit code 0)"),
    (-1000, f"{err_msg_terminated} (exit code -1000, signal 1000)"),
    (None, err_msg_terminated),
    ("abc", err_msg_terminated),
])
# fmt: on
def test_format_worker_exit_msg(exitcode, expected):
    """
    ``_format_worker_exit_msg``: the exit code is appended to the message if it is known.
    The name of the signal is added for negative exit codes.
    """
    assert _format_worker_exit_msg(exitcode) == expected


@pytest.fixture
def fast_sleep(monkeypatch):
    """
    Replace ``asyncio.sleep`` with a version that does not wait (fast tests for polling loops).
    """
    sleep_orig = asyncio.sleep

    async def _sleep(delay, *args, **kwargs):
        await sleep_orig(0)

    monkeypatch.setattr(asyncio, "sleep", _sleep)


# fmt: off
@pytest.mark.parametrize("responses, success", [
    ([False], True),
    ([True, None, None, False], True),
    ([None] * 10, False),
])
# fmt: on
def test_kill_re_worker_task_confirmation(fast_sleep, responses, success):
    """
    ``_kill_re_worker_task``: the worker process is considered terminated only if Watchdog
    confirms it. A timeout while waiting for Watchdog response is not a confirmation.

    ``fast_sleep`` fixture is causing the request to timeout instantly.
    """
    responses = list(responses)

    class _Manager:
        _kill_re_worker_and_wait = RunEngineManager._kill_re_worker_and_wait
        _manager_state = None
        env_lost_params = None

        def _status_update(self):
            pass

        async def _watchdog_kill_re_worker(self):
            return True

        async def _watchdog_is_worker_alive(self):
            return responses.pop(0)

        async def _worker_environment_lost(self, **kwargs):
            self.env_lost_params = kwargs

    manager = _Manager()
    result = asyncio.run(RunEngineManager._kill_re_worker_task(manager))

    assert result[0] is success
    assert manager.env_lost_params["clear_running_tasks"] is success
    assert responses == []


def test_periodic_worker_state_request_watchdog_error(fast_sleep):
    """
    ``_periodic_worker_state_request``: an exception raised while checking if the worker process
    is alive does not stop the polling loop.

    The polling loop is the only mechanism that keeps the locally stored state of RE Worker up to
    date and detects unexpected termination of the worker process. If an exception escapes the loop,
    the task exits and is never restarted: RE Manager remains functional, but reports outdated
    status and never detects that the worker process terminated.

    The test runs the polling loop with a stub replacing RE Manager (``asyncio.sleep`` is replaced
    to avoid delays):

    - the worker never responds to state requests, so the loop proceeds to request Watchdog
      to check if the worker process is alive;
    - the first request to Watchdog raises an exception (other than timeout, which is handled
      by ``_watchdog_is_worker_alive``);
    - the second request reports that the worker process is not alive.

    The handler for unexpected exit of the worker can be called only if the loop survives the
    exception and makes the next check. If the loop exits, waiting for the handler times out
    and the test fails. The test also verifies that the loop task is still running and both
    responses were used.

    The test verifies the control flow of the loop only. Interaction between real processes is
    tested by the other tests in this module.
    """
    from bluesky_queueserver.manager.manager import MState

    responses = [RuntimeError("Unexpected error"), (False, -9)]

    class _Manager:
        _is_worker_expected = RunEngineManager._is_worker_expected
        _check_worker_unexpected_exit = RunEngineManager._check_worker_unexpected_exit
        _environment_exists = True
        _manager_state = MState.EXECUTING_QUEUE

        def __init__(self):
            self.handler_called = asyncio.Event()
            self.exitcode = None

        async def _worker_request_state(self):
            return None, "Timeout occurred while processing the request"

        async def _watchdog_worker_status(self):
            response = responses.pop(0)
            if isinstance(response, Exception):
                raise response
            return response

        async def _handle_worker_unexpected_exit(self, exitcode=None):
            self.exitcode = exitcode
            self.handler_called.set()

    async def run_test():
        manager = _Manager()
        task = asyncio.create_task(RunEngineManager._periodic_worker_state_request(manager))
        try:
            # Times out if the polling loop exited after the exception.
            await asyncio.wait_for(manager.handler_called.wait(), timeout=5)
            assert not task.done()
            # The exit code reported by Watchdog is passed to the handler
            assert manager.exitcode == -9
        finally:
            task.cancel()

    asyncio.run(run_test())
    assert responses == []


def test_kill_re_worker_task_exception(fast_sleep):
    """
    ``_kill_re_worker_task``: ``_worker_environment_lost`` is called (the state of RE Manager
    is restored) even if the request to kill the worker process fails with an exception.
    Without this, the exception would leave RE Manager in 'destroying_environment' state.
    Running tasks are not cleared, because termination of the worker was not confirmed.
    """

    class _Manager:
        _kill_re_worker_and_wait = RunEngineManager._kill_re_worker_and_wait
        _manager_state = None
        env_lost_params = None

        def _status_update(self):
            pass

        async def _watchdog_kill_re_worker(self):
            raise RuntimeError("Unexpected error")

        async def _worker_environment_lost(self, **kwargs):
            self.env_lost_params = kwargs

    manager = _Manager()
    with pytest.raises(RuntimeError, match="Unexpected error"):
        asyncio.run(RunEngineManager._kill_re_worker_task(manager))

    assert manager.env_lost_params is not None
    assert manager.env_lost_params["clear_running_tasks"] is False


@pytest.mark.parametrize("plan_running", [True, False])
def test_kill_re_worker_task_cleanup(fast_sleep, plan_running):
    """
    ``_kill_re_worker_task``: destroying the environment performs the same cleanup as unexpected
    termination of the worker process: the pending pause request (``pause_pending``) and the pending
    request to stop the queue are cleared, the running plan is added to history with the list of
    started runs, the run list is cleared and autostart is disabled only if a plan was running.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_manager_stub(env_open=plan_running)

    async def _watchdog_kill_re_worker():
        return True

    manager._watchdog_kill_re_worker = _watchdog_kill_re_worker
    success, _ = asyncio.run(RunEngineManager._kill_re_worker_task(manager))

    assert success is True
    assert manager._manager_state == MState.IDLE
    assert manager._environment_exists is False
    assert manager._re_pause_pending is False
    assert manager.n_autostart_disable == (1 if plan_running else 0)
    assert manager.n_queue_stop_deactivate == 1
    assert manager._task_results.cleared is True
    assert manager._re_run_snapshot == {"item_uid": None, "run_list": []}
    assert manager._environment_generation == 1

    params = manager._plan_queue.item_stopped_params
    assert params["err_msg"] == "RE Worker environment was destroyed"
    assert params["run_uids"] == (["run-uid-1"] if plan_running else [])
    assert params["scan_ids"] == ([1] if plan_running else [])
    assert manager.status_updates[-1] == (MState.IDLE, False)


def test_worker_environment_lost_state_during_cleanup():
    """
    ``_worker_environment_lost``: the cleanup steps are executed in 'destroying_environment' state,
    so that RE Manager does not accept requests (e.g. to open a new environment) before the cleanup
    is completed. The environment is already reported as closed.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_manager_stub(env_open=True)
    manager._manager_state = MState.DESTROYING_ENVIRONMENT
    observed_states = []

    async def _queue_stop_deactivate():
        observed_states.append((manager._manager_state, manager._environment_exists))
        return True, ""

    manager._queue_stop_deactivate = _queue_stop_deactivate
    asyncio.run(manager._worker_environment_lost(item_err_msg="error", clear_running_tasks=True))

    assert observed_states == [(MState.DESTROYING_ENVIRONMENT, False)]
    assert manager._manager_state == MState.IDLE


def test_worker_environment_lost_multiple_failures():
    """
    ``_worker_environment_lost``: if several cleanup steps fail, all steps are still attempted and
    the exception raised by the first failed step is re-raised.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_manager_stub(env_open=True, failing_step="autostart")

    async def _queue_stop_deactivate():
        raise ValueError("Second failure")

    manager._queue_stop_deactivate = _queue_stop_deactivate
    with pytest.raises(RuntimeError, match="autostart"):
        asyncio.run(manager._worker_environment_lost(item_err_msg="error", clear_running_tasks=True))

    assert manager._task_results.cleared is True
    assert manager._plan_queue.item_stopped_params is not None
    assert manager._manager_state == MState.IDLE


def _create_manager_stub(*, env_open, failing_step=None):
    """
    Create a stub replacing RE Manager for testing ``_handle_worker_unexpected_exit``. The real
    implementations of ``_handle_worker_unexpected_exit`` and ``_worker_environment_lost`` are used.
    The step ``failing_step`` (``"join"``, ``"queue_stop"``, ``"autostart"`` or ``"item_stopped"``)
    raises ``RuntimeError``.
    """
    from bluesky_queueserver.manager.manager import MState

    def maybe_fail(step):
        if step == failing_step:
            raise RuntimeError(f"Failure at step {step!r}")

    class _PlanQueue:
        def __init__(self):
            self.item_stopped_params = None

        def get_running_item_info(self):
            return {"item_uid": "item-uid-1"} if env_open else {}

        async def set_processed_item_as_stopped(self, **kwargs):
            self.item_stopped_params = kwargs
            maybe_fail("item_stopped")

    class _TaskResults:
        def __init__(self):
            self.cleared = False

        async def clear_running_tasks(self):
            self.cleared = True

    class _Manager:
        _handle_worker_unexpected_exit = RunEngineManager._handle_worker_unexpected_exit
        _kill_re_worker_and_wait = RunEngineManager._kill_re_worker_and_wait
        _handle_worker_unexpected_shutdown = RunEngineManager._handle_worker_unexpected_shutdown
        _worker_environment_lost = RunEngineManager._worker_environment_lost
        _worker_environment_lost_start = RunEngineManager._worker_environment_lost_start
        _is_environment_lost = RunEngineManager._is_environment_lost
        _is_worker_expected = RunEngineManager._is_worker_expected
        _check_worker_unexpected_exit = RunEngineManager._check_worker_unexpected_exit

        def __init__(self):
            if env_open:
                self._manager_state = MState.EXECUTING_QUEUE
                self._environment_exists = True
                self._worker_state_info = {"re_state": "running"}
                self._re_run_snapshot = {
                    "item_uid": "item-uid-1",
                    "run_list": [{"uid": "run-uid-1", "scan_id": 1}],
                }
                self._running_task_uid = "task-uid-1"
            else:
                self._manager_state = MState.CREATING_ENVIRONMENT
                self._environment_exists = False
                self._worker_state_info = None
                self._re_run_snapshot = {"item_uid": None, "run_list": []}
                self._running_task_uid = None

            self._re_run_list_uid = "run-list-uid-1"
            self._environment_generation = 0
            self._re_pause_pending = True
            self._fut_manager_task_completed = None
            self._exec_loop_deactivated_event = None
            self._plan_queue = _PlanQueue()
            self._task_results = _TaskResults()
            # The list of (manager_state, environment_exists) at each status update
            self.status_updates = []
            self.n_watchdog_requests = 0
            self.n_autostart_disable = 0
            self.n_queue_stop_deactivate = 0

        def _status_update(self):
            self.status_updates.append((self._manager_state, self._environment_exists))

        async def _watchdog_join_re_worker(self, timeout_join=0.5):
            maybe_fail("join")
            return True

        async def _queue_stop_deactivate(self):
            self.n_queue_stop_deactivate += 1
            maybe_fail("queue_stop")
            return True, ""

        async def _autostart_disable(self):
            self.n_autostart_disable += 1
            maybe_fail("autostart")
            return True, ""

        async def _worker_request_state(self):
            return None, "Timeout occurred while processing the request"

        async def _watchdog_worker_status(self):
            self.n_watchdog_requests += 1
            return False, -9

        async def _watchdog_is_worker_alive(self):
            worker_alive, _ = await self._watchdog_worker_status()
            return worker_alive

    return _Manager()


# fmt: off
@pytest.mark.parametrize("env_open, failing_step", [
    (True, "join"),
    (True, "queue_stop"),
    (True, "autostart"),
    (True, "item_stopped"),
    (False, "join"),
    (False, "queue_stop"),
    (False, "item_stopped"),
])
# fmt: on
def test_handle_worker_unexpected_exit_failure(env_open, failing_step):
    """
    ``_handle_worker_unexpected_exit``: the state of RE Manager is restored even if one of the steps
    of the cleanup sequence fails. Without this, the exception would leave RE Manager in
    'destroying_environment' state. The test covers the cases when the worker terminated while
    the environment is open and while the environment is being opened. Autostart is disabled only
    if a plan is running, so the 'autostart' step is not tested for the environment being opened.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_manager_stub(env_open=env_open, failing_step=failing_step)

    with pytest.raises(RuntimeError, match=failing_step):
        asyncio.run(manager._handle_worker_unexpected_exit())

    assert manager._manager_state == MState.IDLE
    assert manager._environment_exists is False
    assert manager._worker_state_info is None
    assert manager._running_task_uid is None
    assert manager._re_pause_pending is False
    assert manager._task_results.cleared is True

    # The running item is pushed back into the queue in all cases
    params = manager._plan_queue.item_stopped_params
    assert params is not None
    assert params["err_msg"] == err_msg_terminated
    assert params["run_uids"] == (["run-uid-1"] if env_open else [])
    assert params["scan_ids"] == ([1] if env_open else [])

    # The run list is cleared
    assert manager._re_run_snapshot == {"item_uid": None, "run_list": []}

    # The last status update is published after the state is restored
    assert manager.status_updates[-1] == (MState.IDLE, False)


@pytest.mark.parametrize("env_open", [True, False])
def test_handle_worker_unexpected_exit_autostart_and_run_list(env_open):
    """
    ``_handle_worker_unexpected_exit``: autostart is disabled only if a plan was running. The run list
    is cleared and its UID is changed if the snapshot had an owner or contained runs.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_manager_stub(env_open=env_open)
    asyncio.run(manager._handle_worker_unexpected_exit())

    assert manager._manager_state == MState.IDLE
    assert manager.n_autostart_disable == (1 if env_open else 0)
    assert manager._re_run_snapshot == {"item_uid": None, "run_list": []}
    assert (manager._re_run_list_uid != "run-list-uid-1") is env_open
    assert manager._environment_generation == 1


@pytest.mark.parametrize("stale_owner", [True, False])
def test_worker_loss_stale_or_empty_snapshot(stale_owner):
    manager = _create_manager_stub(env_open=True)
    if stale_owner:
        manager._re_run_snapshot["item_uid"] = "previous-item"
    else:
        manager._re_run_snapshot["run_list"] = []

    asyncio.run(manager._handle_worker_unexpected_exit())

    params = manager._plan_queue.item_stopped_params
    assert params["run_uids"] == []
    assert params["scan_ids"] == []
    assert manager._re_run_snapshot == {"item_uid": None, "run_list": []}
    assert manager._re_run_list_uid != "run-list-uid-1"


def test_run_list_reply_after_worker_loss():
    manager = _create_manager_stub(env_open=True)

    cleared_uid = None

    async def request_run_list():
        nonlocal cleared_uid
        old_snapshot = manager._re_run_snapshot
        await manager._handle_worker_unexpected_exit()
        cleared_uid = manager._re_run_list_uid
        manager._environment_exists = True  # A replacement worker has opened before the reply arrives.
        return old_snapshot, ""

    manager._worker_request_run_list = request_run_list
    asyncio.run(RunEngineManager._download_run_list(manager, manager._environment_generation))
    assert manager._re_run_snapshot == {"item_uid": None, "run_list": []}
    assert manager._re_run_list_uid == cleared_uid


def test_periodic_worker_state_request_handler_error(fast_sleep):
    """
    ``_periodic_worker_state_request``: if the handler for unexpected exit of the worker fails,
    the state of RE Manager is restored, the polling loop keeps running and Watchdog is not
    requested again (the worker is no longer expected to exist).
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_manager_stub(env_open=True, failing_step="queue_stop")

    async def run_test():
        task = asyncio.create_task(RunEngineManager._periodic_worker_state_request(manager))
        try:
            for _ in range(1000):
                await asyncio.sleep(0)
                if manager._manager_state == MState.IDLE:
                    break
            # Let the loop make a few more iterations
            for _ in range(100):
                await asyncio.sleep(0)
            assert not task.done()
        finally:
            task.cancel()

    asyncio.run(run_test())

    assert manager._manager_state == MState.IDLE
    assert manager._environment_exists is False
    assert manager.n_watchdog_requests == 1
    # The exit code reported by Watchdog is included in the message
    assert manager._plan_queue.item_stopped_params["err_msg"] == err_msg_killed


def test_periodic_worker_state_request_request_error(fast_sleep):
    """
    ``_periodic_worker_state_request``: an exception raised by the request for the worker state
    (other than timeout, which is handled by ``_worker_request_state``) does not stop the polling
    loop. The failed requests are not counted as missed: the worker is requested twice more
    before Watchdog is asked whether the worker process is alive.
    """
    from bluesky_queueserver.manager.manager import MState

    responses = [RuntimeError("Unexpected error"), RuntimeError("Unexpected error"), None, None]

    class _Manager:
        _is_worker_expected = RunEngineManager._is_worker_expected
        _check_worker_unexpected_exit = RunEngineManager._check_worker_unexpected_exit
        _environment_exists = True
        _manager_state = MState.IDLE

        def __init__(self):
            self.handler_called = asyncio.Event()
            self.n_watchdog_requests = 0

        async def _worker_request_state(self):
            response = responses.pop(0) if responses else None
            if isinstance(response, Exception):
                raise response
            return response, "Timeout occurred while processing the request"

        async def _watchdog_worker_status(self):
            assert responses == []
            self.n_watchdog_requests += 1
            return False, -9

        async def _handle_worker_unexpected_exit(self, exitcode=None):
            self._environment_exists = False
            self.handler_called.set()

    async def run_test():
        manager = _Manager()
        task = asyncio.create_task(RunEngineManager._periodic_worker_state_request(manager))
        try:
            # Times out if the polling loop exited after the exception.
            await asyncio.wait_for(manager.handler_called.wait(), timeout=5)
            assert not task.done()
        finally:
            task.cancel()
        return manager

    manager = asyncio.run(run_test())
    assert responses == []
    assert manager.n_watchdog_requests == 1


def test_periodic_worker_state_request_processing_error(fast_sleep):
    """
    ``_periodic_worker_state_request``: an exception raised while processing the state received
    from the worker (e.g. the state is missing a key) does not stop the polling loop. The state
    received at the next iteration is processed.
    """
    from bluesky_queueserver.manager.manager import MState

    ws_valid = {
        "re_state": "idle",
        "plans_and_devices_list_updated": False,
        "completed_tasks_available": False,
        "unexpected_shutdown": False,
        "ip_kernel_captured": False,
    }
    responses = [{"re_state": "idle"}, ws_valid]

    class _Manager:
        _is_worker_expected = RunEngineManager._is_worker_expected
        _check_worker_unexpected_exit = RunEngineManager._check_worker_unexpected_exit
        _environment_exists = True
        _manager_state = MState.IDLE
        _worker_state_info = None
        _use_ipython_kernel = False

        def __init__(self):
            self._exec_loop_deactivated_event = asyncio.Event()
            self.n_status_updates = 0

        def _status_update(self):
            self.n_status_updates += 1

        async def _worker_request_state(self):
            return (responses.pop(0) if responses else ws_valid), ""

    async def run_test():
        manager = _Manager()
        task = asyncio.create_task(RunEngineManager._periodic_worker_state_request(manager))
        try:
            for _ in range(1000):
                await asyncio.sleep(0)
                if manager._worker_state_info == ws_valid:
                    break
            # Let the loop make a few more iterations
            for _ in range(100):
                await asyncio.sleep(0)
            assert not task.done()
        finally:
            task.cancel()
        return manager

    manager = asyncio.run(run_test())
    assert responses == []
    assert manager._worker_state_info == ws_valid
    assert manager._exec_loop_deactivated_event.is_set()
    # The status is updated only after the valid state is processed
    assert manager.n_status_updates == 1


def _create_set_state_stub(*, env_lost_before_wait=False):
    """
    Create a stub replacing RE Manager for testing ``_set_manager_state`` in IPython kernel mode.
    The real implementations of ``_set_manager_state`` and ``_kill_re_worker`` are used.
    If ``env_lost_before_wait`` is ``True``, the environment is destroyed while the manager
    is sending requests to the worker (before waiting for the execution loop to stop).
    """
    from bluesky_queueserver.manager.manager import MState

    class _Manager:
        _set_manager_state = RunEngineManager._set_manager_state
        _kill_re_worker = RunEngineManager._kill_re_worker
        _is_environment_lost = RunEngineManager._is_environment_lost

        def __init__(self):
            self._use_ipython_kernel = True
            self._manager_state = MState.EXECUTING_QUEUE
            self._environment_exists = True
            self._re_pause_pending = True
            self._running_task_uid = "task-uid-1"
            self._fut_manager_task_completed = None
            self._exec_loop_deactivated_event = asyncio.Event()
            self._environment_generation = 0
            self.waiting = asyncio.Event()  # Set when the manager is waiting for the event
            self.n_queue_stop_deactivate = 0
            self.n_autostart_disable = 0
            self.n_coro = 0

        def _status_update(self):
            pass

        async def _worker_command_exec_loop_stop(self):
            return True, ""

        async def _worker_request_state(self):
            if env_lost_before_wait:
                self._manager_state = MState.DESTROYING_ENVIRONMENT
            self.waiting.set()
            return {}, ""

        async def _queue_stop_deactivate(self):
            self.n_queue_stop_deactivate += 1
            return True, ""

        async def _autostart_disable(self):
            self.n_autostart_disable += 1
            return True, ""

        async def coro(self):
            self.n_coro += 1

        async def _execute_background_task(self, bckg_fut):
            await bckg_fut

        async def _kill_re_worker_task(self):
            return True, ""

    return _Manager()


# fmt: off
@pytest.mark.parametrize("state_on_wakeup, env_exists_on_wakeup", [
    ("destroying_environment", True),
    ("idle", False),
])
# fmt: on
def test_set_manager_state_env_lost_while_waiting(state_on_wakeup, env_exists_on_wakeup):
    """
    ``_set_manager_state`` (IPython kernel mode): if the environment is lost while waiting for
    the execution loop to stop, the state of RE Manager is not changed after the wait. The state
    is managed by the code that handles the loss of the environment. ``coro`` is still executed.
    """
    from bluesky_queueserver.manager.manager import MState

    async def run_test():
        manager = _create_set_state_stub()
        task = asyncio.create_task(
            manager._set_manager_state(MState.PAUSED, coro=manager.coro, autostart_disable=True)
        )
        await asyncio.wait_for(manager.waiting.wait(), timeout=5)
        await asyncio.sleep(0)
        assert not task.done()

        manager._manager_state = MState(state_on_wakeup)
        manager._environment_exists = env_exists_on_wakeup
        manager._exec_loop_deactivated_event.set()
        await asyncio.wait_for(task, timeout=5)
        return manager

    manager = asyncio.run(run_test())

    assert manager._manager_state == MState(state_on_wakeup)
    assert manager.n_queue_stop_deactivate == 0
    assert manager.n_autostart_disable == 0
    assert manager.n_coro == 1


def test_set_manager_state_env_reopened_while_waiting():
    """
    ``_set_manager_state`` (IPython kernel mode): the environment is destroyed and fully opened
    again and a plan is started in the new environment while the task is waiting for the execution
    loop to stop. The task must not change the state of RE Manager, the pending pause request or
    the autostart mode of the new environment. ``coro`` is still executed.
    """
    from bluesky_queueserver.manager.manager import MState

    async def run_test():
        manager = _create_set_state_stub()
        task = asyncio.create_task(
            manager._set_manager_state(MState.IDLE, coro=manager.coro, autostart_disable=True)
        )
        await asyncio.wait_for(manager.waiting.wait(), timeout=5)
        await asyncio.sleep(0)
        assert not task.done()

        # The environment is replaced: the state looks the same as before the environment was lost.
        manager._environment_generation += 1
        manager._environment_exists = True
        manager._manager_state = MState.EXECUTING_QUEUE
        manager._exec_loop_deactivated_event.set()
        await asyncio.wait_for(task, timeout=5)
        return manager

    manager = asyncio.run(run_test())

    assert manager._manager_state == MState.EXECUTING_QUEUE
    assert manager._re_pause_pending is True
    assert manager._running_task_uid == "task-uid-1"
    assert manager.n_queue_stop_deactivate == 0
    assert manager.n_autostart_disable == 0
    assert manager.n_coro == 1


def test_set_manager_state_env_lost_before_wait():
    """
    ``_set_manager_state`` (IPython kernel mode): if the environment is lost before the manager
    starts waiting for the execution loop to stop, the function exits without waiting.
    """
    from bluesky_queueserver.manager.manager import MState

    async def run_test():
        manager = _create_set_state_stub(env_lost_before_wait=True)
        # Times out if the function waits for the event, which is never set.
        await asyncio.wait_for(manager._set_manager_state(MState.IDLE, coro=manager.coro), timeout=5)
        return manager

    manager = asyncio.run(run_test())

    assert manager._manager_state == MState.DESTROYING_ENVIRONMENT
    assert manager.n_queue_stop_deactivate == 0
    assert manager.n_coro == 1


@pytest.mark.parametrize("state", ["idle", "paused"])
def test_set_manager_state_normal(state):
    """
    ``_set_manager_state`` (IPython kernel mode): the requested state is set after the execution
    loop is stopped if the environment exists.
    """
    from bluesky_queueserver.manager.manager import MState

    async def run_test():
        manager = _create_set_state_stub()
        task = asyncio.create_task(
            manager._set_manager_state(MState(state), coro=manager.coro, autostart_disable=True)
        )
        await asyncio.wait_for(manager.waiting.wait(), timeout=5)
        await asyncio.sleep(0)
        assert not task.done()
        assert manager._manager_state == MState.EXECUTING_QUEUE

        manager._exec_loop_deactivated_event.set()
        await asyncio.wait_for(task, timeout=5)
        return manager

    manager = asyncio.run(run_test())

    assert manager._manager_state == MState(state)
    assert manager._re_pause_pending is False
    assert manager._running_task_uid is None
    assert manager.n_queue_stop_deactivate == (1 if state == "idle" else 0)
    assert manager.n_autostart_disable == 1
    assert manager.n_coro == 1


def test_kill_re_worker_releases_set_manager_state():
    """
    ``_kill_re_worker`` (IPython kernel mode): the request to destroy the environment releases
    the pending ``_set_manager_state`` task, which exits without changing the state of RE Manager.
    Otherwise the task remains blocked and may change the state when the next environment is opened.
    """
    from bluesky_queueserver.manager.manager import MState

    async def run_test():
        manager = _create_set_state_stub()
        task = asyncio.create_task(manager._set_manager_state(MState.PAUSED))
        await asyncio.wait_for(manager.waiting.wait(), timeout=5)
        await asyncio.sleep(0)
        assert not task.done()

        accepted, _ = await manager._kill_re_worker()
        assert accepted is True
        # Times out if the task is not released.
        await asyncio.wait_for(task, timeout=5)
        return manager

    manager = asyncio.run(run_test())

    assert manager._manager_state == MState.DESTROYING_ENVIRONMENT
    assert manager.n_queue_stop_deactivate == 0


def test_kill_re_worker_already_destroying():
    """
    ``_kill_re_worker``: the request to destroy the environment is rejected if RE Manager is already
    in 'destroying_environment' state (the environment is being destroyed or the cleanup is in progress
    after the environment was lost). Otherwise the second task is started, which may change the state
    of the new environment if it is opened before the task is completed: the new environment is reported
    as closed while the worker process is running.
    """
    from bluesky_queueserver.manager.manager import MState

    async def run_test():
        manager = _create_set_state_stub()
        manager.n_kill_tasks = 0

        async def _kill_re_worker_task():
            manager.n_kill_tasks += 1
            return True, ""

        manager._kill_re_worker_task = _kill_re_worker_task

        accepted, err_msg = await manager._kill_re_worker()
        assert (accepted, err_msg) == (True, "")
        assert manager._manager_state == MState.DESTROYING_ENVIRONMENT

        # The environment still exists (the first task is not completed)
        assert manager._environment_exists is True
        manager._fut_manager_task_completed = asyncio.get_running_loop().create_future()
        manager._exec_loop_deactivated_event.clear()

        accepted, err_msg = await manager._kill_re_worker()
        assert accepted is False
        assert "already in the process of destroying" in err_msg

        for _ in range(10):
            await asyncio.sleep(0)
        return manager

    manager = asyncio.run(run_test())

    assert manager.n_kill_tasks == 1
    assert manager._manager_state == MState.DESTROYING_ENVIRONMENT
    # The pending operations are not cancelled by the rejected request
    assert not manager._fut_manager_task_completed.done()
    assert not manager._exec_loop_deactivated_event.is_set()


def test_handle_worker_unexpected_exit_pending_set_manager_state():
    """
    ``_handle_worker_unexpected_exit`` (IPython kernel mode): the pending ``_set_manager_state``
    task released by the handler does not change the state of RE Manager while the handler is
    running (e.g. waiting for Watchdog to join the worker process). Otherwise RE Manager could
    report 'idle' or 'paused' state with existing environment and accept requests such as
    'environment_close' while the environment is being cleaned up.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_manager_stub(env_open=True)
    manager._use_ipython_kernel = True
    # (manager_state, environment_exists) observed while the handler is waiting for Watchdog
    observed_states = []

    async def _worker_command_exec_loop_stop():
        return True, ""

    async def _watchdog_join_re_worker(timeout_join=0.5):
        observed_states.append((manager._manager_state, manager._environment_exists))
        await asyncio.sleep(0.1)  # The pending task is executed while waiting
        observed_states.append((manager._manager_state, manager._environment_exists))
        return True

    manager._worker_command_exec_loop_stop = _worker_command_exec_loop_stop
    manager._watchdog_join_re_worker = _watchdog_join_re_worker
    manager._set_manager_state = RunEngineManager._set_manager_state.__get__(manager)

    async def run_test():
        manager._exec_loop_deactivated_event = asyncio.Event()
        task = asyncio.create_task(manager._set_manager_state(MState.PAUSED))
        for _ in range(10):
            await asyncio.sleep(0)
        assert not task.done()

        await manager._handle_worker_unexpected_exit()
        await asyncio.wait_for(task, timeout=5)

    asyncio.run(run_test())

    assert observed_states == [(MState.DESTROYING_ENVIRONMENT, True)] * 2
    assert manager._manager_state == MState.IDLE
    assert manager._environment_exists is False


def _create_start_plan_stub(*, pending_request):
    """
    Create a stub replacing RE Manager for testing ``_start_plan_task``. The real implementations
    of ``_start_plan_task`` and ``_is_environment_lost`` are used. The request ``pending_request``
    (``"reset_worker"`` or ``"run_plan"``) blocks until ``manager.response`` is set. The response
    is set to ``manager.response_value`` (timeout by default).
    """
    from bluesky_queueserver.manager.manager import MState

    class _PlanQueue:
        def __init__(self):
            self.item_running = False
            self.item_stopped_params = None

        def get_queue_size(self):
            return 1

        async def get_item(self, *, pos):
            return {"item_type": "plan", "name": "count"}

        async def process_next_item(self, item=None):
            self.item_running = True
            return {"name": "count", "user": "user", "user_group": "group", "item_uid": "item-uid-1"}

        async def set_processed_item_as_stopped(self, **kwargs):
            self.item_stopped_params = kwargs
            self.item_running = False

    class _Manager:
        _start_plan_task = RunEngineManager._start_plan_task
        _is_environment_lost = RunEngineManager._is_environment_lost
        queue_stop_pending = False

        def __init__(self):
            self._manager_state = MState.STARTING_QUEUE
            self._environment_exists = True
            self._environment_generation = 0
            self._re_pause_pending = False
            self._plan_queue = _PlanQueue()
            self.request_sent = asyncio.Event()
            self.response = asyncio.Event()
            self.response_value = (None, "Timeout occurred while processing the request")

        def _status_update(self):
            pass

        async def _wait_for_response(self, request):
            if request != pending_request:
                return True, ""
            self.request_sent.set()
            await self.response.wait()
            return self.response_value

        async def _worker_command_reset_worker(self):
            return await self._wait_for_response("reset_worker")

        async def _worker_command_run_plan(self, plan_info):
            return await self._wait_for_response("run_plan")

    return _Manager()


async def _run_start_plan_task(manager, change_state):
    """
    Start ``_start_plan_task``, wait until the pending request is sent, call ``change_state()``
    and complete the request.
    """
    task = asyncio.create_task(manager._start_plan_task())
    await asyncio.wait_for(manager.request_sent.wait(), timeout=5)
    change_state()
    manager.response.set()
    return await asyncio.wait_for(task, timeout=5)


# fmt: off
@pytest.mark.parametrize("pending_request", ["reset_worker", "run_plan"])
@pytest.mark.parametrize("response_value", [
    (None, "Timeout occurred while processing the request"),
    (True, ""),
])
# fmt: on
def test_start_plan_task_env_reopened(pending_request, response_value):
    """
    ``_start_plan_task``: the environment is destroyed and opened again while the request to
    the worker is pending. The task must not change the state of RE Manager ('creating_environment')
    or the running item when the request completes. Otherwise RE Manager switches to 'idle' state
    while the new environment is opened, stops monitoring the new worker, and accepts another
    request to open the environment.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_start_plan_stub(pending_request=pending_request)
    manager.response_value = response_value

    def reopen_env():
        # The environment was destroyed (the item is processed by '_worker_environment_lost')
        #   and opening of the new environment is in progress.
        manager._plan_queue.item_running = False
        manager._environment_exists = False
        manager._manager_state = MState.CREATING_ENVIRONMENT

    success, err_msg = asyncio.run(_run_start_plan_task(manager, reopen_env))

    assert success is False
    assert "the environment was lost" in err_msg
    assert manager._manager_state == MState.CREATING_ENVIRONMENT
    assert manager._plan_queue.item_stopped_params is None
    # The item is not started if the environment was lost while resetting the worker
    assert manager._plan_queue.item_running is False


# fmt: off
@pytest.mark.parametrize("pending_request", ["reset_worker", "run_plan"])
@pytest.mark.parametrize("response_value", [
    (None, "Timeout occurred while processing the request"),
    (True, ""),
])
# fmt: on
def test_start_plan_task_env_reopened_and_running(pending_request, response_value):
    """
    ``_start_plan_task``: the environment is destroyed and fully opened again and a plan is
    started in the new environment while the request to the old worker is pending. The task
    must not change the state of RE Manager or the item running in the new environment.
    The environment exists and RE Manager is not in 'destroying_environment' state, so
    the replacement of the environment is detected only by the change of environment generation.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_start_plan_stub(pending_request=pending_request)
    manager.response_value = response_value

    def reopen_env_and_start_plan():
        # The environment was destroyed (the generation is incremented by '_worker_environment_lost'),
        #   the new environment is opened and a plan is running in the new environment.
        manager._environment_generation += 1
        manager._environment_exists = True
        manager._manager_state = MState.EXECUTING_QUEUE
        manager._plan_queue.item_running = True

    success, err_msg = asyncio.run(_run_start_plan_task(manager, reopen_env_and_start_plan))

    assert success is False
    assert "the environment was lost" in err_msg
    assert manager._manager_state == MState.EXECUTING_QUEUE
    assert manager._plan_queue.item_running is True
    assert manager._plan_queue.item_stopped_params is None


@pytest.mark.parametrize("pending_request", ["reset_worker", "run_plan"])
def test_start_plan_task_env_destroying(pending_request):
    """
    ``_start_plan_task``: the worker responds while the environment is being destroyed. The task
    must not change 'destroying_environment' state, even if the request was successful.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_start_plan_stub(pending_request=pending_request)
    manager.response_value = (True, "")

    def destroy_env():
        manager._manager_state = MState.DESTROYING_ENVIRONMENT

    success, _ = asyncio.run(_run_start_plan_task(manager, destroy_env))

    assert success is False
    assert manager._manager_state == MState.DESTROYING_ENVIRONMENT
    assert manager._plan_queue.item_stopped_params is None


# fmt: off
@pytest.mark.parametrize("pending_request, response_value, state, item_stopped", [
    ("reset_worker", (None, "Timeout occurred while processing the request"), "idle", False),
    ("run_plan", (None, "Timeout occurred while processing the request"), "idle", True),
    ("run_plan", (True, ""), "executing_queue", False),
])
# fmt: on
def test_start_plan_task_env_exists(pending_request, response_value, state, item_stopped):
    """
    ``_start_plan_task``: the environment exists when the request completes. The state of
    RE Manager is changed and the failed item is pushed back to the queue as before.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_start_plan_stub(pending_request=pending_request)
    manager.response_value = response_value

    success, _ = asyncio.run(_run_start_plan_task(manager, lambda: None))

    assert bool(success) is bool(response_value[0])
    assert manager._manager_state == MState(state)
    assert (manager._plan_queue.item_stopped_params is not None) is item_stopped


@pytest.mark.parametrize("confirmed", [True, False])
def test_stop_re_worker_task_exit_confirmation(confirmed):
    """
    ``_stop_re_worker_task``: the task reports failure if the worker did not confirm the exit.
    The environment is considered closed and the running tasks are cleared in both cases.
    """
    from bluesky_queueserver.manager.manager import MState

    class _TaskResults:
        def __init__(self):
            self.cleared = False

        async def clear_running_tasks(self):
            self.cleared = True

    class _Manager:
        _stop_re_worker_task = RunEngineManager._stop_re_worker_task
        _is_environment_lost = RunEngineManager._is_environment_lost

        def __init__(self):
            self._manager_state = MState.CLOSING_ENVIRONMENT
            self._environment_exists = True
            self._environment_generation = 0
            self._running_task_uid = None
            self._task_results = _TaskResults()

        def _status_update(self):
            pass

        async def _worker_command_close_env(self):
            # The worker is ready to be closed
            self._fut_manager_task_completed.set_result(True)
            return True, ""

        async def _confirm_re_worker_exit(self):
            self._environment_exists = False
            if confirmed:
                return True, ""
            return False, "RE Worker failed to exit (no confirmation)"

    async def run_test():
        manager = _Manager()
        manager._loop = asyncio.get_running_loop()
        return manager, await manager._stop_re_worker_task()

    manager, (success, err_msg) = asyncio.run(run_test())

    assert success is confirmed
    if confirmed:
        assert err_msg == ""
    else:
        assert "Failed to confirm closing of RE Worker process" in err_msg
        assert "no confirmation" in err_msg
    assert manager._manager_state == MState.IDLE
    assert manager._environment_exists is False
    assert manager._task_results.cleared is True


# fmt: off
@pytest.mark.parametrize("env_exists, confirmed, generation", [
    (True, True, 1),
    (True, False, 1),
    (False, True, 0),
])
# fmt: on
def test_confirm_re_worker_exit_environment_generation(env_exists, confirmed, generation):
    """
    ``_confirm_re_worker_exit``: the environment generation is incremented when the existing
    environment is closed, even if the worker did not confirm the exit. The generation is not
    changed if the environment does not exist.
    """

    class _Manager:
        _confirm_re_worker_exit = RunEngineManager._confirm_re_worker_exit

        def __init__(self):
            self._environment_exists = env_exists
            self._environment_generation = 0
            self._worker_state_info = {"re_state": "idle"}

        def _status_update(self):
            pass

        async def _worker_command_confirm_exit(self):
            if confirmed:
                return True, ""
            return None, "Timeout occurred while processing the request"

        async def _watchdog_join_re_worker(self, timeout_join=0.5):
            return True

    manager = _Manager()
    success, _ = asyncio.run(manager._confirm_re_worker_exit())

    assert success is (env_exists and confirmed)
    assert manager._environment_exists is False
    assert manager._environment_generation == generation


def _create_stop_worker_stub():
    """
    Create a stub replacing RE Manager for testing ``_stop_re_worker_task``. The real
    implementations of ``_stop_re_worker_task`` and ``_is_environment_lost`` are used.
    The request to close the environment blocks until ``manager.response`` is set and
    times out (fails).
    """
    from bluesky_queueserver.manager.manager import MState

    class _TaskResults:
        def __init__(self):
            self.cleared = False

        async def clear_running_tasks(self):
            self.cleared = True

    class _Manager:
        _stop_re_worker_task = RunEngineManager._stop_re_worker_task
        _is_environment_lost = RunEngineManager._is_environment_lost

        def __init__(self):
            self._manager_state = MState.CLOSING_ENVIRONMENT
            self._environment_exists = True
            self._environment_generation = 0
            self._running_task_uid = "task-uid-1"
            self._task_results = _TaskResults()
            self.request_sent = asyncio.Event()
            self.response = asyncio.Event()

        def _status_update(self):
            pass

        async def _worker_command_close_env(self):
            self.request_sent.set()
            await self.response.wait()
            return None, "Timeout occurred while processing the request"

    return _Manager()


async def _run_stop_worker_task(manager, change_state):
    """
    Start ``_stop_re_worker_task``, wait until the request to close the environment is sent,
    call ``change_state()`` and complete the request.
    """
    manager._loop = asyncio.get_running_loop()
    task = asyncio.create_task(manager._stop_re_worker_task())
    await asyncio.wait_for(manager.request_sent.wait(), timeout=5)
    change_state()
    manager.response.set()
    return await asyncio.wait_for(task, timeout=5)


# fmt: off
@pytest.mark.parametrize("state, env_exists", [
    ("destroying_environment", True),  # The environment is being destroyed
    ("idle", False),  # The environment was lost
    ("creating_environment", False),  # The new environment is being opened
    ("executing_queue", True),  # The new environment is opened and a plan is running
])
# fmt: on
def test_stop_re_worker_task_env_lost(state, env_exists):
    """
    ``_stop_re_worker_task``: the environment is destroyed or lost while the request to close
    the environment is pending. The task must not change the state of RE Manager when the request
    completes: the state is managed by the code that handles the loss of the environment and
    a new environment may already be opened.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_stop_worker_stub()

    def change_state():
        manager._manager_state = MState(state)
        manager._environment_exists = env_exists
        if state != "destroying_environment":
            manager._environment_generation += 1

    success, err_msg = asyncio.run(_run_stop_worker_task(manager, change_state))

    assert success is False
    assert "interrupted" in err_msg
    assert manager._manager_state == MState(state)
    assert manager._running_task_uid == "task-uid-1"
    assert manager._task_results.cleared is False


def test_stop_re_worker_task_new_env_closing():
    """
    ``_stop_re_worker_task``: the environment is lost, the new environment is opened and is being
    closed while the request to close the old environment is pending. RE Manager is in
    'closing_environment' state, but the state is managed by the task that is closing the new
    environment and must not be changed.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_stop_worker_stub()

    def change_state():
        manager._environment_generation += 1
        manager._fut_manager_task_completed = manager._loop.create_future()

    success, err_msg = asyncio.run(_run_stop_worker_task(manager, change_state))

    assert success is False
    assert "interrupted" in err_msg
    assert manager._manager_state == MState.CLOSING_ENVIRONMENT
    assert manager._running_task_uid == "task-uid-1"


@pytest.mark.parametrize("env_closed", [False, True])
def test_stop_re_worker_task_request_failed(env_closed):
    """
    ``_stop_re_worker_task``: RE Manager is switched to 'idle' state if the request to close
    the environment fails and the operation was not interrupted. This includes the case when
    the exit of the worker was confirmed while the request was pending (unexpected shutdown of
    the environment): the state of RE Manager is not managed by any other code.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_stop_worker_stub()

    def change_state():
        if env_closed:
            # The changes made by '_confirm_re_worker_exit'
            manager._environment_exists = False
            manager._environment_generation += 1

    success, err_msg = asyncio.run(_run_stop_worker_task(manager, change_state))

    assert not success
    assert "Timeout" in err_msg
    assert manager._manager_state == MState.IDLE
    assert manager._running_task_uid is None


# fmt: off
@pytest.mark.parametrize("state, env_exists", [
    ("destroying_environment", False),  # The cleanup is in progress
    ("idle", False),  # The environment was lost
    ("creating_environment", False),  # The new environment is being opened
    ("executing_queue", True),  # The new environment is opened and a plan is running
])
# fmt: on
def test_stop_re_worker_task_env_lost_during_exit_confirmation(state, env_exists):
    """
    ``_stop_re_worker_task``: the environment is lost (e.g. the worker process terminates) while
    the task is waiting for the worker to confirm the exit. The task must not change the state
    of RE Manager when the request completes: the state is managed by the code that handles
    the loss of the environment and a new environment may already be opened.
    """
    from bluesky_queueserver.manager.manager import MState

    class _TaskResults:
        async def clear_running_tasks(self):
            pass

    class _Manager:
        _stop_re_worker_task = RunEngineManager._stop_re_worker_task
        _is_environment_lost = RunEngineManager._is_environment_lost

        def __init__(self):
            self._manager_state = MState.CLOSING_ENVIRONMENT
            self._environment_exists = True
            self._environment_generation = 0
            self._running_task_uid = "task-uid-1"
            self._task_results = _TaskResults()

        def _status_update(self):
            pass

        async def _worker_command_close_env(self):
            # The worker is ready to be closed
            self._fut_manager_task_completed.set_result(True)
            return True, ""

        async def _confirm_re_worker_exit(self):
            self._environment_exists = False
            self._environment_generation += 1
            # The loss of the environment is processed while waiting for the confirmation
            self._environment_generation += 1
            self._manager_state = MState(state)
            self._environment_exists = env_exists
            return False, "RE Worker failed to exit (no confirmation)"

    async def run_test():
        manager = _Manager()
        manager._loop = asyncio.get_running_loop()
        return manager, await manager._stop_re_worker_task()

    manager, (success, err_msg) = asyncio.run(run_test())

    assert success is False
    assert "interrupted" in err_msg
    assert manager._manager_state == MState(state)
    assert manager._environment_exists is env_exists
    assert manager._running_task_uid == "task-uid-1"


def _create_plan_report_stub(*, plan_report, worker_alive=True):
    """
    Create a stub replacing RE Manager for testing ``_process_plan_report``. The real implementations
    of ``_process_plan_report``, ``_check_worker_unexpected_exit`` and ``_is_worker_expected`` are
    used. The request for the plan report blocks until ``manager.response`` is set and returns
    ``plan_report`` (``None`` - the request timed out). ``worker_alive`` is the state of the worker
    process reported by Watchdog.
    """
    from bluesky_queueserver.manager.manager import MState

    class _PlanQueue:
        def __init__(self):
            self.running_item = {"item_uid": "item-uid-1"}
            self.item_stopped_params = None
            self.item_completed_params = None

        def get_running_item_info(self):
            return self.running_item

        async def set_processed_item_as_stopped(self, **kwargs):
            self.item_stopped_params = kwargs
            self.running_item = {}

        async def set_processed_item_as_completed(self, **kwargs):
            self.item_completed_params = kwargs
            self.running_item = {}

    class _Manager:
        _process_plan_report = RunEngineManager._process_plan_report
        _is_worker_expected = RunEngineManager._is_worker_expected
        _check_worker_unexpected_exit = RunEngineManager._check_worker_unexpected_exit
        plan_queue_mode = {"ignore_failures": False}

        def __init__(self):
            self._manager_state = MState.EXECUTING_QUEUE
            self._environment_exists = True
            self._re_pause_pending = True
            self._plan_queue = _PlanQueue()
            self.request_sent = asyncio.Event()
            self.response = asyncio.Event()
            self.n_watchdog_requests = 0
            self.exitcode = "handler-not-called"
            self.n_start_plan_task = 0

        def _status_update(self):
            pass

        async def _worker_request_plan_report(self):
            self.request_sent.set()
            await self.response.wait()
            return plan_report, ("" if plan_report else "Timeout occurred while processing the request")

        async def _watchdog_worker_status(self):
            self.n_watchdog_requests += 1
            return worker_alive, (None if worker_alive else -9)

        async def _handle_worker_unexpected_exit(self, exitcode=None):
            # The state after the cleanup is completed
            self.exitcode = exitcode
            self._plan_queue.running_item = {}
            self._environment_exists = False
            self._manager_state = MState.IDLE

        async def _start_plan_task(self, stop_queue=False):
            self.n_start_plan_task += 1

    return _Manager()


async def _run_process_plan_report(manager, change_state=None):
    """
    Start ``_process_plan_report``, wait until the request for the plan report is sent,
    call ``change_state()`` and complete the request.
    """
    task = asyncio.create_task(manager._process_plan_report())
    await asyncio.wait_for(manager.request_sent.wait(), timeout=5)
    if change_state:
        change_state()
    manager.response.set()
    await asyncio.wait_for(task, timeout=5)


_plan_report_completed = {
    "plan_state": "completed",
    "success": True,
    "result": "",
    "uids": ["run-uid-1"],
    "scan_ids": [1],
    "err_msg": "",
    "traceback": "",
    "stop_queue": False,
}


def test_process_plan_report_worker_exited():
    """
    ``_process_plan_report``: the plan report can not be downloaded, because the worker process
    terminated. The termination is detected and processed immediately (without waiting for
    the periodic requests for the worker state): the item is not recorded as failed with
    'Internal RE Manager error' message.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_plan_report_stub(plan_report=None, worker_alive=False)
    asyncio.run(_run_process_plan_report(manager))

    assert manager.n_watchdog_requests == 1
    assert manager.exitcode == -9
    assert manager._plan_queue.item_stopped_params is None
    assert manager._manager_state == MState.IDLE
    # The parameter is not changed by the task (it is cleared by the handler, replaced in the test)
    assert manager._re_pause_pending is True


def test_process_plan_report_request_failed():
    """
    ``_process_plan_report``: the plan report can not be downloaded, the worker process is alive
    and the environment exists. The item is recorded as failed and RE Manager is switched to
    'idle' state as before.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_plan_report_stub(plan_report=None, worker_alive=True)
    asyncio.run(_run_process_plan_report(manager))

    assert manager.n_watchdog_requests == 1
    assert manager.exitcode == "handler-not-called"
    assert "Internal RE Manager error" in manager._plan_queue.item_stopped_params["err_msg"]
    assert manager._manager_state == MState.IDLE
    assert manager._re_pause_pending is False


# fmt: off
@pytest.mark.parametrize("state, item_running", [
    ("destroying_environment", True),  # The cleanup is not completed
    ("idle", False),  # The cleanup is completed
    ("creating_environment", False),  # The new environment is being opened
    ("executing_queue", True),  # A plan is running in the new environment
])
# fmt: on
@pytest.mark.parametrize("plan_report", [None, _plan_report_completed])
def test_process_plan_report_env_lost(state, item_running, plan_report):
    """
    ``_process_plan_report``: the environment is destroyed or lost while the request for the plan
    report is pending. The task must not change the state of RE Manager or the running item
    (the item running in the new environment) when the request completes. The only exception:
    the report received while the environment is being destroyed is processed if the item was not
    processed yet (the completed plan is recorded as completed).
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_plan_report_stub(plan_report=plan_report)
    destroying = state == "destroying_environment"

    def change_state():
        manager._manager_state = MState(state)
        if not destroying:
            manager._environment_exists = state == "executing_queue"
            manager._plan_queue.running_item = {"item_uid": "item-uid-2"} if item_running else {}

    asyncio.run(_run_process_plan_report(manager, change_state))

    assert manager.n_watchdog_requests == 0
    assert manager.exitcode == "handler-not-called"
    assert manager._manager_state == MState(state)
    assert manager._re_pause_pending is True
    assert manager._plan_queue.item_stopped_params is None

    if destroying and plan_report:
        assert manager._plan_queue.item_completed_params["run_uids"] == ["run-uid-1"]
        assert manager.n_start_plan_task == 1
    else:
        assert manager._plan_queue.item_completed_params is None
        assert manager.n_start_plan_task == 0
        if not destroying:
            assert manager._plan_queue.running_item == ({"item_uid": "item-uid-2"} if item_running else {})


def test_process_plan_report_completed():
    """
    ``_process_plan_report``: the report is processed as before if the environment exists.
    """
    from bluesky_queueserver.manager.manager import MState

    manager = _create_plan_report_stub(plan_report=_plan_report_completed)
    asyncio.run(_run_process_plan_report(manager))

    assert manager.n_watchdog_requests == 0
    assert manager._plan_queue.item_completed_params["exit_status"] == "completed"
    assert manager._plan_queue.item_completed_params["run_uids"] == ["run-uid-1"]
    assert manager.n_start_plan_task == 1
    assert manager._manager_state == MState.EXECUTING_QUEUE


def _create_shutdown_stub(*, state, item_running, report_available=False, failing_step=None, worker_alive=False):
    """
    Create a stub replacing RE Manager for testing processing of unexpected shutdown of the worker
    environment. The real implementations of ``_handle_worker_unexpected_shutdown``,
    ``_worker_unexpected_shutdown_task``, ``_worker_environment_lost_start`` and
    ``_worker_environment_lost`` are used. The sequence of the executed steps is saved in
    ``manager.steps``. The step ``failing_step`` (``"report"``, ``"autostart_disable"``, ``"confirm"``)
    raises ``RuntimeError``. If ``failing_step`` is ``"confirm_rejected"``, then the exit of the worker
    is not confirmed. If ``report_available`` is ``True``, processing of the plan report completes
    the running item. ``worker_alive`` is the state of the worker process reported by Watchdog.
    """
    from bluesky_queueserver.manager.manager import MState

    def maybe_fail(step):
        if step == failing_step:
            raise RuntimeError(f"Failure at step {step!r}")

    class _PlanQueue:
        def __init__(self, manager):
            self.manager = manager
            self.item_running = item_running
            self.item_stopped_params = None

        def is_item_running(self):
            return self.item_running

        def get_running_item_info(self):
            return {"item_uid": "item-uid-1"} if self.item_running else {}

        async def set_processed_item_as_stopped(self, **kwargs):
            if self.item_running:
                self.manager.steps.append("item_stopped")
                self.item_stopped_params = kwargs
                self.item_running = False

    class _TaskResults:
        def __init__(self, manager):
            self.manager = manager

        async def clear_running_tasks(self):
            self.manager.steps.append("clear_running_tasks")

    class _Manager:
        _handle_worker_unexpected_shutdown = RunEngineManager._handle_worker_unexpected_shutdown
        _worker_unexpected_shutdown_task = RunEngineManager._worker_unexpected_shutdown_task
        _kill_re_worker_and_wait = RunEngineManager._kill_re_worker_and_wait
        _worker_environment_lost = RunEngineManager._worker_environment_lost
        _worker_environment_lost_start = RunEngineManager._worker_environment_lost_start

        def __init__(self):
            self._loop = asyncio.get_running_loop()
            self._manager_state = MState(state)
            self._environment_exists = True
            self._environment_generation = 0
            self._worker_state_info = {"re_state": "idle"}
            self._re_run_snapshot = {
                "item_uid": "item-uid-1" if item_running else None,
                "run_list": [{"uid": "run-uid-1", "scan_id": 1}] if item_running else [],
            }
            self._re_run_list_uid = "run-list-uid-1"
            self._running_task_uid = "task-uid-1" if state == "executing_task" else None
            self._re_pause_pending = True
            self._fut_manager_task_completed = None
            self._exec_loop_deactivated_event = asyncio.Event()
            self._plan_queue = _PlanQueue(self)
            self._task_results = _TaskResults(self)
            self.steps = []
            # The list of states of RE Manager at each step
            self.states = []
            self.task = None
            self.task_result = None

        def _status_update(self):
            pass

        def _step(self, step):
            self.steps.append(step)
            self.states.append(self._manager_state.value)
            maybe_fail(step)

        async def _execute_background_task(self, bckg_fut):
            self.task = asyncio.ensure_future(bckg_fut)
            try:
                self.task_result = await self.task
            except Exception as ex:
                self.task_result = ex

        async def _process_plan_report(self):
            self._step("report")
            if report_available:
                self._plan_queue.item_running = False

        async def _confirm_re_worker_exit(self):
            self._step("confirm")
            self._environment_exists = False
            self._environment_generation += 1
            if failing_step == "confirm_rejected":
                return False, "RE Worker failed to exit (no confirmation)"
            return True, ""

        async def _watchdog_kill_re_worker(self):
            self._step("kill")
            return True

        async def _watchdog_is_worker_alive(self):
            self._step("is_alive")
            return worker_alive

        async def _autostart_disable(self):
            self._step("autostart_disable")
            return True, ""

        async def _queue_stop_deactivate(self):
            self._step("queue_stop_deactivate")
            return True, ""

    return _Manager()


async def _run_unexpected_shutdown(manager, *, report_available=False, before_closing=None):
    """
    Start processing of unexpected shutdown of the environment. Call ``before_closing()``
    while the task is waiting for the worker to switch to 'closing' state. Then report that
    the worker is in 'closing' state (unless the pending operation is already cancelled) and
    wait for the task to complete.
    """
    manager._handle_worker_unexpected_shutdown(report_available=report_available)
    for _ in range(10):
        await asyncio.sleep(0)
    assert manager.task is not None
    assert not manager.task.done()

    if before_closing:
        before_closing()
    if not manager._fut_manager_task_completed.done():
        manager._fut_manager_task_completed.set_result(True)

    await asyncio.wait([manager.task], timeout=5)
    assert manager.task.done()
    for _ in range(10):
        await asyncio.sleep(0)


# fmt: off
@pytest.mark.parametrize("state, item_running", [
    ("paused", True),
    ("executing_queue", True),
    ("starting_queue", False),
    ("executing_task", False),
    ("idle", False),
])
# fmt: on
def test_worker_unexpected_shutdown(state, item_running):
    """
    Processing of unexpected shutdown of the environment (e.g. ``quit`` command is sent to IPython
    kernel by a client). RE Manager is switched to 'closing_environment' state and waits until
    the worker is ready to exit (the worker is executing exit handlers). Then the exit of the worker
    is confirmed and the state of RE Manager is restored: RE Manager is switched to 'idle' state,
    the running item is recorded as failed with the list of started runs and pushed back to the queue
    and autostart is disabled if a plan was running. The worker process is not killed.
    """
    from bluesky_queueserver.manager.manager import MState

    observed = {}

    def before_closing():
        # The state while RE Manager is waiting for the worker
        observed["state"] = manager._manager_state
        observed["env_exists"] = manager._environment_exists
        observed["generation"] = manager._environment_generation
        observed["steps"] = list(manager.steps)
        observed["event"] = manager._exec_loop_deactivated_event.is_set()

    async def run_test():
        nonlocal manager
        manager = _create_shutdown_stub(state=state, item_running=item_running)
        manager._exec_loop_deactivated_event.clear()
        await _run_unexpected_shutdown(manager, before_closing=before_closing)

    manager = None
    asyncio.run(run_test())

    # The exit is not confirmed until the worker is ready. The pending tasks are released and
    #   do not change the state of RE Manager (the environment generation is changed).
    assert observed["state"] == MState.CLOSING_ENVIRONMENT
    assert observed["env_exists"] is True
    assert observed["generation"] == 1
    assert observed["steps"] == []
    assert observed["event"] is True

    assert manager.task_result == (True, "")
    assert manager._manager_state == MState.IDLE
    assert manager._environment_exists is False
    assert manager._worker_state_info is None
    assert manager._running_task_uid is None
    assert manager._re_pause_pending is False
    assert manager._re_run_snapshot == {"item_uid": None, "run_list": []}

    # The requests (e.g. to open the environment) are not accepted until the cleanup is completed
    assert set(manager.states) == {"destroying_environment"}

    if item_running:
        expected_steps = ["confirm", "autostart_disable", "queue_stop_deactivate", "clear_running_tasks"]
        expected_steps += ["item_stopped"]
        params = manager._plan_queue.item_stopped_params
        assert params["exit_status"] == "failed"
        assert params["err_msg"] == "RE Worker environment was closed unexpectedly"
        assert params["run_uids"] == ["run-uid-1"]
        assert params["scan_ids"] == [1]
    else:
        expected_steps = ["confirm", "queue_stop_deactivate", "clear_running_tasks"]
        assert manager._plan_queue.item_stopped_params is None
    assert manager.steps == expected_steps


def test_worker_unexpected_shutdown_report_available():
    """
    Processing of unexpected shutdown of the environment: the plan report is available (e.g. the paused
    plan was stopped by the client before the environment was shut down). The report is processed
    before waiting for the worker, so the plan is not recorded as failed with the message that
    the environment was closed. Autostart is disabled, because a plan was running.
    """
    from bluesky_queueserver.manager.manager import MState

    async def run_test():
        manager = _create_shutdown_stub(state="paused", item_running=True, report_available=True)
        await _run_unexpected_shutdown(manager, report_available=True)
        return manager

    manager = asyncio.run(run_test())

    assert manager.task_result == (True, "")
    assert manager._manager_state == MState.IDLE
    assert manager._environment_exists is False
    assert manager._plan_queue.item_stopped_params is None
    expected_steps = ["report", "autostart_disable", "confirm", "queue_stop_deactivate", "clear_running_tasks"]
    assert manager.steps == expected_steps
    expected_states = ["closing_environment"] * 2 + ["destroying_environment"] * 2
    assert manager.states == expected_states


# fmt: off
@pytest.mark.parametrize("failing_step, worker_alive, steps_kill", [
    ("confirm_rejected", False, ["kill", "is_alive"]),
    ("confirm_rejected", True, ["kill"] + ["is_alive"] * 10),
    ("confirm_rejected", None, ["kill"] + ["is_alive"] * 10),
])
# fmt: on
def test_worker_unexpected_shutdown_exit_not_confirmed(fast_sleep, failing_step, worker_alive, steps_kill):
    """
    Processing of unexpected shutdown of the environment: the worker process is killed if the exit
    of the worker is not confirmed, so that the process is not running when the environment is
    reported as closed. Otherwise the worker keeps running and reads the requests sent to the worker
    started for the new environment (all worker processes use the same pipe). The state of RE Manager
    is restored even if Watchdog does not confirm that the process is terminated.
    """
    from bluesky_queueserver.manager.manager import MState

    async def run_test():
        manager = _create_shutdown_stub(
            state="paused", item_running=True, failing_step=failing_step, worker_alive=worker_alive
        )
        await _run_unexpected_shutdown(manager)
        return manager

    manager = asyncio.run(run_test())

    assert manager.task_result == (True, "")
    assert manager._manager_state == MState.IDLE
    assert manager._environment_exists is False
    expected_steps = ["confirm"] + steps_kill
    expected_steps += ["autostart_disable", "queue_stop_deactivate", "clear_running_tasks", "item_stopped"]
    assert manager.steps == expected_steps


# fmt: off
@pytest.mark.parametrize("failing_step, report_available, raises", [
    ("report", False, False),
    ("autostart_disable", True, False),
    ("confirm", False, True),
])
# fmt: on
def test_worker_unexpected_shutdown_failure(failing_step, report_available, raises):
    """
    Processing of unexpected shutdown of the environment: the state of RE Manager is restored even
    if one of the steps fails. Failure to process the plan report or to disable autostart does not
    interrupt the sequence: the exit of the worker is still confirmed.
    """
    from bluesky_queueserver.manager.manager import MState

    async def run_test():
        manager = _create_shutdown_stub(
            state="paused", item_running=True, report_available=report_available, failing_step=failing_step
        )
        await _run_unexpected_shutdown(manager, report_available=True)
        return manager

    manager = asyncio.run(run_test())

    if raises:
        assert isinstance(manager.task_result, RuntimeError)
    else:
        assert manager.task_result == (True, "")

    assert manager._manager_state == MState.IDLE
    assert manager._environment_exists is False
    assert manager._re_pause_pending is False
    assert "confirm" in manager.steps
    if not report_available:
        assert manager.steps[-1] == "item_stopped"
        msg = manager._plan_queue.item_stopped_params["err_msg"]
        assert msg == "RE Worker environment was closed unexpectedly"


# fmt: off
@pytest.mark.parametrize("state_new, env_exists", [
    ("destroying_environment", True),  # The environment is being destroyed or the worker terminated
    ("idle", False),  # The cleanup is completed
    ("creating_environment", False),  # The new environment is being opened
])
# fmt: on
def test_worker_unexpected_shutdown_interrupted(state_new, env_exists):
    """
    Processing of unexpected shutdown of the environment: the environment is destroyed or the worker
    process terminates while RE Manager is waiting for the worker to switch to 'closing' state.
    The pending operation is cancelled and the task exits without confirming the exit of the worker
    and without changing the state of RE Manager, which is managed by the code that handles the loss
    of the environment.
    """
    from bluesky_queueserver.manager.manager import MState

    def before_closing():
        manager._manager_state = MState(state_new)
        manager._environment_exists = env_exists
        manager._fut_manager_task_completed.set_result(False)

    async def run_test():
        nonlocal manager
        manager = _create_shutdown_stub(state="paused", item_running=True)
        await _run_unexpected_shutdown(manager, before_closing=before_closing)

    manager = None
    asyncio.run(run_test())

    success, err_msg = manager.task_result
    assert success is False
    assert "interrupted" in err_msg
    assert manager.steps == []
    assert manager._manager_state == MState(state_new)
    assert manager._plan_queue.item_stopped_params is None
    assert manager._re_pause_pending is True


# fmt: off
@pytest.mark.parametrize("state, report_in_state, handler_called, report_available", [
    ("paused", True, True, True),
    ("paused", False, True, False),
    ("executing_queue", True, True, True),
    ("executing_task", True, True, False),
    ("idle", False, True, False),
    ("closing_environment", False, False, None),
    ("creating_environment", False, False, None),
])
# fmt: on
@pytest.mark.parametrize("env_state", ["idle", "closing"])
def test_periodic_worker_state_request_unexpected_shutdown(
    fast_sleep, state, report_in_state, handler_called, report_available, env_state
):
    """
    ``_periodic_worker_state_request``: the worker reports that the environment was shut down
    without request from RE Manager. Processing of the shutdown is started (once), unless RE Manager
    is opening or closing the environment: the state is managed by the tasks that open or close
    the environment. The exit of the worker is never confirmed by the polling loop: the worker is
    not ready to exit until it switches to 'closing' state (the worker is executing exit handlers).
    The pending operation is completed once the worker is in 'closing' state. The plan report
    is processed only if the report is available and a plan is expected to be running.
    """
    from bluesky_queueserver.manager.manager import MState

    ws = {
        "re_state": "idle",
        "plans_and_devices_list_updated": False,
        "completed_tasks_available": False,
        "unexpected_shutdown": True,
        "re_report_available": report_in_state,
        "ip_kernel_captured": False,
        "environment_state": env_state,
    }

    class _Manager:
        _is_worker_expected = RunEngineManager._is_worker_expected
        _use_ipython_kernel = True
        _worker_state_info = None

        def __init__(self):
            self._manager_state = MState(state)
            self._environment_exists = state != "creating_environment"
            self._loop = asyncio.get_running_loop()
            self._exec_loop_deactivated_event = asyncio.Event()
            self._fut_manager_task_completed = self._loop.create_future()
            self.handler_params = []
            self.n_confirm = 0
            self.n_requests = 0

        def _status_update(self):
            pass

        async def _worker_request_state(self):
            self.n_requests += 1
            return ws, ""

        def _handle_worker_unexpected_shutdown(self, *, report_available=False):
            self.handler_params.append(report_available)
            self._manager_state = MState.CLOSING_ENVIRONMENT
            self._fut_manager_task_completed = self._loop.create_future()

        async def _confirm_re_worker_exit(self):
            self.n_confirm += 1
            return True, ""

    async def run_test():
        manager = _Manager()
        task = asyncio.create_task(RunEngineManager._periodic_worker_state_request(manager))
        try:
            for _ in range(1000):
                await asyncio.sleep(0)
                if manager.n_requests >= 5:
                    break
            assert not task.done()
        finally:
            task.cancel()
        return manager

    manager = asyncio.run(run_test())

    assert manager.n_requests >= 5
    assert manager.n_confirm == 0
    assert manager.handler_params == ([report_available] if handler_called else [])

    fut = manager._fut_manager_task_completed
    if state == "creating_environment":
        # The environment failed to open: the task that is opening the environment confirms the exit.
        if env_state == "closing":
            assert fut.result() is False
    elif env_state == "closing":
        assert fut.result() is True
    else:
        assert not fut.done()


@pytest.mark.parametrize("state", ["paused", "idle", "closing_environment"])
@pytest.mark.parametrize("reply_delayed", [False, True])
def test_periodic_worker_state_request_destroy_during_request(fast_sleep, state, reply_delayed):
    """
    ``_periodic_worker_state_request``: the request to destroy the environment is accepted while
    the loop is waiting for the state of the worker and the worker reports that the environment
    was shut down without request from RE Manager (the response was sent before the process was
    killed). The response is discarded: processing of the shutdown is not started and RE Manager
    remains in 'destroying_environment' state until the environment is destroyed. The response
    is received before (``reply_delayed=False``) or after (``reply_delayed=True``) the task that
    destroys the environment is started.
    """
    from bluesky_queueserver.manager.manager import MState

    ws = {
        "re_state": "idle",
        "plans_and_devices_list_updated": False,
        "completed_tasks_available": False,
        "unexpected_shutdown": True,
        "re_report_available": False,
        "ip_kernel_captured": False,
        "environment_state": "closing",
    }

    class _PlanQueue:
        def __init__(self):
            self.item_running = state == "paused"
            self.item_stopped_msgs = []

        def get_running_item_info(self):
            return {"item_uid": "item-uid-1"} if self.item_running else {}

        async def set_processed_item_as_stopped(self, *, err_msg, **kwargs):
            if self.item_running:
                self.item_stopped_msgs.append(err_msg)
                self.item_running = False

    class _TaskResults:
        async def clear_running_tasks(self):
            pass

    class _Manager:
        _is_worker_expected = RunEngineManager._is_worker_expected
        _kill_re_worker = RunEngineManager._kill_re_worker
        _kill_re_worker_task = RunEngineManager._kill_re_worker_task
        _kill_re_worker_and_wait = RunEngineManager._kill_re_worker_and_wait
        _use_ipython_kernel = True

        def __init__(self):
            self._loop = asyncio.get_running_loop()
            self._manager_state = MState(state)
            self._environment_exists = True
            self._environment_generation = 0
            self._worker_state_info = None
            self._re_run_snapshot = {"item_uid": None, "run_list": []}
            self._re_run_list_uid = "run-list-uid-1"
            self._running_task_uid = None
            self._re_pause_pending = False
            self._fut_manager_task_completed = self._loop.create_future()
            self._exec_loop_deactivated_event = asyncio.Event()
            self._exec_loop_deactivated_event.set()
            self._plan_queue = _PlanQueue()
            self._task_results = _TaskResults()

            self.destroy_response = None
            self.worker_killed = False
            # The worker process is killed by Watchdog once the event is set
            self.kill_worker_event = asyncio.Event()
            self.n_requests = 0
            self.n_shutdown_handler = 0
            self.n_env_lost = 0
            self.kill_task = None

        def _status_update(self):
            pass

        async def _execute_background_task(self, bckg_fut):
            self.kill_task = asyncio.ensure_future(bckg_fut)
            await self.kill_task

        async def _worker_request_state(self):
            self.n_requests += 1
            if self.worker_killed:
                return None, "Timeout occurred while processing the request"
            if self.destroy_response is None:
                # The request to destroy the environment is processed while waiting for the response
                self.destroy_response = await self._kill_re_worker()
                if reply_delayed:
                    for _ in range(10):
                        await asyncio.sleep(0)
                    assert self.kill_task is not None
            return ws, ""

        def _handle_worker_unexpected_shutdown(self, *, report_available=False):
            self.n_shutdown_handler += 1
            self._manager_state = MState.CLOSING_ENVIRONMENT
            self._fut_manager_task_completed = self._loop.create_future()

        async def _worker_environment_lost(self, **kwargs):
            self.n_env_lost += 1
            await RunEngineManager._worker_environment_lost(self, **kwargs)

        async def _watchdog_kill_re_worker(self):
            await self.kill_worker_event.wait()
            self.worker_killed = True
            return True

        async def _watchdog_is_worker_alive(self):
            return not self.worker_killed

        async def _autostart_disable(self):
            return True, ""

        async def _queue_stop_deactivate(self):
            return True, ""

    async def run_test():
        manager = _Manager()
        task = asyncio.create_task(RunEngineManager._periodic_worker_state_request(manager))
        try:
            for _ in range(100):
                await asyncio.sleep(0)
            assert not task.done()

            # The environment is being destroyed (the worker process is not killed yet)
            assert manager.destroy_response == (True, "")
            assert manager.n_shutdown_handler == 0
            assert manager._manager_state == MState.DESTROYING_ENVIRONMENT
            assert manager._worker_state_info is None
            assert manager.n_requests == 1

            manager.kill_worker_event.set()
            await asyncio.wait([manager.kill_task], timeout=5)
            assert manager.kill_task.done()
            for _ in range(100):
                await asyncio.sleep(0)
            assert not task.done()
        finally:
            task.cancel()
        return manager

    manager = asyncio.run(run_test())

    assert manager.kill_task.result() == (True, "")
    assert manager.n_shutdown_handler == 0
    assert manager.n_env_lost == 1
    assert manager._manager_state == MState.IDLE
    assert manager._environment_exists is False
    assert manager.n_requests == 1
    expected_msgs = ["RE Worker environment was destroyed"] if state == "paused" else []
    assert manager._plan_queue.item_stopped_msgs == expected_msgs


@pytest.mark.parametrize("env_state", ["idle", "closing"])
def test_periodic_worker_state_request_creating_environment_repeated(fast_sleep, monkeypatch, env_state):
    """
    ``_periodic_worker_state_request``: the worker is polled repeatedly while RE Manager remains
    in 'creating_environment' state after the pending operation is completed (e.g. the task that
    is opening the environment is waiting for the worker to confirm the exit after the failure to
    load startup code). The completed operation must not be completed again (no exceptions).
    """
    from bluesky_queueserver.manager import manager as manager_module
    from bluesky_queueserver.manager.manager import MState

    errors = []
    monkeypatch.setattr(manager_module.logger, "exception", lambda *args, **kwargs: errors.append(args))

    class _Manager:
        _is_worker_expected = RunEngineManager._is_worker_expected
        _use_ipython_kernel = False
        _worker_state_info = None

        def __init__(self):
            self._manager_state = MState.CREATING_ENVIRONMENT
            self._environment_exists = False
            self._loop = asyncio.get_running_loop()
            self._exec_loop_deactivated_event = asyncio.Event()
            self._exec_loop_deactivated_event.set()
            self._fut_manager_task_completed = self._loop.create_future()
            self.n_requests = 0

        def _status_update(self):
            pass

        async def _worker_request_state(self):
            self.n_requests += 1
            ws = {
                "re_state": "idle",
                "plans_and_devices_list_updated": False,
                "completed_tasks_available": False,
                "unexpected_shutdown": env_state == "closing",
                "re_report_available": False,
                "ip_kernel_captured": False,
                "environment_state": env_state,
            }
            return ws, ""

    async def run_test():
        manager = _Manager()
        task = asyncio.create_task(RunEngineManager._periodic_worker_state_request(manager))
        try:
            for _ in range(1000):
                await asyncio.sleep(0)
                if manager.n_requests >= 5:
                    break
            assert not task.done()
        finally:
            task.cancel()
        return manager

    manager = asyncio.run(run_test())

    assert manager.n_requests >= 5
    assert manager._fut_manager_task_completed.result() is (env_state == "idle")
    assert errors == []
