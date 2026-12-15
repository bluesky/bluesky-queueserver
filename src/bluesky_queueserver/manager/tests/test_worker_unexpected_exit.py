import asyncio
import os
import subprocess
import time as ttime

import pytest

from bluesky_queueserver.manager.comms import CommTimeoutError
from bluesky_queueserver.manager.manager import RunEngineManager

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
    environment is closed and the environment can be opened again.
    """
    _open_environment()

    resp, _ = zmq_request("script_upload", params={"script": _script_kill_worker, "run_in_background": True})
    assert resp["success"] is True, f"resp={resp}"

    assert wait_for_condition(time=timeout_detect, condition=condition_environment_closed)
    status = get_manager_status()
    assert status["worker_environment_state"] == "closed"
    assert status["re_state"] is None
    assert status["items_in_history"] == 0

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
    assert result["msg"] == err_msg_terminated
    assert len(result["run_uids"]) == 1
    assert len(result["scan_ids"]) == 1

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
    assert err_msg_terminated in output
    assert marker in output


@pytest.mark.parametrize(
    "response, expected",
    [
        ({"worker_alive": True}, True),
        ({"worker_alive": False}, False),
        (CommTimeoutError("timeout"), None),
    ],
)
def test_watchdog_is_worker_alive(response, expected):
    """
    ``_watchdog_is_worker_alive`` reports unknown state (``None``) if Watchdog does not respond,
    so that the worker is never considered dead because of a communication timeout.
    """

    class _Comm:
        async def send_msg(self, method, *args, **kwargs):
            assert method == "is_worker_alive"
            if isinstance(response, Exception):
                raise response
            return response

    class _Manager:
        _comm_to_watchdog = _Comm()

    result = asyncio.run(RunEngineManager._watchdog_is_worker_alive(_Manager()))
    assert result is expected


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

    responses = [RuntimeError("Unexpected error"), False]

    class _Manager:
        _environment_exists = True
        _manager_state = MState.EXECUTING_QUEUE

        def __init__(self):
            self.handler_called = asyncio.Event()

        async def _worker_request_state(self):
            return None, "Timeout occurred while processing the request"

        async def _watchdog_is_worker_alive(self):
            response = responses.pop(0)
            if isinstance(response, Exception):
                raise response
            return response

        async def _handle_worker_unexpected_exit(self):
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

    asyncio.run(run_test())
    assert responses == []
