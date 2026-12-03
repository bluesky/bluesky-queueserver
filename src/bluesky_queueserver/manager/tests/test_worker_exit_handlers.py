import os
import time as ttime

import pytest

from .common import (  # noqa: F401
    _user,
    _user_group,
    append_code_to_last_startup_file,
    condition_environment_closed,
    condition_environment_created,
    condition_queue_processing_finished,
    copy_default_profile_collection,
    get_manager_status,
    re_manager_cmd,
    wait_for_condition,
    zmq_request,
)

timeout_env_open = 10


def _open_environment():
    resp, _ = zmq_request("environment_open")
    assert resp["success"] is True, f"resp={resp}"
    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)


def _close_environment():
    resp, _ = zmq_request("environment_close")
    assert resp["success"] is True, f"resp={resp}"
    assert wait_for_condition(time=30, condition=condition_environment_closed)


def _destroy_environment():
    resp, _ = zmq_request("environment_destroy")
    assert resp["success"] is True, f"resp={resp}"
    assert wait_for_condition(time=10, condition=condition_environment_closed)


def test_worker_exit_handlers_01(tmp_path, re_manager_cmd):  # noqa: F811
    """
    ``atexit`` handlers registered by startup code are executed exactly once when the environment
    is closed. Handlers inherited from the parent (watchdog) process are not executed in the worker
    process (RE Manager remains functional after the environment is closed).
    """
    marker_path = os.path.join(tmp_path, "marker.txt")
    code = f"""
import atexit
import time

def _exit_handler():
    time.sleep(1)
    with open({marker_path!r}, "a") as f:
        f.write("called\\n")

atexit.register(_exit_handler)
"""
    pc_path = copy_default_profile_collection(tmp_path)
    append_code_to_last_startup_file(pc_path, code)
    re_manager_cmd(["--startup-dir", pc_path])

    for n in (1, 2):
        _open_environment()
        _close_environment()

        with open(marker_path) as f:
            assert f.read().splitlines() == ["called"] * n

        status = get_manager_status()
        assert status["manager_state"] == "idle"
        assert status["worker_environment_state"] == "closed"


def test_worker_exit_handlers_02(tmp_path, re_manager_cmd):  # noqa: F811
    """
    Documents buffered by ``BufferingWrapper`` are delivered to the wrapped callback before
    the environment is closed.
    """
    pytest.importorskip("bluesky.callbacks.buffer")

    docs_path = os.path.join(tmp_path, "docs.txt")
    code = f"""
import time
from bluesky.callbacks.buffer import BufferingWrapper

# Emulates slow TiledWriter
def _slow_callback(name, doc):
    time.sleep(0.2)
    with open({docs_path!r}, "a") as f:
        f.write(name + "\\n")

RE.subscribe(BufferingWrapper(_slow_callback))
"""
    pc_path = copy_default_profile_collection(tmp_path)
    append_code_to_last_startup_file(pc_path, code)
    re_manager_cmd(["--startup-dir", pc_path])

    _open_environment()

    plan = {"name": "count", "args": [["det1"]], "kwargs": {"num": 10}, "item_type": "plan"}
    resp1, _ = zmq_request("queue_item_add", {"item": plan, "user": _user, "user_group": _user_group})
    assert resp1["success"] is True, f"resp={resp1}"
    resp2, _ = zmq_request("queue_start")
    assert resp2["success"] is True, f"resp={resp2}"
    assert wait_for_condition(time=20, condition=condition_queue_processing_finished)

    # Close the environment immediately: most documents are still in the buffer
    _close_environment()

    with open(docs_path) as f:
        doc_names = f.read().splitlines()
    assert doc_names == ["start", "descriptor"] + ["event"] * 10 + ["stop"]


def test_worker_exit_handlers_03(tmp_path, re_manager_cmd):  # noqa: F811
    """
    A hanging ``atexit`` handler blocks closing of the environment. The environment can still
    be destroyed and RE Manager remains functional.
    """
    code = """
import atexit
import time

atexit.register(lambda: time.sleep(1000))
"""
    pc_path = copy_default_profile_collection(tmp_path)
    append_code_to_last_startup_file(pc_path, code)
    re_manager_cmd(["--startup-dir", pc_path])

    _open_environment()

    resp1, _ = zmq_request("environment_close")
    assert resp1["success"] is True, f"resp={resp1}"

    # Closing is blocked by the hanging handler
    ttime.sleep(5)
    status = get_manager_status()
    assert status["manager_state"] == "closing_environment"
    assert status["worker_environment_exists"] is True

    _destroy_environment()
    status = get_manager_status()
    assert status["manager_state"] == "idle"

    # Make sure that the environment can be opened again
    _open_environment()

    # The environment must not be affected by the previous 'environment_destroy' request,
    #   which takes up to 10 s to complete if the worker process does not exit.
    ttime.sleep(11)
    status = get_manager_status()
    assert status["worker_environment_exists"] is True
    assert status["manager_state"] == "idle"

    _destroy_environment()
