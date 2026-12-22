import asyncio
import copy
import getpass
import os
import pprint
import re
import subprocess

import pytest
import yaml

from bluesky_queueserver import gen_list_of_plans_and_devices
from bluesky_queueserver.manager.config import default_existing_pd_fln, default_user_group_pd_fln

from .common import (
    _test_sqlite_path,
    _test_storage_name_prefix,
    _user,
    _user_group,
    append_code_to_last_startup_file,
    clear_redis_pool,
    condition_environment_closed,
    condition_environment_created,
    condition_manager_idle,
    condition_manager_paused,
    condition_queue_processing_finished,
    condition_worker_executing_plan,
    copy_default_profile_collection,
    create_test_plan_queue,
    get_manager_status,
    re_manager_cmd,  # noqa: F401
    set_qserver_zmq_address,
    set_qserver_zmq_encoding,
    set_qserver_zmq_public_key,
    use_ipykernel_for_tests,
    use_storage_backend_for_tests,
    use_zmq_encoding_for_tests,
    wait_for_condition,
    wait_for_task_result,
    zmq_request,
)

# Plans used in most of the tests: '_plan1' and '_plan2' are quickly executed '_plan3' runs for 5 seconds.
_plan1 = {"name": "count", "args": [["det1", "det2"]], "item_type": "plan"}
_plan2 = {"name": "scan", "args": [["det1", "det2"], "motor", -1, 1, 10], "item_type": "plan"}
_plan3 = {"name": "count", "args": [["det1", "det2"]], "kwargs": {"num": 5, "delay": 1}, "item_type": "plan"}
_instruction_stop = {"name": "queue_stop", "item_type": "instruction"}


timeout_env_open = 10


# fmt: off
@pytest.mark.parametrize("option", ["--verbose", "--quiet", "--silent"])
# fmt: on
def test_start_re_manager_logging_1(re_manager_cmd, option):  # noqa: F811
    """
    Test if RE Manager is correctly started with parameters that define logging verbosity.
    The test also creates the worker environment to make sure that the program does not crash
    when worker process is created.

    This is a smoke test: it does not verify that logging works.
    """
    re_manager_cmd([option])

    resp1, _ = zmq_request("environment_open")
    assert resp1["success"] is True
    assert resp1["msg"] == ""

    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)

    # Attemtp to communicate with RE Manager
    resp2, _ = zmq_request("status")
    assert resp2["items_in_queue"] == 0
    assert resp2["items_in_history"] == 0

    resp3, _ = zmq_request("environment_close")
    assert resp3["success"] is True
    assert resp3["msg"] == ""

    assert wait_for_condition(time=3, condition=condition_environment_closed)


# fmt: off
@pytest.mark.parametrize("console_print, console_zmq", [
    (None, None),
    (True, True),
    (True, False),
    (False, True),
    (False, False),
])
# fmt: on
def test_start_re_manager_console_output_1(tmp_path, re_manager_cmd, console_print, console_zmq):  # noqa: F811
    """
    Test for printing and publishing the console output (--console-output and --zmq-publish).
    """
    # The message is logged by a logger that is not a 'bluesky_queueserver' logger and is
    #   printed by the handler of the root logger in the worker process.
    marker_root_logger = "MESSAGE_PRINTED_BY_THE_ROOT_LOGGER_HANDLER"
    pc_path = copy_default_profile_collection(tmp_path)
    code = f"""
import logging
logging.getLogger("some_external_module").warning({marker_root_logger!r})
"""
    append_code_to_last_startup_file(pc_path, code)

    params = ["--startup-dir", pc_path]
    if console_print is True:
        params.extend(["--console-output", "ON"])
    elif console_print is False:
        params.extend(["--console-output", "OFF"])
    if console_zmq is True:
        params.extend(["--zmq-publish-console", "ON"])
    elif console_zmq is False:
        params.extend(["--zmq-publish-console", "OFF"])

    # Default values (if parameters are not specified)
    if console_print is None:
        console_print = True
    if console_zmq is None:
        console_zmq = False

    # Start monitor (captures messages published to 0MQ)
    encoding = use_zmq_encoding_for_tests()
    params_mon = [f"--zmq-encoding={encoding}"] if encoding != "json" else []
    p_monitor = subprocess.Popen(
        ["qserver-console-monitor", *params_mon],
        universal_newlines=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    re_manager = re_manager_cmd(params, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    resp1, _ = zmq_request("environment_open")
    assert resp1["success"] is True
    assert resp1["msg"] == ""

    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)

    resp2, _ = zmq_request("queue_item_add", {"item": _plan1, "user": _user, "user_group": _user_group})
    assert resp2["success"] is True

    resp3, _ = zmq_request("queue_start")
    assert resp3["success"] is True

    assert wait_for_condition(time=10, condition=condition_queue_processing_finished)

    resp3, _ = zmq_request("environment_close")
    assert resp3["success"] is True
    assert resp3["msg"] == ""

    assert wait_for_condition(time=3, condition=condition_environment_closed)

    p = re_manager._p
    re_manager.stop_manager()
    re_manager_stdout, re_manager_stderr = p.communicate()

    p_monitor.terminate()
    streamed_stdout, streamed_stderr = p_monitor.communicate()

    def check_output_contents(collected_stdout):
        assert collected_stdout != ""
        # Verify that output from all sources is present in the output
        # Logging from manager
        assert "bluesky_queueserver.manager.manager manager:" in collected_stdout
        assert "bluesky_queueserver.manager.profile_ops profile_ops:" in collected_stdout
        # Logging from Worker
        assert "bluesky_queueserver.manager.worker worker:" in collected_stdout
        assert "RE Environment is ready" in collected_stdout
        # The last message printed by the worker process before it exits
        assert "Run Engine environment was closed successfully" in collected_stdout
        # The last message printed by the main process before it exits
        assert collected_stdout.strip().splitlines()[-1].endswith("RE Watchdog is stopped")
        # Logging by the root logger handler in the worker
        assert marker_root_logger in collected_stdout
        # Printing from live table
        assert "generator count" in collected_stdout
        assert "Run was closed:" in collected_stdout

    # The following error is added when tests are executed in WSL environment
    wsl_err = "QStandardPaths: wrong permissions on runtime directory"
    assert re_manager_stderr == "" or wsl_err in re_manager_stderr, re_manager_stderr
    assert "bluesky_queueserver.manager.output_streaming" in streamed_stderr

    if console_print:
        check_output_contents(re_manager_stdout)
    else:
        assert re_manager_stdout == ""

    if console_zmq:
        check_output_contents(streamed_stdout)
    else:
        assert streamed_stdout == ""


# fmt: off
@pytest.mark.parametrize("test_mode", ["none", "parameter", "env_var", "both_success", "both_fail"])
# fmt: on
def test_start_re_manager_console_output_2(monkeypatch, re_manager_cmd, test_mode):  # noqa: F811
    """
    Check that the parameter ``--zmq-info-addr`` the and environment variable
    ``QSERVER_ZMQ_INFO_ADDRESS_FOR_SERVER` are properly handled by ``start-re-manager``.
    """
    address_info_server = "tcp://*:60621"
    address_info_server_incorrect = "tcp://*:60622"
    address_info_client = "tcp://localhost:60621"

    params_server = ["--zmq-publish-console=ON"]
    if test_mode == "none":
        # Use default address, communication fails
        success = False
    elif test_mode == "parameter":
        # Pass the address as a parameter
        success = True
        params_server.append(f"--zmq-info-addr={address_info_server}")
    elif test_mode == "env_var":
        # Pass the address as an environment variable
        success = True
        monkeypatch.setenv("QSERVER_ZMQ_INFO_ADDRESS_FOR_SERVER", address_info_server)
    elif test_mode == "both_success":
        # Pass the correct address as a parameter and incorrect as environment variable (ignored)
        success = True
        params_server.append(f"--zmq-info-addr={address_info_server}")
        monkeypatch.setenv("QSERVER_ZMQ_INFO_ADDRESS_FOR_SERVER", address_info_server_incorrect)
    elif test_mode == "both_fail":
        # Pass incorrect address as an environment variable (ignored) and correct address as a parameter
        success = False
        params_server.append(f"--zmq-info-addr={address_info_server_incorrect}")
        monkeypatch.setenv("QSERVER_ZMQ_INFO_ADDRESS_FOR_SERVER", address_info_server)
    else:
        raise RuntimeError(f"Unrecognized test mode '{test_mode}'")

    re_manager_cmd(params_server)

    # Start monitor (captures messages published to 0MQ)
    params_mon = [f"--zmq-info-addr={address_info_client}"]
    if use_zmq_encoding_for_tests() != "json":
        params_mon.append(f"--zmq-encoding={use_zmq_encoding_for_tests()}")
    p_monitor = subprocess.Popen(
        ["qserver-console-monitor", *params_mon],
        universal_newlines=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    zmq_request("environment_open")
    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)
    zmq_request("environment_close")
    assert wait_for_condition(time=3, condition=condition_environment_closed)

    p_monitor.terminate()
    streamed_stdout, streamed_stderr = p_monitor.communicate()

    if success:
        assert streamed_stdout != ""
        assert "RE Environment is ready" in streamed_stdout
    else:
        assert streamed_stdout == ""
        assert "RE Environment is ready" not in streamed_stdout


# fmt: off
@pytest.mark.parametrize("option", ["unchanged", "add_plan", "add_device", "add_plan_device"])
@pytest.mark.parametrize("update_existing_plans_devices", ["NEVER", "ENVIRONMENT_OPEN", "ALWAYS"])
# fmt: on
def test_cli_update_existing_plans_devices_01(
    re_manager_cmd, tmp_path, update_existing_plans_devices, option  # noqa: F811
):
    """
    Testing the modes defined by ``--update-existing-plans-devices`` parameter: create a copy of
    profile collection, generate the list of existing plans and devices from startup files, add
    a plan and/or a device to startup files, start RE Manager, open and close the environment
    (it is expected to generate the updated lists of existing plans and devices and possibly
    save them to disk), verify that the new plan and/or device is in the lists of allowed plans
    and devices, reload permissions and existing plans and devices from disk and verify that
    the new plan and/or devices is in the list of allowed plans (in case the new list of existing
    devices is saved to file).
    """
    # Copy the default profile collection and generate the list of existing devices
    pc_path = copy_default_profile_collection(tmp_path, copy_yaml=True)
    gen_list_of_plans_and_devices(
        startup_dir=pc_path, file_dir=pc_path, file_name="existing_plans_and_devices.yaml", overwrite=True
    )

    # Start the manager
    params = ["--startup-dir", pc_path, "--update-existing-plans-devices", update_existing_plans_devices]
    re_manager_cmd(params)

    resp1, _ = zmq_request("status")
    devices_allowed_uid1 = resp1["devices_allowed_uid"]
    plans_allowed_uid1 = resp1["plans_allowed_uid"]

    # Add a plan ('count50') and a device ('det50') if needed
    with open(os.path.join(pc_path, "zz.py"), "w") as f:
        f.writelines("print(f'Loading file {__file__!r}')\n")
        if option in ("add_device", "add_plan_device"):
            f.writelines("det50 = det\n")
        if option in ("add_plan", "add_plan_device"):
            f.writelines("count50 = count\n")

    resp2, _ = zmq_request("environment_open")
    assert resp2["success"] is True
    assert resp2["msg"] == ""

    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)

    resp3, _ = zmq_request("environment_close")
    assert resp3["success"] is True
    assert resp3["msg"] == ""

    assert wait_for_condition(time=3, condition=condition_environment_closed)

    resp4, _ = zmq_request("status")
    devices_allowed_uid2 = resp4["devices_allowed_uid"]
    plans_allowed_uid2 = resp4["plans_allowed_uid"]

    def verify_allowed_lists(*, new_plan_added, new_device_added):
        resp5a, _ = zmq_request("plans_allowed", params={"user_group": _user_group})
        assert resp5a["success"] is True, f"resp={resp5a}"
        plans_allowed = resp5a["plans_allowed"]
        resp5b, _ = zmq_request("devices_allowed", params={"user_group": _user_group})
        assert resp5b["success"] is True, f"resp={resp5b}"
        devices_allowed = resp5b["devices_allowed"]

        if new_device_added:
            assert "det50" in devices_allowed
        else:
            assert "det50" not in devices_allowed
        if new_plan_added:
            assert "count50" in plans_allowed
        else:
            assert "count50" not in plans_allowed

    new_plan_added = option in ("add_plan", "add_plan_device")
    new_device_added = option in ("add_device", "add_plan_device")

    verify_allowed_lists(new_plan_added=new_plan_added, new_device_added=new_device_added)

    if new_device_added:
        assert devices_allowed_uid2 != devices_allowed_uid1
    else:
        assert devices_allowed_uid2 == devices_allowed_uid1
    if new_plan_added:
        assert plans_allowed_uid2 != plans_allowed_uid1
    else:
        assert plans_allowed_uid2 == plans_allowed_uid1

    # Reload the list of existing plans and devices from disk and make sure the new device/plan
    #   is loaded/not loaded depending on the update mode.
    resp6, _ = zmq_request("permissions_reload", params={"restore_plans_devices": True})
    assert resp6["success"] is True

    new_plan_added = new_plan_added and update_existing_plans_devices != "NEVER"
    new_device_added = new_device_added and update_existing_plans_devices != "NEVER"

    verify_allowed_lists(new_plan_added=new_plan_added, new_device_added=new_device_added)


_permissions_dict_not_allow_count = {
    "user_groups": {
        "root": {"allowed_plans": [None], "allowed_devices": [None]},
        "primary": {"allowed_plans": [None], "forbidden_plans": [":^count$"], "allowed_devices": [None]},
    }
}


# fmt: off
@pytest.mark.parametrize("sim_corrupt_redis_key", [False, True])
@pytest.mark.parametrize("user_group_permissions_reload", ["NEVER", "ON_REQUEST", "ON_STARTUP"])
# fmt: on
def test_cli_user_group_permissions_reload_01(
    re_manager_cmd, user_group_permissions_reload, sim_corrupt_redis_key  # noqa: F811
):
    """
    Tests for parameter ``--user-group-permissions-reload``: start manager, set permissions that
    are different from default (on disk), stop the manager and start it again (without removing
    Redis keys), check if correct permissions are loaded at startup, try to reload permissions
    using ``permissions_reload`` API and check if correct permissions are loaded.

    In addition, the case when Redis does not contain valid permissions is simulated.
    Permissions should be loaded from disk with any value of the parameter.
    """
    re = re_manager_cmd()

    resp1, _ = zmq_request("permissions_set", params={"user_group_permissions": _permissions_dict_not_allow_count})
    assert resp1["success"] is True, pprint.pformat(resp1)
    assert resp1["msg"] == ""

    # Stop the manager
    re.stop_manager(cleanup=False)

    # Simulate corrupt or missing redis key (should be treated the same).
    if sim_corrupt_redis_key:
        clear_redis_pool()

    # Start the manager again
    params = ["--user-group-permissions-reload", user_group_permissions_reload]
    re.start_manager(params=params, cleanup=False)
    wait_for_condition(time=10, condition=condition_manager_idle)

    resp2, _ = zmq_request("permissions_get")
    assert resp2["success"] is True
    user_group_permissions = resp2["user_group_permissions"]

    if (user_group_permissions_reload == "ON_STARTUP") or sim_corrupt_redis_key:
        assert user_group_permissions != _permissions_dict_not_allow_count
    else:
        assert user_group_permissions == _permissions_dict_not_allow_count

    # This should have no effect on the results of the test, but let's still check if it works.
    if sim_corrupt_redis_key:
        clear_redis_pool()

    # Attempt to reload permissions (from disk)
    resp3, _ = zmq_request("permissions_reload")

    if user_group_permissions_reload == "NEVER":
        assert resp3["success"] is False
        assert "RE Manager was started with option user_group_permissions_reload='NEVER'" in resp3["msg"]
    else:
        assert resp3["success"] is True

    resp4, _ = zmq_request("permissions_get")
    assert resp4["success"] is True
    user_group_permissions = resp4["user_group_permissions"]

    if (user_group_permissions_reload != "NEVER") or sim_corrupt_redis_key:
        assert user_group_permissions != _permissions_dict_not_allow_count
    else:
        assert user_group_permissions == _permissions_dict_not_allow_count


# fmt: off
@pytest.mark.parametrize("test_mode", ["none", "parameter", "env_var", "both_success", "both_fail"])
# fmt: on
def test_cli_parameters_zmq_server_address_1(monkeypatch, re_manager_cmd, test_mode):  # noqa: F811
    """
    Check that passing server address as a parameter and environment variable works as
    expected.
    """
    address_server = "tcp://*:60621"
    address_server_incorrect = "tcp://*:60620"
    address_client = "tcp://localhost:60621"

    params_server = []
    if test_mode == "none":
        # Use default address, communication fails
        success = False
    elif test_mode == "parameter":
        # Pass the address as a parameter
        success = True
        params_server.append(f"--zmq-control-addr={address_server}")
        set_qserver_zmq_address(monkeypatch, zmq_server_address=address_server.replace("*", "localhost"))
    elif test_mode == "env_var":
        # Pass the address as an environment variable
        success = True
        monkeypatch.setenv("QSERVER_ZMQ_CONTROL_ADDRESS_FOR_SERVER", address_server)
        set_qserver_zmq_address(monkeypatch, zmq_server_address=address_server.replace("*", "localhost"))
    elif test_mode == "both_success":
        # Pass the correct address as a parameter and incorrect as environment variable (ignored)
        success = True
        params_server.append(f"--zmq-control-addr={address_server}")
        monkeypatch.setenv("QSERVER_ZMQ_CONTROL_ADDRESS_FOR_SERVER", address_server_incorrect)
        set_qserver_zmq_address(monkeypatch, zmq_server_address=address_server.replace("*", "localhost"))
    elif test_mode == "both_fail":
        # Pass incorrect address as an environment variable (ignored) and correct address as a parameter
        success = False
        params_server.append(f"--zmq-control-addr={address_server_incorrect}")
        monkeypatch.setenv("QSERVER_ZMQ_CONTROL_ADDRESS_FOR_SERVER", address_server)
        set_qserver_zmq_address(monkeypatch, zmq_server_address=address_server_incorrect.replace("*", "localhost"))
    else:
        raise RuntimeError(f"Unrecognized test mode '{test_mode}'")

    re_manager_cmd(params_server)

    status, msg = zmq_request("status", zmq_server_address=address_client)
    if success:
        assert msg == "", (status, msg)
        assert status["manager_state"] == "idle", (status, msg)
    else:
        assert msg != "", (status, msg)
        assert status is None, (status, msg)


def _get_expected_storage_settings():
    if use_storage_backend_for_tests() == "sqlite":
        return {"storage_backend": "sqlite", "sqlite_path": _test_sqlite_path}
    return {"storage_backend": "redis", "sqlite_path": None}


def _get_expected_settings_default_1(_1, _2):
    use_ip_kernel = use_ipykernel_for_tests()
    username = getpass.getuser()
    if use_ip_kernel:
        startup_dir = None
        ipython_dir = f"/tmp/qserver_{username}/ipython"
        startup_profile = "collection_sim"
        user_group_permissions_path = f"/tmp/qserver_{username}/ipython/profile_collection_sim/startup"
        existing_plans_and_devices_path = f"/tmp/qserver_{username}/ipython/profile_collection_sim/startup"
    else:
        startup_dir = "/bluesky_queueserver/profile_collection_sim/"
        ipython_dir = None
        startup_profile = None
        user_group_permissions_path = "/bluesky_queueserver/profile_collection_sim"
        existing_plans_and_devices_path = "/bluesky_queueserver/profile_collection_sim"
    user_group_permissions_path += "/" + default_user_group_pd_fln
    existing_plans_and_devices_path += "/" + default_existing_pd_fln

    return {
        "console_logging_level": 10,
        "demo_mode": True,
        "emergency_lock_key": None,
        "enable_queue": True,
        "enable_script_upload": True,
        "existing_plans_and_devices_path": existing_plans_and_devices_path,
        "ignore_invalid_plans": False,
        "ipython_dir": ipython_dir,
        "device_max_depth": 0,
        "use_ipython_kernel": bool(use_ip_kernel),
        "ipython_kernel_ip": "localhost",
        "ipython_matplotlib": None,
        "ipython_connection_dir": None,
        "ipython_connection_file": None,
        "ipython_control_port": None,
        "ipython_hb_port": None,
        "ipython_iopub_port": None,
        "ipython_shell_port": None,
        "ipython_stdin_port": None,
        "permitted_re_metadata_keys": ["/scan_id", "/versions"],
        "print_console_output": True,
        "redis_addr": "localhost",
        "storage_name_prefix": _test_storage_name_prefix,  # We use it for unit tests
        **_get_expected_storage_settings(),
        "startup_dir": startup_dir,
        "startup_module": None,
        "startup_profile": startup_profile,
        "startup_script": None,
        "update_existing_plans_devices": "ENVIRONMENT_OPEN",
        "user_group_permissions_path": user_group_permissions_path,
        "user_group_permissions_reload": "ON_STARTUP",
        "zmq_control_addr": "tcp://*:60615",
        "zmq_encoding": "json",
        "zmq_info_addr": "tcp://*:60625",
        "zmq_private_key": None,
        "zmq_publish_console": False,
        "zmq_publish_info": False,
        "zmq_stream_device_progress": False,
        "zmq_stream_logs": False,
    }


_dir_2 = "test2"


# matching public key: =E0[czQkp!!%0TL1LCJ5X[<wjYD[iV+p[yuaI0an
def _get_config_file_2(file_dir, ip_con_dir):
    s = """
network:
  zmq_control_addr: tcp://*:60617
  zmq_encoding: msgpack
  zmq_private_key: {0}
  zmq_info_addr: tcp://*:60627
  zmq_publish_console: true
  zmq_publish_info: true
  zmq_stream_device_progress: true
  zmq_stream_logs: true
  redis_addr: localhost:6379
storage:
  name_prefix: qs_unit_tests2
worker:
  use_ipython_kernel: {4}
  ipython_kernel_ip: auto
  ipython_matplotlib: qt5
  ipython_connection_dir: {5}
  ipython_connection_file: test_connection_file
  ipython_control_port: 60000
  ipython_hb_port: 60001
  ipython_iopub_port: 60002
  ipython_shell_port: 60003
  ipython_stdin_port: 60004
  permitted_re_metadata_keys:
    - /a/b
    - /c
    - /d/
startup:
  device_max_depth: 2
  ignore_invalid_plans: true
  startup_dir: {1}
  existing_plans_and_devices_path: {2}
  user_group_permissions_path: {3}
operation:
  print_console_output: true
  console_logging_level: VERBOSE
  update_existing_plans_and_devices: ALWAYS
  user_group_permissions_reload: ON_REQUEST
  emergency_lock_key: different_lock_key
  enable_queue: false
  enable_script_upload: false
"""
    use_ip_kernel = "true" if use_ipykernel_for_tests() else "false"
    return s.format(
        "Ue=.po0aQ9.}<Xvrny+f{V04XMc6JZ9ufKf5aeFy", file_dir, file_dir, file_dir, use_ip_kernel, ip_con_dir
    )


def _get_expected_settings_config_2(file_dir, ip_con_dir):
    use_ip_kernel = use_ipykernel_for_tests()
    if use_ip_kernel:
        startup_dir = None
        ipython_dir = os.path.split(os.path.split(file_dir)[0])[0]
        startup_profile = "collection_sim"
        user_group_permissions_path = file_dir
        existing_plans_and_devices_path = file_dir
    else:
        startup_dir = file_dir
        ipython_dir = None
        startup_profile = None
        user_group_permissions_path = file_dir
        existing_plans_and_devices_path = file_dir

    user_group_permissions_path += "/" + default_user_group_pd_fln
    existing_plans_and_devices_path += "/" + default_existing_pd_fln

    return {
        "console_logging_level": 10,
        "demo_mode": False,
        "emergency_lock_key": "different_lock_key",
        "enable_queue": False,
        "enable_script_upload": False,
        "existing_plans_and_devices_path": existing_plans_and_devices_path,
        "ipython_dir": ipython_dir,
        "device_max_depth": 2,
        "ignore_invalid_plans": True,
        "use_ipython_kernel": bool(use_ip_kernel),
        "ipython_kernel_ip": "auto",
        "ipython_matplotlib": "qt5",
        "ipython_connection_dir": ip_con_dir,
        "ipython_connection_file": "test_connection_file",
        "ipython_control_port": 60000,
        "ipython_hb_port": 60001,
        "ipython_iopub_port": 60002,
        "ipython_shell_port": 60003,
        "ipython_stdin_port": 60004,
        "permitted_re_metadata_keys": ["/a/b", "/c", "/d/"],
        "print_console_output": True,
        "redis_addr": "localhost:6379",
        "storage_name_prefix": "qs_unit_tests2",  # Specific for this test
        **_get_expected_storage_settings(),
        "startup_dir": startup_dir,
        "startup_module": None,
        "startup_profile": startup_profile,
        "startup_script": None,
        "update_existing_plans_devices": "ALWAYS",
        "user_group_permissions_path": user_group_permissions_path,
        "user_group_permissions_reload": "ON_REQUEST",
        "zmq_control_addr": "tcp://*:60617",
        "zmq_encoding": "msgpack",
        "zmq_info_addr": "tcp://*:60627",
        "zmq_private_key": "Ue=.po0aQ9.}<Xvrny+f{V04XMc6JZ9ufKf5aeFy",
        "zmq_publish_console": True,
        "zmq_publish_info": True,
        "zmq_stream_device_progress": True,
        "zmq_stream_logs": True,
    }


_dir_3 = "test3"


def _get_cli_params_3(file_dir):
    use_ip_kernel = "ON" if use_ipykernel_for_tests() else "OFF"
    return [
        "--zmq-control-addr=tcp://*:60619",
        "--zmq-encoding=json",
        f"--startup-dir={file_dir}",
        f"--existing-plans-devices={file_dir}",
        "--update-existing-plans-devices=NEVER",
        f"--user-group-permissions={file_dir}",
        "--user-group-permissions-reload=NEVER",
        "--redis-addr=localhost:6379",
        "--storage-name-prefix=qs_unit_tests3",
        "--device-max-depth=5",
        "--ignore-invalid-plans=ON",
        "--enable-queue=ON",
        "--enable-script-upload=ON",
        f"--use-ipython-kernel={use_ip_kernel}",
        "--ipython-kernel-ip=127.0.0.1",
        "--ipython-matplotlib=qt",
        "--ipython-connection-dir=test_connection_dir",
        "--ipython-connection-file=test_connection_file",
        "--ipython-control-port=60100",
        "--ipython-hb-port=60101",
        "--ipython-iopub-port=60102",
        "--ipython-shell-port=60103",
        "--ipython-stdin-port=60104",
        # Using '=' syntax with more than one arg value doesn't work with
        # argparse, so pass them as seperate arguments.
        "--permitted-re-metadata-keys",
        "/a/b",
        "/c",
        "/d/",
        "--zmq-info-addr=tcp://*:60629",
        "--zmq-publish-console=OFF",
        "--zmq-publish-info=OFF",
        "--zmq-stream-device-progress=OFF",
        "--zmq-stream-logs=OFF",
        "--console-output=OFF",
    ]


def _get_expected_settings_params_3(file_dir, _):
    use_ip_kernel = use_ipykernel_for_tests()
    if use_ip_kernel:
        startup_dir = None
        ipython_dir = os.path.split(os.path.split(file_dir)[0])[0]
        startup_profile = "collection_sim"
        user_group_permissions_path = file_dir
        existing_plans_and_devices_path = file_dir
    else:
        startup_dir = file_dir
        ipython_dir = None
        startup_profile = None
        user_group_permissions_path = file_dir
        existing_plans_and_devices_path = file_dir

    user_group_permissions_path += "/" + default_user_group_pd_fln
    existing_plans_and_devices_path += "/" + default_existing_pd_fln

    return {
        "console_logging_level": 10,
        "demo_mode": False,
        "emergency_lock_key": "different_lock_key",
        "enable_queue": True,
        "enable_script_upload": True,
        "existing_plans_and_devices_path": existing_plans_and_devices_path,
        "ipython_dir": ipython_dir,
        "device_max_depth": 5,
        "ignore_invalid_plans": True,
        "use_ipython_kernel": bool(use_ip_kernel),
        "ipython_kernel_ip": "127.0.0.1",
        "ipython_matplotlib": "qt",
        "ipython_connection_dir": "test_connection_dir",
        "ipython_connection_file": "test_connection_file",
        "ipython_control_port": 60100,
        "ipython_hb_port": 60101,
        "ipython_iopub_port": 60102,
        "ipython_shell_port": 60103,
        "ipython_stdin_port": 60104,
        "permitted_re_metadata_keys": ["/a/b", "/c", "/d/"],
        "print_console_output": False,
        "redis_addr": "localhost:6379",
        "storage_name_prefix": "qs_unit_tests3",  # Specific for this test
        **_get_expected_storage_settings(),
        "startup_dir": startup_dir,
        "startup_module": None,
        "startup_profile": startup_profile,
        "startup_script": None,
        "update_existing_plans_devices": "NEVER",
        "user_group_permissions_path": user_group_permissions_path,
        "user_group_permissions_reload": "NEVER",
        "zmq_control_addr": "tcp://*:60619",
        "zmq_encoding": "json",
        "zmq_info_addr": "tcp://*:60629",
        "zmq_private_key": "Ue=.po0aQ9.}<Xvrny+f{V04XMc6JZ9ufKf5aeFy",
        "zmq_publish_console": False,
        "zmq_publish_info": False,
        "zmq_stream_device_progress": False,
        "zmq_stream_logs": False,
    }


def _get_empty_params_1(file_dir):
    return []


# fmt: off
@pytest.mark.parametrize("pass_config, dest_dir, get_cli_params, get_expected_settings, zmq_encoding", [
    # Starting RE Manager using default parameters (--verbose CLI parameter is always set)
    (None, None, _get_empty_params_1, _get_expected_settings_default_1, "json"),
    # Pass config file (use EV to pass the path)
    ("name_as_ev", _dir_2, _get_empty_params_1, _get_expected_settings_config_2, "msgpack"),
    # Pass config file (use --config CLI parameter to pass the path)
    ("name_as_param1", _dir_2, _get_empty_params_1, _get_expected_settings_config_2, "msgpack"),
    # Pass the config file and a set of CLI parameters that override the config parameters
    ("name_as_param2", _dir_3, _get_cli_params_3, _get_expected_settings_params_3, "json"),
])
# fmt: on
def test_manager_with_config_file_01(
    tmpdir,
    monkeypatch,
    re_manager_cmd,  # noqa: F811
    pass_config,
    dest_dir,
    get_cli_params,
    get_expected_settings,
    zmq_encoding,
):
    """
    Basic test for parameter handling functionality. Test if the parameters are successfully
    loaded from config file and if CLI parameters override the parameters from config.
    The test is not comprehensive or well organized, so it does not test the details, but
    it is likely to fail if there are major issues with parameter handling.
    """
    if dest_dir:
        file_dir = copy_default_profile_collection(os.path.join(tmpdir, dest_dir))
    else:
        file_dir = None

    save_settings_path = os.path.join(tmpdir, "current_settings.yaml")
    monkeypatch.setenv("QSERVER_SETTINGS_SAVE_TO_FILE", save_settings_path)

    config_path = os.path.join(tmpdir, "config.yml")
    if pass_config:
        set_qserver_zmq_public_key(monkeypatch, server_public_key="=E0[czQkp!!%0TL1LCJ5X[<wjYD[iV+p[yuaI0an")
        set_qserver_zmq_address(monkeypatch, zmq_server_address="tcp://localhost:60617")
        with open(config_path, "w") as f:
            f.writelines(_get_config_file_2(file_dir, tmpdir))

    cli_params = get_cli_params(file_dir)
    if cli_params:
        set_qserver_zmq_public_key(monkeypatch, server_public_key="=E0[czQkp!!%0TL1LCJ5X[<wjYD[iV+p[yuaI0an")
        set_qserver_zmq_address(monkeypatch, zmq_server_address="tcp://localhost:60619")
    else:
        # 0MQ encoding '0' - the entry is removed, so no value is passed to RE Manager
        cli_params.append("--zmq-encoding=0")

    set_qserver_zmq_encoding(monkeypatch, encoding=zmq_encoding)

    params_server = cli_params

    if pass_config == "name_as_ev":
        monkeypatch.setenv("QSERVER_CONFIG", config_path)
    elif pass_config in ("name_as_param1", "name_as_param2"):
        params_server.append(f"--config={config_path}")
    elif pass_config is not None:
        assert False, f"Unknown option {pass_config!r}"

    set_storage_name_prefix = pass_config not in ("name_as_ev", "name_as_param1")
    re = re_manager_cmd(params_server, set_storage_name_prefix=set_storage_name_prefix)
    if get_cli_params == _get_empty_params_1:
        re.set_used_storage_name_prefix("qs_unit_tests2")

    # Test that the manager started successfully
    state = get_manager_status(encoding=zmq_encoding)
    assert state["manager_state"] == "idle"

    with open(save_settings_path) as f:
        current_settings = yaml.load(f, Loader=yaml.FullLoader)

    # Remove 'startup_dir' from the settings dictionaries and compare them
    #   separately. This is needed because the default startup directory
    #   returned by 'get_default_startup_dir()` is different for the manager
    #   and the testing code when the test is running on CI.
    expected_settings = copy.deepcopy(get_expected_settings(file_dir, tmpdir))

    print("Current_settings:\n" + pprint.pformat(current_settings))  # Useful in case of failure
    print("Expected settings:\n" + pprint.pformat(expected_settings))  # Useful in case of failure

    startup_dir = current_settings.pop("startup_dir")
    suffix = expected_settings.pop("startup_dir")
    if isinstance(suffix, str):
        assert isinstance(startup_dir, str), startup_dir
        assert startup_dir.endswith(suffix), (startup_dir, suffix)
    else:  # Could be None
        assert startup_dir == suffix

    user_group_permissions_path = current_settings.pop("user_group_permissions_path")
    suffix = expected_settings.pop("user_group_permissions_path")
    if isinstance(suffix, str):
        assert isinstance(user_group_permissions_path, str), user_group_permissions_path
        assert user_group_permissions_path.endswith(suffix), (user_group_permissions_path, suffix)
    else:  # Could be None
        assert user_group_permissions_path == suffix

    existing_plans_and_devices_path = current_settings.pop("existing_plans_and_devices_path")
    suffix = expected_settings.pop("existing_plans_and_devices_path")
    if isinstance(suffix, str):
        assert isinstance(existing_plans_and_devices_path, str), existing_plans_and_devices_path
        assert existing_plans_and_devices_path.endswith(suffix), (existing_plans_and_devices_path, suffix)
    else:  # Could be None
        assert existing_plans_and_devices_path == suffix

    ipython_dir = current_settings.pop("ipython_dir")
    suffix = expected_settings.pop("ipython_dir")
    if isinstance(suffix, str):
        assert isinstance(ipython_dir, str), ipython_dir
        assert ipython_dir.endswith(suffix), (ipython_dir, suffix)
    else:  # Could be None
        assert ipython_dir == suffix

    assert current_settings == expected_settings


_np_old, _np_new = "qs_unit_tests_np_old", "qs_unit_tests_np_new"
_msg_deprecated_config = "Config parameter 'network/redis_name_prefix' is deprecated"
_msg_deprecated_cli = "CLI parameter '--redis-name-prefix' is deprecated"


# fmt: off
@pytest.mark.parametrize("cfg_old, cfg_new, cli_old, cli_new, expected_prefix, warn_config, warn_cli", [
    (None, _np_new, None, None, _np_new, False, False),
    (_np_old, None, None, None, _np_old, True, False),
    (_np_old, _np_new, None, None, _np_new, True, False),
    (None, None, None, _np_new, _np_new, False, False),
    (None, None, _np_old, None, _np_old, False, True),
    (None, None, _np_old, _np_new, _np_new, False, True),
    (None, _np_new, _np_old, None, _np_old, False, True),
    (_np_old, None, None, _np_new, _np_new, True, False),
])
# fmt: on
def test_manager_name_prefix_01(
    tmpdir,
    monkeypatch,
    re_manager_cmd,  # noqa: F811
    cfg_old,
    cfg_new,
    cli_old,
    cli_new,
    expected_prefix,
    warn_config,
    warn_cli,
):
    """
    Test that the name prefix may be set using new (``storage/name_prefix`` and ``--storage-name-prefix``)
    and deprecated (``network/redis_name_prefix`` and ``--redis-name-prefix``) parameters, the new
    parameters have precedence, CLI parameters override config parameters and the deprecation
    warnings are logged.
    """
    for prefix in (_np_old, _np_new):
        clear_redis_pool(name_prefix=prefix)

    save_settings_path = os.path.join(tmpdir, "current_settings.yaml")
    monkeypatch.setenv("QSERVER_SETTINGS_SAVE_TO_FILE", save_settings_path)

    params = []

    config = ""
    if cfg_old is not None:
        config += f"network:\n  redis_name_prefix: {cfg_old}\n"
    if cfg_new is not None:
        config += f"storage:\n  name_prefix: {cfg_new}\n"
    if config:
        config_path = os.path.join(tmpdir, "config.yml")
        with open(config_path, "w") as f:
            f.write(config)
        params.append(f"--config={config_path}")

    if cli_old is not None:
        params.append(f"--redis-name-prefix={cli_old}")
    if cli_new is not None:
        params.append(f"--storage-name-prefix={cli_new}")

    output_path = os.path.join(tmpdir, "manager_output.txt")
    with open(output_path, "w") as f_out:
        manager = re_manager_cmd(params, stdout=f_out, stderr=f_out, set_storage_name_prefix=False)
    manager.set_used_storage_name_prefix(expected_prefix)

    resp1, _ = zmq_request("queue_item_add", {"item": _plan1, "user": _user, "user_group": _user_group})
    assert resp1["success"] is True, resp1

    async def get_queue(prefix):
        pq = create_test_plan_queue(name_prefix=prefix)
        await pq.start()
        queue, _ = await pq.get_queue()
        await pq.stop()
        return queue

    # Check that the item was added to the queue with the expected prefix
    for prefix in (_np_old, _np_new):
        queue = asyncio.run(get_queue(prefix))
        assert len(queue) == (1 if prefix == expected_prefix else 0), (prefix, queue)

    with open(save_settings_path) as f:
        current_settings = yaml.load(f, Loader=yaml.FullLoader)
    assert current_settings["storage_name_prefix"] == expected_prefix

    with open(output_path) as f:
        output = f.read()
    assert (_msg_deprecated_config in output) == warn_config, output
    assert (_msg_deprecated_cli in output) == warn_cli, output

    for prefix in (_np_old, _np_new):
        clear_redis_pool(name_prefix=prefix)


_sim_bundle_A_depth_0 = {
    "dets": {
        "det_A": {"Imax": {}, "center": {}, "noise": {}, "noise_multiplier": {}, "sigma": {}, "val": {}},
        "det_B": {"Imax": {}, "center": {}, "noise": {}, "noise_multiplier": {}, "sigma": {}, "val": {}},
    },
    "mtrs": {
        "x": {"acceleration": {}, "readback": {}, "setpoint": {}, "unused": {}, "velocity": {}},
        "y": {"acceleration": {}, "readback": {}, "setpoint": {}, "unused": {}, "velocity": {}},
        "z": {"acceleration": {}, "readback": {}, "setpoint": {}, "unused": {}, "velocity": {}},
    },
}

_sim_bundle_A_depth_1 = {}

_sim_bundle_A_depth_2 = {"dets": {}, "mtrs": {}}


# fmt: off
@pytest.mark.parametrize("device_max_depth, det_structure", [
    (None, _sim_bundle_A_depth_0),
    (0, _sim_bundle_A_depth_0),
    (1, _sim_bundle_A_depth_1),
    (2, _sim_bundle_A_depth_2),
])
# fmt: on
def test_cli_device_max_depth_01(re_manager_cmd, tmp_path, device_max_depth, det_structure):  # noqa: F811
    """
    CLI parameter '--device-max-depth': pass default max depth as a CLI parameter.
    Verify that the device descriptions are including components up to correct depth both
    for the devices from startup code and from uploaded script.
    """
    # Copy the default profile collection and generate the list of existing devices
    pc_path = copy_default_profile_collection(tmp_path, copy_yaml=True)

    # Start the manager
    params = ["--startup-dir", pc_path]
    if device_max_depth is not None:
        params.extend(["--device-max-depth", str(device_max_depth)])
    re_manager_cmd(params)

    resp2, _ = zmq_request("environment_open")
    assert resp2["success"] is True
    assert resp2["msg"] == ""

    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)

    resp3, _ = zmq_request("devices_allowed", {"user_group": _user_group})
    assert resp3["success"] is True
    devices_allowed_1 = resp3["devices_allowed"]
    assert "sim_bundle_A" in devices_allowed_1

    resp3, _ = zmq_request("devices_allowed")

    script = "sim_bundle_copy = sim_bundle_A"
    resp4, _ = zmq_request("script_upload", params={"script": script})
    assert resp4["success"] is True, resp4

    wait_for_condition(time=10, condition=condition_manager_idle)

    resp5, _ = zmq_request("devices_allowed", {"user_group": _user_group})
    assert resp5["success"] is True
    devices_allowed_2 = resp5["devices_allowed"]
    assert "sim_bundle_A" in devices_allowed_2
    assert "sim_bundle_copy" in devices_allowed_2

    resp9, _ = zmq_request("environment_close")
    assert resp9["success"] is True
    assert resp9["msg"] == ""

    assert wait_for_condition(time=3, condition=condition_environment_closed)

    def reduce_device_description(description):
        def inner(dev, dev_out):
            if "components" in dev:
                for name in dev["components"]:
                    dev_out[name] = {}
                    inner(dev["components"][name], dev_out[name])

        dev_out = {}
        inner(description, dev_out)
        return dev_out

    desc1 = reduce_device_description(devices_allowed_1["sim_bundle_A"])
    desc2a = reduce_device_description(devices_allowed_2["sim_bundle_A"])
    desc2b = reduce_device_description(devices_allowed_2["sim_bundle_copy"])

    assert desc1 == det_structure, pprint.pformat(desc1)
    assert desc2a == det_structure, pprint.pformat(desc2a)
    assert desc2b == det_structure, pprint.pformat(desc2b)


_script_check_env = """
def func_for_test_check_env():
    from bluesky_queueserver import is_re_worker_active, is_ipython_mode
    is_ipython = is_ipython_mode()
    is_worker = is_re_worker_active()
    return is_worker, is_ipython
"""


# fmt: off
@pytest.mark.parametrize("use_ipython_kernel", [False, True, None])
# fmt: on
def test_cli_use_ipython_kernel_01(re_manager_cmd, use_ipython_kernel):  # noqa: F811
    """
    CLI parameter '--use-ipython-kernel': start the worker with IPython kernel.

    The test designed to work correctly for tests with IP mode enabled and disabled
    (by env variable USE_IPYKERNEL).
    """
    # Start the manager
    params = []
    if use_ipython_kernel is not None:
        on_off = "ON" if use_ipython_kernel else "OFF"
        params.extend([f"--use-ipython-kernel={on_off}"])
    re_manager_cmd(params)

    resp2, _ = zmq_request("environment_open")
    assert resp2["success"] is True
    assert resp2["msg"] == ""

    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)

    resp, _ = zmq_request("script_upload", params={"script": _script_check_env})
    assert resp["success"] is True, pprint.pformat(resp)
    assert wait_for_condition(time=timeout_env_open, condition=condition_manager_idle)
    task_uid = resp["task_uid"]

    resp, _ = zmq_request("task_result", params={"task_uid": task_uid})
    assert resp["success"] is True, pprint.pformat(resp)
    assert resp["result"]["success"] is True, pprint.pformat(resp)

    func_item = {"name": "func_for_test_check_env", "item_type": "function"}
    params = {"user": _user, "user_group": _user_group}
    resp, _ = zmq_request("function_execute", params={"item": func_item, **params})
    assert resp["success"] is True, pprint.pformat(resp)
    assert wait_for_condition(time=timeout_env_open, condition=condition_manager_idle)
    task_uid = resp["task_uid"]

    resp, _ = zmq_request("task_result", params={"task_uid": task_uid})
    assert resp["success"] is True, pprint.pformat(resp)
    assert resp["result"]["success"] is True, pprint.pformat(resp)

    if use_ipython_kernel is not None:
        expected_use_ipython = use_ipython_kernel
    else:
        expected_use_ipython = bool(use_ipykernel_for_tests())
    assert resp["result"]["return_value"] == [True, expected_use_ipython]

    resp9, _ = zmq_request("environment_close")
    assert resp9["success"] is True
    assert resp9["msg"] == ""

    assert wait_for_condition(time=3, condition=condition_environment_closed)


# fmt: off
@pytest.mark.parametrize("ipython_kernel_ip", ['localhost', 'auto', '127.0.0.1', None])
# fmt: on
@pytest.mark.skipif(not use_ipykernel_for_tests(), reason="Test is run only with IPython worker")
def test_cli_ipython_kernel_ip_01(re_manager_cmd, ipython_kernel_ip):  # noqa: F811
    """
    CLI parameter '--ipython-kernel-ip': check different options for IP. Verify that the kernel
    is started with appropriate IP address.

    Run this test only for IP kernel worker.
    """
    # Start the manager
    params = []
    if ipython_kernel_ip is not None:
        params.extend([f"--ipython-kernel-ip={ipython_kernel_ip}"])
    re_manager_cmd(params)

    resp2, _ = zmq_request("environment_open")
    assert resp2["success"] is True
    assert resp2["msg"] == ""

    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)

    resp, _ = zmq_request("config_get")
    assert resp["success"] is True

    connect_info = resp["config"]["ip_connect_info"]
    if ipython_kernel_ip in ("localhost", "127.0.0.1", None):
        assert connect_info["ip"] == "127.0.0.1"
    elif ipython_kernel_ip == "auto":
        assert connect_info["ip"] != "127.0.0.1", pprint.pformat(connect_info)
        assert re.search(r"^(?:[0-9]{1,3}\.){3}[0-9]{1,3}$", connect_info["ip"]), pprint.pformat(connect_info)
    else:
        assert False, f"Unsupported value of ipython_kernel_ip: {ipython_kernel_ip!r}"

    resp9, _ = zmq_request("environment_close")
    assert resp9["success"] is True
    assert resp9["msg"] == ""

    assert wait_for_condition(time=3, condition=condition_environment_closed)


# fmt: off
@pytest.mark.parametrize("set_conn_file_second_run, set_ports_second_run, change_ports_second_run", [
    (True, True, False),
    (True, False, False),
    (False, True, False),
    (False, False, False),
    (True, True, True),
    (False, True, True),
])
# fmt: on
@pytest.mark.skipif(not use_ipykernel_for_tests(), reason="Test is run only with IPython worker")
def test_cli_ipython_connection_info_01(
    tmp_path,
    re_manager_cmd,  # noqa: F811
    set_conn_file_second_run,
    set_ports_second_run,
    change_ports_second_run,
):
    """
    CLI parameters '--ipython-connection-file', '--ipython-connection-dir',
    '--ipython-shell-port', '--ipython-iopub-port', '--ipython-stdin-port',
    '--ipython-hb-port', '--ipython-control-port'. Test different combinations.

    Expected behavior:
      1. The connection file is created in the specified directory.
      2. If the environment is restarted, then it uses the same connection file
         unless different ports are specified.
      3. If different ports are specified, then the new connection file is created.

    In this test, the server is started, then the environment is opened and closed twice,
    then the server is stopped and started again with the same or different parameters
    and the environment is opened again.

    Run this test only for IP kernel worker.
    """
    connection_dir = os.path.join(tmp_path, "connection_dir")
    connection_file = "test_connection_file.json"

    os.makedirs(connection_dir, exist_ok=True)

    ports_1 = dict(shell_port=60000, iopub_port=60001, stdin_port=60002, hb_port=60003, control_port=60004)
    ports_2 = dict(shell_port=60010, iopub_port=60011, stdin_port=60012, hb_port=60013, control_port=60014)

    # Start the manager

    def create_parameters(set_conn_file, ports):
        params = []
        if set_conn_file:
            params.extend([f"--ipython-connection-file={connection_file}"])
            params.extend([f"--ipython-connection-dir={connection_dir}"])
        if ports:
            params.extend([f"--ipython-shell-port={ports['shell_port']}"])
            params.extend([f"--ipython-iopub-port={ports['iopub_port']}"])
            params.extend([f"--ipython-stdin-port={ports['stdin_port']}"])
            params.extend([f"--ipython-hb-port={ports['hb_port']}"])
            params.extend([f"--ipython-control-port={ports['control_port']}"])
        return params

    params = create_parameters(set_conn_file=True, ports=ports_1)
    re = re_manager_cmd(params)

    # Open environment the first time
    resp2, _ = zmq_request("environment_open")
    assert resp2["success"] is True
    assert resp2["msg"] == ""

    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)

    # Check that the connection file was created
    connection_file_path = os.path.join(connection_dir, connection_file)
    assert os.path.exists(connection_file_path), connection_file_path

    resp, _ = zmq_request("config_get")
    assert resp["success"] is True

    connect_info1 = resp["config"]["ip_connect_info"]

    resp3, _ = zmq_request("environment_close")
    assert resp3["success"] is True
    assert resp3["msg"] == ""

    assert wait_for_condition(time=3, condition=condition_environment_closed)

    # Open environment the second time, make sure it does not crash
    resp4, _ = zmq_request("environment_open")
    assert resp4["success"] is True
    assert resp4["msg"] == ""

    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)

    resp, _ = zmq_request("config_get")
    assert resp["success"] is True

    connect_info2 = resp["config"]["ip_connect_info"]

    resp5, _ = zmq_request("environment_close")
    assert resp5["success"] is True
    assert resp5["msg"] == ""

    assert wait_for_condition(time=3, condition=condition_environment_closed)

    # Check that connection info is identical
    assert connect_info1 == connect_info2

    re.stop_manager()

    ports = ports_2 if change_ports_second_run else ports_1
    ports_to_set = ports if set_ports_second_run else None
    params = create_parameters(set_conn_file=set_conn_file_second_run, ports=ports_to_set)
    re_manager_cmd(params)

    # Open environment the second time, make sure it does not crash
    resp4, _ = zmq_request("environment_open")
    assert resp4["success"] is True
    assert resp4["msg"] == ""

    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)

    resp, _ = zmq_request("config_get")
    assert resp["success"] is True

    connect_info3 = resp["config"]["ip_connect_info"]

    resp5, _ = zmq_request("environment_close")
    assert resp5["success"] is True
    assert resp5["msg"] == ""

    assert wait_for_condition(time=3, condition=condition_environment_closed)

    if set_conn_file_second_run and not change_ports_second_run:
        assert connect_info2 == connect_info3
    elif set_ports_second_run:
        assert connect_info2 != connect_info3
        assert connect_info3["shell_port"] == ports["shell_port"]
        assert connect_info3["iopub_port"] == ports["iopub_port"]
        assert connect_info3["stdin_port"] == ports["stdin_port"]
        assert connect_info3["hb_port"] == ports["hb_port"]
        assert connect_info3["control_port"] == ports["control_port"]
    else:
        assert connect_info2 != connect_info3
        assert connect_info3["shell_port"] != ports["shell_port"]
        assert connect_info3["iopub_port"] != ports["iopub_port"]
        assert connect_info3["stdin_port"] != ports["stdin_port"]
        assert connect_info3["hb_port"] != ports["hb_port"]
        assert connect_info3["control_port"] != ports["control_port"]


_script_test_plan_invalid_1 = """
def test_plan_failing(dets=det1):
    # The default value is a detector, which can not be included in the plan description.
    yield from []
"""


# fmt: off
@pytest.mark.parametrize("ignore_invalid_plans", [False, True, None])
# fmt: on
def test_cli_ignore_invalid_plans_01(tmp_path, re_manager_cmd, ignore_invalid_plans):  # noqa: F811
    """
    CLI parameter '--ignore-invalid-plans'. Verify, that invalid plans (with signatures that are
    not accepted by the queue server) are properly handled during startup.
    """

    pc_path = copy_default_profile_collection(tmp_path, copy_yaml=True)
    append_code_to_last_startup_file(pc_path, _script_test_plan_invalid_1)

    # Start the manager
    params = [f"--startup-dir={pc_path}"]
    if ignore_invalid_plans is not None:
        on_off = "ON" if ignore_invalid_plans else "OFF"
        params.extend([f"--ignore-invalid-plans={on_off}"])
    re_manager_cmd(params)

    resp2, _ = zmq_request("environment_open")
    assert resp2["success"] is True
    assert resp2["msg"] == ""

    if not ignore_invalid_plans:
        assert wait_for_condition(time=timeout_env_open, condition=condition_manager_idle)
        status = get_manager_status()
        assert status["worker_environment_exists"] is False
        assert status["worker_environment_state"] == "closed"
    else:
        assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)
        status = get_manager_status()
        assert status["worker_environment_exists"] is True
        assert status["worker_environment_state"] == "idle"

        resp, _ = zmq_request("plans_allowed", params={"user_group": _user_group})
        assert resp["success"] is True, pprint.pformat(resp)
        plans_allowed = resp["plans_allowed"]
        assert "test_plan_failing" not in plans_allowed

        resp9, _ = zmq_request("environment_close")
        assert resp9["success"] is True
        assert resp9["msg"] == ""

    assert wait_for_condition(time=3, condition=condition_environment_closed)


# fmt: off
@pytest.mark.parametrize("ignore_invalid_plans", [False, True, None])
# fmt: on
def test_cli_ignore_invalid_plans_02(tmp_path, re_manager_cmd, ignore_invalid_plans):  # noqa: F811
    """
    CLI parameter '--ignore-invalid-plans'. Verify, that invalid plans (with signatures that are
    not accepted by the queue server) are properly handled when uploading scripts.
    """
    pc_path = copy_default_profile_collection(tmp_path, copy_yaml=True)

    # Start the manager
    params = [f"--startup-dir={pc_path}"]
    if ignore_invalid_plans is not None:
        on_off = "ON" if ignore_invalid_plans else "OFF"
        params.extend([f"--ignore-invalid-plans={on_off}"])
    re_manager_cmd(params)

    resp, _ = zmq_request("environment_open")
    assert resp["success"] is True
    assert resp["msg"] == ""

    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)
    status = get_manager_status()
    assert status["worker_environment_exists"] is True
    assert status["worker_environment_state"] == "idle"

    resp, _ = zmq_request("script_upload", params=dict(script=_script_test_plan_invalid_1))
    assert resp["success"] is True
    assert resp["msg"] == ""

    task_uid = resp["task_uid"]
    result = wait_for_task_result(10, task_uid)

    if not ignore_invalid_plans:
        assert result["success"] is False, pprint.pformat(result)
        assert "Failed to create description of plan 'test_plan_failing'" in result["msg"]
        assert "Failed to create description of plan 'test_plan_failing'" in result["traceback"]
    else:
        assert result["success"] is True, pprint.pformat(result)
        assert result["msg"] == ""
        assert result["traceback"] == ""

    assert wait_for_condition(time=10, condition=condition_manager_idle)

    resp, _ = zmq_request("plans_allowed", params={"user_group": _user_group})
    assert resp["success"] is True, pprint.pformat(resp)
    plans_allowed = resp["plans_allowed"]
    assert "test_plan_failing" not in plans_allowed

    resp9, _ = zmq_request("environment_close")
    assert resp9["success"] is True
    assert resp9["msg"] == ""

    assert wait_for_condition(time=3, condition=condition_environment_closed)


_msg_queue_disabled = "Queue operations are disabled in server configuration"

# Requests for the API that are disabled if queue operations are disabled
_queue_disabled_requests = [
    ("queue_mode_set", {"mode": "default"}),
    ("queue_item_add", {"item": _plan1, "user": _user, "user_group": _user_group}),
    ("queue_item_add_batch", {"items": [_plan1], "user": _user, "user_group": _user_group}),
    ("queue_item_update", {"item": _plan1, "user": _user, "user_group": _user_group}),
    ("queue_item_get", {}),
    ("queue_item_remove", {}),
    ("queue_item_remove_batch", {"uids": []}),
    ("queue_item_move", {"pos": 0, "pos_dest": 1}),
    ("queue_item_move_batch", {"uids": [], "pos_dest": "front"}),
    ("queue_clear", {}),
    ("queue_start", {}),
    ("queue_stop", {}),
    ("queue_stop_cancel", {}),
    ("queue_autostart", {"enable": True}),
]


# fmt: off
@pytest.mark.parametrize("option, queue_enabled", [
    (None, True),
    ("cli_on", True),
    ("cli_off", False),
    ("ev_on", True),
    ("ev_off", False),
    ("config_on", True),
    ("config_off", False),
    ("config_off_cli_on", True),
    ("config_on_ev_off", True),
])
# fmt: on
def test_cli_enable_queue_01(tmp_path, monkeypatch, re_manager_cmd, option, queue_enabled):  # noqa: F811
    """
    CLI parameter '--enable-queue', config parameter 'operation/enable_queue' and environment
    variable 'QSERVER_ENABLE_QUEUE': check that the value is set correctly and the queue API
    are rejected if the queue operations are disabled.
    """
    params = []

    def set_config(value):
        config_path = os.path.join(tmp_path, "config.yml")
        with open(config_path, "w") as f:
            f.write(f"operation:\n  enable_queue: {value}\n")
        params.append(f"--config={config_path}")

    if option == "cli_on":
        params.append("--enable-queue=ON")
    elif option == "cli_off":
        params.append("--enable-queue=OFF")
    elif option == "ev_on":
        monkeypatch.setenv("QSERVER_ENABLE_QUEUE", "ON")
    elif option == "ev_off":
        monkeypatch.setenv("QSERVER_ENABLE_QUEUE", "OFF")
    elif option == "config_on":
        set_config("true")
    elif option == "config_off":
        set_config("false")
    elif option == "config_off_cli_on":
        set_config("false")
        params.append("--enable-queue=ON")
    elif option == "config_on_ev_off":
        set_config("true")
        monkeypatch.setenv("QSERVER_ENABLE_QUEUE", "OFF")
    elif option is not None:
        assert False, f"Unknown option: {option!r}"

    re_manager_cmd(params)

    status = get_manager_status()
    assert status["queue_enabled"] is queue_enabled

    for method, request_params in _queue_disabled_requests:
        resp, _ = zmq_request(method, params=request_params)
        if queue_enabled:
            assert resp["msg"] != _msg_queue_disabled, (method, resp)
        else:
            assert resp["success"] is False, (method, resp)
            assert resp["msg"] == _msg_queue_disabled, (method, resp)

    if queue_enabled:
        # Disable autostart (enabled by one of the requests)
        resp, _ = zmq_request("queue_autostart", params={"enable": False})
        assert resp["success"] is True, pprint.pformat(resp)

    resp, _ = zmq_request("queue_get")
    assert resp["success"] is True, pprint.pformat(resp)

    status = get_manager_status()
    assert status["queue_autostart_enabled"] is False
    assert status["queue_stop_pending"] is False


def test_cli_enable_queue_02(re_manager_cmd):  # noqa: F811
    """
    CLI parameter '--enable-queue': the contents of the queue in persistent storage are preserved
    if queue operations are disabled, 'queue_get' returns an empty queue, 'status' reports
    zero items in the queue. 'queue_item_execute' and RE control API remain functional.
    """
    re = re_manager_cmd()

    for plan in (_plan1, _plan2):
        resp, _ = zmq_request("queue_item_add", params={"item": plan, "user": _user, "user_group": _user_group})
        assert resp["success"] is True, pprint.pformat(resp)

    queue_mode_default = {"loop": False, "ignore_failures": False}
    queue_mode_custom = {"loop": True, "ignore_failures": True}

    resp, _ = zmq_request("queue_mode_set", params={"mode": queue_mode_custom})
    assert resp["success"] is True, pprint.pformat(resp)

    status = get_manager_status()
    assert status["queue_enabled"] is True
    assert status["items_in_queue"] == 2
    assert status["plan_queue_mode"] == queue_mode_custom

    # Restart the manager with disabled queue
    re.stop_manager(cleanup=False)
    re.start_manager(params=["--enable-queue=OFF"], cleanup=False)
    assert wait_for_condition(time=10, condition=condition_manager_idle)

    status = get_manager_status()
    assert status["queue_enabled"] is False
    assert status["items_in_queue"] == 0
    assert status["plan_queue_mode"] == queue_mode_default

    resp, _ = zmq_request("queue_get")
    assert resp["success"] is True, pprint.pformat(resp)
    assert resp["items"] == []
    assert resp["running_item"] == {}

    resp, _ = zmq_request("environment_open")
    assert resp["success"] is True, pprint.pformat(resp)
    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)

    # Execute a plan, pause and resume it
    resp, _ = zmq_request("queue_item_execute", params={"item": _plan3, "user": _user, "user_group": _user_group})
    assert resp["success"] is True, pprint.pformat(resp)
    assert resp["qsize"] == 0
    item_uid = resp["item"]["item_uid"]

    assert wait_for_condition(time=5, condition=condition_worker_executing_plan)

    resp, _ = zmq_request("queue_get")
    assert resp["success"] is True, pprint.pformat(resp)
    assert resp["items"] == []
    assert resp["running_item"]["item_uid"] == item_uid

    resp, _ = zmq_request("re_pause", params={"option": "immediate"})
    assert resp["success"] is True, pprint.pformat(resp)
    assert wait_for_condition(time=5, condition=condition_manager_paused)

    resp, _ = zmq_request("re_resume")
    assert resp["success"] is True, pprint.pformat(resp)
    assert wait_for_condition(time=20, condition=condition_manager_idle)

    # Execute a plan and stop it
    resp, _ = zmq_request("queue_item_execute", params={"item": _plan3, "user": _user, "user_group": _user_group})
    assert resp["success"] is True, pprint.pformat(resp)
    assert resp["qsize"] == 0
    assert wait_for_condition(time=5, condition=condition_worker_executing_plan)

    resp, _ = zmq_request("re_pause", params={"option": "immediate"})
    assert resp["success"] is True, pprint.pformat(resp)
    assert wait_for_condition(time=5, condition=condition_manager_paused)

    resp, _ = zmq_request("re_stop")
    assert resp["success"] is True, pprint.pformat(resp)
    assert wait_for_condition(time=10, condition=condition_manager_idle)

    resp, _ = zmq_request("history_get")
    assert resp["success"] is True, pprint.pformat(resp)
    history = resp["items"]
    assert len(history) == 2
    assert history[0]["item_uid"] == item_uid
    assert history[0]["result"]["exit_status"] == "completed"
    assert history[1]["result"]["exit_status"] == "stopped"

    status = get_manager_status()
    assert status["items_in_queue"] == 0
    assert status["items_in_history"] == 2

    resp, _ = zmq_request("environment_close")
    assert resp["success"] is True, pprint.pformat(resp)
    assert wait_for_condition(time=5, condition=condition_environment_closed)

    # Restart the manager with enabled queue: the queue must be unchanged
    re.stop_manager(cleanup=False)
    re.start_manager(params=["--enable-queue=ON"], cleanup=False)
    assert wait_for_condition(time=10, condition=condition_manager_idle)

    status = get_manager_status()
    assert status["queue_enabled"] is True
    assert status["items_in_queue"] == 2
    assert status["plan_queue_mode"] == queue_mode_custom

    resp, _ = zmq_request("queue_get")
    assert resp["success"] is True, pprint.pformat(resp)
    assert [_["name"] for _ in resp["items"]] == [_plan1["name"], _plan2["name"]]


_msg_script_upload_disabled = "Script upload API is disabled in server configuration"


# fmt: off
@pytest.mark.parametrize("option, script_upload_enabled", [
    (None, True),
    ("cli_on", True),
    ("cli_off", False),
    ("ev_on", True),
    ("ev_off", False),
    ("config_on", True),
    ("config_off", False),
    ("config_off_cli_on", True),
    ("config_on_ev_off", True),
])
# fmt: on
def test_cli_enable_script_upload_01(
    tmp_path, monkeypatch, re_manager_cmd, option, script_upload_enabled  # noqa: F811
):
    """
    CLI parameter '--enable-script-upload', config parameter 'operation/enable_script_upload' and
    environment variable 'QSERVER_ENABLE_SCRIPT_UPLOAD': check that 'script_upload' API is rejected
    if script upload is disabled and 'environment_update' API remains functional.
    """
    params = []

    def set_config(value):
        config_path = os.path.join(tmp_path, "config.yml")
        with open(config_path, "w") as f:
            f.write(f"operation:\n  enable_script_upload: {value}\n")
        params.append(f"--config={config_path}")

    if option == "cli_on":
        params.append("--enable-script-upload=ON")
    elif option == "cli_off":
        params.append("--enable-script-upload=OFF")
    elif option == "ev_on":
        monkeypatch.setenv("QSERVER_ENABLE_SCRIPT_UPLOAD", "ON")
    elif option == "ev_off":
        monkeypatch.setenv("QSERVER_ENABLE_SCRIPT_UPLOAD", "OFF")
    elif option == "config_on":
        set_config("true")
    elif option == "config_off":
        set_config("false")
    elif option == "config_off_cli_on":
        set_config("false")
        params.append("--enable-script-upload=ON")
    elif option == "config_on_ev_off":
        set_config("true")
        monkeypatch.setenv("QSERVER_ENABLE_SCRIPT_UPLOAD", "OFF")
    elif option is not None:
        assert False, f"Unknown option: {option!r}"

    re_manager_cmd(params)

    resp, _ = zmq_request("environment_open")
    assert resp["success"] is True, pprint.pformat(resp)
    assert wait_for_condition(time=timeout_env_open, condition=condition_environment_created)

    resp, _ = zmq_request("script_upload", params={"script": "a = 10\n"})
    if script_upload_enabled:
        assert resp["success"] is True, pprint.pformat(resp)
        result = wait_for_task_result(10, resp["task_uid"])
        assert result["success"] is True, pprint.pformat(result)
    else:
        assert resp["success"] is False, pprint.pformat(resp)
        assert resp["msg"] == _msg_script_upload_disabled
        assert resp.keys() == {"success", "msg"}

    assert wait_for_condition(time=10, condition=condition_manager_idle)

    resp, _ = zmq_request("environment_update")
    assert resp["success"] is True, pprint.pformat(resp)
    result = wait_for_task_result(10, resp["task_uid"])
    assert result["success"] is True, pprint.pformat(result)

    assert wait_for_condition(time=10, condition=condition_manager_idle)

    resp, _ = zmq_request("environment_close")
    assert resp["success"] is True, pprint.pformat(resp)
    assert wait_for_condition(time=5, condition=condition_environment_closed)


def test_cli_disabled_api_logging_01(re_manager_cmd):  # noqa: F811
    """
    Requests rejected because queue operations or script upload are disabled in server
    configuration are logged by RE Manager.
    """
    params = ["--enable-queue=OFF", "--enable-script-upload=OFF"]
    re_manager = re_manager_cmd(params, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    resp, _ = zmq_request("queue_start")
    assert resp["success"] is False, pprint.pformat(resp)
    assert resp["msg"] == _msg_queue_disabled

    resp, _ = zmq_request("script_upload", params={"script": "a = 10\n"})
    assert resp["success"] is False, pprint.pformat(resp)
    assert resp["msg"] == _msg_script_upload_disabled

    p = re_manager._p
    re_manager.stop_manager()
    re_manager_stdout, _ = p.communicate()

    assert f"Request 'queue_start' is rejected: {_msg_queue_disabled}" in re_manager_stdout
    assert f"Request 'script_upload' is rejected: {_msg_script_upload_disabled}" in re_manager_stdout


# fmt: off
@pytest.mark.parametrize("ev_name, cli_param", [
    ("QSERVER_USE_IPYTHON_KERNEL", "--use-ipython-kernel=OFF"),
    ("QSERVER_ENABLE_QUEUE", "--enable-queue=ON"),
    ("QSERVER_ENABLE_SCRIPT_UPLOAD", "--enable-script-upload=ON"),
])
@pytest.mark.parametrize("ev_value", ["disabled", "2", "", " "])
@pytest.mark.parametrize("pass_cli_param", [False, True])
# fmt: on
def test_cli_boolean_ev_invalid_01(monkeypatch, ev_name, cli_param, ev_value, pass_cli_param):
    """
    Boolean environment variables: RE Manager fails to start if the value of the variable is
    empty or not supported, even if the parameter is also set using the CLI parameter.
    """
    monkeypatch.setenv(ev_name, ev_value)

    params = ["start-re-manager"]
    if pass_cli_param:
        params.append(cli_param)

    p = subprocess.run(params, capture_output=True, text=True, timeout=30)

    assert p.returncode != 0
    assert f"Environment variable {ev_name} has unsupported value {ev_value!r}" in p.stdout + p.stderr
