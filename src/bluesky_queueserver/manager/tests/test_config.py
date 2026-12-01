import os

import pytest

from ..config import ConfigError, parse_configs

fln_config_schema = "config_schema.yml"


config_00a_success = """
startup:
  startup_profile: collection_sim
"""

config_00a_dict = {"startup": {"startup_profile": "collection_sim"}}

config_00b_success = """
startup:
  ipython_dir: ~/.ipython
"""

config_00b_dict = {"startup": {"ipython_dir": "~/.ipython"}}

config_00c_success = """
startup:
  startup_profile: collection_sim
  ipython_dir: ~/.ipython
"""

config_00c_dict = {"startup": {"startup_profile": "collection_sim", "ipython_dir": "~/.ipython"}}

config_00d_success = """
startup:
  startup_dir: ~/.ipython/profile_collection/startup
"""

config_00d_dict = {"startup": {"startup_dir": "~/.ipython/profile_collection/startup"}}


config_00e_success = """
startup:
  startup_script: ~/.ipython/profile_collection/startup/startup.py
"""

config_00e_dict = {"startup": {"startup_script": "~/.ipython/profile_collection/startup/startup.py"}}

config_00f_success = """
startup:
  startup_module: startup.module
"""

config_00f_dict = {"startup": {"startup_module": "startup.module"}}

config_00g_success = """
startup:
  startup_profile: collection_sim
  startup_script: ~/.ipython/profile_collection/startup/startup.py
"""

config_00g_dict = {
    "startup": {
        "startup_profile": "collection_sim",
        "startup_script": "~/.ipython/profile_collection/startup/startup.py",
    }
}


config_00h_success = """
startup:
  ipython_dir: ~/.ipython
  startup_script: ~/.ipython/profile_collection/startup/startup.py
"""

config_00h_dict = {
    "startup": {"ipython_dir": "~/.ipython", "startup_script": "~/.ipython/profile_collection/startup/startup.py"}
}


config_00i_success = """
startup:
  startup_profile: collection_sim
  ipython_dir: ~/.ipython
  startup_script: ~/.ipython/profile_collection/startup/startup.py
"""

config_00i_dict = {
    "startup": {
        "startup_profile": "collection_sim",
        "ipython_dir": "~/.ipython",
        "startup_script": "~/.ipython/profile_collection/startup/startup.py",
    }
}


config_00j_success = """
startup:
  startup_profile: collection_sim
  startup_module: startup.module
"""

config_00j_dict = {"startup": {"startup_profile": "collection_sim", "startup_module": "startup.module"}}


config_00k_success = """
startup:
  ipython_dir: ~/.ipython
  startup_module: startup.module
"""

config_00k_dict = {"startup": {"ipython_dir": "~/.ipython", "startup_module": "startup.module"}}


config_00l_success = """
startup:
  startup_profile: collection_sim
  ipython_dir: ~/.ipython
  startup_module: startup.module
"""

config_00l_dict = {
    "startup": {
        "startup_profile": "collection_sim",
        "ipython_dir": "~/.ipython",
        "startup_module": "startup.module",
    }
}


config_00m_fail = """
startup:
  startup_script: ~/.ipython/profile_collection/startup/startup.py
  startup_module: startup.module
"""


config_00n_fail = """
startup:
  startup_profile: collection_sim
  startup_dir: ~/.ipython/profile_collection/startup
"""

config_00o_fail = """
startup:
  ipython_dir: ~/.ipython
  startup_dir: ~/.ipython/profile_collection/startup
"""

config_00p_fail = """
startup:
  startup_script: ~/.ipython/profile_collection/startup/startup.py
  startup_dir: ~/.ipython/profile_collection/startup
"""

config_00q_fail = """
startup:
  startup_module: startup.module
  startup_dir: ~/.ipython/profile_collection/startup
"""

config_01_success = """
network:
  zmq_control_addr: tcp://*:60615
  zmq_private_key: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
  zmq_info_addr: tcp://*:60625
  zmq_publish_console: true
  redis_addr: localhost:6379
storage:
  backend: sqlite
  sqlite_path: /nonexisting_dir/qserver.sqlite
  name_prefix: qs_test
startup:
  startup_dir: ~/.ipython/profile_collection/startup
  existing_plans_and_devices_path: ~/.ipython/profile_collection/startup
  user_group_permissions_path: ~/.ipython/profile_collection/startup
  device_max_depth: 3
operation:
  print_console_output: true
  console_logging_level: NORMAL
  update_existing_plans_and_devices: ENVIRONMENT_OPEN
  user_group_permissions_reload: ON_REQUEST
  emergency_lock_key: some_lock_key
worker:
  use_ipython_kernel: true
  ipython_kernel_ip: auto
  ipython_matplotlib: qt5
  ipython_connection_file: connection_file.json
  ipython_connection_dir: /tmp
  ipython_shell_port: 60000
  ipython_iopub_port: 60001
  ipython_stdin_port: 60002
  ipython_hb_port: 60003
  ipython_control_port: 60004
  permitted_re_metadata_keys:
    - "/a/b"
    - "/c"
    - "/d/"
"""

config_01a_success = """
network:
  zmq_control_addr: tcp://*:60615
  zmq_private_key: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
  zmq_info_addr: tcp://*:60625
  zmq_publish_console: true
  redis_addr: localhost:6379
"""

config_01b_success = """
startup:
  startup_dir: ~/.ipython/profile_collection/startup
  existing_plans_and_devices_path: ~/.ipython/profile_collection/startup
  user_group_permissions_path: ~/.ipython/profile_collection/startup
  device_max_depth: 3
"""

config_01c_success = """
operation:
  print_console_output: true
  console_logging_level: NORMAL
  update_existing_plans_and_devices: ENVIRONMENT_OPEN
  user_group_permissions_reload: ON_REQUEST
  emergency_lock_key: some_lock_key
"""

config_01d_success = """
worker:
  use_ipython_kernel: true
  ipython_kernel_ip: auto
  ipython_matplotlib: qt5
  ipython_connection_file: connection_file.json
  ipython_connection_dir: /tmp
  ipython_shell_port: 60000
  ipython_iopub_port: 60001
  ipython_stdin_port: 60002
  ipython_hb_port: 60003
  ipython_control_port: 60004
  permitted_re_metadata_keys:
    - /a/b
    - /c
    - /d/
"""

config_01e_success = """
storage:
  backend: sqlite
  sqlite_path: /nonexisting_dir/qserver.sqlite
  name_prefix: qs_test
"""

config_01_dict = {
    "network": {
        "zmq_control_addr": "tcp://*:60615",
        "zmq_private_key": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "zmq_info_addr": "tcp://*:60625",
        "zmq_publish_console": True,
        "redis_addr": "localhost:6379",
    },
    "storage": {
        "backend": "sqlite",
        "sqlite_path": "/nonexisting_dir/qserver.sqlite",
        "name_prefix": "qs_test",
    },
    "startup": {
        "startup_dir": "~/.ipython/profile_collection/startup",
        "existing_plans_and_devices_path": "~/.ipython/profile_collection/startup",
        "user_group_permissions_path": "~/.ipython/profile_collection/startup",
        "device_max_depth": 3,
    },
    "operation": {
        "print_console_output": True,
        "console_logging_level": "NORMAL",
        "update_existing_plans_and_devices": "ENVIRONMENT_OPEN",
        "user_group_permissions_reload": "ON_REQUEST",
        "emergency_lock_key": "some_lock_key",
    },
    "worker": {
        "use_ipython_kernel": True,
        "ipython_kernel_ip": "auto",
        "ipython_matplotlib": "qt5",
        "ipython_connection_file": "connection_file.json",
        "ipython_connection_dir": "/tmp",
        "ipython_shell_port": 60000,
        "ipython_iopub_port": 60001,
        "ipython_stdin_port": 60002,
        "ipython_hb_port": 60003,
        "ipython_control_port": 60004,
        "permitted_re_metadata_keys": ["/a/b", "/c", "/d/"],
    },
}

config_02_success = """
startup:
  device_max_depth: 0
"""

config_02_dict = {"startup": {"device_max_depth": 0}}

# 'startup_dir' and 'startup_script' are mutually exclusive
config_03_fail = """
startup:
  startup_dir: ~/.ipython/profile_collection/startup
  startup_script: ~/.ipython/profile_collection/startup/startup.py
"""

config_04_fail = """
startup:
  console_logging_level: INVALID
"""

config_05_fail = """
startup:
  update_existing_plans_and_devices: INVALID
"""

config_06_fail = """
startup:
  user_group_permissions_reload: INVALID
"""

config07_a = """
worker:
  use_ipython_kernel: True
  ipython_kernel_ip: localhost
  ipython_matplotlib: qt5
"""

config07_a_dict = {
    "worker": {"use_ipython_kernel": True, "ipython_kernel_ip": "localhost", "ipython_matplotlib": "qt5"}
}

config07_b = """
worker:
  use_ipython_kernel: false
  ipython_kernel_ip: 127.0.0.1
  ipython_matplotlib: agg
"""

config07_b_dict = {
    "worker": {"use_ipython_kernel": False, "ipython_kernel_ip": "127.0.0.1", "ipython_matplotlib": "agg"}
}

config08_a = """
storage:
  backend: redis
"""

config08_a_dict = {"storage": {"backend": "redis"}}

# Unsupported storage backend
config08_b_fail = """
storage:
  backend: unsupported
"""

# Storage parameters are not accepted in 'network' section
config08_c_fail = """
network:
  storage_backend: sqlite
"""

config08_d_fail = """
network:
  sqlite_path: /nonexisting_dir/qserver.sqlite
"""

# Unsupported parameter in 'storage' section
config08_e_fail = """
storage:
  redis_addr: localhost:6379
"""

# Deprecated 'network/redis_name_prefix' is still accepted
config09_a = """
network:
  redis_name_prefix: qs_test
"""

config09_a_dict = {"network": {"redis_name_prefix": "qs_test"}}

# Both deprecated and new parameters are accepted by the schema
config09_b = """
network:
  redis_name_prefix: qs_test_old
storage:
  name_prefix: qs_test_new
"""

config09_b_dict = {"network": {"redis_name_prefix": "qs_test_old"}, "storage": {"name_prefix": "qs_test_new"}}

# Name prefix must be a string
config09_c_fail = """
storage:
  name_prefix: 10
"""

# 'name_prefix' is not accepted in 'network' section
config09_d_fail = """
network:
  name_prefix: qs_test
"""


# fmt: off
@pytest.mark.parametrize("config_str, config_dict, success", [
    ([config_00a_success], config_00a_dict, True),
    ([config_00b_success], config_00b_dict, True),
    ([config_00c_success], config_00c_dict, True),
    ([config_00d_success], config_00d_dict, True),
    ([config_00e_success], config_00e_dict, True),
    ([config_00f_success], config_00f_dict, True),
    ([config_00g_success], config_00g_dict, True),
    ([config_00h_success], config_00h_dict, True),
    ([config_00i_success], config_00i_dict, True),
    ([config_00j_success], config_00j_dict, True),
    ([config_00k_success], config_00k_dict, True),
    ([config_00l_success], config_00l_dict, True),
    ([config_00m_fail], None, False),
    ([config_00n_fail], None, False),
    ([config_00o_fail], None, False),
    ([config_00p_fail], None, False),
    ([config_00q_fail], None, False),
    ([config_01_success], config_01_dict, True),
    ([config_02_success], config_02_dict, True),
    ([config_03_fail], None, False),
    ([config_04_fail], None, False),
    ([config_05_fail], None, False),
    ([config_06_fail], None, False),
    ([config_01a_success, config_01b_success, config_01c_success, config_01d_success, config_01e_success],
     config_01_dict, True),
    ([config_01a_success, config_01a_success], None, False),
    ([config_01e_success, config_01e_success], None, False),
    ([config07_a], config07_a_dict, True),
    ([config07_b], config07_b_dict, True),
    ([config08_a], config08_a_dict, True),
    ([config08_b_fail], None, False),
    ([config08_c_fail], None, False),
    ([config08_d_fail], None, False),
    ([config08_e_fail], None, False),
    ([config09_a], config09_a_dict, True),
    ([config09_b], config09_b_dict, True),
    ([config09_c_fail], None, False),
    ([config09_d_fail], None, False),
])
# fmt: on
def test_config_schema_01(tmpdir, config_str, config_dict, success):
    """
    parse_configs(): basic test
    """
    for n, s in enumerate(config_str):
        fln_path = os.path.join(tmpdir, f"config{n + 1}.yml")
        with open(fln_path, "w") as f:
            f.writelines(s)

    if len(config_str) > 1:
        config_path = str(tmpdir)
    else:
        config_path = os.path.join(tmpdir, "config1.yml")

    if success:
        config = parse_configs(config_path)
        assert config == config_dict
    else:
        with pytest.raises(ConfigError):
            parse_configs(config_path)


# fmt: off
@pytest.mark.parametrize("option", ["file", "empty_dir", "non_existing_dir"])
# fmt: on
def test_config_schema_02(tmpdir, option):
    """
    parse_configs(): test the cases of missing file, missing directory and empty
    directory. If the path is missing, the exception is raised. Empty directory
    results in empty dictionary.
    """
    if option == "empty_dir":
        config_path = str(tmpdir)
    elif option == "non_existing_dir":
        config_path = os.path.join(tmpdir, "some_dir")
    elif option == "file":
        config_path = os.path.join(tmpdir, "config1.yml")
    else:
        assert False, f"Unsupported option {option!r}"

    if option in ("non_existing_dir", "file"):
        errmsg = f"The config path '{config_path!s}' doesn't exist"
        with pytest.raises(ConfigError, match=errmsg):
            parse_configs(config_path)
    else:
        config = parse_configs(config_path)
        assert config == {}
