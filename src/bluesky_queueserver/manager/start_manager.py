import argparse
import atexit
import logging
import os
import queue
import re
import signal
import sys
import threading
import time as ttime
from multiprocessing import Pipe, Queue

from .. import __version__
from .comms import PipeJsonRpcReceive, default_zmq_control_address_for_server
from .config import Settings, profile_name_to_startup_dir, save_settings_to_file
from .logging_setup import setup_loggers
from .manager import RunEngineManager
from .output_streaming import (
    MsgQueueRelay,
    PublishZMQStreamOutput,
    default_zmq_info_address_for_server,
    setup_console_output_redirection,
)
from .profile_ops import create_demo_ipython_profile
from .worker import RunEngineWorker

logger = logging.getLogger(__name__)


class WatchdogProcess:
    def __init__(
        self,
        *,
        config_worker=None,
        config_manager=None,
        cls_run_engine_worker=RunEngineWorker,
        cls_run_engine_manager=RunEngineManager,
        msg_queue=None,
        log_level=logging.DEBUG,
    ):
        self._log_level = log_level

        self._cls_run_engine_worker = cls_run_engine_worker
        self._cls_run_engine_manager = cls_run_engine_manager

        # The queue for collecting console output (read by the publishing thread). The output of
        #   RE Manager and RE Worker is collected in separate queues (one queue per process) and
        #   relayed to this queue. If a process is killed while writing to its queue, the lock of
        #   the queue may never be released, but the output of other processes is not affected.
        self._msg_queue = msg_queue
        self._manager_msg_queue = None
        self._manager_msg_relay = None
        self._worker_msg_queue = None
        self._worker_msg_relay = None

        self._re_manager = None
        self._re_worker = None

        # The number of restarts of the manager processes including the first start.
        self._re_manager_n_restarts = 0

        # Create pipes used for connections of the modules
        self._manager_conn = None  # Worker -> Manager
        self._worker_conn = None  # Manager -> Worker
        self._watchdog_to_manager_conn = None  # Watchdog -> Manager
        self._manager_to_watchdog_conn = None  # Manager -> Watchdog
        self._create_conn_pipes()

        # Class that supports communication over the pipe
        self._comm_to_manager = PipeJsonRpcReceive(
            conn=self._watchdog_to_manager_conn, use_json=False, name="RE Watchdog-Manager Comm"
        )

        self._watchdog_state = 0  # State is currently just time since last notification
        self._watchdog_enabled = False
        self._watchdog_state_lock = threading.Lock()

        self._manager_is_stopping = False  # Set True to stop the server
        self._heartbeat_timeout = 5  # Time to wait before restarting RE Manager

        # Configuration of the RE environment (passed to RE Worker)
        self._config_worker = config_worker
        self._config_manager = config_manager

    def _create_msg_relay(self, name):
        """
        Create the queue for collecting output of a process and start the thread that relays
        the messages to the main message queue. Returns ``(None, None)`` if there is no main queue.
        """
        if self._msg_queue is None:
            return None, None
        msg_queue = Queue()
        msg_relay = MsgQueueRelay(src_queue=msg_queue, dst_queue=self._msg_queue, name=name)
        msg_relay.start()
        return msg_queue, msg_relay

    def _finish_worker_msg_relay(self):
        """
        Copy the remaining output of RE Worker and stop the relay thread. Call after the worker
        process exits or is killed. Returns the relay object (or ``None``).
        """
        msg_relay = self._worker_msg_relay
        if msg_relay is not None:
            msg_relay.finish()
            self._worker_msg_queue, self._worker_msg_relay = None, None
        return msg_relay

    def _finish_manager_msg_relay(self):
        """
        Copy the remaining output of RE Manager and stop the relay thread. Call after the manager
        process exits or is killed. Returns the relay object (or ``None``).
        """
        msg_relay = self._manager_msg_relay
        if msg_relay is not None:
            msg_relay.finish()
            self._manager_msg_queue, self._manager_msg_relay = None, None
        return msg_relay

    def _create_conn_pipes(self):
        # Manager to worker
        self._manager_conn, self._worker_conn = Pipe()
        # Watchdog to manager
        self._watchdog_to_manager_conn, self._manager_to_watchdog_conn = Pipe()

    # ======================================================================
    #             Handlers for messages from RE Manager

    def _watchdog_enable_handler(self):
        """
        Enable watchdog. The watchdog is disabled when the manager is started and
        remain disabled while it is initialized. The watchdog should be enabled
        by the manager after initialization is complete.

        The idea is to avoid the server getting into a loop of restarting the server
        if initialization takes longer than expected. If initialization fails, it
        most likely fails after restart.
        """
        self._init_watchdog_state()
        self._watchdog_enabled = True
        return {"success": True}

    def _start_re_worker_handler(self, user_group_permissions):
        """
        Creates worker process. This is a quick operation, because it starts RE Worker
        process without waiting for initialization.
        """
        logger.info("Starting RE Worker ...")
        try:
            # The previous worker process is expected to exit before the new process is started.
            #   All worker processes use the same pipe for communication with RE Manager, so
            #   the process that is still running must be killed.
            if hasattr(self._re_worker, "is_alive") and self._re_worker.is_alive():
                logger.error("The previous RE Worker process is still running. Killing the process ...")
                self._re_worker.kill()
                self._re_worker.join()
            # The relay for the previous worker process is expected to be finished.
            self._finish_worker_msg_relay()
            self._worker_msg_queue, self._worker_msg_relay = self._create_msg_relay("RE Worker Output Relay")
            self._re_worker = self._cls_run_engine_worker(
                conn=self._manager_conn,
                name="RE Worker Process",
                config=self._config_worker,
                msg_queue=self._worker_msg_queue,
                log_level=self._log_level,
                user_group_permissions=user_group_permissions,
            )
            self._re_worker.start()
            success, err_msg = True, ""
        except Exception as ex:
            self._finish_worker_msg_relay()
            success, err_msg = False, str(ex)
        return {"success": success, "err_msg": err_msg}

    def _join_re_worker_handler(self, *, timeout=0.5):
        """
        Join RE Worker process after it was orderly closed by RE Manager. Watchdog module doesn't
        communicate with the worker process directly. This is responsibility of the RE Manager.
        But RE Manager doesn't hold reference to RE Worker, so it needs to be joined here.
        """
        logger.info("Joining RE Worker ...")
        self._re_worker.join(timeout)  # Try to join with timeout
        success = not self._re_worker.is_alive()  # Return success
        if success:
            self._finish_worker_msg_relay()
        return {"success": success}

    def _kill_re_worker_handler(self):
        """
        Kill RE Worker by request from RE Manager. This is done only if RE Worker is non-responsive
        and can not be orderly stopped.
        """
        # TODO: kill() or terminate()???
        logger.info("Killing RE Worker ...")
        self._re_worker.kill()
        self._re_worker.join()  # Not really necessary, but helps with unit testing.
        self._finish_worker_msg_relay()
        return {"success": True}

    def _is_worker_alive_handler(self):
        """
        Checks if RE Worker process is in running state. It doesn't mean that it is responsive.
        Also returns the exit code of the process (``None`` if the process is alive or
        the exit code is not available).

        Note: if the process is started using 'forkserver' method (default for Python 3.14
        on Linux), the result depends on the forkserver process. In the unlikely event that
        the forkserver process is killed, a running worker is reported as not alive with
        exit code 255 and can no longer be killed by Watchdog. There is no 'nice' way to
        handle this case: the state of the process could be verified only using PID, which
        may be reused by another process. The 'fork' and 'spawn' methods are not affected.
        """
        is_alive = False
        if hasattr(self._re_worker, "is_alive"):
            is_alive = self._re_worker.is_alive()
        exitcode = None if is_alive else getattr(self._re_worker, "exitcode", None)
        if not is_alive:
            # The worker process may have exited unexpectedly
            self._finish_worker_msg_relay()
        return {"worker_alive": is_alive, "exitcode": exitcode}

    def _manager_stopping_handler(self):
        """
        Manager informed that it is stopping and should not be restarted.
        """
        self._manager_is_stopping = True

    def _init_watchdog_state(self):
        with self._watchdog_state_lock:
            self._watchdog_state = ttime.time()

    def _register_heartbeat_handler(self, *, value):
        """
        Heartbeat is received. Update the state.
        """
        if value == "alive":
            self._init_watchdog_state()

    # ======================================================================

    def _start_re_manager(self):
        self._re_manager_n_restarts += 1
        self._watchdog_enabled = False
        self._init_watchdog_state()
        # The relay for the previous manager process (killed on restart) is expected to be finished.
        self._finish_manager_msg_relay()
        self._manager_msg_queue, self._manager_msg_relay = self._create_msg_relay("RE Manager Output Relay")
        self._re_manager = self._cls_run_engine_manager(
            conn_watchdog=self._manager_to_watchdog_conn,
            conn_worker=self._worker_conn,
            config=self._config_manager,
            name="RE Manager Process",
            msg_queue=self._manager_msg_queue,
            log_level=self._log_level,
            number_of_restarts=self._re_manager_n_restarts,
        )
        self._re_manager.start()

    def run(self):
        logging.basicConfig(level=max(logging.WARNING, self._log_level))
        setup_loggers(log_level=self._log_level)
        # Requests
        self._comm_to_manager.add_method(self._watchdog_enable_handler, "watchdog_enable")
        self._comm_to_manager.add_method(self._start_re_worker_handler, "start_re_worker")
        self._comm_to_manager.add_method(self._join_re_worker_handler, "join_re_worker")
        self._comm_to_manager.add_method(self._kill_re_worker_handler, "kill_re_worker")
        self._comm_to_manager.add_method(self._is_worker_alive_handler, "is_worker_alive")
        # Notifications
        self._comm_to_manager.add_method(self._manager_stopping_handler, "manager_stopping")
        self._comm_to_manager.add_method(self._register_heartbeat_handler, "heartbeat")

        self._comm_to_manager.start()

        self._start_re_manager()

        while True:
            # Primitive implementation of the loop that restarts the process.
            self._re_manager.join(0.1)  # Small timeout

            if self._manager_is_stopping and not self._re_manager.is_alive():
                break  # Exit if the program was actually stopped (process joined)

            if not self._watchdog_enabled:
                continue

            with self._watchdog_state_lock:
                time_passed = ttime.time() - self._watchdog_state

            # Interval is used to protect the system from restarting in case of clock issues.
            # It may be a better idea to implement a ticker in a separate thread to act as
            #   a clock to be completely independent from system clock.
            t_min, t_max = self._heartbeat_timeout, self._heartbeat_timeout + 10.0
            if (time_passed >= t_min) and (time_passed <= t_max) and not self._manager_is_stopping:
                logger.error("Timeout detected by Watchdog. RE Manager malfunctioned and must be restarted")
                self._re_manager.kill()
                self._re_manager.join(1)
                self._finish_manager_msg_relay()
                self._start_re_manager()

        self._comm_to_manager.stop()

        # Copy the remaining output of the processes
        msg_relays = [self._finish_manager_msg_relay(), self._finish_worker_msg_relay()]
        for msg_relay in msg_relays:
            if msg_relay is not None:
                msg_relay.join(timeout=3)

        logger.info("RE Watchdog is stopped")


class AtTerm:
    def __init__(self):
        """
        Replaces the standard handler for SIGTERM (not SIGKILL). Executes the list of
        registered functions before calling the standard handler.

        Examples
        --------

        .. code-block::

            # Configuring the AtTerm object
            atterm = AtTerm()

            # Somewhere at the beginning of the program
            atterm.replace_sigterm_handler()

            # Register functions to be executed at SIGTERM
            def cleanup():
                # <some code>

            atterm.register(cleanup)
        """
        self._sigterm_standard_handler = None
        self._registered_funcs = []

    def _sigterm_custom_handler(self, signum, frame):
        logger.info("Terminating the process ...")
        for func in reversed(self._registered_funcs):
            func()
        signal.signal(signal.SIGTERM, self._sigterm_standard_handler)
        sys.exit(1)

    def replace_sigterm_handler(self):
        """
        Replaces standard handler for SIGTERM with the custom handler. The custom
        handler calls the standard handler after calling all registered functions
        in the reverse order.
        """
        self._sigterm_standard_handler = signal.getsignal(signal.SIGTERM)
        signal.signal(signal.SIGTERM, self._sigterm_custom_handler)

    def register(self, func):
        """
        Register a function (signature has no parameters and returns no values).
        Registered functions are executed in reverse order when processing 'SIGTERM'.
        """
        self._registered_funcs.append(func)


def start_manager():
    s_enc = (
        "Encryption for ZeroMQ communication server may be enabled by setting the value of\n"
        "'QSERVER_ZMQ_PRIVATE_KEY_FOR_SERVER' environment variable to a valid private key\n"
        "(z85-encoded 40 character string):\n\n"
        "    export QSERVER_ZMQ_PRIVATE_KEY_FOR_SERVER='<private_key>'\n\n"
        "A public/private key pair may be generated by running 'qserver-zmq-keys'. If RE Manager is\n"
        "configured to use encrypted channel, the encryption must also be enabled at the client side\n"
        "using the public key from the generated pair. Encryption is disabled by default."
    )

    def formatter(prog):
        # Set maximum width such that printed help mostly fits in the RTD theme code block (documentation).
        return argparse.RawDescriptionHelpFormatter(prog, max_help_position=20, width=90)

    atterm = AtTerm()
    atterm.replace_sigterm_handler()

    parser = argparse.ArgumentParser(
        description=f"Start Run Engine (RE) Manager\nbluesky-queueserver version {__version__}\n\n{s_enc}",
        formatter_class=formatter,
    )

    parser.add_argument(
        "--config",
        dest="config_path",
        type=str,
        default=None,
        help="Path to a YML config file or a directory containing multiple config files. The path passed "
        "as a parameter overrides the path set using QSERVER_CONFIG environment variable. The config path "
        "must point to an existing file or directory (may be empty), otherwise the manager can not "
        "be started.",
    )

    parser.add_argument(
        "--zmq-control-addr",
        dest="zmq_control_addr",
        type=str,
        default=None,
        help="The address of ZMQ server (control connection). The parameter overrides the address defined by "
        "the environment variable QSERVER_ZMQ_CONTROL_ADDRESS_FOR_SERVER. The default address is used if "
        "the parameter or the environment variable is not defined. Address format: 'tcp://*:60615' "
        f"(default: {default_zmq_control_address_for_server!r}).",
    )

    parser.add_argument(
        "--zmq-encoding",
        dest="zmq_encoding",
        type=str,
        default=None,
        help="The encoding used for 0MQ communication. The encoding must match the encoding used by RE Manager. "
        "The parameter value overrides the value set by QSERVER_ZMQ_ENCODING_FOR_SERVER environment variable. "
        "The parameter sets encoding used by all 0MQ sockets. "
        "The supported values: 'json' (default) or 'msgpack'.",
    )

    parser.add_argument(
        "--startup-profile",
        dest="startup_profile",
        type=str,
        help="The name of IPython profile used to find the location of startup files. Example: if IPython is "
        "configured to look for profiles in '~/.ipython' directory (default behavior) and the profile "
        "name is 'testing', then RE Manager will look for startup files in "
        "'~/.ipython/profile_testing/startup' directory. If IPython-based worker is used, the code in "
        "the startup profile or the default profile is always executed before running "
        "a startup module or a script",
    )

    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--startup-module",
        dest="startup_module",
        type=str,
        help="The name of the module with startup code. The module is imported each time the RE Worker "
        "environment is opened. Example: 'some.startup.module'. Paths to the list of existing "
        "plans and devices (--existing-plans-and-devices) and user group permissions "
        "(--user-group-permissions) must be explicitly specified if this option is used.",
    )

    group.add_argument(
        "--startup-script",
        dest="startup_script",
        type=str,
        help="The path to the script with startup code. The script is loaded each time the RE Worker "
        "environment is opened. Example: '~/startup/scripts/scripts.py'. Paths to the list of existing "
        "plans and devices (--existing-plans-and-devices) and user group permissions "
        "(--user-group-permissions) must be explicitly specified if this option is used.",
    )

    group.add_argument(
        "--startup-dir",
        dest="startup_dir",
        type=str,
        help="Path to directory that contains a set of startup files (*.py and *.ipy). All the scripts "
        "in the directory will be sorted in alphabetical order of their names and loaded in "
        "the Run Engine Worker environment. The set of startup files may be located in any accessible "
        "directory. The value is ignored if --startup-profile is specified.",
    )

    parser.add_argument(
        "--ignore-invalid-plans",
        dest="ignore_invalid_plans",
        type=str,
        choices=["ON", "OFF"],
        default="OFF",
        help="Ignore plans with unsupported signatures When loading startup code or executing scripts. "
        "The default behavior is to raise an exception. If the parameter is set, the message is printed for each "
        "invalid plan and only plans that were processed correctly are included in the list of existing plans "
        "(default: %(default)s).",
    )

    parser.add_argument(
        "--device-max-depth",
        dest="device_max_depth",
        type=int,
        default=0,
        help="Default maximum depth for devices included in the list of existing devices: "
        "0 - unlimited depth (full tree of subdevices is included for all devices except areadetectors), "
        "1 - only top level devices are included, 2 - top level devices and subdevices are included, etc. "
        "(default: %(default)s).",
    )

    parser.add_argument(
        "--existing-plans-devices",
        dest="existing_plans_and_devices_path",
        type=str,
        help="Path to file that contains the list of existing plans and devices. "
        "The path may be a relative path to the profile collection directory. "
        "If the path is directory, then the default file name "
        "'existing_plans_and_devices.yaml' is used.",
    )

    parser.add_argument(
        "--update-existing-plans-devices",
        dest="update_existing_plans_devices",
        type=str,
        choices=["NEVER", "ENVIRONMENT_OPEN", "ALWAYS"],
        default="ENVIRONMENT_OPEN",
        help="Select when the list of existing plans and devices stored on disk should be "
        "updated. The available choices are not to update the stored lists (NEVER), update "
        "the lists when the environment is opened (ENVIRONMENT_OPEN) or update the lists each "
        "the lists are changed (ALWAYS) "
        "(default: %(default)s)",
    )

    parser.add_argument(
        "--user-group-permissions",
        dest="user_group_permissions_path",
        type=str,
        help="Path to file that contains lists of plans and devices available to users. "
        "The path may be a relative path to the profile collection directory. "
        "If the path is a directory, then the default file name "
        "'user_group_permissions.yaml' is used.",
    )

    parser.add_argument(
        "--user-group-permissions-reload",
        dest="user_group_permissions_reload",
        type=str,
        choices=["NEVER", "ON_REQUEST", "ON_STARTUP"],
        default="ON_STARTUP",
        help="Select when user group permissions are reloaded from disk. Options: 'NEVER' - "
        "RE Manager never attempts to load permissions from disk file. If permissions fail to load "
        "from Redis, they are loaded from disk at the first startup of RE Manager or on request. "
        "'ON_REQUEST' - permissions are loaded from disk file when requested by 'permission_reload' API call. "
        "'ON_STARTUP' - permissions are loaded from disk each time RE Manager is started or when "
        "'permission_reload' API request is received "
        "(default: %(default)s)",
    )

    parser.add_argument(
        "--enable-queue",
        dest="enable_queue",
        type=str,
        choices=["ON", "OFF"],
        default="ON",
        help="Enable (ON) or disable (OFF) queue operations. If disabled, API requests for editing, "
        "starting and stopping the queue are rejected and 'queue_get' returns an empty queue. "
        "The contents of the queue in persistent storage are preserved. The 'queue_item_execute' API "
        "remains functional. The parameter can be also set using QSERVER_ENABLE_QUEUE environment "
        "variable (default: %(default)s).",
    )

    parser.add_argument(
        "--enable-script-upload",
        dest="enable_script_upload",
        type=str,
        choices=["ON", "OFF"],
        default="ON",
        help="Enable (ON) or disable (OFF) 'script_upload' API. The API allows clients to execute "
        "arbitrary code in the worker environment and should be enabled only when access to it is "
        "properly secured and managed. The parameter can be also set using QSERVER_ENABLE_SCRIPT_UPLOAD "
        "environment variable (default: %(default)s).",
    )

    parser.add_argument(
        "--redis-addr",
        dest="redis_addr",
        type=str,
        default="localhost",
        help="The address of Redis server, e.g. 'localhost', '127.0.0.1', 'localhost:6379', 'localhost:6379/0'."
        "(default: %(default)s). ",
    )

    parser.add_argument(
        "--redis-name-prefix",
        dest="redis_name_prefix",
        type=str,
        default=None,
        help="DEPRECATED: the parameter will be removed in future releases. Use '--storage-name-prefix' instead.",
    )

    parser.add_argument(
        "--storage-backend",
        dest="storage_backend",
        type=str,
        choices=["redis", "sqlite"],
        default="redis",
        help="Persistent storage backend used by RE Manager (default: %(default)s).",
    )

    parser.add_argument(
        "--sqlite-path",
        dest="sqlite_path",
        type=str,
        default=None,
        help="Path to SQLite database file used as persistent storage if '--storage-backend=sqlite'. "
        "The file is created if it does not exist. If not set, the database is created in "
        "the OS-specific user state directory. Keys are prefixed with '--storage-name-prefix'.",
    )

    parser.add_argument(
        "--storage-name-prefix",
        dest="storage_name_prefix",
        type=str,
        default="qs_default",
        help="The prefix for the names of keys used by RE Manager in persistent storage (Redis or SQLite). "
        "The prefix allows multiple instances of RE Manager to share the same Redis server or "
        "SQLite database (default: %(default)s).",
    )

    group_ip_kernel = parser.add_argument_group(
        "Configure IPython Kernel",
        "The parameters for configuring IPython kernel used by RE Worker. The IPython kernel is\n"
        "created by RE Worker only if '--use-ipython-kernel' is set to 'ON'. Otherwise,\n"
        "the parameters are ignored.",
    )

    group_ip_kernel.add_argument(
        "--use-ipython-kernel",
        dest="use_ipython_kernel",
        type=str,
        choices=["ON", "OFF"],
        default="OFF",
        help="Run the Run Engine worker in IPython kernel (default: %(default)s).",
    )

    group_ip_kernel.add_argument(
        "--ipython-dir",
        dest="ipython_dir",
        type=str,
        help="The path to IPython root directory, which contains profiles. Overrides IPYTHONDIR environment "
        "variable. The parameter is ignored if IPython kernel is not used.",
    )

    group_ip_kernel.add_argument(
        "--ipython-matplotlib",
        dest="ipython_matplotlib",
        type=str,
        help="Default Matplotlib backend, typically 'qt5'. The parameter have the same meaning and accepts "
        "the same values as --matplotlib parameter of IPython. The value is passed directly to IPython kernel. "
        "The parameter is ignored if the worker is running pure Python (--use-ipython-kernel is OFF).",
    )

    group_ip_kernel.add_argument(
        "--ipython-kernel-ip",
        dest="ipython_kernel_ip",
        type=str,
        default="localhost",
        help="IP address for IPython kernel. The IP is passed to the IPython kernel at startup and returned "
        "to clients as part of kernel connection info ('config_get' API). Accepted values are 'localhost' "
        "(sets IP to '127.0.0.1'), 'auto' (attempts to automatically find network IP address of the server), "
        "or an explicitly specified IP address of the server. If the IP address is 'localhost' or '127.0.0.1', "
        "the kernel can not be accessed from remote machines. The parameter is ignored if worker is not using "
        "IPython. Default: %(default)s.",
    )

    group_ip_kernel.add_argument(
        "--ipython-connection-file",
        dest="ipython_connection_file",
        type=str,
        default=None,
        help="Name of the connection file used by IPython kernel. If the file name is specified, the kernel "
        "attempts to load connection parameters from the file. If the file does not exist, the kernel creates "
        "the new file. If the file name is specified, the kernel will use identical connection parameters "
        "each time the environment is reopened and the connected clients (e.g. Jupyter Console) are automatically "
        "resuming connection. If the connection file name is not specified, then the kernel creates a new file "
        "each time the environment is opened and connected clients need to be reconnected. "
        "The parameter can be also set using QSERVER_IPYTHON_KERNEL_CONNECTION_FILE environment variable.",
    )

    group_ip_kernel.add_argument(
        "--ipython-connection-dir",
        dest="ipython_connection_dir",
        type=str,
        default=None,
        help="Name of the directory where IPython kernel is looking for connection files. The default "
        "location of the connection files may found by running 'jupyter --runtime-dir'."
        "The parameter can be also set using QSERVER_IPYTHON_KERNEL_CONNECTION_DIR environment variable",
    )

    group_ip_kernel.add_argument(
        "--ipython-shell-port",
        dest="ipython_shell_port",
        type=str,
        default=None,
        help="The address of the IPython kernel shell port, e.g. 60000. The port is selected randomly."
        "if not specified. The parameter can be also set using QSERVER_IPYTHON_KERNEL_SHELL_PORT "
        "environment variable.",
    )

    group_ip_kernel.add_argument(
        "--ipython-iopub-port",
        dest="ipython_iopub_port",
        type=str,
        default=None,
        help="The address of the IPython kernel iopub port, e.g. 60001. The port is selected randomly."
        "if not specified. The parameter can be also set using QSERVER_IPYTHON_KERNEL_IOPUB_PORT "
        "environment variable.",
    )

    group_ip_kernel.add_argument(
        "--ipython-stdin-port",
        dest="ipython_stdin_port",
        type=str,
        default=None,
        help="The address of the IPython kernel stdin port, e.g. 60002. The port is selected randomly."
        "if not specified. The parameter can be also set using QSERVER_IPYTHON_KERNEL_STDIN_PORT "
        "environment variable.",
    )

    group_ip_kernel.add_argument(
        "--ipython-hb-port",
        dest="ipython_hb_port",
        type=str,
        default=None,
        help="The address of the IPython kernel hb port, e.g. 60003. The port is selected randomly."
        "if not specified. The parameter can be also set using QSERVER_IPYTHON_KERNEL_HB_PORT "
        "environment variable.",
    )

    group_ip_kernel.add_argument(
        "--ipython-control-port",
        dest="ipython_control_port",
        type=str,
        default=None,
        help="The address of the IPython kernel control port, e.g. 60004. The port is selected randomly."
        "if not specified. The parameter can be also set using QSERVER_IPYTHON_KERNEL_CONTROL_PORT "
        "environment variable.",
    )

    parser.add_argument(
        "--permitted-re-metadata-keys",
        dest="permitted_re_metadata_keys",
        type=str,
        nargs="+",
        default=["/scan_id", "/versions"],
        help="A list of permitted RE metadata keys. Keys are configured in the form of unix paths, and "
        "recursively apply to all subkeys. For example, the default of '/' will permit reading of all "
        "metadata keys. A value of '/key1' will permit reading of 'key1' and all its subkeys, but not 'key2'. "
        "A value of '/key1/subkey' will permit reading of 'subkey' and all its subkeys, but not any other "
        "subkeys of 'key1', or a 'key2'. This paremeter can also be set using QSERVER_PERMITTED_RE_METADATA_KEYS "
        "environment variable, where the keys are separated by colons.",
    )

    group_console_output = parser.add_argument_group(
        "Configure console output",
        "The arguments allow to configure printing and publishing of the console output\n"
        "generated by RE Manager. The arguments allow to set the address of 0MQ socket\n"
        "and enable/disable printing and/or publishing of the console output.",
    )

    group_console_output.add_argument(
        "--zmq-info-addr",
        dest="zmq_info_addr",
        type=str,
        default=None,
        help="The address of ZMQ PUB socket used for publishing console output, status info, and "
        "progress updates. The parameter overrides the address defined by the environment variable "
        "'QSERVER_ZMQ_INFO_ADDRESS_FOR_SERVER'. The default address is used if the parameter or the environment "
        " variable is not defined. Address format: 'tcp://*:60625' "
        f"(default: {default_zmq_info_address_for_server}).",
    )

    group_console_output.add_argument(
        "--zmq-publish-console",
        dest="zmq_publish_console",
        type=str,
        choices=["ON", "OFF"],
        default="OFF",
        help="Enable (ON) or disable (OFF) publishing of console output to 0MQ (default: %(default)s).",
    )

    group_console_output.add_argument(
        "--zmq-publish-info",
        dest="zmq_publish_info",
        type=str,
        choices=["ON", "OFF"],
        default="OFF",
        help="Enable (ON) or disable (OFF) publishing of info/status updates to 0MQ (default: %(default)s).",
    )

    group_console_output.add_argument(
        "--zmq-stream-device-progress",
        dest="zmq_stream_device_progress",
        type=str,
        choices=["ON", "OFF"],
        default="OFF",
        help="Enable (ON) or disable (OFF) publishing of optional RunEngine device progress updates "
        "(waiting/watcher updates, e.g. motor position during motion) to 0MQ. This parameter is "
        "only effective when --zmq-publish-info=ON; it is ignored otherwise (default: %(default)s).",
    )

    group_console_output.add_argument(
        "--zmq-stream-logs",
        dest="zmq_stream_logs",
        type=str,
        choices=["ON", "OFF"],
        default="OFF",
        help="Enable (ON) or disable (OFF) publishing of log messages from the worker environment "
        "to 0MQ (info channel, 'log_message' key). All messages reaching the root logger are "
        "published; clients may filter messages by logger name or level. Logger levels are not "
        "changed by RE Manager. This parameter is only effective when --zmq-publish-info=ON; "
        "it is ignored otherwise (default: %(default)s).",
    )

    group_console_output.add_argument(
        "--console-output",
        dest="console_output",
        type=str,
        choices=["ON", "OFF"],
        default="ON",
        help="Enable (ON) or disable (OFF) printing of console output in the Re Manager terminal. "
        "(default: %(default)s)",
    )

    group_verbosity = parser.add_argument_group(
        "Logging verbosity settings",
        "The default logging settings (loglevel=INFO) provide optimal amount of data to monitor\n"
        "the operation of RE Manager. Select '--verbose' option to see detailed data on received and\n"
        "sent messages, added and executed plans, etc. Use options '--quiet' and '--silent'\n"
        "to see only warnings and error messages or disable logging output.",
    )
    group_v = group_verbosity.add_mutually_exclusive_group()
    group_v.add_argument(
        "--verbose",
        dest="logger_verbose",
        action="store_true",
        help="Set logger level to DEBUG.",
    )
    group_v.add_argument(
        "--quiet",
        dest="logger_quiet",
        action="store_true",
        help="Set logger level to WARNING.",
    )
    group_v.add_argument(
        "--silent",
        dest="logger_silent",
        action="store_true",
        help="Disables logging output.",
    )

    args = parser.parse_args()

    settings = Settings(parser=parser, args=args)

    # The queue is used only by the threads of the main process. The output of RE Manager and
    #   RE Worker processes is relayed to this queue from separate per-process queues.
    msg_queue = queue.Queue()
    setup_console_output_redirection(msg_queue)

    log_level = settings.console_logging_level
    # The root handler created before the output was redirected (in 'Settings') writes directly
    #   to the terminal, bypassing the console output stream.
    logging.basicConfig(level=max(logging.WARNING, log_level), force=True)
    setup_loggers(log_level=log_level)

    # Optionally save settings to a YAML file (used for testing)
    save_settings_to_file(settings)

    stream_publisher = PublishZMQStreamOutput(
        msg_queue=msg_queue,
        console_output_on=settings.print_console_output,
        zmq_publish_console=settings.zmq_publish_console,
        zmq_publish_info=settings.zmq_publish_info,
        zmq_publish_addr=settings.zmq_info_addr,
        encoding=settings.zmq_encoding,
    )

    zmq_publish_on = settings.zmq_publish_console or settings.zmq_publish_info
    if zmq_publish_on:
        # Wait for a short period to allow monitoring applications to connect.
        ttime.sleep(1)

    stream_publisher.start()

    logger.info("RE Manager configuration:\n%s", settings)

    config_worker = {}
    config_manager = {}

    startup_profile = settings.startup_profile
    startup_dir = settings.startup_dir
    startup_module_name = settings.startup_module
    startup_script_path = settings.startup_script
    ipython_dir = settings.ipython_dir
    use_ipython_kernel = settings.use_ipython_kernel
    demo_mode = settings.demo_mode

    if demo_mode and use_ipython_kernel:
        # Create demo profile for IPython with simulated startup files
        try:
            sdir = startup_dir or profile_name_to_startup_dir(startup_profile, ipython_dir)
            create_demo_ipython_profile(sdir)
            logger.info("Temporary IPython profile was created (%r)", sdir)
        except Exception as ex:
            logger.exception(ex)
            return 1

    # Primitive error processing: make sure that all essential data exists.
    if startup_dir is not None:
        if not os.path.exists(startup_dir):
            logger.error("Startup directory '%s' does not exist", startup_dir)
            ttime.sleep(0.01)
            return 1
        if not os.path.isdir(startup_dir):
            logger.error("Startup directory '%s' is not a directory", startup_dir)
            ttime.sleep(0.01)
            return 1

    # # Check if startup script exists (if it is specified)
    # if startup_script_path is not None:
    #     if not os.path.isfile(startup_script_path):
    #         logger.error("The startup script '%s' is not found.", startup_script_path)
    #         ttime.sleep(0.01)
    #         return 1

    # # Check if startup script exists (if it is specified)
    # if startup_module_name is not None:
    #     if importlib.util.find_spec(startup_module_name) is None:
    #         logger.error("The startup module '%s' is not found.", startup_module_name)
    #         ttime.sleep(0.01)
    #         return 1

    if not settings.existing_plans_and_devices_path:
        logger.error(
            "The path to the list of existing plans and devices (--existing-plans-and-devices) is not specified."
        )
        ttime.sleep(0.01)
        return 1

    if not settings.user_group_permissions_path:
        logger.error(
            "The path to the file containing user group permissions (--user-group-permissions) is not specified."
        )
        ttime.sleep(0.01)
        return 1

    ipython_kernel_ip = settings.ipython_kernel_ip
    if ipython_kernel_ip not in ("localhost", "auto") and not re.search(
        r"^(?:[0-9]{1,3}\.){3}[0-9]{1,3}$", ipython_kernel_ip
    ):
        logger.error(
            f"Invalid IPython kernel IP Address {ipython_kernel_ip!r}. "
            "Acceptable values: 'localhost', 'auto' or a string representing an IP address"
        )

    config_worker["device_max_depth"] = settings.device_max_depth
    config_worker["use_ipython_kernel"] = settings.use_ipython_kernel

    config_worker["startup_profile"] = startup_profile
    config_worker["startup_dir"] = startup_dir
    config_worker["startup_module_name"] = startup_module_name
    config_worker["startup_script_path"] = startup_script_path
    config_worker["ipython_dir"] = ipython_dir
    config_worker["ipython_kernel_ip"] = ipython_kernel_ip
    config_worker["ipython_matplotlib"] = settings.ipython_matplotlib
    config_worker["ipython_connection_file"] = settings.ipython_connection_file
    config_worker["ipython_connection_dir"] = settings.ipython_connection_dir
    config_worker["ipython_shell_port"] = settings.ipython_shell_port
    config_worker["ipython_iopub_port"] = settings.ipython_iopub_port
    config_worker["ipython_stdin_port"] = settings.ipython_stdin_port
    config_worker["ipython_hb_port"] = settings.ipython_hb_port
    config_worker["ipython_control_port"] = settings.ipython_control_port
    config_worker["ignore_invalid_plans"] = settings.ignore_invalid_plans
    config_worker["permitted_re_metadata_keys"] = settings.permitted_re_metadata_keys
    config_worker["zmq_stream_device_progress"] = settings.zmq_stream_device_progress and settings.zmq_publish_info
    config_worker["zmq_stream_logs"] = settings.zmq_stream_logs and settings.zmq_publish_info

    existing_pd_path = settings.existing_plans_and_devices_path
    if not existing_pd_path:
        logger.error("The location for list of plans and devices is not specified.")
        ttime.sleep(0.01)
        return 1
    else:
        dname, _ = os.path.split(existing_pd_path)
        if not os.path.isdir(dname):
            logger.error(
                "The directory for list of plans and devices ('%s') does not exist. "
                "Create the directory manually and restart RE Manager.",
                dname,
            )
            ttime.sleep(0.01)
            return 1
        elif not os.path.isfile(existing_pd_path):
            logger.warning(
                "The file with the list of allowed plans and devices ('%s') does not exist. "
                "The manager will be started with empty list. The list will be populated after "
                "RE worker environment is opened the first time.",
                existing_pd_path,
            )

    user_group_pd_path = settings.user_group_permissions_path
    if not user_group_pd_path:
        logger.error(
            "The file with user permissions was not found at "
            "'%s'. User groups are not defined. USERS WILL NOT BE ABLE TO SUBMIT PLANS OR "
            "EXECUTE ANY OTHER OPERATIONS THAT REQUIRE PERMISSIONS.",
            user_group_pd_path,
        )

    config_worker["existing_plans_and_devices_path"] = existing_pd_path
    config_manager["existing_plans_and_devices_path"] = existing_pd_path
    config_manager["user_group_permissions_path"] = user_group_pd_path

    config_worker["update_existing_plans_devices"] = settings.update_existing_plans_devices
    config_manager["user_group_permissions_reload"] = settings.user_group_permissions_reload

    config_manager["zmq_addr"] = settings.zmq_control_addr
    config_manager["zmq_private_key"] = settings.zmq_private_key
    config_manager["zmq_encoding"] = settings.zmq_encoding

    config_manager["redis_addr"] = settings.redis_addr
    config_manager["storage_name_prefix"] = settings.storage_name_prefix
    config_manager["storage_backend"] = settings.storage_backend
    config_manager["sqlite_path"] = settings.sqlite_path

    config_manager["use_ipython_kernel"] = settings.use_ipython_kernel
    config_manager["enable_queue"] = settings.enable_queue
    config_manager["enable_script_upload"] = settings.enable_script_upload

    config_manager["lock_key_emergency"] = settings.emergency_lock_key

    wp = WatchdogProcess(
        config_worker=config_worker, config_manager=config_manager, msg_queue=msg_queue, log_level=log_level
    )
    try:

        def kill_all_processes():
            if wp._re_worker and wp._re_worker.is_alive():
                wp._re_worker.kill()
            if wp._re_manager and wp._re_manager.is_alive():
                wp._re_manager.kill()

        # Make sure that all processes are killed before exit
        atexit.register(kill_all_processes)
        atterm.register(kill_all_processes)

        wp.run()
    except KeyboardInterrupt:
        logger.info("The program was manually stopped")
    except Exception as ex:
        logger.exception(ex)
    finally:
        # Print and publish the remaining messages (the publishing thread is a daemon).
        stream_publisher.finish()
