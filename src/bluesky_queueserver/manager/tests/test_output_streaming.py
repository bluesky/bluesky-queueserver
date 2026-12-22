import asyncio
import logging
import multiprocessing
import queue
import sys
import threading
import time as ttime

import pytest

from bluesky_queueserver.manager.comms import ZMQEncoding, process_zmq_encoding_name
from bluesky_queueserver.manager.output_streaming import (
    ConsoleOutputStream,
    MsgQueueRelay,
    PublishZMQStreamOutput,
    ReceiveConsoleOutput,
    ReceiveConsoleOutputAsync,
    ReceiveSystemInfo,
    ReceiveSystemInfoAsync,
    _ReceiveZMQStreamOutputAsync,
    push_info_to_msg_queue,
    setup_console_output_redirection,
    setup_log_streaming,
)


def test_ConsoleOutputStream_1():
    """
    Basic test for ``ConsoleOutputStream`` class
    """
    queue = multiprocessing.Queue()
    cos = ConsoleOutputStream(msg_queue=queue)

    msgs = ["message-one\n", "message-two\n", "message-three\n"]
    for msg in msgs:
        cos.write(msg)

    for msg in msgs:
        msg_in_queue = queue.get(timeout=1)  # Timeout is just in case
        assert isinstance(msg_in_queue["time"], float)
        assert msg_in_queue["msg"] == msg


@pytest.fixture
def sys_stdout_stderr_restore():
    """
    Saves and restores ``sys.stdout`` and ``sys.stderr`` in case they are overridden in the test.
    """
    # Save references to stdout and stderr
    _stdout = sys.stdout
    _stderr = sys.stderr

    # Now 'sys.stdout' and 'sys.stderr' can be overridden
    yield

    # Restore to the original
    sys.stdout = _stdout
    sys.stderr = _stderr


def test_setup_console_output_redirection_1(sys_stdout_stderr_restore):
    """
    Test for ``setup_console_output_redirection``.
    """
    queue = multiprocessing.Queue()
    setup_console_output_redirection(msg_queue=queue)

    msgs = ["message-one", "message-two", "message-three"]

    # Printing to redirected stream
    for msg in msgs:
        print(msg)

    # Note: print statement results in two messages:
    #      (1) printed text
    #      (2) automatically inserted "\n"
    for msg in msgs:
        # Message itself
        msg_in_queue = queue.get(timeout=1)  # Timeout is just in case
        assert isinstance(msg_in_queue["time"], float)
        assert msg_in_queue["msg"] == msg

        # "\n"
        msg_in_queue = queue.get(timeout=1)  # Timeout is just in case
        assert isinstance(msg_in_queue["time"], float)
        assert msg_in_queue["msg"] == "\n"


# fmt: off
@pytest.mark.parametrize("channel", ["console", "info"])
@pytest.mark.parametrize("zmq_encoding", ["json", "msgpack"])
@pytest.mark.parametrize("console_output_on, zmq_publish_on, sub, unsub, period, timeout, n_timeouts", [
    (True, True, False, False, 0, None, 0),
    (True, False, False, False, 0, None, 0),
    (False, True, False, False, 0, None, 0),
    (False, False, False, False, 0, None, 0),
    (True, True, False, False, 0.5, None, 0),
    (True, True, False, False, 1.2, None, 3),
    (True, True, False, False, 1.2, 500, 6),  # Timeout is in ms (500 == 0.5 s)
    (True, True, False, False, 0.55, 500, 3),
    (True, True, True, False, 0, None, 0),  # Explicitly subscribe
    (True, True, True, True, 0, None, 0),   # Explicitly subscribe, then unsubscribe
])
# fmt: on
# TODO: this test may need to be changed to run more reliably on CI
@pytest.mark.xfail(reason="Test often fails when run on CI, but expected to pass locally")
def test_ReceiveConsoleOutput_1(
    capfd, console_output_on, zmq_publish_on, sub, unsub, period, timeout, n_timeouts, zmq_encoding, channel
):
    """
    Tests for ``ReceiveConsoleOutput``, ``ReceiveSystemInfo`` and ``PublishZMQStreamOutput``.
    """
    zmq_port = 61223  # Arbitrary port
    zmq_topic_console = "testing_topic_console"
    zmq_topic_info = "testing_topic_info"

    zmq_publish_addr = f"tcp://*:{zmq_port}"
    zmq_subscribe_addr = f"tcp://localhost:{zmq_port}"

    queue = multiprocessing.Queue()

    pco = PublishZMQStreamOutput(
        msg_queue=queue,
        console_output_on=console_output_on,
        zmq_publish_console=zmq_publish_on,
        zmq_publish_info=zmq_publish_on,
        zmq_publish_addr=zmq_publish_addr,
        zmq_topic_console=zmq_topic_console,
        zmq_topic_info=zmq_topic_info,
        encoding=zmq_encoding,
    )

    class ReceiveMessages(threading.Thread):
        def __init__(self, *, receiver_class, zmq_subscribe_addr, zmq_topic, encoding):
            super().__init__()
            self._rco = receiver_class(
                zmq_subscribe_addr=zmq_subscribe_addr, zmq_topic=zmq_topic, encoding=encoding
            )
            self._exit = False
            self.received_msgs = []
            self.n_timeouts = 0

        def run(self):
            while True:
                try:
                    _ = {} if (timeout is None) else {"timeout": timeout}
                    msg = self._rco.recv(**_)
                    self.received_msgs.append(msg)
                except TimeoutError:
                    self.n_timeouts += 1
                if self._exit:
                    break

        def stop(self):
            self._exit = True

        def subscribe(self):
            self._rco.subscribe()

        def unsubscribe(self):
            self._rco.unsubscribe()

    rm_console = ReceiveMessages(
        receiver_class=ReceiveConsoleOutput,
        zmq_subscribe_addr=zmq_subscribe_addr,
        zmq_topic=zmq_topic_console,
        encoding=zmq_encoding,
    )

    rm_info = ReceiveMessages(
        receiver_class=ReceiveSystemInfo,
        zmq_subscribe_addr=zmq_subscribe_addr,
        zmq_topic=zmq_topic_info,
        encoding=zmq_encoding,
    )

    pco.start()

    if sub:
        rm_console.subscribe()
        rm_info.subscribe()
    if unsub:
        rm_console.unsubscribe()
        rm_info.unsubscribe()
    if not sub and not unsub:
        rm_console.start()
        rm_info.start()

    msgs = ["message-one\n", "message-two\n", "message-three\n"]
    for msg in msgs:
        queue.put({"channel": channel, "time": ttime.time(), "msg": msg})
        ttime.sleep(period)

    # Wait for all messages to be sent
    ttime.sleep(0.1)
    pco.stop()
    # Wait for all message to be received and for the publishing thread to exit.
    ttime.sleep(pco._polling_timeout * 2)

    if sub or unsub:
        rm_console.start()
        rm_info.start()
        ttime.sleep(pco._polling_timeout * 2)

    rm_console.stop()
    rm_info.stop()
    rm_console.join()
    rm_info.join()

    if channel == "console":
        rm = rm_console
        rm_no_msg = rm_info
    elif channel == "info":
        rm = rm_info
        rm_no_msg = rm_console

    if zmq_publish_on and not unsub:
        assert len(rm.received_msgs) == 3
        assert len(rm_no_msg.received_msgs) == 0
        for msg_received, msg in zip(rm.received_msgs, msgs):
            assert isinstance(msg_received["time"], float)
            assert msg_received["msg"] == msg
    else:
        assert len(rm_console.received_msgs) == 0
        assert len(rm_info.received_msgs) == 0

    captured = capfd.readouterr()
    if console_output_on and channel == "console":
        for msg in msgs:
            assert msg in captured.out
    else:
        assert captured.out == ""

    # There is one extra timeout needed to exit the loop
    assert rm.n_timeouts == n_timeouts + 1


# fmt: off
@pytest.mark.parametrize("channel", ["console", "info"])
@pytest.mark.parametrize("zmq_encoding", ["json", "msgpack"])
@pytest.mark.parametrize("period", [0.5, 1, 1.5])
@pytest.mark.parametrize("cb_type", ["func", "coro"])
# fmt: on
# TODO: this test may need to be changed to run more reliably on CI
@pytest.mark.xfail(reason="Test often fails when run on CI, but expected to pass locally")
def test_ReceiveConsoleOutputAsync_1(period, cb_type, zmq_encoding, channel):
    """
    Basic test for ``ReceiveConsoleOutputAsync`` and ``ReceiveSystemInfoAsync``:
    send and receive 3 messages over 0MQ.
    Send messages with different period (to check if timeout is handled correctly) and
    tests with callbacks in the form of plain function and coroutine.
    """
    timeout = 1000  # Timeout used for waiting for incoming messages

    zmq_port = 61223  # Arbitrary port
    zmq_topic_console = "testing_topic_console"
    zmq_topic_info = "testing_topic_info"

    zmq_publish_addr = f"tcp://*:{zmq_port}"
    zmq_subscribe_addr = f"tcp://localhost:{zmq_port}"

    queue = multiprocessing.Queue()

    pco = PublishZMQStreamOutput(
        msg_queue=queue,
        console_output_on=True,
        zmq_publish_console=True,
        zmq_publish_info=True,
        zmq_publish_addr=zmq_publish_addr,
        zmq_topic_console=zmq_topic_console,
        zmq_topic_info=zmq_topic_info,
        encoding=zmq_encoding,
    )

    pco.start()

    msgs = ["message-one\n", "message-two\n", "message-three\n"]

    rm_console = ReceiveConsoleOutputAsync(
        zmq_subscribe_addr=zmq_subscribe_addr, zmq_topic=zmq_topic_console, timeout=timeout, encoding=zmq_encoding
    )
    rm_info = ReceiveSystemInfoAsync(
        zmq_subscribe_addr=zmq_subscribe_addr, zmq_topic=zmq_topic_info, timeout=timeout, encoding=zmq_encoding
    )
    ttime.sleep(1)  # Important when executed on CI

    async def testing():
        msgs_received_console, msgs_received_info = [], []

        def cb_func_console(msg):
            msgs_received_console.append(msg)

        def cb_func_info(msg):
            msgs_received_info.append(msg)

        async def cb_coro_console(msg):
            msgs_received_console.append(msg)

        async def cb_coro_info(msg):
            msgs_received_info.append(msg)

        if cb_type == "func":
            cb_console, cb_info = cb_func_console, cb_func_info
        elif cb_type == "coro":
            cb_console, cb_info = cb_coro_console, cb_coro_info
        else:
            raise RuntimeError(f"Unknown callback type: {cb_type!r}")

        rm_console.set_callback(cb=cb_console)
        rm_info.set_callback(cb=cb_info)

        for n in range(2):
            # ReceiveConsoleOutputAsync is expected to allow to start and stop acquisition multiple times.
            msgs_received_console.clear()
            msgs_received_info.clear()
            rm_console.start()
            rm_info.start()
            rm_console.start()  # Repeated attempts to start should have no effect
            rm_info.start()

            for msg in msgs:
                queue.put({"channel": channel, "time": ttime.time(), "msg": msg})
                await asyncio.sleep(1)

            rm_console.stop()
            rm_info.stop()

            if channel == "console":
                msgs_received, msgs_received_empty = msgs_received_console, msgs_received_info
            elif channel == "info":
                msgs_received, msgs_received_empty = msgs_received_info, msgs_received_console

            # Wait for all messages to be received. It happens almost instantly when tests are run
            #   locally, but there could be delays when running on CI.
            for _ in range(10):  # 10 seconds should be sufficient in the worst case
                await asyncio.sleep(1)
                if len(msgs_received) == 3:
                    break

            assert len(msgs_received) == 3, f"Attempt #{n + 1}"
            assert len(msgs_received_empty) == 0
            for msg_received, msg in zip(msgs_received, msgs):
                assert isinstance(msg_received["time"], float)
                assert msg_received["msg"] == msg

            # Send an extra message. Acquisition is stopped at this point
            queue.put({"channel": channel, "time": ttime.time(), "msg": "Message is expected to be discarded"})
            await asyncio.sleep(1)

    asyncio.run(testing())

    pco.stop()
    ttime.sleep(1)


@pytest.mark.parametrize("zmq_encoding", ["json", "msgpack"])
def test_ReceiveConsoleOutputAsync_2(zmq_encoding):
    """
    ``ReceiveConsoleOutputAsync``: test various options to subscribe and unsubscribe
    """

    zmq_port = 61223  # Arbitrary port
    zmq_topic = "testing_topic"
    zmq_subscribe_addr = f"tcp://localhost:{zmq_port}"

    rm = ReceiveConsoleOutputAsync(
        zmq_subscribe_addr=zmq_subscribe_addr, zmq_topic=zmq_topic, encoding=zmq_encoding, timeout=100
    )

    assert rm._socket_subscribed is False

    # Test 'subscribe()' and 'unsubscribe()'
    rm.subscribe()
    assert rm._socket_subscribed is True
    rm.unsubscribe()
    assert rm._socket_subscribed is False

    async def testing_1():
        rm.start()
        assert rm._socket_subscribed is True
        rm.stop()
        await asyncio.sleep(1)
        assert rm._socket_subscribed is False

    asyncio.run(testing_1())

    async def testing_2():
        rm.start()
        assert rm._socket_subscribed is True
        rm.stop(unsubscribe=False)
        await asyncio.sleep(1)
        assert rm._socket_subscribed is True
        rm.unsubscribe()
        assert rm._socket_subscribed is False

    asyncio.run(testing_2())

    async def testing_3():
        with pytest.raises(TimeoutError):
            await rm.recv()
        assert rm._socket_subscribed is True
        rm.unsubscribe()
        assert rm._socket_subscribed is False

    asyncio.run(testing_3())


@pytest.mark.parametrize("zmq_encoding", ["json", "msgpack"])
def test_push_info_to_msg_queue_1(zmq_encoding):
    """
    Test for ``push_info_to_msg_queue`` function. The test verifies that messages
    are put to the queue and can be received over 0MQ with correct content.
    """

    zmq_port = 61224  # Arbitrary port
    zmq_topic_console = "testing_topic_console"
    zmq_topic_info = "testing_topic_info"

    zmq_publish_addr = f"tcp://*:{zmq_port}"
    zmq_subscribe_addr = f"tcp://localhost:{zmq_port}"

    queue = multiprocessing.Queue()

    pco = PublishZMQStreamOutput(
        msg_queue=queue,
        console_output_on=True,
        zmq_publish_console=True,
        zmq_publish_info=True,
        zmq_publish_addr=zmq_publish_addr,
        zmq_topic_console=zmq_topic_console,
        zmq_topic_info=zmq_topic_info,
        encoding=zmq_encoding,
    )

    pco.start()

    rm = _ReceiveZMQStreamOutputAsync(
        zmq_subscribe_addr=zmq_subscribe_addr, zmq_topic=zmq_topic_info, encoding=zmq_encoding, timeout=1000
    )
    ttime.sleep(1)  # Important when executed on CI

    async def testing():

        msgs_received = []

        def cb_func(msg):
            msgs_received.append(msg)

        rm.set_callback(cb=cb_func)
        rm.start()

        values_to_send = [{"a": 1}, [1, 2, 3], "simple string", 12345]
        for value in values_to_send:
            push_info_to_msg_queue(key="test_key", msg=value, msg_queue=queue)

        await asyncio.sleep(1)
        rm.stop()

        # Wait for all messages to be received. It happens almost instantly when tests are run
        #   locally, but there could be delays when running on CI.
        for _ in range(10):  # 10 seconds should be sufficient in the worst case
            await asyncio.sleep(1)
            if len(msgs_received) == len(values_to_send):
                break

        assert len(msgs_received) == len(values_to_send)
        for n, msg in enumerate(msgs_received):
            assert "time" in msg
            assert isinstance(msg["time"], float)
            assert "msg" in msg
            assert msg["msg"] == {"test_key": values_to_send[n]}

        # Push extra message to exit the loop
        push_info_to_msg_queue(key="test_key", msg="stop", msg_queue=queue)

    asyncio.run(testing())

    pco.stop()
    ttime.sleep(1)


# fmt: off
@pytest.mark.parametrize("n_msgs, keep_writing", [
    (0, False),
    (1, False),
    (500, False),
    (100, True),
])
# fmt: on
def test_PublishZMQStreamOutput_finish(n_msgs, keep_writing):
    """
    ``PublishZMQStreamOutput.finish()``: the messages remaining in the queue are published
    before the thread exits. The function returns once the queue is empty or after timeout
    if the messages are continuously added to the queue (``keep_writing=True``).
    """
    zmq_port = 61225  # Arbitrary port
    timeout = 1

    msg_queue = queue.Queue()
    pco = PublishZMQStreamOutput(
        msg_queue=msg_queue, console_output_on=False, zmq_publish_addr=f"tcp://*:{zmq_port}"
    )

    rm = ReceiveConsoleOutput(zmq_subscribe_addr=f"tcp://localhost:{zmq_port}", timeout=1000)
    rm.subscribe()
    ttime.sleep(1)  # Important when executed on CI

    stop_writing = threading.Event()

    def writer():
        while not stop_writing.is_set():
            msg_queue.put({"channel": "console", "time": ttime.time(), "msg": "extra\n"})
            ttime.sleep(0.01)

    try:
        pco.start()
        for n in range(n_msgs):
            msg_queue.put({"channel": "console", "time": ttime.time(), "msg": f"message {n}\n"})
        if keep_writing:
            threading.Thread(target=writer, daemon=True).start()

        t0 = ttime.monotonic()
        pco.finish(timeout=timeout)
        dt = ttime.monotonic() - t0
    finally:
        stop_writing.set()

    assert not pco._thread_conn.is_alive()
    if keep_writing:
        assert dt >= timeout
        assert dt < timeout + 1
    else:
        assert dt < timeout
        assert msg_queue.empty()

    msgs = []
    try:
        while True:
            msgs.append(rm.recv()["msg"])
    except TimeoutError:
        pass
    rm.unsubscribe()

    msgs = [_ for _ in msgs if _.startswith("message")]
    assert msgs == [f"message {n}\n" for n in range(n_msgs)]

    # Repeated calls are ignored
    pco.finish()
    pco.stop()


def test_setup_log_streaming_1():
    """
    Test for ``setup_log_streaming``: the handler is attached to the root logger, messages from
    all loggers are published once, logger levels configured in the environment are used and
    not modified.
    """
    names = ["qs_ls_test", "qs_ls_test.child", "qs_ls_test.child.sub", "qs_ls_test_other"]
    saved = {_: (logging.getLogger(_).level, list(logging.getLogger(_).handlers)) for _ in names}
    root_handlers = list(logging.getLogger().handlers)

    msg_queue = queue.Queue()
    try:
        logging.getLogger("qs_ls_test").setLevel(logging.INFO)
        logging.getLogger("qs_ls_test.child").setLevel(logging.DEBUG)

        setup_log_streaming(msg_queue=msg_queue)
        assert logging.getLogger("qs_ls_test").level == logging.INFO
        assert logging.getLogger("qs_ls_test.child").level == logging.DEBUG

        logging.getLogger("qs_ls_test").debug("msg-1")
        logging.getLogger("qs_ls_test").info("msg-2 %d", 2)
        logging.getLogger("qs_ls_test.child").debug("msg-3")
        logging.getLogger("qs_ls_test.child.sub").info("msg-4")
        logging.getLogger("qs_ls_test_other").error("msg-5")

        msgs = []
        while not msg_queue.empty():
            msgs.append(msg_queue.get_nowait())

        assert all(_["channel"] == "info" for _ in msgs)
        records = [_["msg"]["log_message"] for _ in msgs]
        records = [_ for _ in records if _["name"] in names]
        assert [(_["name"], _["level"], _["levelno"], _["message"]) for _ in records] == [
            ("qs_ls_test", "INFO", logging.INFO, "msg-2 2"),
            ("qs_ls_test.child", "DEBUG", logging.DEBUG, "msg-3"),
            ("qs_ls_test.child.sub", "INFO", logging.INFO, "msg-4"),
            ("qs_ls_test_other", "ERROR", logging.ERROR, "msg-5"),
        ]
        for r in records:
            assert isinstance(r["time"], float)
            assert r["module"] == "test_output_streaming"
            assert isinstance(r["lineno"], int)
    finally:
        logging.getLogger().handlers[:] = root_handlers
        for name, (level, handlers) in saved.items():
            logging.getLogger(name).setLevel(level)
            logging.getLogger(name).handlers[:] = handlers


def test_setup_log_streaming_2():
    """
    ``setup_log_streaming``: no handlers are added if there is no queue.
    """
    handlers = list(logging.getLogger().handlers)
    setup_log_streaming(msg_queue=None)
    assert logging.getLogger().handlers == handlers


def test_setup_log_streaming_3():
    """
    ``setup_log_streaming``: messages with custom (unregistered) levels are published with
    the generic level name and the correct numeric level.
    """
    name = "qs_ls_test_custom"
    logger = logging.getLogger(name)
    saved_level, saved_handlers = logger.level, list(logger.handlers)
    root_handlers = list(logging.getLogger().handlers)

    msg_queue = queue.Queue()
    try:
        logger.setLevel(logging.DEBUG)
        setup_log_streaming(msg_queue=msg_queue)

        logger.log(25, "msg-custom")
        logger.debug("msg-debug")

        msgs = []
        while not msg_queue.empty():
            msgs.append(msg_queue.get_nowait())

        records = [_["msg"]["log_message"] for _ in msgs]
        records = [_ for _ in records if _["name"] == name]
        assert [(_["level"], _["levelno"], _["message"]) for _ in records] == [
            ("Level 25", 25, "msg-custom"),
            ("DEBUG", logging.DEBUG, "msg-debug"),
        ]
        # Filtering by a level cutoff
        assert [_["message"] for _ in records if _["levelno"] >= logging.INFO] == ["msg-custom"]
    finally:
        logging.getLogger().handlers[:] = root_handlers
        logger.setLevel(saved_level)
        logger.handlers[:] = saved_handlers


@pytest.mark.parametrize("zmq_encoding", ["json", "msgpack", None])
def test_ConsoleOutput_zmq_encoding_1(zmq_encoding):
    """
    Thest that zmq_encoding option is correctly processed in all classes for console output streaming.
    """
    params = {} if zmq_encoding is None else {"encoding": zmq_encoding}
    encoding = process_zmq_encoding_name(zmq_encoding) if zmq_encoding else ZMQEncoding.JSON

    queue = multiprocessing.Queue()

    pco = PublishZMQStreamOutput(msg_queue=queue, **params)
    assert pco._encoding == encoding

    rco1 = ReceiveConsoleOutput(**params)
    assert rco1._encoding == encoding

    rco2 = ReceiveConsoleOutputAsync(**params)
    assert rco2._encoding == encoding


# =======================================================================================
#                              Class 'MsgQueueRelay'


def test_MsgQueueRelay_01():
    """
    ``MsgQueueRelay``: messages are relayed in the original order. The thread exits after
    ``finish()`` is called.
    """
    src_queue, dst_queue = multiprocessing.Queue(), queue.Queue()
    relay = MsgQueueRelay(src_queue=src_queue, dst_queue=dst_queue)
    relay.start()

    msgs = [{"msg": f"message-{n}"} for n in range(100)]
    for msg in msgs:
        src_queue.put(msg)

    msgs_received = [dst_queue.get(timeout=5) for _ in msgs]
    assert msgs_received == msgs
    assert relay.is_alive()

    relay.finish()
    relay.join(timeout=5)
    assert not relay.is_alive()
    assert dst_queue.empty()


def test_MsgQueueRelay_02():
    """
    ``MsgQueueRelay``: all messages remaining in the source queue are relayed after ``finish()``
    is called. In the test, ``finish()`` is called before the thread is started.
    """
    src_queue, dst_queue = multiprocessing.Queue(), queue.Queue()

    msgs = [{"msg": f"message-{n}"} for n in range(1000)]
    for msg in msgs:
        src_queue.put(msg)
    ttime.sleep(0.5)  # Wait until the messages are written to the pipe

    relay = MsgQueueRelay(src_queue=src_queue, dst_queue=dst_queue)
    relay.finish()
    relay.start()
    relay.join(timeout=5)
    assert not relay.is_alive()

    msgs_received = []
    while not dst_queue.empty():
        msgs_received.append(dst_queue.get_nowait())
    assert msgs_received == msgs


def test_MsgQueueRelay_03():
    """
    ``MsgQueueRelay``: the thread exits promptly if ``finish()`` is called and the source queue is empty.
    """
    src_queue, dst_queue = multiprocessing.Queue(), queue.Queue()
    relay = MsgQueueRelay(src_queue=src_queue, dst_queue=dst_queue)
    relay.start()

    t_start = ttime.monotonic()
    relay.finish()
    relay.join(timeout=5)
    assert not relay.is_alive()
    assert ttime.monotonic() - t_start < 1


def test_MsgQueueRelay_04():
    """
    ``MsgQueueRelay``: copying of the remaining messages is limited by ``drain_timeout``
    if messages keep arriving.
    """
    src_queue, dst_queue = multiprocessing.Queue(), queue.Queue()
    relay = MsgQueueRelay(src_queue=src_queue, dst_queue=dst_queue, drain_timeout=0.5)
    relay.start()

    stop_writing = threading.Event()

    def writer():
        while not stop_writing.is_set():
            src_queue.put({"msg": "message"})
            ttime.sleep(0.01)

    th = threading.Thread(target=writer, daemon=True)
    th.start()
    ttime.sleep(0.2)

    try:
        t_start = ttime.monotonic()
        relay.finish()
        relay.join(timeout=5)
        assert not relay.is_alive()
        assert 0.4 < ttime.monotonic() - t_start < 1.5
    finally:
        stop_writing.set()
        th.join()


def test_MsgQueueRelay_05():
    """
    ``MsgQueueRelay``: the thread exits if the source queue can not be read (e.g. the queue is closed)
    without waiting for ``finish()``. Otherwise the thread keeps polling the queue in a busy loop.
    """
    src_queue, dst_queue = multiprocessing.Queue(), queue.Queue()
    relay = MsgQueueRelay(src_queue=src_queue, dst_queue=dst_queue)
    relay.start()
    ttime.sleep(0.2)
    assert relay.is_alive()

    src_queue.close()
    relay.join(timeout=5)
    assert not relay.is_alive()


@pytest.mark.parametrize("start_method", multiprocessing.get_all_start_methods())
def test_MsgQueueRelay_06(start_method):
    """
    ``MsgQueueRelay``: messages written by child processes are relayed with all supported
    start methods (the default method depends on the platform and Python version: 'fork'
    for Python 3.11-3.13 and 'forkserver' for Python 3.14 on Linux). A process is killed while
    the relay is running, then the relay is finished and a new queue and relay are used
    for the next process (as RE Worker is restarted).
    """
    ctx = multiprocessing.get_context(start_method)
    dst_queue = queue.Queue()

    for n in range(2):
        src_queue = ctx.Queue()
        relay = MsgQueueRelay(src_queue=src_queue, dst_queue=dst_queue)
        relay.start()

        p = ctx.Process(target=push_info_to_msg_queue, kwargs={"key": "k", "msg": n, "msg_queue": src_queue})
        p.start()
        p.join(timeout=10)
        assert p.exitcode == 0

        p_kill = ctx.Process(target=ttime.sleep, args=(60,))
        p_kill.start()
        p_kill.kill()
        p_kill.join(timeout=10)
        assert p_kill.exitcode == -9

        relay.finish()
        relay.join(timeout=5)
        assert not relay.is_alive()

        msg = dst_queue.get(timeout=1)
        assert msg["msg"] == {"k": n}
        assert dst_queue.empty()
