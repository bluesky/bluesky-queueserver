import asyncio
import os
import random
import sqlite3
import sys
import threading

import pytest
import redis.asyncio
import yaml

from bluesky_queueserver.manager.plan_queue_ops import PlanQueueOperations
from bluesky_queueserver.manager.sqlite_storage import (
    SCHEMA_VERSION,
    SQLiteStorage,
    get_default_sqlite_path,
)

from .common import (
    _test_storage_name_prefix,
    _user,
    _user_group,
    condition_manager_idle,
    re_manager_cmd,  # noqa: F401
    requires_redis,
    wait_for_condition,
    zmq_request,
)

_list_key = f"{_test_storage_name_prefix}_sqlite_test_list"
_kv_key = f"{_test_storage_name_prefix}_sqlite_test_kv"


def _generate_ops(rng, n_ops):
    values = ["a", "b", "c", "d", "e"]
    ops = []
    for _ in range(n_ops):
        v = rng.choice(values)
        op = rng.choice(
            ["rpush", "rpush", "lpush", "lpop", "rpop", "llen", "lindex", "lrange", "lrem", "linsert", "ltrim"]
        )
        if op in ("rpush", "lpush"):
            ops.append((op, (_list_key, v)))
        elif op in ("lpop", "rpop", "llen"):
            ops.append((op, (_list_key,)))
        elif op == "lindex":
            ops.append((op, (_list_key, rng.randint(-8, 8))))
        elif op == "lrange":
            ops.append((op, (_list_key, rng.randint(-8, 8), rng.randint(-8, 8))))
        elif op == "lrem":
            ops.append((op, (_list_key, rng.randint(-2, 2), v)))
        elif op == "linsert":
            ops.append((op, (_list_key, rng.choice(["BEFORE", "AFTER"]), rng.choice(values), v)))
        elif op == "ltrim" and rng.random() < 0.2:
            ops.append((op, (_list_key, rng.randint(-3, 1), rng.randint(-2, 8))))
    return ops


async def _apply_ops(storage, ops):
    results = []
    for name, args in ops:
        results.append(await getattr(storage, name)(*args))
        results.append(await storage.lrange(_list_key, 0, -1))
    return results


# fmt: off
@pytest.mark.parametrize("seed", range(10))
# fmt: on
@requires_redis
def test_sqlite_storage_matches_redis_lists(tmp_path, seed):
    """
    ``SQLiteStorage``: list operations return the same results as the same operations executed by Redis.
    """
    ops = _generate_ops(random.Random(seed), 300)

    async def testing():
        r = redis.asyncio.from_url("redis://localhost", encoding="utf-8", decode_responses=True)
        s = SQLiteStorage(os.path.join(tmp_path, "test.db"))
        try:
            await r.delete(_list_key)
            results_redis = await _apply_ops(r, ops)
            results_sqlite = await _apply_ops(s, ops)
            assert results_sqlite == results_redis
        finally:
            await r.delete(_list_key)
            await r.aclose()
            await s.aclose()

    asyncio.run(testing())


def test_sqlite_storage_kv(tmp_path):
    """
    ``SQLiteStorage``: key-value operations and persistence of data after the database is reopened.
    """
    db_path = os.path.join(tmp_path, "test.db")

    async def testing():
        s = SQLiteStorage(db_path)
        assert await s.ping() is True
        assert await s.get(_kv_key) is None
        assert await s.set(_kv_key, "abc") is True
        assert await s.get(_kv_key) == "abc"
        assert await s.set(_kv_key, "def") is True
        assert await s.get(_kv_key) == "def"
        assert await s.rpush(_list_key, "a", "b", "c") == 3
        await s.aclose()

        s = SQLiteStorage(db_path)
        assert await s.get(_kv_key) == "def"
        assert await s.lrange(_list_key, 0, -1) == ["a", "b", "c"]
        assert await s.delete(_kv_key, _list_key, "non_existing_key") == 2
        assert await s.get(_kv_key) is None
        assert await s.llen(_list_key) == 0
        await s.aclose()

        with pytest.raises(RuntimeError, match="closed"):
            await s.get(_kv_key)

    asyncio.run(testing())


def test_sqlite_storage_aclose(tmp_path):
    """
    ``SQLiteStorage``: ``aclose()`` waits for the running transaction to complete without blocking
    the event loop. Closing the storage repeatedly is allowed.
    """
    db_path = os.path.join(tmp_path, "test.db")

    async def testing():
        s = SQLiteStorage(db_path)

        n_ticks = 0

        async def ticker():
            nonlocal n_ticks
            while True:
                await asyncio.sleep(0.01)
                n_ticks += 1

        ticker_task = asyncio.create_task(ticker())

        # Simulate the running transaction by holding the lock, which is released from another thread.
        s._lock.acquire()
        timer = threading.Timer(1.0, s._lock.release)
        timer.start()
        try:
            close_task = asyncio.create_task(s.aclose())
            await asyncio.sleep(0.3)
            assert not close_task.done()
            assert n_ticks >= 10
            await close_task
        finally:
            timer.join()
            ticker_task.cancel()

        with pytest.raises(RuntimeError, match="closed"):
            await s.get(_kv_key)
        await s.aclose()

    asyncio.run(testing())


def _get_journal_mode(db_path):
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute("PRAGMA journal_mode").fetchone()[0]
    finally:
        conn.close()


def test_sqlite_storage_journal_mode_01(tmp_path):
    """
    ``SQLiteStorage``: the database uses rollback journal (DELETE mode) with ``synchronous = FULL``.
    """
    db_path = os.path.join(tmp_path, "test.db")

    async def testing():
        s = SQLiteStorage(db_path)
        assert s._conn.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
        assert s._conn.execute("PRAGMA synchronous").fetchone()[0] == 2  # FULL
        await s.aclose()

    asyncio.run(testing())
    assert _get_journal_mode(db_path) == "delete"


def test_sqlite_storage_journal_mode_02(tmp_path):
    """
    ``SQLiteStorage``: the database in WAL mode is switched to the rollback journal (DELETE mode)
    when it is opened and the data is preserved.
    """
    db_path = os.path.join(tmp_path, "test.db")

    async def create():
        s = SQLiteStorage(db_path)
        assert await s.set(_kv_key, "abc") is True
        assert await s.rpush(_list_key, "a", "b") == 2
        await s.aclose()

    asyncio.run(create())

    conn = sqlite3.connect(db_path)
    assert conn.execute("PRAGMA journal_mode = WAL").fetchone()[0] == "wal"
    conn.close()
    assert _get_journal_mode(db_path) == "wal"

    async def testing():
        s = SQLiteStorage(db_path)
        assert await s.get(_kv_key) == "abc"
        assert await s.lrange(_list_key, 0, -1) == ["a", "b"]
        await s.aclose()

    asyncio.run(testing())
    assert _get_journal_mode(db_path) == "delete"
    assert not os.path.exists(db_path + "-wal")
    assert not os.path.exists(db_path + "-shm")


def test_sqlite_storage_journal_mode_03(tmp_path):
    """
    ``SQLiteStorage``: opening the database fails if it is in WAL mode and can not be switched
    to the rollback journal, because the database is open by another connection.
    """
    db_path = os.path.join(tmp_path, "test.db")

    conn = sqlite3.connect(db_path, isolation_level=None)
    try:
        assert conn.execute("PRAGMA journal_mode = WAL").fetchone()[0] == "wal"
        conn.execute("CREATE TABLE t (x INTEGER)")

        with pytest.raises((sqlite3.OperationalError, RuntimeError)):
            SQLiteStorage(db_path)
    finally:
        conn.close()


def _get_user_version(db_path):
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute("PRAGMA user_version").fetchone()[0]
    finally:
        conn.close()


def test_sqlite_storage_schema_version_01(tmp_path):
    """
    ``SQLiteStorage``: schema version is set in a new database.
    """
    db_path = os.path.join(tmp_path, "test.db")

    async def testing():
        s = SQLiteStorage(db_path)
        await s.aclose()

    asyncio.run(testing())
    assert _get_user_version(db_path) == SCHEMA_VERSION


def test_sqlite_storage_schema_version_02(tmp_path):
    """
    ``SQLiteStorage``: a database created before the schema version was introduced
    (``user_version = 0``) is opened, the data is preserved and the schema version is updated.
    """
    db_path = os.path.join(tmp_path, "test.db")

    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    conn.execute("CREATE TABLE lists (key TEXT NOT NULL, pos INTEGER NOT NULL, value TEXT NOT NULL)")
    conn.execute("CREATE INDEX lists_key_pos ON lists (key, pos)")
    conn.execute("INSERT INTO kv (key, value) VALUES (?, ?)", (_kv_key, "abc"))
    conn.executemany(
        "INSERT INTO lists (key, pos, value) VALUES (?, ?, ?)", [(_list_key, 0, "a"), (_list_key, 1, "b")]
    )
    conn.commit()
    conn.close()
    assert _get_user_version(db_path) == 0

    async def testing():
        s = SQLiteStorage(db_path)
        assert await s.get(_kv_key) == "abc"
        assert await s.lrange(_list_key, 0, -1) == ["a", "b"]
        await s.aclose()

    asyncio.run(testing())
    assert _get_user_version(db_path) == SCHEMA_VERSION


def test_sqlite_storage_schema_version_03(tmp_path):
    """
    ``SQLiteStorage``: opening a database with unsupported (newer) schema version fails.
    """
    db_path = os.path.join(tmp_path, "test.db")

    conn = sqlite3.connect(db_path)
    conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 1}")
    conn.close()

    with pytest.raises(RuntimeError, match="schema version"):
        SQLiteStorage(db_path)
    assert _get_user_version(db_path) == SCHEMA_VERSION + 1


def test_pq_sqlite_persistence(tmp_path):
    """
    ``PlanQueueOperations`` with SQLite storage: the queue, history, running item, queue mode and
    lock info are preserved after the storage is closed and reopened.
    """
    db_path = os.path.join(tmp_path, "test.db")
    lock_info = {"environment": True, "queue": False, "user": "abc"}

    async def testing():
        pq = PlanQueueOperations(
            storage_backend="sqlite", name_prefix=_test_storage_name_prefix, sqlite_path=db_path
        )
        await pq.start()
        assert isinstance(pq._r_pool, SQLiteStorage)

        for name in ("a", "b", "c", "d"):
            await pq.add_item_to_queue({"item_type": "plan", "name": name})
        queue, _ = await pq.get_queue()
        await pq.move_item(uid=queue[3]["item_uid"], before_uid=queue[1]["item_uid"])
        await pq.add_item_to_queue({"item_type": "plan", "name": "e"}, after_uid=queue[0]["item_uid"])

        await pq.set_next_item_as_running()
        await pq.set_processed_item_as_completed(
            exit_status="completed", run_uids=[], scan_ids=[], err_msg="", err_tb=""
        )
        await pq.set_next_item_as_running()

        await pq.set_plan_queue_mode({"loop": True})
        await pq.lock_info_save(lock_info)

        queue, _ = await pq.get_queue()
        history, _ = await pq.get_history()
        running_item = pq.get_running_item_info()
        assert [_["name"] for _ in queue] == ["d", "b", "c"]
        assert [_["name"] for _ in history] == ["a"]
        assert running_item["name"] == "e"
        await pq.stop()

        pq = PlanQueueOperations(
            storage_backend="sqlite", name_prefix=_test_storage_name_prefix, sqlite_path=db_path
        )
        await pq.start()
        assert (await pq.get_queue())[0] == queue
        assert (await pq.get_history())[0] == history
        assert pq.get_running_item_info() == running_item
        assert pq.plan_queue_mode["loop"] is True
        assert await pq.lock_info_retrieve() == lock_info
        await pq.stop()

    asyncio.run(testing())


def test_pq_sqlite_open_failure(tmp_path):
    """
    ``PlanQueueOperations`` with SQLite storage: failure to open the database.
    """
    db_path = os.path.join(tmp_path, "non_existing_dir", "test.db")

    async def testing():
        pq = PlanQueueOperations(
            storage_backend="sqlite", name_prefix=_test_storage_name_prefix, sqlite_path=db_path
        )
        with pytest.raises(OSError, match="Failed to open SQLite database"):
            await pq.start()

    asyncio.run(testing())


def test_pq_storage_backend_invalid():
    """
    ``PlanQueueOperations``: unsupported storage backend is rejected.
    """
    with pytest.raises(ValueError, match="Unsupported storage backend"):
        PlanQueueOperations(storage_backend="abc", name_prefix=_test_storage_name_prefix)


def test_pq_sqlite_path_missing():
    """
    ``PlanQueueOperations``: SQLite storage backend requires ``sqlite_path``.
    """
    with pytest.raises(ValueError, match="'sqlite_path' must be set"):
        PlanQueueOperations(storage_backend="sqlite", name_prefix=_test_storage_name_prefix)


@requires_redis
def test_pq_sqlite_path_ignored_with_redis(tmp_path):
    """
    ``PlanQueueOperations``: ``sqlite_path`` is ignored if Redis storage backend is selected.
    """
    db_path = os.path.join(tmp_path, "test.db")

    async def testing():
        pq = PlanQueueOperations(
            storage_backend="redis", name_prefix=_test_storage_name_prefix, sqlite_path=db_path
        )
        await pq.start()
        assert not isinstance(pq._r_pool, SQLiteStorage)
        await pq.stop()

    asyncio.run(testing())
    assert not os.path.exists(db_path)


def test_manager_sqlite_storage(re_manager_cmd, tmp_path):  # noqa: F811
    """
    RE Manager started with ``--storage-backend=sqlite``: the queue is preserved after the manager
    is restarted.
    """
    db_path = os.path.join(tmp_path, "qserver.db")
    params = ["--storage-backend=sqlite", f"--sqlite-path={db_path}"]
    re = re_manager_cmd(params)
    assert os.path.isfile(db_path)

    item = {"name": "count", "args": [["det1", "det2"]], "item_type": "plan"}
    resp1, _ = zmq_request("queue_item_add", {"item": item, "user": _user, "user_group": _user_group})
    assert resp1["success"] is True, resp1

    re.stop_manager(cleanup=False)
    re.start_manager(params=params, cleanup=False)
    assert wait_for_condition(time=10, condition=condition_manager_idle)

    resp2, _ = zmq_request("queue_get")
    assert resp2["success"] is True
    assert len(resp2["items"]) == 1
    assert resp2["items"][0]["item_uid"] == resp1["item"]["item_uid"]


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="XDG_STATE_HOME is only used on Linux")
def test_manager_sqlite_storage_default_path(re_manager_cmd, tmp_path, monkeypatch):  # noqa: F811
    """
    RE Manager started with ``--storage-backend=sqlite`` and no ``--sqlite-path``: the database
    is created in the user state directory.
    """
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    db_path = os.path.join(tmp_path, "bluesky-queueserver", "qserver.sqlite")
    assert get_default_sqlite_path() == db_path

    re_manager_cmd(["--storage-backend=sqlite"])
    assert os.path.isfile(db_path)


def test_manager_sqlite_path_home_dir(re_manager_cmd, tmp_path, monkeypatch):  # noqa: F811
    """
    ``~`` in ``--sqlite-path`` is expanded to the home directory, both when the database
    is opened and in the RE Manager settings.
    """
    # Temporarily set HOME to 'tmp_path', so that '~' points to the temporary directory and
    #   the database is not created in the real home directory. The variable is inherited by
    #   the RE Manager subprocess. The directory where the manager is started is not changed.
    #   'monkeypatch' restores the original value after the test.
    monkeypatch.setenv("HOME", str(tmp_path))
    save_settings_path = os.path.join(tmp_path, "current_settings.yaml")
    monkeypatch.setenv("QSERVER_SETTINGS_SAVE_TO_FILE", save_settings_path)

    re_manager_cmd(["--storage-backend=sqlite", "--sqlite-path=~/qserver.db"])

    db_path = os.path.join(tmp_path, "qserver.db")
    assert os.path.isfile(db_path)
    with open(save_settings_path) as f:
        settings = yaml.safe_load(f)
    assert settings["sqlite_path"] == db_path


def test_manager_sqlite_path_relative(re_manager_cmd, tmp_path, monkeypatch):  # noqa: F811
    """
    Relative ``--sqlite-path`` is resolved against the directory where RE Manager is started.
    """
    monkeypatch.chdir(tmp_path)
    save_settings_path = os.path.join(tmp_path, "current_settings.yaml")
    monkeypatch.setenv("QSERVER_SETTINGS_SAVE_TO_FILE", save_settings_path)

    re_manager_cmd(["--storage-backend=sqlite", "--sqlite-path=qserver.db"])

    # 'os.getcwd()' may differ from 'tmp_path' if the path contains symlinks (e.g. on macOS)
    db_path = os.path.join(os.getcwd(), "qserver.db")
    assert os.path.isfile(db_path)
    with open(save_settings_path) as f:
        settings = yaml.safe_load(f)
    assert settings["sqlite_path"] == db_path


# The test fixture passes storage CLI parameters (which override the config) if tests are run
#   with SQLite backend, so the test runs only with Redis backend selected for tests.
@requires_redis
def test_manager_sqlite_storage_config_file(re_manager_cmd, tmp_path, monkeypatch):  # noqa: F811
    """
    Storage backend and SQLite path are loaded from ``storage`` section of the config file.
    """
    save_settings_path = os.path.join(tmp_path, "current_settings.yaml")
    monkeypatch.setenv("QSERVER_SETTINGS_SAVE_TO_FILE", save_settings_path)

    db_path = os.path.join(tmp_path, "qserver.db")
    config_path = os.path.join(tmp_path, "config.yml")
    with open(config_path, "w") as f:
        f.write(f"storage:\n  backend: sqlite\n  sqlite_path: {db_path}\n")

    re_manager_cmd([f"--config={config_path}"])

    assert os.path.isfile(db_path)
    with open(save_settings_path) as f:
        settings = yaml.safe_load(f)
    assert settings["storage_backend"] == "sqlite"
    assert settings["sqlite_path"] == db_path


@requires_redis
def test_manager_sqlite_path_ignored_with_redis(re_manager_cmd, tmp_path):  # noqa: F811
    """
    ``--sqlite-path`` is ignored if the Redis storage backend is used.
    """
    db_path = os.path.join(tmp_path, "qserver.db")
    re_manager_cmd(["--storage-backend=redis", f"--sqlite-path={db_path}"])
    assert not os.path.exists(db_path)
