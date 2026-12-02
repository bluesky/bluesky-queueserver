.. _organizing_bluesky_startup_code:

===============================
Organizing Bluesky Startup Code
===============================

.. currentmodule:: bluesky_queueserver

.. _detecting_if_code_executed_by_re_worker:

Detecting if the Code is Executed by RE Worker
----------------------------------------------

Calling the ``is_re_worker_active()`` API anywhere in the startup code or an imported module
allows to detect if the code is executed by RE Worker. The function returns ``True`` if
the code is running in RE Worker environment and ``False`` otherwise.

The API may be used to conditionally avoid execution of some code (e.g. the code that interacts
with the user) when experiments are controlled remotely:

.. code-block:: python

    from bluesky_queueserver import is_re_worker_active

    ...

    if is_re_worker_active():
        <code without interactive features, e.g. reading data from a file>
    else:
        <code with interactive features, e.g. manual data input>

    ...

.. note::

    Queue Server provides additional ``set_re_worker_active()`` and ``clear_re_worker_active()`` API,
    which modify the value returned by subsequent calls to ``is_re_worker_active()`` in the current process.
    These API are intended for implementation of tests and **should never be used in startup scripts**.

.. autosummary::
    :nosignatures:
    :toctree: generated

    is_re_worker_active
    set_re_worker_active
    clear_re_worker_active


.. _detecting_if_code_executed_in_ipython:

Detecting if the Code is Executed in IPython Kernel
---------------------------------------------------

The function ``is_ipython_mode()`` returns ``True`` if the code is executed in IPython environment
and ``False`` if the environment is pure Python. The function corectly detects IPython
environment even if the code with patched ``IPython.get_ipython()`` is loaded.
The function is used similarly to ``is_re_worker_active()``. The functions may be used
in startup code and uploaded scripts to identify whether the code is run in the worker environment
and whether the IPython features can be used.


.. autosummary::
    :nosignatures:
    :toctree: generated

    is_ipython_mode
    set_re_worker_active
    clear_re_worker_active


.. _exit_handlers_in_startup_code:

Exit Handlers (``atexit``)
--------------------------

Handlers registered with ``atexit.register()`` in startup code, uploaded scripts or modules imported
in the worker environment are executed when the environment is closed. The handlers are executed
after the worker exits the main loop and before the operation of closing the environment is completed,
so RE Manager remains in ``closing_environment`` state until all handlers are completed. The handlers
are executed in the reverse order of registration. Exceptions raised by handlers are printed and do not
prevent execution of the remaining handlers or closing of the environment.

This allows callbacks that process documents in background threads, such as ``TiledWriter`` wrapped
in ``bluesky.callbacks.buffer.BufferingWrapper``, to complete processing of buffered documents before
the worker process exits:

.. code-block:: python

    from bluesky.callbacks.buffer import BufferingWrapper
    from bluesky_tiled_plugins import TiledWriter

    tiled_writer = TiledWriter(tiled_writing_client, backup_directory=TILED_BACKUP_ROOT)

    # 'BufferingWrapper' registers an 'atexit' handler, which processes the remaining
    #   buffered documents when the environment is closed.
    RE.subscribe(BufferingWrapper(tiled_writer))

.. note::

    Closing the environment is blocked until all exit handlers are completed. A handler that never
    returns (e.g. waits for an unresponsive server without timeout) prevents the environment from
    closing. Make sure that exit handlers complete in reasonable time. If the environment remains in
    ``closing_environment`` state, use :ref:`method_environment_destroy` API to kill the worker process.

.. warning::

    Exit handlers are **not** executed if the environment is destroyed (:ref:`method_environment_destroy`)
    or the worker process crashes or is killed. Documents remaining in the buffer are lost in this case.
