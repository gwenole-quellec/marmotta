"""Bounded process execution for independent Task units on Linux.

The coordinator alone commits unit states and progress. Workers receive a
copy of the locked file descriptor and write only their declared outputs.
"""

import ctypes
import multiprocessing as mp
import os
import signal
import sys
import traceback
from collections import deque
from dataclasses import dataclass
from multiprocessing.connection import wait
from multiprocessing.reduction import DupFd


class WorkerError(RuntimeError):
    """A scientific callback failed inside a worker process."""


class WorkerProgress:
    """Forward progress from a worker to the coordinator."""

    def __init__(self, connection):
        self.connection = connection

    def update(self, completed, total=None, *, unit_id=None):
        self.connection.send(("progress", completed, total))


def run_unit(process, unit, connection, inherited_lock, parent_pid):
    """Worker entry point, started with spawn rather than fork."""

    fd = None

    try:

        # Linux parent-death signal prevents orphan workers after SIGKILL.
        # The parent can die before prctl(), so also check its identity.
        libc = ctypes.CDLL(None, use_errno=True)
        if libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0:
            raise OSError(ctypes.get_errno(), "PR_SET_PDEATHSIG failed")
        if os.getppid() != parent_pid:
            return

        signal.signal(signal.SIGINT, signal.SIG_IGN)
        fd = inherited_lock.detach()
        unit._progress = WorkerProgress(connection)
        process(unit)
        connection.send(("success",))

    except Exception as error:

        connection.send(("error", type(error).__name__, str(error), traceback.format_exc()))

    finally:

        unit._progress = None
        connection.close()

        if fd is not None:
            # Close our duplicate; do not unlock the parent's shared flock.
            os.close(fd)


@dataclass
class Active:
    unit: object
    entry: dict
    state: object
    process: object = None
    reader: object = None
    monitored: bool = False
    result: tuple = None


def receive(job, monitor):
    """Drain available progress messages, including the terminal receipt."""

    if job.reader is None:
        return

    while job.reader.poll():

        try:
            message = job.reader.recv()
        except (EOFError, OSError):
            job.reader.close()
            job.reader = None
            return

        if message[0] == "progress":
            monitor.update(message[1], message[2], unit_id=job.unit.id)
        else:
            job.result = message


def finish(job, task, monitor):
    """Commit a successful worker result or record a failed unit."""

    job.process.join()
    receive(job, monitor)

    try:

        if job.process.exitcode != 0 or job.result is None:
            raise WorkerError(f"Worker exited with code {job.process.exitcode} without a valid receipt")

        if job.result[0] == "error":
            _, name, message, trace = job.result
            print(trace, file=sys.stderr, flush=True)
            raise WorkerError(f"{name}: {message}")

        if job.result != ("success",):
            raise WorkerError("Invalid worker receipt")

        task._check_inputs(job.entry["signature"])
        job.state.succeed()

    except Exception as error:

        current = job.state.load()
        if current is None or current["status"] != "running":
            raise

        job.state.fail(error)
        print(f"Failed unit: {job.unit.id}: {error}", file=sys.stderr, flush=True)
        monitor.finish_unit("failed", unit_id=job.unit.id)
        return 1

    monitor.finish_unit("success", unit_id=job.unit.id)
    return 0


def stop_workers(active, monitor):
    """Stop and join every worker before the coordinator releases its lock."""

    for job in active:
        if job.process is not None and job.process.pid is not None and job.process.is_alive():
            job.process.terminate()

    for job in active:
        if job.process is not None and job.process.pid is not None:
            job.process.join(timeout=3)
            if job.process.is_alive():
                job.process.kill()
                job.process.join()
            job.process.close()

    # All children have stopped before touching state or reporting files.
    for job in active:

        if job.reader is not None:
            job.reader.close()

        record = job.state.load()
        if record is not None and record["status"] == "running":
            job.state.interrupt("Worker stopped before unit completion")
            if job.monitored:
                monitor.finish_unit("interrupted", unit_id=job.unit.id)


def run_parallel(task, process, jobs, monitor, workers, lock_fd):
    """Schedule at most workers child processes, one independent unit each."""

    context = mp.get_context("spawn")
    pending = deque(jobs)
    active = []
    exit_code = 0
    interrupted = False

    def on_interrupt(_signum, frame):
        nonlocal interrupted
        interrupted = True

    # Do not let SIGINT interrupt a process launch between spawn and tracking
    # its handle. Only the coordinator handles Ctrl+C; children ignore it.
    previous = signal.signal(signal.SIGINT, on_interrupt)

    try:

        while pending or active:

            if interrupted:
                print("Task interrupted; stopping active workers", file=sys.stderr, flush=True)
                return 130

            while pending and len(active) < workers and not interrupted:

                unit, entry, state = pending.popleft()
                job = Active(unit, entry, state)
                active.append(job)
                task._prepare_attempt(state, entry["signature"])
                monitor.start_unit(unit.id)
                job.monitored = True
                task._check_inputs(entry["signature"])
                reader, writer = context.Pipe(duplex=False)
                job.reader = reader
                job.process = context.Process(
                    target=run_unit,
                    args=(process, unit, writer, DupFd(lock_fd), os.getpid()),
                    name=f"marmotta-unit-{unit.id}"
                )
                try:
                    job.process.start()
                finally:
                    writer.close()

            if not active:
                continue

            handles = [job.reader for job in active if job.reader is not None]
            handles.extend(job.process.sentinel for job in active)
            wait(handles, timeout=0.1)

            for job in active.copy():

                receive(job, monitor)

                if job.process.exitcode is not None:
                    exit_code = max(exit_code, finish(job, task, monitor))
                    if job.reader is not None:
                        job.reader.close()
                    job.process.close()
                    active.remove(job)

        return 130 if interrupted else exit_code

    finally:

        try:
            stop_workers(active, monitor)
        finally:
            signal.signal(signal.SIGINT, previous)
