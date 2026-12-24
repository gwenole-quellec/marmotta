"""Track task and unit progress, independently of persistent unit states.

Task owns the output lock and commits UnitState before reporting completion.
The local progress.json file is a monitoring snapshot, not a reuse marker.
"""

import math
import os
import threading
import time
from collections import Counter
from pathlib import Path

from tqdm import tqdm

from .state import utc_now, write_json_atomic


PROGRESS_VERSION = 1


class ProgressError(RuntimeError):
    """Progress reporting could not be completed."""


class Progress:
    """Monitor a task with one or more independent active units.

    Pass the IDs of validated reused units at startup. Other units begin
    pending, even if a previous attempt failed. Use inside task_lock().
    """

    def __init__(
        self,
        output_root,
        task_name,
        unit_ids,
        *,
        reused_ids=(),
        interval_s=30.0,
        show_bars=True,
        workers=1
    ):

        ids = list(unit_ids)
        reused = set(reused_ids)

        if any(not isinstance(i, str) or not i for i in ids):
            raise ValueError("Unit IDs must be non-empty strings")

        if len(set(ids)) != len(ids):
            raise ValueError("Duplicate unit IDs")

        if not reused.issubset(ids):
            raise ValueError("Unknown reused unit IDs")

        if not math.isfinite(interval_s) or interval_s <= 0:
            raise ValueError("Heartbeat interval must be finite and positive")

        self.path = Path(output_root) / "progress.json"
        self.task_name = task_name
        self.interval_s = interval_s
        self.show_bars = show_bars
        self.workers = workers

        self._states = {
            i: "reused" if i in reused else "pending" for i in ids
        }
        self._counts = Counter(self._states.values())
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = None
        self._error = None
        self._status = "pending"
        self._started = None
        self._started_at = None
        self._last_progress_at = None
        self._finished_at = None
        self._current = {}
        self._unit_started = {}
        self._positions = {}
        self._success_duration_sum = 0.0
        self._global_bar = None
        self._unit_bars = {}

    def _snapshot(self):
        """Build a snapshot while holding the lock."""

        counts = self._counts
        total = len(self._states)
        successful = counts["success"] + counts["reused"]
        elapsed = time.monotonic() - self._started
        active = []

        for unit_id, record in self._current.items():

            current = record.copy()
            current["elapsed_s"] = round(time.monotonic() - self._unit_started[unit_id], 3)
            active.append(current)

        # Preserve the old single-unit field for sequential consumers.
        current = active[0] if len(active) == 1 else None

        # Estimate only the remaining work of this attempt. Reused units
        # contribute to completion, but not to the measured processing rate.
        remaining = counts["pending"] + counts["running"]
        eta = None

        if self._status == "success":
            eta = 0.0

        elif self._status == "running" and counts["success"]:

            mean = self._success_duration_sum / counts["success"]
            fractions = sum(item["progress_fraction"] or 0.0 for item in active)
            concurrency = min(self.workers, remaining)

            if concurrency:
                eta = round(max(0.0, mean * (remaining - fractions) / concurrency), 3)

        return {
            "version": PROGRESS_VERSION,
            "task": self.task_name,
            "pid": os.getpid(),
            "status": self._status,
            "started_at": self._started_at,
            "finished_at": self._finished_at,
            "last_heartbeat_at": utc_now(),
            "last_progress_at": self._last_progress_at,
            "total_units": total,
            "successful_units": successful,
            "computed_units": counts["success"],
            "reused_units": counts["reused"],
            "failed_units": counts["failed"],
            "interrupted_units": counts["interrupted"],
            "running_units": counts["running"],
            "pending_units": counts["pending"],
            "progress_fraction": successful / total if total else 1.0,
            "elapsed_s": round(elapsed, 3),
            "estimated_remaining_s": eta,
            "current_unit": current,
            "current_units": active
        }

    def _publish(self):
        write_json_atomic(self.path, self._snapshot())

    def _heartbeat(self):
        """Publish even when the scientific code does not call update()."""

        while not self._stop.wait(self.interval_s):

            with self._lock:

                if self._stop.is_set():
                    return

                try:
                    self._publish()
                except Exception as error:
                    self._error = error
                    self._stop.set()
                    return

    def _check_running(self):

        if self._error is not None:
            raise ProgressError("Heartbeat publication failed") from self._error

        if self._status != "running":
            raise ProgressError("Progress monitor is not running")

    def _bar(self, **kwargs):

        if not self.show_bars:
            return None

        return tqdm(mininterval=2.0, **kwargs)

    def start(self):
        """Publish the initial state and start the heartbeat thread."""

        with self._lock:

            if self._status != "pending":
                raise ProgressError("Progress monitor already started")

            self._started = time.monotonic()
            self._started_at = utc_now()
            self._last_progress_at = self._started_at
            self._status = "running"

            self._publish()

            self._global_bar = self._bar(
                total=len(self._states),
                initial=self._counts["reused"],
                desc=self.task_name,
                unit="unit",
                position=0,
                dynamic_ncols=True
            )

            self._thread = threading.Thread(
                target=self._heartbeat,
                name="task-heartbeat",
                daemon=True
            )
            self._thread.start()

        return self

    def start_unit(self, unit_id):
        """Report a unit after Task has committed its running state."""

        with self._lock:

            self._check_running()

            if len(self._current) >= self.workers:
                raise ProgressError("Too many active units")

            if self._states.get(unit_id) != "pending":
                raise ProgressError(f"Unit is not pending: {unit_id}")

            self._transition(unit_id, "running")
            self._unit_started[unit_id] = time.monotonic()
            self._positions[unit_id] = next(
                i for i in range(1, self.workers + 1)
                if i not in self._positions.values()
            )
            self._current[unit_id] = {
                "id": unit_id,
                "completed": 0,
                "total": None,
                "progress_fraction": None,
                "started_at": utc_now()
            }
            self._last_progress_at = utc_now()
            self._publish()

    def _active_id(self, unit_id):
        if unit_id is None and len(self._current) == 1:
            unit_id = next(iter(self._current))

        if unit_id not in self._current:
            raise ProgressError("Unknown active unit")

        return unit_id

    def update(self, completed, total=None, *, unit_id=None):
        """Report absolute, non-decreasing work within the current unit.

        The total can be unknown initially, then set once. Omitting it after
        it is known retains the previous total. Repeated values do not count
        as scientific progress. Disk writes are handled by the heartbeat.
        """

        with self._lock:

            self._check_running()

            unit_id = self._active_id(unit_id)
            current = self._current[unit_id]
            old = current["completed"]
            old_total = current["total"]

            if type(completed) is not int or completed < old:
                raise ValueError("Completed work must be a non-decreasing integer")

            if total is None:
                total = old_total

            if total is not None:

                if type(total) is not int or total <= 0 or completed > total:
                    raise ValueError("Invalid unit progress total")

                if old_total is not None and total != old_total:
                    raise ValueError("Unit progress total cannot change")

            current.update({
                "completed": completed,
                "total": total,
                "progress_fraction": None if total is None else completed / total
            })

            if completed > old:
                self._last_progress_at = utc_now()

            if unit_id not in self._unit_bars:
                self._unit_bars[unit_id] = self._bar(
                    total=total,
                    initial=completed,
                    desc=unit_id,
                    unit="step",
                    position=self._positions[unit_id],
                    leave=False,
                    dynamic_ncols=True
                )

            elif self._unit_bars[unit_id] is not None:

                bar = self._unit_bars[unit_id]

                if old_total is None and total is not None:
                    bar.total = total

                bar.update(completed - old)

    def _transition(self, unit_id, status):
        """Maintain state and its count together under the monitor lock."""

        self._counts[self._states[unit_id]] -= 1
        self._states[unit_id] = status
        self._counts[status] += 1

    def _finish_unit(self, status, unit_id=None):
        """Update counters while holding the lock."""

        unit_id = self._active_id(unit_id)
        self._transition(unit_id, status)

        if status == "success":
            self._success_duration_sum += time.monotonic() - self._unit_started[unit_id]

        del self._current[unit_id]
        del self._unit_started[unit_id]
        del self._positions[unit_id]
        self._last_progress_at = utc_now()

        bar = self._unit_bars.pop(unit_id, None)
        if bar is not None:
            bar.close()

        if self._global_bar is not None:

            # The global bar measures completed attempts, including failures.
            # The JSON completion fraction measures successful units only.
            counts = self._counts
            self._global_bar.set_postfix(
                success=counts["success"] + counts["reused"],
                failed=counts["failed"],
                interrupted=counts["interrupted"],
                refresh=False
            )
            self._global_bar.update(1)

    def finish_unit(self, status, *, unit_id=None):
        """Report a terminal unit state committed by Task."""

        if status not in {"success", "failed", "interrupted"}:
            raise ValueError(f"Invalid terminal unit status: {status}")

        with self._lock:

            self._check_running()
            self._finish_unit(status, unit_id)
            self._publish()

    def close(self, status=None):
        """Stop the heartbeat, close bars and publish the final snapshot.

        Without an explicit status, success requires every unit to succeed
        or be reused. Task may override with failed or interrupted.
        """

        if status not in {None, "success", "failed", "interrupted"}:
            raise ValueError(f"Invalid terminal task status: {status}")

        self._stop.set()

        if self._thread is not None:
            self._thread.join()

        with self._lock:

            if self._status != "running":
                return

            try:

                for unit_id in list(self._current):
                    self._finish_unit("interrupted", unit_id)

                complete = self._counts["success"] + self._counts["reused"] == len(self._states)

                if status is None:
                    status = "success" if complete else "failed"

                if status == "success" and not complete:
                    status = "failed"

                if self._error is not None and status == "success":
                    status = "failed"

                self._status = status
                self._finished_at = utc_now()
                self._publish()

                if self._error is not None:
                    raise ProgressError("Heartbeat publication failed") from self._error

            finally:

                for bar in self._unit_bars.values():
                    if bar is not None:
                        bar.close()

                self._unit_bars.clear()

                if self._global_bar is not None:
                    self._global_bar.close()
                    self._global_bar = None
