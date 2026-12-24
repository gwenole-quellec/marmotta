"""Persist unit states and validate previously completed outputs."""

import fcntl
import json
import os
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from .signatures import canonical_json, fingerprint


STATE_VERSION = 1
STATES = {"running", "success", "failed", "interrupted"}
_UNREAD = object()


class StateError(RuntimeError):
    """An invalid, inconsistent or inaccessible task state."""


class TaskLockedError(StateError):
    """Another process holds the task lock."""


def utc_now():
    """Return a UTC timestamp suitable for JSON reports."""

    return datetime.now(timezone.utc).isoformat()


def read_json(path):
    """Read JSON, reporting corrupt files instead of treating them as absent."""

    path = Path(path)

    try:

        with path.open(encoding="utf-8") as stream:
            return json.load(stream)

    except (OSError, ValueError) as error:
        raise StateError(f"Cannot read JSON file {path}: {error}") from error


def write_text_atomic(path, text):
    """Write UTF-8 text through a temporary file in the same directory.

    Flush the file and directory on Linux before reporting success.
    Readers see either the previous record or the new complete record.
    """

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None

    try:

        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False
        ) as stream:

            temporary = Path(stream.name)
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())

        os.replace(temporary, path)

        # Persist the rename as well as the contents of the file.
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)

        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    finally:

        if temporary is not None:
            temporary.unlink(missing_ok=True)


def write_json_atomic(path, value):
    """Serialize before replacing a file, rejecting invalid JSON values."""

    text = json.dumps(value, indent=4, ensure_ascii=True, allow_nan=False) + "\n"
    write_text_atomic(path, text)


def check_output_path(path, root):
    """Reject escaping paths, symbolic links and non-file outputs."""

    path = Path(path)
    root = Path(root)

    if not path.resolve().is_relative_to(root):
        raise StateError(f"Output escapes its unit directory: {path}")

    for parent in (path, *path.parents):

        if parent == root:
            break

        if parent.is_symlink():
            raise StateError(f"Symbolic link in output path: {parent}")

        if parent != path and parent.exists() and not parent.is_dir():
            raise StateError(f"Output parent is not a directory: {parent}")

    if path.exists() and not path.is_file():
        raise StateError(f"Expected a regular output file: {path}")


@contextmanager
def task_lock(output_root):
    """Prevent concurrent writers to one task output root on Linux.

    Keep the lock file: removing it could allow two independent locks.
    The OS releases the lock when the owning file descriptor is closed.
    """

    root = Path(output_root)
    root.mkdir(parents=True, exist_ok=True)
    path = root / ".task.lock"

    with path.open("a+b") as stream:

        try:
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise TaskLockedError(f"Task already locked: {root}") from error

        try:
            yield stream.fileno()
        finally:
            fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


class UnitState:
    """Manage status.json for a single declared unit of work."""

    def __init__(self, output_dir, unit_id, expected_outputs):

        self.output_dir = Path(output_dir).resolve()
        self.unit_id = unit_id
        self.path = self.output_dir / "status.json"

        if not isinstance(unit_id, str) or not unit_id:
            raise ValueError("Unit ID must be a non-empty string")

        self.expected_outputs = []

        for name in expected_outputs:

            relative = Path(name)

            if relative.is_absolute() or ".." in relative.parts or not relative.parts:
                raise ValueError(f"Invalid relative output path: {name}")

            if relative.parts[0] in {"status.json", ".task.lock"}:
                raise ValueError(f"Reserved output path: {name}")

            self.expected_outputs.append(relative.as_posix())

        if not self.expected_outputs:
            raise ValueError("At least one expected output must be declared")

        if len(set(self.expected_outputs)) != len(self.expected_outputs):
            raise ValueError("Duplicate expected output paths")

        self.expected_outputs.sort()

    def load(self):
        """Return the persisted record, or None for a pending unit."""

        if not self.path.exists() and not self.path.is_symlink():
            return None

        record = read_json(self.path)

        if not isinstance(record, dict):
            raise StateError(f"Invalid unit record: {self.path}")

        if (
            record.get("version") != STATE_VERSION
            or record.get("unit_id") != self.unit_id
            or record.get("status") not in STATES
            or type(record.get("attempt")) is not int
            or record["attempt"] < 1
            or not isinstance(record.get("signature"), dict)
            or not isinstance(record.get("expected_outputs"), list)
            or not isinstance(record.get("output_fingerprints"), dict)
            or not isinstance(record.get("started_at"), str)
        ):
            raise StateError(f"Invalid or incompatible unit record: {self.path}")

        if record["status"] == "running":

            if record.get("finished_at") is not None:
                raise StateError(f"Running unit has a finish time: {self.path}")

        elif not isinstance(record.get("finished_at"), str):
            raise StateError(f"Finished unit has no finish time: {self.path}")

        return record

    def start(self, signature, *, previous=_UNREAD):
        """Record a new attempt before executing scientific code.

        Task must check reuse/overwrite policy before calling this method.
        A stale running record must first be marked interrupted.
        """

        if previous is _UNREAD:
            previous = self.load()

        if previous is not None and previous["status"] == "running":
            raise StateError(f"Unit already running: {self.unit_id}")

        if not isinstance(signature, dict):
            raise TypeError("Unit signature must be a dictionary")

        record = {
            "version": STATE_VERSION,
            "unit_id": self.unit_id,
            "status": "running",
            "attempt": 1 if previous is None else previous["attempt"] + 1,
            "pid": os.getpid(),
            "started_at": utc_now(),
            "finished_at": None,
            "duration_s": None,
            "signature": json.loads(canonical_json(signature)),
            "expected_outputs": self.expected_outputs.copy(),
            "output_fingerprints": {},
            "error": None
        }

        write_json_atomic(self.path, record)

        return record

    def _output_fingerprints(self):
        """Check declared files and record their fast fingerprints."""

        outputs = {}

        for name in self.expected_outputs:

            path = self.output_dir / name

            check_output_path(path, self.output_dir)

            outputs[name] = fingerprint(path)

        return outputs

    def _running(self, record=_UNREAD):

        if record is _UNREAD:
            record = self.load()

        if record is None or record["status"] != "running":
            raise StateError(f"Unit is not running: {self.unit_id}")

        return record

    def _finish(self, record, status, *, outputs=None, error=None):

        finished = utc_now()
        started = datetime.fromisoformat(record["started_at"])
        elapsed = (datetime.fromisoformat(finished) - started).total_seconds()

        record.update({
            "status": status,
            "finished_at": finished,
            "duration_s": max(0.0, elapsed),
            "output_fingerprints": {} if outputs is None else outputs,
            "error": error
        })

        write_json_atomic(self.path, record)

        return record

    def succeed(self):
        """Commit success only once all declared output files exist.

        Scientific validation and closing output streams are the caller's
        responsibility. Missing or invalid outputs leave the unit running
        so that Task can record the exception as a failure.
        """

        record = self._running()

        if record["expected_outputs"] != self.expected_outputs:
            raise StateError(f"Output declaration changed: {self.unit_id}")

        outputs = self._output_fingerprints()

        return self._finish(record, "success", outputs=outputs)

    def fail(self, error):
        """Record an ordinary processing exception."""

        return self._finish(
            self._running(),
            "failed",
            error={"type": type(error).__name__, "message": str(error)}
        )

    def interrupt(self, reason="Processing interrupted", *, record=_UNREAD):
        """Record interruption, including recovery of a stale running state.

        Only recover stale states after acquiring the exclusive task lock.
        The PID stored in the record is diagnostic, not proof of liveness.
        """

        return self._finish(
            self._running(record),
            "interrupted",
            error={"type": "Interrupted", "message": str(reason)}
        )

    def compatibility_error(self, record, signature):
        """Compare a loaded record to the declared scientific calculation."""

        if canonical_json(record["signature"]) != canonical_json(signature):
            return "signature mismatch"

        if record["expected_outputs"] != self.expected_outputs:
            return "output declaration mismatch"

        return None

    def check_reuse(self, signature, *, record=_UNREAD):
        """Return (reusable, reason) without altering any files.

        A success record must match the new signature, output declaration
        and current file fingerprints. Task chooses what to do on mismatch.
        Corrupt state records are errors, never silently treated as pending.
        """

        if record is _UNREAD:
            record = self.load()

        if record is None:
            return False, "pending"

        if record["status"] != "success":
            return False, record["status"]

        reason = self.compatibility_error(record, signature)

        if reason is not None:
            return False, reason

        try:
            outputs = self._output_fingerprints()
        except (OSError, ValueError, RuntimeError) as error:
            return False, f"invalid output: {error}"

        if outputs != record["output_fingerprints"]:
            return False, "output fingerprint mismatch"

        return True, "success"
