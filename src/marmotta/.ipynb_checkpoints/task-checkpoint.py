"""Declare and execute resumable scientific tasks.

The manifest and per-unit states are authoritative for reuse. The progress
report is only a monitoring snapshot. All writes occur under the task lock.
"""

import inspect
import json
import sys
import traceback
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path

from .progress import Progress, ProgressError
from .signatures import (
    build_signature, canonical_json, code_signature, fingerprint
)
from .state import (
    StateError, TaskLockedError, UnitState, check_output_path,
    read_json, task_lock, write_json_atomic
)


MANIFEST_VERSION = 1


class TaskError(RuntimeError):
    """Invalid task configuration or incompatible existing results."""


@dataclass
class Unit:
    """A declared unit and its execution context."""

    id: str
    inputs: tuple
    output_dir: Path
    expected_outputs: tuple
    configuration: dict = field(default_factory=dict)
    _progress: object = field(default=None, init=False, repr=False)

    def progress(self, completed, total=None):
        """Report absolute work completed within this unit."""

        if self._progress is None:
            raise TaskError("Progress is only available during processing")

        self._progress.update(completed, total)


class Task:
    """Run independent units with persistent restart support.

    Parallel execution is opt-in via create_parser(..., parallel=True).
    Parallel callbacks must be picklable and independent of other units.

    The processing callback must write all declared output files and raise
    an exception on failure. It must not write into other units' directories.
    Declare scientific dependencies in code_files and inputs, and all
    result-affecting parameters in configuration (or unit configuration).
    """

    def __init__(
        self, name, args, configuration=None, *, code_files=(),
        hash_inputs=False, interval_s=30.0, show_bars=True
    ):

        self.name = name
        self.args = args
        self.output_root = Path(args.output).expanduser().resolve()
        self.configuration = {} if configuration is None else configuration
        self.code_files = tuple(code_files)
        self.hash_inputs = hash_inputs
        self.interval_s = interval_s
        self.show_bars = show_bars
        self.units = []

    def add_unit(self, id, inputs, output_dir, expected_outputs, *, configuration=None):
        """Declare an independent unit; do not create any files yet."""

        unit = Unit(
            id=id,
            inputs=tuple(Path(p).expanduser() for p in inputs),
            output_dir=Path(output_dir).expanduser(),
            expected_outputs=tuple(expected_outputs),
            configuration={} if configuration is None else configuration
        )
        self.units.append(unit)

        return unit

    def _plan(self, process, *, describe_only=False):
        """Describe units or validate and sign their inputs for execution."""

        if not isinstance(self.name, str) or not self.name:
            raise TaskError("Task name must be a non-empty string")

        if not self.units:
            raise TaskError("No work units declared")

        if not isinstance(self.configuration, dict):
            raise TaskError("Task configuration must be a dictionary")

        # Include the callback's source and the entry script automatically.
        # Imported scientific dependencies must be declared explicitly.
        files = list(self.code_files)
        callback = process
        while isinstance(callback, partial):
            callback = callback.func
        source = inspect.getsourcefile(callback)
        entry = getattr(sys.modules.get("__main__"), "__file__", None)

        if source is not None and Path(source).is_file():
            files.append(source)

        if entry is not None and Path(entry).is_file():
            files.append(entry)

        if not files:
            raise TaskError("No scientific code files available for signatures")

        files = sorted({Path(p).expanduser().resolve() for p in files})
        code = None if describe_only else code_signature(files)
        fingerprint_cache = {}
        config = json.loads(canonical_json(self.configuration))
        ids = set()
        directories = set()
        states = []
        entries = []
        input_paths = set()
        output_paths = set()

        for unit in self.units:

            state = UnitState(unit.output_dir, unit.id, unit.expected_outputs)
            unit.output_dir = state.output_dir

            if unit.id in ids:
                raise TaskError(f"Duplicate unit ID: {unit.id}")

            ids.add(unit.id)

            if not unit.output_dir.is_relative_to(self.output_root):
                raise TaskError(f"Unit directory outside task root: {unit.output_dir}")

            if unit.output_dir == self.output_root:
                raise TaskError("Each unit needs a dedicated directory below the task root")

            if unit.output_dir.exists() and not unit.output_dir.is_dir():
                raise TaskError(f"Unit output is not a directory: {unit.output_dir}")

            if state.path.is_symlink():
                raise TaskError(f"Symbolic link in unit state path: {state.path}")

            if unit.output_dir in directories:
                raise TaskError(f"Shared unit directory: {unit.output_dir}")

            directories.add(unit.output_dir)

            if not isinstance(unit.configuration, dict):
                raise TaskError(f"Invalid configuration for unit {unit.id}")

            # A unit may refine the task configuration, but not silently
            # replace an existing task-wide scientific parameter.
            if config.keys() & unit.configuration.keys():
                raise TaskError(f"Overlapping configuration keys for {unit.id}")

            parameters = {**config, **unit.configuration}

            if describe_only:
                unit.inputs = tuple(p.resolve() for p in unit.inputs)
            else:
                signature = build_signature(
                    inputs=unit.inputs,
                    configuration=parameters,
                    code=code,
                    hash_inputs=self.hash_inputs,
                    fingerprint_cache=fingerprint_cache
                )
                unit.inputs = tuple(Path(p["path"]) for p in signature["inputs"])

            input_paths.update(unit.inputs)

            for name in state.expected_outputs:

                path = unit.output_dir / name
                check_output_path(path, unit.output_dir)

                if path in output_paths:
                    raise TaskError(f"Shared output file: {path}")

                output_paths.add(path)

            states.append(state)
            entry = {
                "id": unit.id,
                "inputs": [str(p) for p in unit.inputs],
                "output_dir": str(unit.output_dir),
                "expected_outputs": state.expected_outputs
            }

            if describe_only:
                entry["configuration"] = json.loads(canonical_json(parameters))
            else:
                entry["signature"] = signature

            entries.append(entry)

        # Disallow nested units and file/directory conflicts. This avoids
        # accidental deletion of another unit's files during a retry.
        for directory in directories:

            if any(parent in directories for parent in directory.parents):
                raise TaskError(f"Nested unit directories: {directory}")

            if any(parent in output_paths for parent in directory.parents):
                raise TaskError(f"Output file conflicts with a directory: {directory}")

        for path in output_paths:

            if any(parent in output_paths for parent in path.parents):
                raise TaskError(f"Nested output files: {path}")

        reserved = {self.output_root / name for name in (
            "task.json", "progress.json", ".task.lock"
        )}
        reserved.update(state.path for state in states)

        for path in directories | output_paths:

            if path in reserved or any(parent in reserved for parent in path.parents):
                raise TaskError(f"Reserved task path: {path}")

        if (input_paths | set(files)) & (output_paths | reserved):
            raise TaskError("A declared input or code file is also a task output")

        manifest = {
            "version": MANIFEST_VERSION,
            "task": self.name,
            "output_root": str(self.output_root),
            "n_units": len(entries),
            "units": entries
        }

        if describe_only:
            manifest.update({
                "planning_only": True,
                "code_files": [str(p) for p in files],
                "hash_inputs": self.hash_inputs
            })

        return manifest, states

    def _preflight(self, manifest, states):
        """Check every existing result before making any scientific changes."""

        path = self.output_root / "task.json"
        reuse = self.args.reuse
        overwrite = self.args.overwrite

        previous = None

        if path.exists() or path.is_symlink():

            previous = read_json(path)

            if not isinstance(previous, dict) or previous.get("version") != MANIFEST_VERSION:
                raise TaskError(f"Invalid task manifest: {path}")

            if previous.get("task") != self.name:
                raise TaskError("Output root belongs to a different task")

            if not reuse and not overwrite:
                raise TaskError("Task already exists; use --reuse or --overwrite")

            # An explicit overwrite records which previous attempts were
            # superseded. Preserve this information across subsequent retries.
            previous_plan = {
                key: value for key, value in previous.items()
                if key != "reset_before_attempt"
            }

            if not overwrite and canonical_json(previous_plan) != canonical_json(manifest):
                raise TaskError("Task manifest changed; use a new output root or --overwrite")

        reset = {}

        if previous is not None and not overwrite:

            reset = previous.get("reset_before_attempt", {})
            ids = {state.unit_id for state in states}

            if (
                not isinstance(reset, dict)
                or not set(reset).issubset(ids)
                or any(type(n) is not int or n < 0 for n in reset.values())
            ):
                raise TaskError("Invalid overwrite generation in task manifest")

            reset = reset.copy()

        reused = set()

        for entry, state in zip(manifest["units"], states):

            record = state.load()
            signature = entry["signature"]

            if previous is None and record is not None and not overwrite:
                raise TaskError("Existing unit states without task.json; migration required")

            if overwrite:
                reset[state.unit_id] = 0 if record is None else record["attempt"]
                continue

            # Old attempts explicitly superseded by --overwrite must be
            # recomputed even if their scientific signatures still match.
            # This also permits restarting an interrupted overwrite before
            # reaching all the units from the previous campaign.
            if state.unit_id in reset:

                if record is None:

                    if reset[state.unit_id] != 0:
                        raise TaskError(f"Missing superseded state for {state.unit_id}")

                    continue

                if record["attempt"] <= reset[state.unit_id]:
                    continue

            if record is None:

                if any((state.output_dir / p).exists() for p in state.expected_outputs):
                    raise TaskError(f"Untracked output files for {state.unit_id}; migration or --overwrite required")

                continue

            if not reuse:
                raise TaskError(f"Existing state for {state.unit_id}; use --reuse or --overwrite")

            if record["status"] == "success":

                valid, reason = state.check_reuse(signature, record=record)

                if not valid:
                    raise TaskError(f"Cannot reuse {state.unit_id}: {reason}; use --overwrite")

                reused.add(state.unit_id)

            else:

                reason = state.compatibility_error(record, signature)

                if reason is not None:
                    raise TaskError(f"Incompatible state for {state.unit_id}: {reason}; use --overwrite")

        if reset:
            manifest["reset_before_attempt"] = reset

        return reused

    @staticmethod
    def _check_inputs(signature):
        """Detect ordinary input changes after the initial planning pass.

        Full hashes, when requested, are computed during planning. This
        inexpensive check avoids reading large files again for every unit.
        """

        for expected in signature["inputs"]:

            current = fingerprint(expected["path"])
            metadata = {
                key: value for key, value in expected.items()
                if key != "sha256"
            }

            if current != metadata:
                raise TaskError(f"Input changed during task: {expected['path']}")

    def _prepare_attempt(self, state, signature):
        """Commit running before removing any previously declared outputs."""

        previous = state.load()

        if previous is not None and previous["status"] == "running":
            previous = state.interrupt("Recovered stale running state under task lock", record=previous)

        record = state.start(signature, previous=previous)

        # Only remove files declared by the current unit. Never recursively
        # delete an output directory or touch unrelated/legacy artifacts.
        for name in state.expected_outputs:

            path = state.output_dir / name
            check_output_path(path, state.output_dir)
            path.unlink(missing_ok=True)

        return record

    def _execute(self, process, manifest, states, reused, lock_fd):
        """Execute non-reused units and publish progress after state commits."""

        workers = min(getattr(self.args, "workers", 1), max(1, len(self.units) - len(reused)))
        monitor = Progress(
            output_root=self.output_root,
            task_name=self.name,
            unit_ids=[unit.id for unit in self.units],
            reused_ids=reused,
            interval_s=self.interval_s,
            show_bars=self.show_bars,
            workers=workers
        )
        exit_code = 0
        active = None

        try:

            monitor.start()

            if workers > 1:

                from .workers import run_parallel

                jobs = [
                    (unit, entry, state)
                    for unit, entry, state in zip(self.units, manifest["units"], states)
                    if unit.id not in reused
                ]
                exit_code = run_parallel(self, process, jobs, monitor, workers, lock_fd)

            else:

                for unit, entry, state in zip(self.units, manifest["units"], states):

                    if unit.id in reused:
                        continue

                    active = state
                    self._prepare_attempt(state, entry["signature"])
                    monitor.start_unit(unit.id)
                    unit._progress = monitor

                    try:

                        self._check_inputs(entry["signature"])
                        process(unit)
                        self._check_inputs(entry["signature"])
                        state.succeed()

                    except ProgressError:
                        # A monitoring failure is not a scientific unit failure.
                        raise

                    except Exception as error:

                        # If the commit itself failed, verify that it has not
                        # already reached success before recording a failure.
                        current = state.load()

                        if current is None or current["status"] != "running":
                            raise

                        state.fail(error)
                        traceback.print_exc(file=sys.stderr)
                        print(f"Failed unit: {unit.id}", file=sys.stderr, flush=True)
                        monitor.finish_unit("failed")
                        exit_code = 1

                    else:

                        monitor.finish_unit("success")

                    finally:

                        unit._progress = None

                    active = None

        except KeyboardInterrupt:

            exit_code = 130
            print("Task interrupted", file=sys.stderr, flush=True)

        except Exception:

            exit_code = 1
            traceback.print_exc(file=sys.stderr)

        finally:

            if active is not None:

                try:

                    current = active.load()

                    if current is not None and current["status"] == "running":
                        active.interrupt("Task interrupted before unit completion")

                except Exception:

                    traceback.print_exc(file=sys.stderr)

                    if exit_code != 130:
                        exit_code = 1

            try:

                status = {0: "success", 1: "failed", 130: "interrupted"}[exit_code]
                monitor.close(status)

            except Exception:

                traceback.print_exc(file=sys.stderr)

                if exit_code != 130:
                    exit_code = 1

        return exit_code

    def run(self, process):
        """Print a plan or execute it; return the shared CLI exit code.

        0: all units succeeded; 1: execution failure; 2: configuration or
        reuse conflict; 3: task locked; 130: voluntary interruption. Abrupt termination
        leaves the last committed state available for the next invocation.
        """

        try:

            workers = getattr(self.args, "workers", 1)

            if type(workers) is not int or workers < 1:
                raise TaskError("--workers must be a positive integer")

            if self.args.plan:

                manifest, _ = self._plan(process, describe_only=True)
                print(json.dumps(manifest, indent=4, allow_nan=False))

                return 0

            with task_lock(self.output_root) as lock_fd:

                manifest, states = self._plan(process)
                reused = self._preflight(manifest, states)
                write_json_atomic(self.output_root / "task.json", manifest)

                return self._execute(process, manifest, states, reused, lock_fd)

        except KeyboardInterrupt:

            return 130

        except TaskLockedError as error:

            print(f"Task locked: {error}", file=sys.stderr, flush=True)

            return 3

        except (TaskError, StateError, OSError, ValueError, TypeError, RuntimeError) as error:

            print(f"Task configuration error: {error}", file=sys.stderr, flush=True)

            return 2
