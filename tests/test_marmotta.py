"""Integration tests for the task execution contract on Linux."""

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import contextmanager
from pathlib import Path

from marmotta.signatures import build_signature, canonical_json, fingerprint


FIXTURE = Path(__file__).with_name("fixture_task.py")
TIMEOUT = 15
N_UNITS = 3


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


class TaskTests(unittest.TestCase):

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.inputs = self.root / "inputs"
        self.inputs.mkdir()
        self.output = self.root / "outputs"
        self.gate = self.root / "gate"
        self.script = self.root / "task.py"
        shutil.copyfile(FIXTURE, self.script)

        for i in range(N_UNITS):
            (self.inputs / f"u{i}.txt").write_text(str(i + 1), encoding="utf-8")

    def command(self, *args, script=None):
        return [
            sys.executable, str(script or self.script),
            "--inputs", str(self.inputs), "--output", str(self.output), *args
        ]

    def environment(self, fault="", target=""):
        env = os.environ.copy()
        env.update({
            "MARMOTTA_TEST_FAULT": fault,
            "MARMOTTA_TEST_TARGET": target,
            "MARMOTTA_TEST_GATE": str(self.gate),
        })
        return env

    def execute(self, *args, expected=0, fault="", target=""):
        result = subprocess.run(
            self.command(*args), env=self.environment(fault, target),
            capture_output=True, text=True, timeout=TIMEOUT
        )
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        return result

    @contextmanager
    def background(self, *args, target=""):
        proc = subprocess.Popen(
            self.command(*args), env=self.environment("block", target),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            start_new_session=True
        )
        try:
            yield proc
        finally:
            # Release test gates even if an assertion fails, then clean
            # up the entire test-only process group if it remains blocked.
            self.gate.touch()
            try:
                proc.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.communicate(timeout=5)

    def wait_snapshot(self, proc, predicate):
        deadline = time.monotonic() + TIMEOUT
        path = self.output / "progress.json"
        while time.monotonic() < deadline:
            if path.exists():
                snapshot = read_json(path)
                if predicate(snapshot):
                    return snapshot
            if proc.poll() is not None:
                out, err = proc.communicate()
                self.fail(f"Task exited before expected progress: {out}{err}")
            time.sleep(0.02)
        self.fail("Timed out waiting for progress snapshot")

    def status(self, i):
        return read_json(self.output / f"u{i}" / "status.json")

    def progress(self):
        return read_json(self.output / "progress.json")

    def result(self, i):
        return self.output / f"u{i}" / "result.txt"

    def attempts(self):
        return [self.status(i)["attempt"] for i in range(N_UNITS)]

    def assert_counts(self, status, *, computed=0, reused=0, failed=0,
                      interrupted=0, pending=0):
        report = self.progress()
        expected = {
            "status": status, "total_units": N_UNITS,
            "computed_units": computed, "reused_units": reused,
            "successful_units": computed + reused, "failed_units": failed,
            "interrupted_units": interrupted, "pending_units": pending,
            "running_units": 0, "current_units": [], "current_unit": None,
        }
        for key, value in expected.items():
            self.assertEqual(report[key], value, key)
        self.assertEqual(report["progress_fraction"], (computed + reused) / N_UNITS)
        self.assertIsNotNone(report["finished_at"])
        if status == "success":
            self.assertEqual(report["estimated_remaining_s"], 0)

    def assert_results(self, factor=2):
        for i in range(N_UNITS):
            self.assertEqual(self.result(i).read_text(encoding="utf-8"), str((i + 1) * factor))
            self.assertEqual(self.status(i)["status"], "success")

    def test_plan_is_read_only(self):
        result = self.execute("--plan")
        plan = json.loads(result.stdout)
        self.assertTrue(plan["planning_only"])
        self.assertEqual(plan["n_units"], N_UNITS)
        self.assertFalse(self.output.exists())
        self.assertNotIn("signature", plan["units"][0])

    def test_sequential_reuse_and_overwrite(self):
        self.execute()
        self.assert_results()
        self.assert_counts("success", computed=3)
        self.assertEqual(self.attempts(), [1, 1, 1])
        old_outputs = [fingerprint(self.result(i)) for i in range(N_UNITS)]
        old_states = [self.status(i) for i in range(N_UNITS)]
        self.execute(expected=2)
        self.execute("--reuse")
        self.assert_counts("success", reused=3)
        self.assertEqual(old_states, [self.status(i) for i in range(N_UNITS)])
        self.assertEqual(old_outputs, [fingerprint(self.result(i)) for i in range(N_UNITS)])

        unrelated = self.result(1).with_name("notes.txt")
        unrelated.write_text("keep me", encoding="utf-8")
        self.execute("--overwrite", "--factor", "4")
        self.assert_results(factor=4)
        self.assert_counts("success", computed=3)
        self.assertEqual(self.attempts(), [2, 2, 2])
        self.assertEqual(unrelated.read_text(encoding="utf-8"), "keep me")

    def test_changed_input_with_preserved_metadata_is_rejected(self):
        self.execute()
        path = self.inputs / "u1.txt"
        before = path.stat()
        path.write_text("9", encoding="utf-8")
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        self.execute("--reuse", expected=2)
        self.assertEqual(self.attempts(), [1, 1, 1])
        self.assert_results()

    def test_changed_configuration_is_rejected(self):
        self.execute()
        before = self.status(0)
        self.execute("--reuse", "--factor", "3", expected=2)
        self.assertEqual(self.status(0), before)

    def test_modified_or_missing_output_is_rejected(self):
        self.execute()
        self.result(1).write_text("tampered", encoding="utf-8")
        self.execute("--reuse", expected=2)
        self.result(1).unlink()
        self.execute("--reuse", expected=2)
        self.assertEqual(self.attempts(), [1, 1, 1])

    def test_corrupt_state_is_rejected_without_processing(self):
        self.execute()
        (self.output / "u1" / "status.json").write_text("{broken", encoding="utf-8")
        before = self.status(0)
        self.execute("--reuse", expected=2)
        self.assertEqual(self.status(0), before)

    def test_failed_unit_retries_without_recomputing_successful_units(self):
        self.execute(expected=1, fault="fail", target="u1")
        self.assert_counts("failed", computed=2, failed=1)
        self.assertEqual(self.status(1)["status"], "failed")
        self.assertEqual(self.attempts(), [1, 1, 1])
        self.execute("--reuse")
        self.assert_counts("success", computed=1, reused=2)
        self.assertEqual(self.attempts(), [1, 2, 1])
        self.assert_results()

    def test_success_requires_declared_output(self):
        self.execute(expected=1, fault="missing", target="u0")
        self.assertEqual(self.status(0)["status"], "failed")
        self.assert_counts("failed", computed=2, failed=1)
        self.execute("--reuse")
        self.assert_results()

    def test_graceful_interruption_and_reuse(self):
        self.execute(expected=130, fault="interrupt", target="u1")
        self.assert_counts("interrupted", computed=1, interrupted=1, pending=1)
        self.assertEqual(self.status(1)["status"], "interrupted")
        self.assertFalse((self.output / "u2" / "status.json").exists())
        self.execute("--reuse")
        self.assert_results()
        self.assert_counts("success", computed=2, reused=1)
        self.assertEqual(self.attempts(), [1, 2, 1])

    def test_interrupted_overwrite_does_not_reuse_superseded_attempts(self):
        self.execute()
        self.execute("--overwrite", expected=130, fault="interrupt", target="u1")
        self.assertEqual(self.attempts(), [2, 2, 1])
        self.execute("--reuse")
        self.assert_results()
        self.assert_counts("success", computed=2, reused=1)
        self.assertEqual(self.attempts(), [2, 3, 2])

    def test_live_lock_and_abrupt_interruption(self):
        with self.background(target="u1") as proc:
            self.wait_snapshot(proc, lambda p: p["current_unit"] is not None
                               and p["current_unit"]["id"] == "u1"
                               and p["current_unit"]["completed"] == 1)
            self.execute("--reuse", expected=3)
            proc.kill()
            proc.communicate(timeout=TIMEOUT)
            self.assertEqual(proc.returncode, -signal.SIGKILL)
        self.assertEqual(self.status(1)["status"], "running")
        self.execute("--reuse")
        self.assert_results()
        self.assert_counts("success", computed=2, reused=1)
        self.assertEqual(self.attempts(), [1, 2, 1])

    def test_parallel_progress_and_heartbeat(self):
        with self.background("--workers", "2") as proc:
            def active(p):
                return (
                    p["running_units"] == 2 and len(p["current_units"]) == 2
                    and all(unit["completed"] == 1 for unit in p["current_units"])
                )
            first = self.wait_snapshot(proc, active)
            self.assertIsNone(first["current_unit"])
            self.assertEqual(first["pending_units"], 1)
            self.assertEqual({u["id"] for u in first["current_units"]}, {"u0", "u1"})
            self.assertTrue(all(u["progress_fraction"] == 0.5 for u in first["current_units"]))
            later = self.wait_snapshot(proc, lambda p: active(p) and
                                       p["last_heartbeat_at"] != first["last_heartbeat_at"])
            self.assertEqual(first["last_progress_at"], later["last_progress_at"])
            self.gate.touch()
            out, err = proc.communicate(timeout=TIMEOUT)
            self.assertEqual(proc.returncode, 0, out + err)

        self.assert_results()
        self.assert_counts("success", computed=3)
        self.execute("--reuse", "--workers", "2")
        self.assert_counts("success", reused=3)

    def test_parallel_failure_and_reuse(self):
        self.execute("--workers", "2", expected=1, fault="fail", target="u1")
        self.assert_counts("failed", computed=2, failed=1)
        self.execute("--reuse", "--workers", "2")
        self.assert_results()
        self.assert_counts("success", computed=1, reused=2)
        self.assertEqual(self.attempts(), [1, 2, 1])

    def test_parallel_sigint_and_reuse(self):
        with self.background("--workers", "2") as proc:
            self.wait_snapshot(proc, lambda p: p["running_units"] == 2
                               and all(u["completed"] == 1 for u in p["current_units"]))
            proc.send_signal(signal.SIGINT)
            out, err = proc.communicate(timeout=TIMEOUT)
            self.assertEqual(proc.returncode, 130, out + err)

        self.assert_counts("interrupted", interrupted=2, pending=1)
        self.assertEqual(self.status(0)["status"], "interrupted")
        self.assertEqual(self.status(1)["status"], "interrupted")
        self.execute("--reuse", "--workers", "2")
        self.assert_results()
        self.assertEqual(self.attempts(), [2, 2, 1])

    def migrate(self, *options, expected=0, script=None):
        result = subprocess.run(
            [sys.executable, "-m", "marmotta.migrate_signatures", *options,
             "--", *self.command(script=script)],
            env=self.environment(), capture_output=True, text=True, timeout=TIMEOUT
        )
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        return result

    def test_reviewed_signature_migration_preserves_outputs(self):
        self.execute()
        outputs = [fingerprint(self.result(i)) for i in range(N_UNITS)]
        manifest_path = self.output / "task.json"
        old = manifest_path.read_bytes()
        with self.script.open("a", encoding="utf-8") as file:
            file.write("\n# Non-functional change for migration test.\n")
        self.execute("--reuse", expected=2)
        self.migrate()
        self.assertEqual(manifest_path.read_bytes(), old)
        self.migrate("--apply", "--reason", "Comment only")
        self.assertNotEqual(manifest_path.read_bytes(), old)
        self.assertEqual(outputs, [fingerprint(self.result(i)) for i in range(N_UNITS)])
        self.execute("--reuse")
        self.assert_counts("success", reused=3)
        self.assertEqual(self.attempts(), [1, 1, 1])

    def test_signature_migration_rejects_relocated_code(self):
        self.execute()
        relocated = self.root / "relocated.py"
        shutil.copyfile(self.script, relocated)
        before = (self.output / "task.json").read_bytes()
        self.migrate(expected=2, script=relocated)
        self.assertEqual((self.output / "task.json").read_bytes(), before)

    def test_artifact_relocation(self):
        self.execute()
        old = self.output
        self.output = self.root / "moved-outputs"
        old.rename(self.output)
        before = (self.output / "task.json").read_bytes()
        self.execute("--reuse", expected=2)
        options = ("--relocate", str(old), str(self.output))
        self.migrate(*options)
        self.assertEqual((self.output / "task.json").read_bytes(), before)
        self.migrate(*options, "--apply", "--reason", "Moved outputs")
        self.execute("--reuse")
        self.assert_counts("success", reused=3)
        self.assertEqual(self.attempts(), [1, 1, 1])

    def test_input_relocation_rejects_changed_content(self):
        self.execute()
        old = self.inputs
        self.inputs = self.root / "moved-inputs"
        old.rename(self.inputs)
        path = self.inputs / "u1.txt"
        metadata = path.stat()
        path.write_text("9", encoding="utf-8")
        os.utime(path, ns=(metadata.st_atime_ns, metadata.st_mtime_ns))
        before = (self.output / "task.json").read_bytes()
        self.migrate("--relocate", str(old), str(self.inputs), expected=2)
        self.assertEqual((self.output / "task.json").read_bytes(), before)

    def test_input_relocation(self):
        self.execute()
        old = self.inputs
        self.inputs = self.root / "moved-inputs"
        old.rename(self.inputs)
        self.migrate("--relocate", str(old), str(self.inputs),
                     "--apply", "--reason", "Moved inputs")
        self.execute("--reuse")
        self.assert_counts("success", reused=3)
        self.assertEqual(self.attempts(), [1, 1, 1])

    def test_terminal_progress_bars(self):
        self.execute("--show-bars")
        self.assert_results()
        self.assert_counts("success", computed=3)


class SignatureTests(unittest.TestCase):

    def test_json_is_canonical_and_rejects_nan(self):
        self.assertEqual(canonical_json({"a": 1, "b": 2}), canonical_json({"b": 2, "a": 1}))
        with self.assertRaises(ValueError):
            canonical_json({"x": float("nan")})
        with self.assertRaises(TypeError):
            canonical_json({1: "not a string"})

    def test_code_changes_change_signature(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "code.py"
            path.write_text("x = 1", encoding="utf-8")
            first = build_signature(inputs=[], configuration={}, code_files=[path])
            path.write_text("x = 2", encoding="utf-8")
            second = build_signature(inputs=[], configuration={}, code_files=[path])
            self.assertNotEqual(first, second)


if __name__ == "__main__":
    unittest.main()
