#!/usr/bin/env python3

"""Migrate task code signatures after a reviewed, non-functional change."""

import argparse
import copy
import json
import subprocess
import sys
import uuid
from pathlib import Path

from tqdm import tqdm

from .signatures import build_signature, canonical_json, code_signature
from .signatures import signature_digest
from .state import (
    UnitState, TaskLockedError, check_output_path, read_json,
    task_lock, utc_now, write_json_atomic
)


JOURNAL_DIR = ".signature_migrations"
MODES = {"--plan", "--reuse", "--overwrite"}


def require(condition, message):

    if not condition:
        raise ValueError(message)


def equal(a, b):

    return canonical_json(a) == canonical_json(b)


def describe(command):
    """Use the scientific script's own planning interface."""

    result = subprocess.run(
        [*command, "--plan"],
        stdout=subprocess.PIPE,
        text=True,
        check=True
    )

    plan = json.loads(result.stdout)

    require(plan["version"] == 1, "Unsupported manifest version")
    require(plan["planning_only"] is True, "Expected a structural plan")
    require(plan["n_units"] == len(plan["units"]) > 0, "Invalid unit count")
    require(len({u["id"] for u in plan["units"]}) == plan["n_units"],
            "Duplicate unit identifiers")

    return plan


def execution_manifest(plan):
    """Rebuild the exact signed manifest using the shared signature builder."""

    manifest = copy.deepcopy(plan)
    manifest.pop("planning_only")
    code = code_signature(manifest.pop("code_files"))
    hash_inputs = manifest.pop("hash_inputs")
    cache = {}

    for unit in tqdm(manifest["units"], desc="Signing inputs", unit="unit"):

        unit["signature"] = build_signature(
            inputs=unit["inputs"],
            configuration=unit.pop("configuration"),
            code=code,
            hash_inputs=hash_inputs,
            fingerprint_cache=cache
        )

    return manifest


def relocation_rules(pairs):
    rules = []
    for source, destination in pairs:
        a, b = Path(source), Path(destination)
        require(all(p.is_absolute() and p == Path(str(p)) and '..' not in p.parts
                    and p != Path('/') for p in (a, b)), "Invalid relocation path")
        require(a != b and not a.is_relative_to(b) and not b.is_relative_to(a),
                "Overlapping relocation roots")
        require(not a.exists() and not a.is_symlink(), "Old root still exists")
        require(b.is_dir() and b == b.resolve(), "Invalid destination root")
        for x, y in rules:
            require(not any(p.is_relative_to(q) or q.is_relative_to(p)
                            for p in (a, b) for q in (Path(x), Path(y))),
                    "Overlapping relocation rules")
        rules.append([str(a), str(b)])
    return rules


def relocate_path(value, rules):
    path = Path(value)
    require(path.is_absolute() and '..' not in path.parts, "Invalid stored path")
    for source, destination in rules:
        if path.is_relative_to(source):
            return str(Path(destination) / path.relative_to(source))
    return value


def relocate_manifest(manifest, rules):
    result = copy.deepcopy(manifest)
    result["output_root"] = relocate_path(result["output_root"], rules)
    for entry in result["units"]:
        entry["output_dir"] = relocate_path(entry["output_dir"], rules)
        entry["inputs"] = [relocate_path(p, rules) for p in entry["inputs"]]
        signature = entry["signature"]
        for item in signature["inputs"]:
            item["path"] = relocate_path(item["path"], rules)
        code = signature["code"]
        mapped = {relocate_path(p, rules): h for p, h in code.items()}
        require(len(mapped) == len(code), "Code path collision")
        signature["code"] = mapped
    return result


def relocate_record(record, rules):
    result = copy.deepcopy(record)
    if result is not None:
        for item in result["output_fingerprints"].values():
            item["path"] = relocate_path(item["path"], rules)
    return result


def compare_manifests(old, new, rules=()):
    """Reject every difference except hashes of existing code dependencies."""

    previous = relocate_manifest(old, rules) if rules else copy.deepcopy(old)
    reset = previous.pop("reset_before_attempt", {})
    require(isinstance(reset, dict), "Invalid overwrite generation")

    ids = {u["id"] for u in new["units"]}
    require(set(reset).issubset(ids), "Unknown overwrite unit")
    require(all(type(n) is int and n >= 0 for n in reset.values()),
            "Invalid overwrite generation")

    normalized = copy.deepcopy(new)
    require(len(previous["units"]) == len(normalized["units"]),
            "Unit count changed")

    if rules:
        require(equal(previous, normalized), "Difference beyond authorized relocation")
        target = copy.deepcopy(new)
        if "reset_before_attempt" in old:
            target["reset_before_attempt"] = reset
        return target, {"relocation": rules} if not equal(old, target) else {}

    changes = {}

    for a, b in zip(previous["units"], normalized["units"]):

        old_code = a["signature"]["code"]
        new_code = b["signature"]["code"]

        require(set(old_code) == set(new_code),
                f"Code dependency paths changed for {a['id']}")

        for path, digest in old_code.items():

            if digest != new_code[path]:
                change = {"old": digest, "new": new_code[path]}
                require(path not in changes or changes[path] == change,
                        f"Inconsistent historical code digest: {path}")
                changes[path] = change

        a["signature"]["code"] = new_code

        require(equal(a, b),
                f"Non-code difference for unit {a['id']} (inputs, configuration or declaration)")

    require(equal(previous, normalized), "Non-code task manifest difference")

    target = copy.deepcopy(new)

    if "reset_before_attempt" in old:
        target["reset_before_attempt"] = reset

    return target, changes


def unit_state(root, entry):

    directory = Path(entry["output_dir"])
    require(directory == directory.resolve() and directory != root
            and directory.is_relative_to(root), "Invalid unit directory")
    require(not directory.is_relative_to(root / JOURNAL_DIR),
            "Unit directory conflicts with migration journal")

    state = UnitState(directory, entry["id"], entry["expected_outputs"])
    check_output_path(state.path, root)

    for name in state.expected_outputs:
        check_output_path(directory / name, root)

    return state


def validate_record(state, record, entry, reset):
    """Use the same reuse checks as Task; never bless stale outputs."""

    cutoff = reset.get(state.unit_id, 0)

    if record is None:

        require(cutoff == 0, f"Missing superseded state: {state.unit_id}")
        require(not any((state.output_dir / p).exists() for p in state.expected_outputs),
                f"Untracked outputs: {state.unit_id}")
        return

    require(record["attempt"] > cutoff,
            f"Unfinished overwrite generation: {state.unit_id}")
    require(record["status"] != "running",
            f"Running or stale running state: {state.unit_id}")

    reason = state.compatibility_error(record, entry["signature"])
    require(reason is None, f"Incompatible state {state.unit_id}: {reason}")

    if record["status"] == "success":

        valid, reason = state.check_reuse(entry["signature"], record=record)
        require(valid, f"Cannot reuse {state.unit_id}: {reason}")


def prepare_journal(root, old, target, changes, reason, rules=()):
    """Validate all units before changing any state files."""

    records = []
    counts = {"success": 0, "failed": 0, "interrupted": 0, "pending": 0}
    reset = old.get("reset_before_attempt", {})

    for entry, new_entry in tqdm(zip(old["units"], target["units"]),
                                 total=len(old["units"]), desc="Validating unit states", unit="unit"):

        state = unit_state(root, new_entry)
        record = state.load()
        validate_record(state, relocate_record(record, rules), entry, reset)
        records.append(record)
        counts["pending" if record is None else record["status"]] += 1

    return {
        "version": 1,
        "status": "pending",
        "started_at": utc_now(),
        "reason": reason,
        "changes": changes,
        "counts": counts,
        "old_manifest": old,
        "new_manifest": target,
        "relocation": list(rules),
        "old_records": records
    }


def validate_journal(root, journal, current, manifest):
    """Check both pre- and post-migration states after a possible crash."""

    require(journal["version"] == 1 and journal["status"] == "pending",
            "Invalid pending migration journal")
    old = journal["old_manifest"]
    target = journal["new_manifest"]
    rules = journal.get("relocation", [])
    expected, changes = compare_manifests(old, current, rules)
    require(equal(expected, target) and equal(changes, journal["changes"]),
            "Current plan differs from the pending migration")
    require(equal(manifest, old) or equal(manifest, target),
            "Task manifest changed since migration began")
    require(len(journal["old_records"]) == len(old["units"]),
            "Invalid journal record count")

    writes = []
    reset = old.get("reset_before_attempt", {})

    for a, b, record in tqdm(
        zip(old["units"], target["units"], journal["old_records"]),
        total=len(old["units"]), desc="Checking migration", unit="unit"
    ):

        state = unit_state(root, b)
        actual = state.load()
        updated = relocate_record(record, rules)

        if updated is not None:
            updated["signature"] = b["signature"]

        if equal(actual, record):
            validate_record(state, relocate_record(actual, rules), a, reset)
        elif equal(actual, updated):
            validate_record(state, actual, b, reset)
        else:
            raise ValueError(f"Unit state changed since migration began: {state.unit_id}")

        if not equal(actual, updated):
            writes.append((state.path, updated))

    return writes


def commit(root, path, journal, current, manifest):
    """Persist a recovery journal before the first state update."""

    writes = validate_journal(root, journal, current, manifest)

    # The journal is written first, and the task manifest last. If interrupted,
    # repeat this command rather than attempting an ordinary task execution.
    if not path.exists():
        write_json_atomic(path, journal)

    for filename, record in tqdm(writes, desc="Updating signatures", unit="unit"):
        write_json_atomic(filename, record)

    write_json_atomic(root / "task.json", journal["new_manifest"])

    audit = {
        key: journal[key] for key in (
            "version", "started_at", "reason", "changes", "counts"
        )
    }
    if journal.get("relocation"):
        audit["relocation"] = journal["relocation"]
        audit["integrity_limitation"] = "Metadata-only fingerprints do not prove content identity"
    audit.update({
        "status": "committed",
        "finished_at": utc_now(),
        "old_manifest_sha256": signature_digest(journal["old_manifest"]),
        "new_manifest_sha256": signature_digest(journal["new_manifest"])
    })
    write_json_atomic(path, audit)


def migrate(args, command):

    rules = relocation_rules(args.relocate)
    plan = describe(command)
    root = Path(plan["output_root"])
    require(root.is_absolute() and root == root.resolve(), "Invalid task root")
    require(root.is_dir(), f"Task output root does not exist: {root}")
    require((root / "task.json").is_file(), "No existing task manifest")
    check_output_path(root / "task.json", root)
    check_output_path(root / ".task.lock", root)

    with task_lock(root):

        # Replan under the lock, after the first plan identified the root.
        locked_plan = describe(command)
        require(equal(plan, locked_plan), "Plan changed while acquiring the lock")
        current = execution_manifest(locked_plan)
        manifest = read_json(root / "task.json")
        directory = root / JOURNAL_DIR

        require(not directory.is_symlink(), "Symbolic link in journal directory")
        require(not directory.exists() or directory.is_dir(), "Invalid journal directory")
        pending = []

        for path in sorted(directory.glob("*.json")):

            check_output_path(path, root)
            journal = read_json(path)
            require(journal["status"] in {"pending", "committed"}, "Invalid migration journal")

            if journal["status"] == "pending":
                pending.append((path, journal))

        require(len(pending) <= 1, "Multiple pending signature migrations")

        if pending:

            path, journal = pending[0]
            print("Recovering an interrupted signature migration")
            require(not args.apply or args.reason == journal["reason"],
                    "Use the original --reason to resume the pending migration")
            require(equal(rules, journal.get("relocation", [])),
                    "Use the original relocation rules to resume")
            validate_journal(root, journal, current, manifest)

        else:

            target, changes = compare_manifests(manifest, current, rules)
            journal = prepare_journal(root, manifest, target, changes, args.reason, rules)

            if not changes:
                print("No signature changes; nothing to migrate.")
                return

            path = directory / f"{uuid.uuid4().hex}.json"

        if rules:
            print("Relocation:", json.dumps(rules))
            print("Warning: metadata-only fingerprints do not prove content identity.")
        for filename, change in (() if rules else journal["changes"].items()):

            print(f"\n{filename}")
            print(f"  OLD: {change['old']}")
            print(f"  NEW: {change['new']}")

        print("\nValidated units:", json.dumps(journal["counts"]))

        if not args.apply:
            print("Dry run: no manifests or unit states modified. Use --apply after reviewing the changes.")
            return

        # Recheck the current plan and fingerprints before starting the commit.
        require(equal(execution_manifest(describe(command)), current),
                "Current inputs, parameters or code changed during validation")
        commit(root, path, journal, current, manifest)
        print(f"Signature migration committed. Audit: {path}")
        print("Scientific outputs were not modified. Run the task with --reuse.")


def main():

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--relocate", nargs=2, action="append", default=[],
                        metavar=("OLD", "NEW"), help="Authorize a completed directory relocation")
    parser.add_argument("--apply", action="store_true", help="Commit the reviewed signature change")
    parser.add_argument("--reason", help="Explain why the migration preserves scientific results")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="-- python -m package.script [arguments]")
    args = parser.parse_args()

    command = args.command

    if command and command[0] == "--":
        command = command[1:]

    if not command or command[0] not in {"python", "python3", sys.executable}:
        parser.error("Supply -- python -m package.script [arguments]")

    if any(arg.split("=", 1)[0] in MODES for arg in command[1:]):
        parser.error("Do not include --plan, --reuse or --overwrite")

    if args.apply and not (args.reason and args.reason.strip()):
        parser.error("--apply requires an explicit --reason")

    command = [sys.executable, *command[1:]]

    try:
        migrate(args, command)
        return 0
    except TaskLockedError as error:
        print(f"Migration refused: {error}", file=sys.stderr)
        return 3
    except KeyboardInterrupt:
        print("Migration interrupted. Repeat the same command to recover a pending journal.", file=sys.stderr)
        return 130
    except (OSError, ValueError, RuntimeError, TypeError, KeyError, subprocess.SubprocessError) as error:
        print(f"Migration refused or incomplete: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
