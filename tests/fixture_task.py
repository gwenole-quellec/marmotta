"""Small deterministic task with externally controlled test faults."""

import os
import time
from pathlib import Path

from marmotta import Task, create_parser


def process(unit):
    """Produce a text output; optionally simulate a transient execution fault."""

    path = unit.output_dir / "result.txt"
    unit.progress(1, 2)

    # These options simulate infrastructure failures, not scientific parameters.
    fault = os.environ.get("MARMOTTA_TEST_FAULT", "")
    target = os.environ.get("MARMOTTA_TEST_TARGET", "")
    if fault and (not target or unit.id == target):

        path.write_text("partial", encoding="utf-8")

        if fault == "fail":
            raise RuntimeError("simulated processing failure")

        if fault == "interrupt":
            raise KeyboardInterrupt

        if fault == "missing":
            path.unlink()
            return

        if fault == "block":
            gate = Path(os.environ["MARMOTTA_TEST_GATE"])
            deadline = time.monotonic() + 30
            while not gate.exists():
                if time.monotonic() >= deadline:
                    raise RuntimeError("test gate was not opened")
                time.sleep(0.02)

    value = int(unit.inputs[0].read_text(encoding="utf-8"))
    factor = unit.configuration["factor"]
    path.write_text(str(value * factor), encoding="utf-8")
    unit.progress(2, 2)


def main():

    parser = create_parser("MARMOTTA test task", parallel=True)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--factor", type=int, default=2)
    parser.add_argument("--show-bars", action="store_true")
    args = parser.parse_args()

    task = Task(
        "test-task", args,
        hash_inputs=True,
        interval_s=0.05,
        show_bars=args.show_bars
    )

    for path in sorted(args.inputs.glob("*.txt")):
        task.add_unit(
            path.stem, [path], args.output / path.stem, ["result.txt"],
            configuration={"factor": args.factor}
        )

    return task.run(process)


if __name__ == "__main__":
    raise SystemExit(main())
