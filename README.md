# MARMOTTA

**M**anifest-based **A**rtifact **R**euse, **M**onitoring **O**f **T**asks and **T**racking of **A**ttempts.

MARMOTTA executes independent processing units with persistent state, input and output validation, restart support, progress reporting and bounded parallel execution. It does not depend on the scientific application or on a remote orchestrator.

## Installation

The current implementation targets Linux and Python 3.10 or later. It uses `tqdm` for terminal progress bars.

```bash
python -m pip install .
```

For development, use `python -m pip install -e .`.

## Public interface

- `Task` and `Unit`: declare and execute independent units.
- `Progress`: monitor execution; persistent unit state remains authoritative.
- `create_parser`: build a parser with the shared execution arguments.
- `add_task_arguments`: add those arguments to a domain-specific parser.

Application-specific code declares each unit's input files, output directory and expected outputs. The processing callback writes the declared outputs. For parallel execution, callbacks must be picklable and units independent.

A task reports a plan with `--plan`, validates and reuses existing results with `--reuse`, and recomputes selected units with `--overwrite`. Application parsers can opt in to `--workers` for concurrent execution.

On disk, the task manifest and the unit status records are authoritative for reuse. The local `progress.json` is a monitoring snapshot, not evidence that an output can be reused.

## Signature migration

When a reviewed code change preserves processing results, the migration command can inspect and, explicitly, update the code signatures of existing results without recomputing them:

```bash
marmotta-migrate-signatures --help
```

## Tests

Run the standard-library integration suite in the installed environment:

```bash
python -m unittest discover -s tests -v
```

The tests use temporary directories, synthetic text data and local child processes on Linux. They require no scientific dependencies or external data.

## Acknowledgments

MARMOTTA was developed as part of the TEDIA project, supported by the French National Research Agency (ANR) under grant [ANR-24-CE45-1133](https://doi.org/10.67599/ANR-24-CE45-1133).
