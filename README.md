# MARMOTTA

> Manifest-based Artifact Reuse, Monitoring Of Tasks and Tracking of Attempts.

```text
     _   _
    ( \_/ )
    ( o.o )
    /  w  \     Compute once.
   ( (   ) )    Reuse with confidence.
    \     /
   (__) (__)
```

MARMOTTA is a lightweight Python framework for reliable, restartable and reproducible batch processing. It executes independent processing units, tracks their execution state and validates existing results before reusing them.

It is particularly suited to computationally expensive scientific workflows, where unnecessary recomputation should be avoided and interrupted executions should be recoverable.

MARMOTTA is application-independent and does not require a remote orchestrator, a database or a dedicated service.

## Key features

- **Artifact reuse:** reuse validated results instead of recomputing them.
- **Signature-based validation:** track input files, processing parameters and source code.
- **Persistent execution state:** record the outcome and attempts of each processing unit.
- **Restart support:** resume interrupted tasks while preserving successful units.
- **Parallel execution:** process independent units with a bounded number of workers.
- **Progress monitoring:** report execution status through terminal progress bars and machine-readable snapshots.
- **Execution planning:** inspect the declared workload without executing it.
- **Controlled signature migration:** preserve existing results after reviewed, non-functional changes.

## Installation

The current implementation targets Linux and Python 3.10 or later. Its only external dependency is `tqdm`.

Install from PyPI:

```bash
python -m pip install marmotta
```

To install from a local checkout:

```bash
python -m pip install .
```

For development:

```bash
python -m pip install -e .
```

## Processing model

A task consists of independent processing units. Depending on the application, a unit may represent an image, a video, a patient, a simulation or any other independently processed item.

Each unit declares:

- A unique identifier.
- Its input files.
- Its processing configuration.
- Its output directory.
- Its expected output files.

The application provides a processing callback responsible for producing the declared outputs. MARMOTTA handles execution, validation, persistent state and progress monitoring.

For parallel execution, callbacks must be picklable and units must be independent.

## Execution and reuse

MARMOTTA provides a common command-line interface for processing tasks:

| Argument | Purpose |
|---|---|
| `--plan` | Describe the execution plan without running the task. |
| `--reuse` | Reuse valid results and process units requiring execution. |
| `--overwrite` | Explicitly authorize recomputation. |
| `--workers N` | Execute units concurrently when supported by the application. |

A typical workflow consists of inspecting the execution plan, running the task and subsequently invoking the same command with `--reuse` whenever execution needs to be resumed.

```bash
python -m my_application --output results --plan

python -m my_application --output results --reuse

python -m my_application --output results --reuse
```

If all units have already completed successfully and their signatures and outputs remain valid, the last command performs no recomputation.

Incompatible signatures or invalid existing outputs are reported rather than silently accepted.

## Artifact validation

The existence of an output file is not sufficient to establish that it can be reused.

MARMOTTA associates each processing unit with a signature derived from:

- Input file fingerprints.
- Processing configuration.
- Source code hashes.

Input fingerprints include file metadata and may additionally include content hashes.

Successful execution also records fingerprints of the expected output files. Before reusing a result, MARMOTTA checks its execution state, signature and output fingerprints.

This approach helps detect stale, incomplete or incompatible results while avoiding unnecessary computation.

Metadata-only fingerprints provide efficient validation but cannot detect every possible content modification.

## Persistent state and monitoring

MARMOTTA stores execution state alongside the generated artifacts.

A typical output directory is organized as follows:

```text
results/
├── task.json
├── progress.json
├── unit_001/
│   ├── status.json
│   └── result.dat
├── unit_002/
│   ├── status.json
│   └── result.dat
└── ...
```

- `task.json` describes the task, its units and their signatures.
- `status.json` records the execution state, attempt counter, signature and output fingerprints of an individual unit.
- `progress.json` provides a machine-readable snapshot of overall execution progress.

The task manifest and unit status records are authoritative for reuse. Progress snapshots are intended for monitoring only.

Persistent state allows successful results to be preserved across executions, including after failures or interruptions.

## Public interface

- `Task` and `Unit`: declare and execute independent processing units.
- `Progress`: monitor execution.
- `create_parser`: build a parser with the shared execution arguments.
- `add_task_arguments`: add those arguments to a domain-specific parser.

Application-specific processing remains separate from execution management, allowing the same infrastructure to be used across different scientific workflows.

## Advanced: signature migration

Occasionally, existing results remain scientifically valid despite a change in their signatures. Examples include reviewed code refactoring and the relocation of unchanged files or directories.

MARMOTTA provides a dedicated migration command for these exceptional situations:

```bash
marmotta-migrate-signatures --help
```

For example, after physically relocating an artifact directory:

```bash
marmotta-migrate-signatures \
    --relocate /absolute/old/path /absolute/new/path \
    -- python -m my_application --output /absolute/new/path
```

The command performs a dry run by default. Applying a migration requires `--apply` and an explicit `--reason`.

Migration is performed task by task. Affected tasks must remain inactive during the operation, and relocation must preserve file metadata. Old directories must no longer exist, and destination directories must already exist.

Migration does not modify scientific outputs. Committed migrations are recorded in an audit journal under `.signature_migrations`.

Signature migration is not a substitute for recomputation when processing semantics or data have changed.

## Tests

Run the standard-library integration suite in the installed environment:

```bash
python -m unittest discover -s tests -v
```

The tests use temporary directories, synthetic text data and local child processes on Linux. They require no scientific dependencies or external data.

## Acknowledgments

MARMOTTA was developed as part of the TEDIA project, supported by the French National Research Agency (ANR) under grant [ANR-24-CE45-1133](https://doi.org/10.67599/ANR-24-CE45-1133).
