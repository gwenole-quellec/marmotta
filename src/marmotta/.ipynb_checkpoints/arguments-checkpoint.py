"""Shared command-line arguments for resumable execution tasks."""

import argparse
from pathlib import Path


def add_task_arguments(parser, *, parallel=False):
    """Add the common execution options to an existing parser."""

    group = parser.add_argument_group("Task execution")

    group.add_argument(
        "--output",
        type=Path,
        required=True,
        help="Root directory for task results and state."
    )

    if parallel:

        group.add_argument(
            "--workers",
            type=int,
            default=1,
            help="Maximum number of independent units processed concurrently."
        )

    mode = group.add_mutually_exclusive_group()

    mode.add_argument(
        "--reuse",
        action="store_true",
        help="Reuse valid results and retry incomplete or failed units."
    )

    mode.add_argument(
        "--overwrite",
        action="store_true",
        help="Recompute the selected units."
    )

    group.add_argument(
        "--plan",
        action="store_true",
        help="Describe planned units without running them or fingerprinting inputs."
    )

    return parser


def create_parser(description, *, parallel=False):
    """Create a parser with the common execution options."""

    parser = argparse.ArgumentParser(
        description=description,
        allow_abbrev=False
    )

    return add_task_arguments(parser, parallel=parallel)
