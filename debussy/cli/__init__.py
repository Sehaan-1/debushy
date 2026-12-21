"""The ``debussy`` command: validate, plan and run pipelines locally.

    debussy validate pipelines/sales.yaml
    debussy plan pipelines/sales.yaml [--format text|json|tree|mermaid|dot]
    debussy run pipelines/sales.yaml --logical-date 2026-11-26 --param table=film
    debussy run pipelines/sales.yaml --resume .debussy/local/runs/sales/<run id>.json
    debussy run pipelines/sales.yaml --local
    debussy run pipelines/sales.yaml --storage-root lake --warehouse dw.duckdb
    debussy init [environment.yaml] [--no-input] [--set project=my-project]
    debussy env check | debussy env create [--yes]

A pipeline is a YAML file with a ``composition_type`` key, or a pipeline
defined in Python, given as ``path/to/file.py:name`` or ``package.module:name``
(a config object, or a ``(config, composition class)`` pair).

Exit codes: 0 success, 1 the pipeline failed or is not valid, 2 usage or load
error.
"""

import argparse
import os
import sys
import warnings
from collections.abc import Sequence
from pathlib import Path

from debussy import __version__, provider
from debussy.cli import migrate
from debussy.cli.environment import (
    ENVIRONMENT_FILE_NAMES,
    ENVIRONMENT_FILE_VARIABLE,
    cmd_env,
    cmd_init,
    environment_file_given,
    find_environment_file,
)
from debussy.cli.errors import EXIT_FAILED, EXIT_OK, EXIT_USAGE, CliError
from debussy.cli.pipelines import (
    PLAN_FORMATS,
    build_plan,
    build_plans,
    cmd_plan,
    cmd_run,
    cmd_validate,
    parse_datetime,
    parse_param,
    parse_setting,
    render_plan,
)
from debussy.core.deprecation import DebussyDeprecationWarning
from debussy.core.local import LOCAL_HOME_VARIABLE


class _LineBreakHelpFormatter(argparse.HelpFormatter):
    """Keep the line breaks and alignment of a help text.

    A line wider than the terminal is still wrapped.
    """

    def _split_lines(self, text, width):
        lines = []
        for line in text.splitlines():
            if len(line) <= width:
                lines.append(line)
            else:
                lines.extend(super()._split_lines(line, width))
        return lines


def _add_pipeline_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "pipeline", help="pipeline YAML file, or file.py:name / module:name"
    )
    parser.add_argument(
        "--env",
        metavar="FILE",
        help=f"environment YAML (default: ${ENVIRONMENT_FILE_VARIABLE}, else "
        "the nearest environment.yaml next to the pipeline or in a parent folder)",
    )
    parser.add_argument(
        "--root",
        metavar="DIR",
        help="the folder ${DEBUSSY__DAGS_FOLDER} stands for in the YAML "
        "(default: $DEBUSSY__DAGS_FOLDER, else the current directory)",
    )
    parser.add_argument(
        "--movement",
        metavar="NAME",
        help="for a pipeline built per movement (pipeline.split_by_movement), "
        "only this movement's workflow (default: every movement, in order)",
    )


def make_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="debussy",
        add_help=False,
        description="Write an environment file and check its buckets and datasets, "
        "then plan, validate and run Debussy pipelines locally, without Airflow. "
        "`debussy migrate` rewrites a 1.x project for 2.0.",
    )
    parser.add_argument(
        "-h", "--help", action="help", help="show the commands and exit"
    )
    parser.add_argument(
        "-v",
        "--version",
        action="version",
        version=f"debussy {__version__}",
        help="show the version and exit",
    )
    commands = parser.add_subparsers(dest="command", metavar="COMMAND")

    init = commands.add_parser(
        "init",
        help="write a new environment file, asking for its values",
        description="Write a new environment file. Asks for the platform (the cloud), the "
        "warehouse and where each layer lives, with defaults: press Enter to "
        "accept one.",
    )
    init.add_argument(
        "file",
        nargs="?",
        default=ENVIRONMENT_FILE_NAMES[0],
        help=f"the file to write (default: {ENVIRONMENT_FILE_NAMES[0]})",
    )
    init.add_argument(
        "--set",
        dest="values",
        type=parse_setting,
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="answer a question without asking, e.g. project=my-project or "
        "platform=none (repeatable)",
    )
    init.add_argument(
        "--no-input",
        action="store_true",
        help="ask nothing: use the --set values and the defaults",
    )
    init.add_argument(
        "--force", action="store_true", help="overwrite the file if it exists"
    )

    env = commands.add_parser(
        "env",
        help="check the environment's buckets and schemas, and create the missing ones",
    )
    env_commands = env.add_subparsers(
        dest="env_command", required=True, metavar="ACTION"
    )
    for name, text in (
        ("check", "list the environment's buckets and schemas, and which exist"),
        ("create", "create the missing buckets and schemas, after asking"),
    ):
        action = env_commands.add_parser(name, help=text, description=text)
        action.add_argument(
            "--env",
            metavar="FILE",
            help=f"environment YAML (default: ${ENVIRONMENT_FILE_VARIABLE}, else "
            "the nearest environment.yaml in this folder or a parent)",
        )
        if name == "create":
            action.add_argument(
                "--yes", action="store_true", help="create without asking"
            )

    plan = commands.add_parser(
        "plan",
        help="print the tasks in the order they run",
        formatter_class=_LineBreakHelpFormatter,
    )
    _add_pipeline_arguments(plan)
    plan.add_argument(
        "--format",
        choices=PLAN_FORMATS,
        default="text",
        metavar="FORMAT",
        help="how to print the plan:\n"
        "  text     the tasks in run order, numbered (default)\n"
        "  json     the plan as data\n"
        "  tree     the movements, phrases and tasks as a tree\n"
        "  mermaid  a graph for Mermaid (GitHub, VS Code)\n"
        "  dot      a graph for Graphviz (dot -Tsvg)",
    )
    plan.add_argument(
        "--json",
        dest="format",
        action="store_const",
        const="json",
        help="same as --format json",
    )

    validate = commands.add_parser(
        "validate",
        help=(
            "check that the pipeline loads and is valid, and which tasks "
            "run only on Airflow"
        ),
    )
    _add_pipeline_arguments(validate)

    run = commands.add_parser("run", help="run the pipeline in this process")
    _add_pipeline_arguments(run)
    run.add_argument(
        "--logical-date",
        type=parse_datetime,
        metavar="DATE",
        help="the date the run is for, ISO format (default: now, UTC)",
    )
    run.add_argument(
        "--data-interval-start",
        type=parse_datetime,
        metavar="DATE",
        help="start of the data interval (default: the logical date)",
    )
    run.add_argument(
        "--data-interval-end",
        type=parse_datetime,
        metavar="DATE",
        help="end of the data interval (default: the logical date)",
    )
    run.add_argument(
        "--param",
        type=parse_param,
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="a run parameter, available as {{ params.KEY }} (repeatable)",
    )
    run.add_argument("--run-id", help="identifies the run (default: local__<start>)")
    run.add_argument(
        "--summary",
        metavar="FILE",
        help="where to write the JSON run summary (default: "
        "runs/<pipeline>/<run id>.json in the local home, .debussy/local or "
        f"${LOCAL_HOME_VARIABLE})",
    )
    run.add_argument(
        "--only",
        action="append",
        default=[],
        metavar="TASK",
        help="run only this task: a task id or a pattern such as '*.LoadMotif.*'"
        " (repeatable)",
    )
    run.add_argument(
        "--from",
        dest="from_tasks",
        action="append",
        default=[],
        metavar="TASK",
        help="run this task and every task after it (repeatable)",
    )
    run.add_argument(
        "--resume",
        metavar="SUMMARY",
        help="continue an earlier run from its JSON summary: same dates, run"
        " start, run id and params, earlier results kept. Without --only or"
        " --from, runs the tasks that did not succeed. The summary is updated"
        " in place unless --summary is given",
    )
    run.add_argument(
        "--retry-delay",
        type=float,
        default=0.0,
        metavar="SECONDS",
        help="wait between the attempts of a failed task (default: 0)",
    )
    run.add_argument(
        "--storage-root",
        metavar="DIR",
        help="run with no cloud storage: read and write the buckets as folders "
        "under DIR, <scheme>://<bucket>/<path> as DIR/<bucket>/<path> "
        f"(sets {provider.local().STORAGE_ROOT_VARIABLE})",
    )
    run.add_argument(
        "--warehouse",
        metavar="FILE",
        help="run the warehouse actions on this DuckDB file instead of the "
        f"environment's warehouse (sets {provider.local().WAREHOUSE_VARIABLE}; needs "
        "debussy[nocloud])",
    )
    run.add_argument(
        "--local",
        action="store_true",
        help="run with no cloud in the local home (.debussy/local, or "
        f"${LOCAL_HOME_VARIABLE}): --storage-root <home>/data/storage and "
        "--warehouse <home>/data/warehouse.duckdb, unless given",
    )
    run.add_argument(
        "-q", "--quiet", action="store_true", help="log only warnings and errors"
    )
    migrate.add_parser(commands)
    return parser


COMMANDS = {
    "validate": cmd_validate,
    "plan": cmd_plan,
    "run": cmd_run,
    "init": cmd_init,
    "env": cmd_env,
    "migrate": migrate.cmd_migrate,
}


def _show_warning(show):
    """Print Debussy's deprecation warnings as one ``debussy: warning:`` line.

    Other warnings print as Python does.
    """

    def show_warning(message, category, filename, lineno, file=None, line=None):
        if issubclass(category, DebussyDeprecationWarning):
            print(f"debussy: warning: {message}", file=sys.stderr)
        else:
            show(message, category, filename, lineno, file, line)

    return show_warning


def main(argv: Sequence[str] | None = None, out=None) -> int:
    out = out or sys.stdout
    parser = make_parser()
    args = parser.parse_args(argv)
    if args.command is None:  # plain `debussy`: the commands
        parser.print_help(out)
        return EXIT_OK
    root = (
        getattr(args, "root", None)
        or os.environ.get("DEBUSSY__DAGS_FOLDER")
        or os.getcwd()
    )
    os.environ["DEBUSSY__DAGS_FOLDER"] = str(Path(root).resolve())
    try:
        with warnings.catch_warnings():
            # Python hides DeprecationWarnings raised by library code.
            warnings.simplefilter("default", DebussyDeprecationWarning)
            warnings.showwarning = _show_warning(warnings.showwarning)
            return COMMANDS[args.command](args, out)
    except (CliError, FileNotFoundError, ValueError, ImportError) as error:
        print(f"debussy: error: {error}", file=sys.stderr)
        return EXIT_USAGE


def entry_point() -> None:  # pragma: no cover - console script
    sys.exit(main())


__all__ = [
    "EXIT_FAILED",
    "EXIT_OK",
    "EXIT_USAGE",
    "CliError",
    "build_plan",
    "build_plans",
    "cmd_env",
    "cmd_init",
    "environment_file_given",
    "find_environment_file",
    "main",
    "make_parser",
    "render_plan",
]
