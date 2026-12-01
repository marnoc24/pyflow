import argparse
import asyncio
import hashlib
import importlib.util
import logging
import sys
from pathlib import Path

from pyflow import TaskExecutionError, Workflow, async_run, execution_layers


logger = logging.getLogger(__name__)


def _positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if number < 1:
        raise argparse.ArgumentTypeError("must be greater than or equal to 1")
    return number


def _load_workflow(path: Path) -> Workflow:
    if not path.is_file():
        raise FileNotFoundError(f"workflow file not found: {path}")

    module_name = (
        "_pyflow_workflow_"
        + hashlib.sha256(str(path.resolve()).encode()).hexdigest()[:16]
    )
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load workflow module: {path}")

    module = importlib.util.module_from_spec(spec)
    module_dir = str(path.resolve().parent)
    if module_dir not in sys.path:
        sys.path.insert(0, module_dir)
    sys.modules[module_name] = module
    try:
        spec.loader.exec_module(module)
    except Exception:
        del sys.modules[module_name]
        raise

    build_workflow = getattr(module, "build_workflow", None)
    if not callable(build_workflow):
        raise AttributeError("module must define a callable build_workflow()")

    workflow = build_workflow()
    if not isinstance(workflow, Workflow):
        raise TypeError("build_workflow() must return a Workflow")
    workflow.validate()
    return workflow


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pyflow",
        description="Validate, plan, and run PyFlow workflow definitions.",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    for command in ("validate", "plan", "run"):
        subparser = commands.add_parser(command)
        subparser.add_argument(
            "workflow",
            type=Path,
            help="Python file defining build_workflow()",
        )
        subparser.add_argument(
            "--verbose",
            action="store_true",
            help="log diagnostic details",
        )
        if command == "run":
            subparser.add_argument(
                "--max-concurrency",
                type=_positive_int,
                default=4,
                help="maximum number of concurrent tasks (default: 4)",
            )

    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.ERROR,
        format="%(levelname)s: %(message)s",
        force=True,
    )
    logger.debug("Loading workflow from %s", args.workflow)

    try:
        workflow = _load_workflow(args.workflow)
    except Exception as exc:
        logger.debug("Workflow could not be loaded or validated", exc_info=True)
        print(f"Invalid workflow: {exc}", file=sys.stderr)
        return 2

    if args.command == "validate":
        print(f"Workflow is valid ({len(workflow.tasks)} tasks).")
        return 0

    if args.command == "plan":
        print("Execution plan:")
        for index, layer in enumerate(execution_layers(workflow), start=1):
            print(f"Layer {index}: {', '.join(layer)}")
        return 0

    logger.debug("Running workflow with max concurrency %d", args.max_concurrency)
    try:
        result = asyncio.run(
            async_run(workflow, max_concurrency=args.max_concurrency)
        )
    except TaskExecutionError as exc:
        logger.debug("Workflow execution failed", exc_info=True)
        if exc.result is not None:
            print(exc.result.report())
        print(
            f"Workflow failed: task '{exc.task_name}': {exc.original_error}",
            file=sys.stderr,
        )
        return 1
    except Exception as exc:
        logger.debug("Workflow execution failed unexpectedly", exc_info=True)
        print(f"Workflow execution failed: {exc}", file=sys.stderr)
        return 1

    print(result.report())
    print("Workflow succeeded.")
    return 0
