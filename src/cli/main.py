"""CLI entry point for the agent orchestrator."""

import argparse
import sys

from src.common.config import Config
from src.common.logging import configure_logging

MAX_TAIL_LINES = 10000


def _validate_tail(value: str) -> int:
    """Validate the --tail argument, enforcing a maximum line limit."""
    try:
        ival = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"Invalid tail value: {value!r} (must be an integer)"
        )
    if ival < 1:
        raise argparse.ArgumentTypeError(
            f"Tail value must be at least 1, got {ival}"
        )
    if ival > MAX_TAIL_LINES:
        raise argparse.ArgumentTypeError(
            f"Tail value {ival} exceeds maximum allowed ({MAX_TAIL_LINES:,}). "
            f"Use a smaller value or paginate the output."
        )
    return ival


def cli():
    parser = argparse.ArgumentParser(description="Agent Orchestrator CLI")
    parser.add_argument("--config", "-c", help="Path to config file")
    parser.add_argument("--verbose", "-v", action="store_true", help="Enable verbose output")

    subparsers = parser.add_subparsers(dest="command", help="Available commands")

    init_parser = subparsers.add_parser("init", help="Initialize a new project")
    init_parser.add_argument("name", help="Project name")

    deploy_parser = subparsers.add_parser("deploy", help="Deploy an agent")
    deploy_parser.add_argument("manifest", help="Path to agent manifest file")

    status_parser = subparsers.add_parser("status", help="Show agent status")
    status_parser.add_argument("--watch", "-w", action="store_true", help="Watch mode")

    logs_parser = subparsers.add_parser("logs", help="View agent logs")
    logs_parser.add_argument("agent_id", help="Agent ID")
    logs_parser.add_argument(
        "--tail", "-t", type=_validate_tail, default=50,
        help=f"Number of lines (max {MAX_TAIL_LINES:,})"
    )

    args = parser.parse_args()

    if args.verbose:
        configure_logging("DEBUG")
    else:
        configure_logging("INFO")

    if args.command == "init":
        print(f"Initializing project: {args.name}")
    elif args.command == "deploy":
        print(f"Deploying agent from manifest: {args.manifest}")
    elif args.command == "status":
        print("Checking agent status...")
    elif args.command == "logs":
        print(f"Fetching logs for agent: {args.agent_id}")
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    cli()
