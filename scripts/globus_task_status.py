#!/usr/bin/env python3
"""Print status for one or more Globus transfer task ids.

Examples:
    uv run python scripts/globus_task_status.py <task_id>
    uv run python scripts/globus_task_status.py <task_id_1> <task_id_2> --login
"""

from __future__ import annotations

import argparse
import sys
from typing import List, Optional

from phoglobushelpers.PhoGlobusHelper import GlobusConnector


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "task_ids",
        nargs="+",
        help="Globus transfer task id(s) to query",
    )
    parser.add_argument(
        "--login",
        action="store_true",
        help="Allow interactive browser/auth-code login if tokens are missing",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        connect_man = GlobusConnector.login_and_get_transfer_client(interactive=args.login)
    except RuntimeError as err:
        print(f"ERROR: {err}", file=sys.stderr)
        return 1

    exit_code = 0
    for task_id in args.task_ids:
        try:
            status = connect_man.print_task_status(task_id)
            if status.get("status") in {"FAILED", "INACTIVE"}:
                exit_code = 2
        except Exception as err:
            print(f"ERROR querying {task_id}: {err}", file=sys.stderr)
            exit_code = 1
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
