#!/usr/bin/env python3
"""Submit a Great Lakes gen_scripts log-file transfer and exit.

Defaults: Scratch -> Apogee, submit asynchronously (print task ids).

Examples:
    uv run python scripts/copy_gen_scripts_logs.py
    uv run python scripts/copy_gen_scripts_logs.py --source turbo --dest lab --wait
    uv run python scripts/copy_gen_scripts_logs.py --login
    uv run python scripts/copy_gen_scripts_logs.py --dry-run
"""

from __future__ import annotations

import argparse
import sys
from typing import List, Optional

from phoglobushelpers.lab_transfers import copy_gen_scripts_logs


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        choices=("scratch", "turbo"),
        default="scratch",
        help="Great Lakes remote profile (default: scratch)",
    )
    parser.add_argument(
        "--dest",
        choices=("apogee", "lab", "rmbp"),
        default="apogee",
        help="Destination profile (default: apogee)",
    )
    parser.add_argument(
        "--max-num-day-ago",
        type=int,
        default=0,
        help="Only include files modified within this many days (default: 0 = today)",
    )
    parser.add_argument(
        "--n-most-recent",
        type=int,
        default=9,
        help="Keep N most recent log files per session folder (default: 9)",
    )
    parser.add_argument(
        "--wait",
        action="store_true",
        help="Wait for transfer completion (and apply local mtimes if dest is local)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="List/build paths only; do not submit a Globus transfer",
    )
    parser.add_argument(
        "--login",
        action="store_true",
        help="Allow interactive browser/auth-code login (needed once to cache tokens)",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        path_df = copy_gen_scripts_logs(
            source=args.source,
            dest=args.dest,
            max_num_day_ago=args.max_num_day_ago,
            n_most_recent_files=args.n_most_recent,
            synchronous_wait=args.wait,
            dry_run=args.dry_run,
            interactive=args.login,
        )
    except RuntimeError as err:
        print(f"ERROR: {err}", file=sys.stderr)
        return 1
    if args.dry_run and len(path_df):
        print(path_df[["source_path", "dest_path"]].to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
