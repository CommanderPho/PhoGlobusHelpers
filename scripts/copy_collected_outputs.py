#!/usr/bin/env python3
"""Submit a Great Lakes collected_outputs transfer and exit.

Defaults: Scratch -> Apogee, filter ``name:~*.csv,~*.png``, submit asynchronously.

Examples:
    uv run python scripts/copy_collected_outputs.py
    uv run python scripts/copy_collected_outputs.py --filter "name:~*.csv,~*.h5,~*.png"
    uv run python scripts/copy_collected_outputs.py --export-csv EXTERNAL/outputs/files.csv
    uv run python scripts/copy_collected_outputs.py --login
"""

from __future__ import annotations

import argparse
import sys
from typing import List, Optional

from phoglobushelpers.lab_transfers import copy_collected_outputs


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
        "--filter",
        default="name:~*.csv,~*.png",
        help='Globus ls filter string (default: "name:~*.csv,~*.png")',
    )
    parser.add_argument(
        "--export-csv",
        default=None,
        help="Optional path to write the discovered file list as CSV",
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
        path_df = copy_collected_outputs(
            source=args.source,
            dest=args.dest,
            max_num_day_ago=args.max_num_day_ago,
            filter=args.filter,
            export_csv_path=args.export_csv,
            synchronous_wait=args.wait,
            dry_run=args.dry_run,
            interactive=args.login,
        )
    except RuntimeError as err:
        print(f"ERROR: {err}", file=sys.stderr)
        return 1
    if args.dry_run and len(path_df):
        cols = [c for c in ("source_path", "dest_path", "name") if c in path_df.columns]
        print(path_df[cols].to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
