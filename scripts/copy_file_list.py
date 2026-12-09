#!/usr/bin/env python3
"""Submit an explicit file-list Globus transfer and exit.

Defaults: Scratch -> Apogee, async submit. Paths are grouped by bookmark root
(collected_outputs vs data vs gen_scripts).

Examples:
    uv run python scripts/copy_file_list.py --from-csv EXTERNAL/outputs/files.csv
    uv run python scripts/copy_file_list.py /scratch/.../a.csv /scratch/.../b.png
    uv run python scripts/copy_file_list.py --from-csv files.csv --dry-run
    uv run python scripts/copy_file_list.py --login --dry-run
"""

from __future__ import annotations

import argparse
import sys
from typing import List, Optional

from phoglobushelpers.lab_transfers import copy_file_list


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "paths",
        nargs="*",
        help="Absolute source file paths (omit when using --from-csv)",
    )
    parser.add_argument(
        "--from-csv",
        default=None,
        help="CSV with parent_path+name columns (or source_path)",
    )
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
        "--wait",
        action="store_true",
        help="Wait for transfer completion (manual use; batch jobs should not wait)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build source/dest paths only; do not submit a Globus transfer",
    )
    parser.add_argument(
        "--login",
        action="store_true",
        help="Allow interactive browser/auth-code login (needed once to cache tokens)",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    if bool(args.from_csv) == bool(args.paths):
        print("ERROR: provide either --from-csv or one or more path arguments (not both).", file=sys.stderr)
        return 2
    try:
        if args.from_csv:
            path_df = copy_file_list(
                from_csv=args.from_csv,
                source=args.source,
                dest=args.dest,
                synchronous_wait=args.wait,
                dry_run=args.dry_run,
                interactive=args.login,
            )
        else:
            path_df = copy_file_list(
                paths=args.paths,
                source=args.source,
                dest=args.dest,
                synchronous_wait=args.wait,
                dry_run=args.dry_run,
                interactive=args.login,
            )
    except (RuntimeError, ValueError) as err:
        print(f"ERROR: {err}", file=sys.stderr)
        return 1
    if args.dry_run and len(path_df):
        cols = [c for c in ("source_path", "dest_path", "name", "bookmark_kind") if c in path_df.columns]
        print(path_df[cols].to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
