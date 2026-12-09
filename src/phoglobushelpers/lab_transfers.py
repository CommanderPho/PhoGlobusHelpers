"""High-level Great Lakes transfer workflows for headless / scripted use.

Mirrors the notebook tags ``run-copy-logs`` and ``run-copy-collected-outputs``
(after ``run-main`` bookmark setup), defaulting to Scratch → Apogee.
"""

from __future__ import annotations

from pathlib import Path
from typing import Optional, Union

import pandas as pd

from phoglobushelpers.PhoGlobusHelper import GlobusConnector, TransferRequest
from phoglobushelpers.lab_bookmarks import (
    DestName,
    RemoteName,
    dest_label,
    get_dest_profile,
    get_remote_profile,
)

PathLike = Union[str, Path]


def _ensure_connector(
    connect_man: Optional[GlobusConnector],
    *,
    interactive: bool,
) -> GlobusConnector:
    if connect_man is not None:
        return connect_man
    return GlobusConnector.login_and_get_transfer_client(interactive=interactive)


def _print_task_ids(path_df: pd.DataFrame) -> None:
    task_ids = list(path_df.attrs.get("globus_task_ids") or [])
    if not task_ids:
        print("No Globus task ids (dry-run or empty transfer).")
        return
    print("Submitted Globus task id(s):")
    for task_id in task_ids:
        print(f"  {task_id}")
    ids_arg = " ".join(str(task_id) for task_id in task_ids)
    print(f"Check status with: uv run python scripts/globus_task_status.py {ids_arg}")


def copy_gen_scripts_logs(
    connect_man: Optional[GlobusConnector] = None,
    *,
    source: RemoteName = "scratch",
    dest: DestName = "apogee",
    max_num_day_ago: int = 0,
    n_most_recent_files: int = 9,
    synchronous_wait: bool = False,
    dry_run: bool = False,
    interactive: bool = False,
) -> pd.DataFrame:
    """List recent gen_scripts logs on ``source`` and copy them to ``dest``.

    Returns the transfer path DataFrame; ``path_df.attrs['globus_task_ids']``
    holds submitted task ids when not dry-running.
    """
    connect_man = _ensure_connector(connect_man, interactive=interactive)
    remote = get_remote_profile(source)
    destination = get_dest_profile(dest)
    label = f"GL->{dest_label(dest)} gen_scripts log Files"

    _all_log_file_df, most_recent_only_log_file_df = connect_man.get_greatlakes_gen_scripts_log_files(
        max_num_day_ago=max_num_day_ago,
        n_most_recent_files=n_most_recent_files,
        active_remote_gen_scripts_bookmark=remote.gen_scripts,
    )
    if most_recent_only_log_file_df is None or len(most_recent_only_log_file_df) == 0:
        print("No gen_scripts log files matched; nothing to transfer.")
        empty = most_recent_only_log_file_df.copy() if most_recent_only_log_file_df is not None else pd.DataFrame()
        empty.attrs["globus_task_ids"] = []
        return empty

    transfer = TransferRequest(
        source_endpoint=remote.gen_scripts,
        dest_endpoint=destination.gen_scripts,
        transfer_label=label,
    )
    path_df = connect_man.perform_copy_files(
        active_file_df=most_recent_only_log_file_df,
        transfer=transfer,
        synchronous_wait=synchronous_wait,
        dry_run=dry_run,
    )
    print(f"Prepared {len(path_df)} gen_scripts log file(s) ({source} -> {dest}).")
    if not dry_run:
        _print_task_ids(path_df)
    return path_df


def copy_collected_outputs(
    connect_man: Optional[GlobusConnector] = None,
    *,
    source: RemoteName = "scratch",
    dest: DestName = "apogee",
    max_num_day_ago: int = 0,
    filter: str = "name:~*.csv,~*.png",
    export_csv_path: Optional[PathLike] = None,
    synchronous_wait: bool = False,
    dry_run: bool = False,
    interactive: bool = False,
) -> pd.DataFrame:
    """List collected_outputs files on ``source`` and copy them to ``dest``.

    Optionally writes the discovered file list to ``export_csv_path``.
    Returns the transfer path DataFrame; task ids are in
    ``path_df.attrs['globus_task_ids']``.
    """
    connect_man = _ensure_connector(connect_man, interactive=interactive)
    remote = get_remote_profile(source)
    destination = get_dest_profile(dest)
    label = f"GL->{dest_label(dest)} Collected Outputs Files"

    all_file_df = connect_man.get_greatlakes_collected_outputs_files(
        max_num_day_ago=max_num_day_ago,
        filter=filter,
        active_remote_collected_outputs_bookmark=remote.collected_outputs,
    )
    if all_file_df is None or len(all_file_df) == 0:
        print("No collected_outputs files matched; nothing to transfer.")
        empty = all_file_df.copy() if all_file_df is not None else pd.DataFrame()
        empty.attrs["globus_task_ids"] = []
        return empty

    if export_csv_path is not None:
        csv_path = Path(export_csv_path)
        csv_path.parent.mkdir(parents=True, exist_ok=True)
        all_file_df.to_csv(csv_path)
        print(f"Wrote file list CSV: {csv_path}")

    transfer = TransferRequest(
        source_endpoint=remote.collected_outputs,
        dest_endpoint=destination.collected_outputs,
        transfer_label=label,
    )
    path_df = connect_man.perform_copy_files(
        active_file_df=all_file_df,
        transfer=transfer,
        synchronous_wait=synchronous_wait,
        dry_run=dry_run,
    )
    print(f"Prepared {len(path_df)} collected_outputs file(s) ({source} -> {dest}).")
    if not dry_run:
        _print_task_ids(path_df)
    return path_df
