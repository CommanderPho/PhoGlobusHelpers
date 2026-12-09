"""High-level Great Lakes transfer workflows for headless / scripted use.

Mirrors the notebook tags ``run-copy-logs`` and ``run-copy-collected-outputs``
(after ``run-main`` bookmark setup), defaulting to Scratch → Apogee.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple, Union

import pandas as pd

from phoglobushelpers.PhoGlobusHelper import GlobusConnector, TransferRequest
from phoglobushelpers.compatibility_objects.Bookmarks import Bookmark
from phoglobushelpers.lab_bookmarks import (
    DestName,
    DestProfile,
    RemoteName,
    RemoteProfile,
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
    """Print submitted task ids. Async status command comes from batch_transfer_files."""
    task_ids = list(path_df.attrs.get("globus_task_ids") or [])
    if not task_ids:
        print("No Globus task ids (dry-run or empty transfer).")
        return
    print("Submitted Globus task id(s):")
    for task_id in task_ids:
        print(f"  {task_id}")


def _normalize_posix(path: PathLike) -> str:
    return Path(path).as_posix()


def paths_to_active_file_df(paths: Sequence[PathLike]) -> pd.DataFrame:
    """Build a Globus-compatible listing DataFrame from local/absolute paths."""
    rows: List[Dict[str, object]] = []
    for raw in paths:
        p = Path(raw)
        parent = _normalize_posix(p.parent)
        name = p.name
        if not name:
            print(f"WARN: skipping empty path name for {raw!r}")
            continue
        last_modified = None
        if p.exists() and p.is_file():
            last_modified = datetime.fromtimestamp(p.stat().st_mtime, tz=timezone.utc)
        rows.append(
            {
                "type": "file",
                "parent_path": parent if parent.endswith("/") else f"{parent}/",
                "name": name,
                "last_modified": last_modified,
                "size": (p.stat().st_size if p.exists() and p.is_file() else None),
            }
        )
    ## END for raw in paths...
    if not rows:
        return pd.DataFrame(columns=["type", "parent_path", "name", "last_modified", "size"])
    return pd.DataFrame(rows)


def active_file_df_from_csv(csv_path: PathLike) -> pd.DataFrame:
    """Load a file-list CSV; requires ``parent_path`` + ``name`` (or ``source_path``)."""
    df = pd.read_csv(csv_path)
    if {"parent_path", "name"}.issubset(df.columns):
        return df
    if "source_path" in df.columns:
        paths = [Path(str(v)) for v in df["source_path"].tolist()]
        return paths_to_active_file_df(paths)
    raise ValueError(f"CSV {csv_path} must have columns parent_path+name or source_path; got {list(df.columns)}")


def _full_source_path(row) -> str:
    parent = str(row.parent_path)
    if not parent.endswith("/"):
        parent = f"{parent}/"
    return f"{parent}{row.name}"


def _path_under_root(full_path: str, root: str) -> bool:
    root_n = root if root.endswith("/") else f"{root}/"
    path_n = full_path if full_path.startswith("/") else f"/{full_path}"
    # Also accept without forcing leading slash mismatch:
    return full_path.startswith(root_n) or full_path.startswith(root.rstrip("/")) or path_n.startswith(root_n)


def _bookmark_pairs_for_profiles(remote: RemoteProfile, destination: DestProfile) -> List[Tuple[str, Bookmark, Bookmark]]:
    """Return (kind, source_bookmark, dest_bookmark) pairs that exist on both profiles."""
    pairs: List[Tuple[str, Bookmark, Bookmark]] = []
    pairs.append(("collected_outputs", remote.collected_outputs, destination.collected_outputs))
    if destination.data is not None:
        pairs.append(("data", remote.data, destination.data))
    pairs.append(("gen_scripts", remote.gen_scripts, destination.gen_scripts))
    if remote.collected_figures is not None and destination.collected_figures is not None:
        pairs.append(("collected_figures", remote.collected_figures, destination.collected_figures))
    return pairs


def _group_file_df_by_bookmark(active_file_df: pd.DataFrame, remote: RemoteProfile, destination: DestProfile) -> Dict[str, Tuple[Bookmark, Bookmark, pd.DataFrame]]:
    """Assign each row to the longest matching source bookmark root."""
    pairs = _bookmark_pairs_for_profiles(remote, destination)
    # Prefer longer roots first so collected_outputs wins over data when nested.
    pairs_sorted = sorted(pairs, key=lambda t: len(t[1].path.rstrip("/")), reverse=True)
    grouped: Dict[str, List[int]] = {kind: [] for kind, _, _ in pairs_sorted}
    unmatched: List[str] = []
    for idx, row in active_file_df.iterrows():
        full = _full_source_path(row)
        matched_kind = None
        for kind, src_bm, _dest_bm in pairs_sorted:
            if _path_under_root(full, src_bm.path):
                matched_kind = kind
                break
        ## END for kind, src_bm, _dest_bm in pairs_sorted...
        if matched_kind is None:
            unmatched.append(full)
        else:
            grouped[matched_kind].append(idx)
    ## END for idx, row in active_file_df.iterrows()...
    if unmatched:
        print(f"WARN: {len(unmatched)} path(s) matched no bookmark root; skipping:")
        for p in unmatched[:20]:
            print(f"  {p}")
        if len(unmatched) > 20:
            print(f"  ... and {len(unmatched) - 20} more")
    out: Dict[str, Tuple[Bookmark, Bookmark, pd.DataFrame]] = {}
    pair_lookup = {kind: (src, dest) for kind, src, dest in pairs}
    for kind, idxs in grouped.items():
        if not idxs:
            continue
        src_bm, dest_bm = pair_lookup[kind]
        out[kind] = (src_bm, dest_bm, active_file_df.loc[idxs].copy())
    ## END for kind, idxs in grouped.items()...
    return out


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


def copy_file_list(
    paths: Optional[Sequence[PathLike]] = None,
    *,
    active_file_df: Optional[pd.DataFrame] = None,
    from_csv: Optional[PathLike] = None,
    connect_man: Optional[GlobusConnector] = None,
    source: RemoteName = "scratch",
    dest: DestName = "apogee",
    synchronous_wait: bool = False,
    dry_run: bool = False,
    interactive: bool = False,
    transfer_label_prefix: Optional[str] = None,
) -> pd.DataFrame:
    """Transfer an explicit file list Scratch/Turbo → dest, grouped by bookmark root.

    Provide exactly one of ``paths``, ``active_file_df``, or ``from_csv``.
    Paths under ``collected_outputs`` and ``data`` (and gen_scripts / figures when
    present) are submitted as separate Globus tasks. Returns a concatenated path
    DataFrame; ``path_df.attrs['globus_task_ids']`` holds all task ids.
    """
    provided = sum(x is not None for x in (paths, active_file_df, from_csv))
    if provided != 1:
        raise ValueError("Provide exactly one of paths=, active_file_df=, or from_csv=")
    if from_csv is not None:
        active_file_df = active_file_df_from_csv(from_csv)
    elif paths is not None:
        active_file_df = paths_to_active_file_df(list(paths))
    assert active_file_df is not None
    if len(active_file_df) == 0:
        print("No files in list; nothing to transfer.")
        empty = active_file_df.copy()
        empty.attrs["globus_task_ids"] = []
        return empty

    connect_man = _ensure_connector(connect_man, interactive=interactive)
    remote = get_remote_profile(source)
    destination = get_dest_profile(dest)
    label_prefix = transfer_label_prefix or f"GL->{dest_label(dest)} file list"
    grouped = _group_file_df_by_bookmark(active_file_df, remote, destination)
    if not grouped:
        print("No files matched known bookmark roots; nothing to transfer.")
        empty = active_file_df.iloc[0:0].copy()
        empty.attrs["globus_task_ids"] = []
        return empty

    path_dfs: List[pd.DataFrame] = []
    all_task_ids: List[str] = []
    for kind, (src_bm, dest_bm, kind_df) in grouped.items():
        label = f"{label_prefix} ({kind})"
        transfer = TransferRequest(
            source_endpoint=src_bm,
            dest_endpoint=dest_bm,
            transfer_label=label,
        )
        path_df = connect_man.perform_copy_files(
            active_file_df=kind_df,
            transfer=transfer,
            synchronous_wait=synchronous_wait,
            dry_run=dry_run,
        )
        path_df = path_df.copy()
        path_df["bookmark_kind"] = kind
        path_dfs.append(path_df)
        all_task_ids.extend(list(path_df.attrs.get("globus_task_ids") or []))
        print(f"Prepared {len(path_df)} file(s) for kind={kind!r} ({source} -> {dest}).")
    ## END for kind, (src_bm, dest_bm, kind_df) in grouped.items()...
    combined = pd.concat(path_dfs, ignore_index=True) if path_dfs else active_file_df.iloc[0:0].copy()
    combined.attrs["globus_task_ids"] = all_task_ids
    if not dry_run:
        _print_task_ids(combined)
    return combined

