from datetime import datetime, timezone

import pandas as pd
import pytest

from phoglobushelpers.compatibility_objects.Files import FileTableDataFrameAccessor  # registers accessors


def _sample_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "type": ["file", "file", "dir", "file"],
            "parent_path": ["/a", "/a", "/a", "/b"],
            "name": ["alpha.log", "beta.out", "run", "gamma.log"],
            "last_modified": [
                "2026-12-05 12:00:00+00:00",
                "2026-12-07 01:00:00+00:00",
                "2026-11-01 00:00:00+00:00",
                "2026-12-06 18:30:00+00:00",
            ],
            "size": [10, 20, 0, 30],
        }
    )


def test_last_modified_newer_than_date_string():
    df = _sample_df()
    out = df.FileTable.last_modified(newer_than="2026-12-06")
    assert list(out["name"]) == ["beta.out", "gamma.log"]


def test_filter_combines_name_and_mtime():
    df = _sample_df()
    out = df.FileTable.filter(name_matches=["*.log"], newer_than="2026-12-06")
    assert list(out["name"]) == ["gamma.log"]


def test_name_excludes_and_files_only():
    df = _sample_df()
    out = df.FileTable.filter(name_excludes=["beta"], types="file")
    assert list(out["name"]) == ["alpha.log", "gamma.log"]
    assert list(df.FileTable.files()["name"]) == ["alpha.log", "beta.out", "gamma.log"]
    assert list(df.FileTable.dirs()["name"]) == ["run"]


def test_most_recent_per_parent_and_legacy_alias():
    df = _sample_df()
    out = df.FileTable.most_recent(n=1, group_by="parent_path")
    assert set(out["name"]) == {"beta.out", "gamma.log"}
    legacy = df.filelist.filter(name_matches=["*.log"])
    assert list(legacy["name"]) == ["alpha.log", "gamma.log"]


def test_last_modified_requires_bound():
    df = _sample_df()
    with pytest.raises(ValueError):
        df.FileTable.last_modified()


def test_inclusive_bounds_and_datetime_input():
    df = _sample_df()
    cutoff = datetime(2026, 12, 6, 18, 30, tzinfo=timezone.utc)
    exclusive = df.FileTable.last_modified(newer_than=cutoff)
    inclusive = df.FileTable.last_modified(newer_than=cutoff, inclusive=True)
    assert list(exclusive["name"]) == ["beta.out"]
    assert list(inclusive["name"]) == ["beta.out", "gamma.log"]


def _session_file_df() -> pd.DataFrame:
    root = "/scratch/kdiba_root/kdiba99/halechr/Data/KDIBA/vvp01/two/2006-4-10_12-58-3"
    return pd.DataFrame(
        {
            "type": ["file", "file", "file", "file", "file", "file"],
            "parent_path": [
                root,
                f"{root}/output",
                f"{root}/output",
                f"{root}/output",
                f"{root}/output",
                f"{root}/other",
            ],
            "name": [
                "loadedSessPickle_withNormalComputedReplays-qclu_[1, 2, 4, 6, 7, 8, 9]-frateThresh_2.0.pkl",
                "global_computation_results_withNormalComputedReplays.pkl",
                "pipeline_results.h5",
                "2026-11-10_0535PM_withNormalComputedReplays-tbin_25ms_standalone_epoch_score_shuffle_data_only_512.pkl",
                "recomputed_inst_fr_comps_0.001.pkl",
                "pipeline_results.h5",
            ],
            "last_modified": ["2026-12-07"] * 6,
            "size": [1, 2, 3, 4, 5, 6],
        }
    )


def test_glob_matches_session_relative_path_patterns():
    df = _session_file_df()
    out = df.FileTable.filter(
        glob_matches=[
            "loadedSessPickle*.pkl",
            "output/global_computation_results*.pkl",
            "output/pipeline*.h5",
            "output/pipeline_results*.h5",
            "output/*standalone_epoch_score_shuffle_data_only*.pkl",
        ]
    )
    assert list(out["name"]) == [
        "loadedSessPickle_withNormalComputedReplays-qclu_[1, 2, 4, 6, 7, 8, 9]-frateThresh_2.0.pkl",
        "global_computation_results_withNormalComputedReplays.pkl",
        "pipeline_results.h5",
        "2026-11-10_0535PM_withNormalComputedReplays-tbin_25ms_standalone_epoch_score_shuffle_data_only_512.pkl",
    ]
    # ``other/pipeline_results.h5`` must not match ``output/pipeline*.h5``
    assert "other" not in "".join(out["parent_path"].astype(str))
