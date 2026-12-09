from copy import deepcopy
from datetime import datetime, date, timezone
from typing import List, Dict, Optional, Any, Union
from attrs import define, field, Factory
from enum import Enum
import fnmatch
import warnings
import pandas as pd


DateLike = Union[str, datetime, date]


def _coerce_utc_timestamp(value: Optional[DateLike]) -> Optional[pd.Timestamp]:
    """Normalize date/datetime/ISO string to a UTC ``pd.Timestamp``.

    Naive datetimes and date-only values are treated as UTC midnight / UTC.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime(value.year, value.month, value.day)
    elif isinstance(value, str):
        text = value.strip().replace('Z', '+00:00')
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            parsed = datetime.combine(date.fromisoformat(text), datetime.min.time())
    else:
        ts = pd.to_datetime(value, utc=True)
        if pd.isna(ts):
            return None
        return pd.Timestamp(ts)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    else:
        parsed = parsed.astimezone(timezone.utc)
    return pd.Timestamp(parsed)


""" 

# Initialize the FileList object
file_list = FileList(
	DATA_TYPE=response_dict['DATA_TYPE'],
	DATA=[File(
		group=item['group'],
        last_modified=item['last_modified'],
        link_group=item['link_group'], link_last_modified=item['link_last_modified'], link_size=item['link_size'], link_target=item['link_target'], link_user=item['link_user'],
		name=item['name'],
		permissions=item['permissions'],
        size=item['size'],
		type=FilesystemDataType(item['type']),
        user=item['user']
	) for item in response_dict['DATA']],
    absolute_path=response_dict['absolute_path'],
    endpoint=response_dict['endpoint'],
    length=response_dict['length'],
    path=response_dict['path'],
    rename_supported=response_dict['rename_supported'],
    symlink_supported=response_dict['symlink_supported'],
    total=response_dict['total'],
)
file_list

"""
class FilesystemDataType(Enum):
	"""Docstring for FilesystemDataType."""
	DIRECTORY = "dir"
	FILE = "file"
	
	
@define(slots=False)
class File:
    """ 
    {
      "DATA_TYPE": "file",
      "group": "umms-kdiba-turbo",
      "last_modified": "2023-04-17 23:40:01+00:00",
      "link_group": null,
      "link_last_modified": null,
      "link_size": null,
      "link_target": null,
      "link_user": null,
      "name": "KDIBA",
      "permissions": "2770",
      "size": 106,
      "type": "dir",
      "user": "halechr"
    },
    """
    # DATA_TYPE: str # ignores DATA_TYPE
    group: str
    last_modified: str
    link_group: Optional[str]
    link_last_modified: Optional[str]
    link_size: Optional[str]
    link_target: Optional[str]
    link_user: Optional[str]
    name: str
    permissions: str
    size: int
    type: FilesystemDataType
    user: str
    parent_path: str

@define(slots=False)
class FileList:
    """ 
    {
		...,
		{
		"DATA_TYPE": "file",
		"group": "umms-kdiba-turbo",
		"last_modified": "2023-05-20 04:37:33+00:00",
		"link_group": null,
		"link_last_modified": null,
		"link_size": null,
		"link_target": null,
		"link_user": null,
		"name": "new_global_batch_result.pkl",
		"permissions": "0770",
		"size": 6656,
		"type": "file",
		"user": "halechr"
		}
	],
	"DATA_TYPE": "file_list",
	"absolute_path": "/umms-kdiba/Data/",
	"endpoint": "8c185a84-5c61-4bbc-b12b-11430e20010f",
	"length": 19,
	"path": "/umms-kdiba/Data/",
	"rename_supported": true,
	"symlink_supported": false,
	"total": 19
	})

    
    """
    DATA: List[File]
    DATA_TYPE: str
    absolute_path: str
    endpoint: str
    length: int
    path: str
    rename_supported: bool
    symlink_supported: bool
    total: int
    

    def to_dataframe(self, enable_permissions_columns: bool = False, enable_all_columns: bool = False) -> pd.DataFrame:
        """ 
        Default Columns: ['type', 'parent_path', 'name', 'last_modified', 'size']
        Permissions Columns: ['permissions', 'user', 'group']
        Link Columns: ['link_group', 'link_last_modified', 'link_size', 'link_target', 'link_user'], usually empty
        All Columns: ['group', 'last_modified', 'link_group', 'link_last_modified', 'link_size', 'link_target', 'link_user', 'name', 'permissions', 'size', 'type', 'user', 'parent_path']
        
        """
        data_dict = {
            "type": [file.type.value for file in self.DATA],
            "parent_path": [file.parent_path for file in self.DATA],
            "name": [file.name for file in self.DATA],
            "last_modified": [file.last_modified for file in self.DATA],
            "size": [file.size for file in self.DATA],
        }

        if enable_permissions_columns or enable_all_columns:
            data_dict["permissions"] = [file.permissions for file in self.DATA]
            data_dict["user"] = [file.user for file in self.DATA]
            data_dict["group"] = [file.group for file in self.DATA]

        if enable_all_columns:
            data_dict["link_group"] = [file.link_group for file in self.DATA]
            data_dict["link_last_modified"] = [file.link_last_modified for file in self.DATA]
            data_dict["link_size"] = [file.link_size for file in self.DATA]
            data_dict["link_target"] = [file.link_target for file in self.DATA]
            data_dict["link_user"] = [file.link_user for file in self.DATA]

        df = pd.DataFrame(data_dict)
        # Empty list columns otherwise become float64, which breaks .str accessors later.
        if df.empty:
            string_cols = [c for c in ('type', 'parent_path', 'name', 'last_modified',
                                       'permissions', 'user', 'group',
                                       'link_group', 'link_last_modified', 'link_size',
                                       'link_target', 'link_user') if c in df.columns]
            for col in string_cols:
                df[col] = df[col].astype('object')
            if 'size' in df.columns:
                df['size'] = df['size'].astype('Int64')
        return df

    def build_file_paths(self) -> List[str]:
        """Builds a list of file paths by combining the parent_path and name attributes."""
        file_paths = []
        for file in self.DATA:
            # Combine parent_path and name, taking care not to add duplicate slashes
            path = file.parent_path.rstrip('/') + '/' + file.name
            file_paths.append(path)
        return file_paths


class FileTableDataFrameAccessor:
    """Pandas DataFrame accessor for Globus/local file listing tables.

    Registered as both ``.FileTable`` and ``.filelist`` (legacy alias).

    Expected columns (from ``FileList.to_dataframe()``):
        ``type``, ``parent_path``, ``name``, ``last_modified``, ``size``

    Usage:
        df.FileTable.last_modified(newer_than='2026-12-06')
        df.FileTable.filter(name_matches=['*_BatchPhoJonathanReplayFRC_*.png'], newer_than='2026-12-01')
        df.FileTable.filter(glob_matches=['loadedSessPickle*.pkl', 'output/pipeline*.h5'])
        df.FileTable.most_recent(n=3, group_by='parent_path')
        df.filelist.filter(name_matches=['*.png'])  # legacy alias
    """

    def __init__(self, pandas_obj: pd.DataFrame):
        self._validate(pandas_obj)
        self._obj = pandas_obj


    @staticmethod
    def _validate(obj: pd.DataFrame) -> None:
        if "name" not in obj.columns:
            raise AttributeError("FileTable accessor requires a 'name' column")


    def _require_columns(self, *columns: str) -> None:
        missing = [c for c in columns if c not in self._obj.columns]
        if missing:
            raise AttributeError(f"FileTable accessor requires column(s): {missing}")


    def _mtime_series(self) -> pd.Series:
        self._require_columns("last_modified")
        return pd.to_datetime(self._obj["last_modified"], utc=True)


    def _name_glob_mask(self, name_matches: Union[str, List[str]]) -> pd.Series:
        patterns = [name_matches] if isinstance(name_matches, str) else list(name_matches)
        names = self._obj["name"].astype(str)
        mask = pd.Series(False, index=self._obj.index)
        for pattern in patterns:
            mask = mask | names.map(lambda n, p=pattern: fnmatch.fnmatchcase(n, p))
        ## END for pattern in patterns...

        return mask


    @staticmethod
    def _row_matches_path_glob(parent_path: str, name: str, pattern: str) -> bool:
        """Match a basename or relative-path glob against ``parent_path`` + ``name``.

        Patterns without ``/`` match ``name`` only (same as ``name_matches``).
        Patterns with ``/`` (e.g. ``output/pipeline*.h5``) match if the full
        posix path ends with a segment matching the pattern
        (``fnmatch(... , '*/' + pattern)``), so absolute Globus parents work.
        """
        pattern = str(pattern).replace("\\", "/").lstrip("/")
        name = str(name)
        if "/" not in pattern:
            return fnmatch.fnmatchcase(name, pattern)

        parent = str(parent_path).replace("\\", "/").rstrip("/")
        full_path = f"{parent}/{name}" if parent else name
        if fnmatch.fnmatchcase(full_path, pattern):
            return True
        if fnmatch.fnmatchcase(full_path, f"*/{pattern}"):
            return True
        # Also allow matching the trailing relative path with the same depth as the pattern.
        pattern_parts = pattern.split("/")
        full_parts = full_path.split("/")
        if len(full_parts) >= len(pattern_parts):
            rel = "/".join(full_parts[-len(pattern_parts):])
            if fnmatch.fnmatchcase(rel, pattern):
                return True
        return False


    def _path_glob_mask(self, glob_matches: Union[str, List[str]]) -> pd.Series:
        """OR-mask for relative-path / basename globs (requires ``parent_path`` when patterns include ``/``)."""
        patterns = [glob_matches] if isinstance(glob_matches, str) else list(glob_matches)
        needs_parent = any("/" in str(p).replace("\\", "/") for p in patterns)
        if needs_parent:
            self._require_columns("parent_path")
            parents = self._obj["parent_path"].astype(str)
        else:
            parents = pd.Series([""] * len(self._obj), index=self._obj.index)
        names = self._obj["name"].astype(str)
        mask = pd.Series(False, index=self._obj.index)
        for pattern in patterns:
            mask = mask | pd.Series(
                [self._row_matches_path_glob(pp, nm, pattern) for pp, nm in zip(parents, names)],
                index=self._obj.index,
            )
        ## END for pattern in patterns...

        return mask


    def last_modified(self, *, newer_than: Optional[DateLike] = None, older_than: Optional[DateLike] = None, inclusive: bool = False) -> pd.DataFrame:
        """Filter rows by ``last_modified`` against UTC cutoffs.

        Date-only strings (e.g. ``'2026-12-06'``) are treated as UTC midnight.
        By default bounds are exclusive (``>`` / ``<``); set ``inclusive=True`` for ``>=`` / ``<=``.

        Usage:
            df.FileTable.last_modified(newer_than='2026-12-06')
            df.FileTable.last_modified(newer_than='2026-12-01', older_than='2026-12-07')
        """
        if newer_than is None and older_than is None:
            raise ValueError("last_modified() requires newer_than and/or older_than")

        mtimes = self._mtime_series()
        mask = pd.Series(True, index=self._obj.index)
        lower = _coerce_utc_timestamp(newer_than)
        upper = _coerce_utc_timestamp(older_than)
        if lower is not None:
            mask = mask & (mtimes >= lower if inclusive else mtimes > lower)
        if upper is not None:
            mask = mask & (mtimes <= upper if inclusive else mtimes < upper)
        return self._obj.loc[mask].copy()


    def filter(self, *, glob_matches: Optional[Union[str, List[str]]] = None, name_matches: Optional[Union[str, List[str]]] = None,
               name_contains: Optional[Union[str, List[str]]] = None, name_excludes: Optional[Union[str, List[str]]] = None,
               types: Optional[Union[str, List[str]]] = None, newer_than: Optional[DateLike] = None, older_than: Optional[DateLike] = None,
               inclusive: bool = False, min_size: Optional[int] = None, max_size: Optional[int] = None) -> pd.DataFrame:
        """Combined file-table filter; all provided criteria are AND-ed.

        - ``glob_matches``: basename or relative-path globs (OR). Path patterns like
          ``output/pipeline*.h5`` match against ``parent_path`` + ``name``
          (e.g. ``.../session/output/pipeline_results.h5``).
        - ``name_matches``: basename-only globs via ``fnmatch.fnmatchcase`` (OR across patterns)
        - ``name_contains`` / ``name_excludes``: literal substring checks on ``name`` (OR within each list)
        - ``types``: ``'file'`` / ``'dir'`` (or list); compared to the ``type`` column
        - ``newer_than`` / ``older_than``: UTC ``last_modified`` bounds (see ``last_modified``)
        - ``min_size`` / ``max_size``: inclusive size bounds on the ``size`` column

        Usage:
            df.FileTable.filter(glob_matches=[
                'loadedSessPickle*.pkl',
                'output/global_computation_results*.pkl',
                'output/pipeline*.h5',
                'output/pipeline_results*.h5',
                'output/*standalone_epoch_score_shuffle_data_only*.pkl',
            ])
        """
        mask = pd.Series(True, index=self._obj.index)

        if glob_matches is not None:
            mask = mask & self._path_glob_mask(glob_matches)

        if name_matches is not None:
            mask = mask & self._name_glob_mask(name_matches)

        if name_contains is not None:
            needles = [name_contains] if isinstance(name_contains, str) else list(name_contains)
            names = self._obj["name"].astype(str)
            contain_mask = pd.Series(False, index=self._obj.index)
            for needle in needles:
                contain_mask = contain_mask | names.str.contains(needle, regex=False, na=False)
            ## END for needle in needles...
            mask = mask & contain_mask

        if name_excludes is not None:
            needles = [name_excludes] if isinstance(name_excludes, str) else list(name_excludes)
            names = self._obj["name"].astype(str)
            exclude_mask = pd.Series(False, index=self._obj.index)
            for needle in needles:
                exclude_mask = exclude_mask | names.str.contains(needle, regex=False, na=False)
            ## END for needle in needles...
            mask = mask & ~exclude_mask

        if types is not None:
            self._require_columns("type")
            type_values = [types] if isinstance(types, str) else list(types)
            mask = mask & self._obj["type"].astype(str).isin(type_values)

        if newer_than is not None or older_than is not None:
            mtimes = self._mtime_series()
            lower = _coerce_utc_timestamp(newer_than)
            upper = _coerce_utc_timestamp(older_than)
            if lower is not None:
                mask = mask & (mtimes >= lower if inclusive else mtimes > lower)
            if upper is not None:
                mask = mask & (mtimes <= upper if inclusive else mtimes < upper)

        if min_size is not None or max_size is not None:
            self._require_columns("size")
            sizes = pd.to_numeric(self._obj["size"], errors="coerce")
            if min_size is not None:
                mask = mask & (sizes >= min_size)
            if max_size is not None:
                mask = mask & (sizes <= max_size)

        return self._obj.loc[mask].copy()


    def files(self) -> pd.DataFrame:
        """Keep rows with ``type == 'file'``."""
        self._require_columns("type")
        return self._obj.loc[self._obj["type"].astype(str) == FilesystemDataType.FILE.value].copy()


    def dirs(self) -> pd.DataFrame:
        """Keep rows with ``type == 'dir'``."""
        self._require_columns("type")
        return self._obj.loc[self._obj["type"].astype(str) == FilesystemDataType.DIRECTORY.value].copy()


    def most_recent(self, n: int = 1, group_by: str = "parent_path") -> pd.DataFrame:
        """Keep the ``n`` newest rows per ``group_by`` column (by ``last_modified`` descending).

        Usage:
            df.FileTable.most_recent(n=3)
            df.FileTable.filter(name_matches=['*.log']).FileTable.most_recent(n=1)
        """
        if n <= 0:
            return self._obj.iloc[0:0].copy()
        self._require_columns("last_modified", group_by)
        df = self._obj.copy()
        df["_FileTable_mtime"] = pd.to_datetime(df["last_modified"], utc=True)
        out = (
            df.sort_values("_FileTable_mtime", ascending=False)
            .groupby(group_by, group_keys=False)
            .head(n)
        )
        return (
            out.sort_values(by=[group_by, "_FileTable_mtime"], ascending=[True, False])
            .drop(columns=["_FileTable_mtime"])
            .copy()
        )


    def sort_by_mtime(self, ascending: bool = False) -> pd.DataFrame:
        """Return a copy sorted by UTC ``last_modified``."""
        self._require_columns("last_modified")
        df = self._obj.copy()
        df["_FileTable_mtime"] = pd.to_datetime(df["last_modified"], utc=True)
        return df.sort_values("_FileTable_mtime", ascending=ascending).drop(columns=["_FileTable_mtime"]).copy()


# Register as `.FileTable` (preferred) and `.filelist` (legacy alias used in notebooks).
with warnings.catch_warnings():
    warnings.simplefilter("ignore", UserWarning)
    FileTableDataFrameAccessor = pd.api.extensions.register_dataframe_accessor("FileTable")(FileTableDataFrameAccessor)
    FileListDataFrameAccessor = pd.api.extensions.register_dataframe_accessor("filelist")(FileTableDataFrameAccessor)


def get_only_most_recent_log_files(log_file_df: pd.DataFrame, n_most_recent_files: int = 1) -> pd.DataFrame:
    """Return the n most recent '.err', '.log', and '.out' files per parent_path.

    from phoglobushelpers.compatibility_objects.Files import File, FilesystemDataType, FileList, get_only_most_recent_log_files

    """
    df = deepcopy(log_file_df)
    if df.empty:
        return df.copy()

    df['last_modified'] = pd.to_datetime(df['last_modified'])
    # Coerce in case an empty upstream frame left `name` as float64.
    df['name'] = df['name'].astype(str)

    parts = []
    for suffix in ('.err', '.log', '.out'):
        subset = df[df['name'].str.endswith(suffix)]
        if subset.empty:
            continue
        top_n = (
            subset.sort_values('last_modified', ascending=False)
            .groupby('parent_path', group_keys=False)
            .head(n_most_recent_files)
        )
        parts.append(top_n)

    if not parts:
        return df.iloc[0:0].copy()

    return pd.concat(parts).sort_values(
        by=['parent_path', 'last_modified'], ascending=[True, False]
    )
