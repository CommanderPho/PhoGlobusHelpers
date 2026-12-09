"""phoglobushelpers package.

Importing registers the ``.FileTable`` / ``.filelist`` DataFrame accessors.
"""

from phoglobushelpers.compatibility_objects.Files import File, FileList, FileTableDataFrameAccessor, FilesystemDataType, get_only_most_recent_log_files

__all__ = [
    "File",
    "FileList",
    "FileTableDataFrameAccessor",
    "FilesystemDataType",
    "get_only_most_recent_log_files",
]
