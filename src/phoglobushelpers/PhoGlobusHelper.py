from pathlib import Path
import time
from copy import deepcopy
from collections import deque
from datetime import datetime, date, timedelta, timezone
from typing import Any, List, NoReturn, Optional, Dict, Union, Tuple
from globus_sdk.response import GlobusHTTPResponse
import pandas as pd
import globus_sdk
from globus_sdk import AccessTokenAuthorizer, TransferClient, TransferData, TransferAPIError, UserApp, GlobusAppConfig
from globus_sdk.scopes import TransferScopes, AuthScopes, Scope
from attrs import define, field, Factory

from phoglobushelpers.compatibility_objects.Bookmarks import Bookmark, BookmarkList
from phoglobushelpers.compatibility_objects.Files import File, FilesystemDataType, FileList, get_only_most_recent_log_files
from phoglobushelpers.compatibility_objects.Tasks import FatalError, Task, TaskList
from phoglobushelpers.path_helpers import (
    apply_local_file_timestamps,
    build_globus_web_filemanager_url,
    parse_globus_filemanager_url,
)



TransferFilterDict = Dict[str, Union[str, List[str]]]
DateLike = Union[str, datetime, date]


def _coerce_utc_datetime(value: Optional[DateLike]) -> Optional[datetime]:
    """Normalize date/datetime/ISO string to a timezone-aware UTC datetime.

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
        parsed = ts.to_pydatetime()
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _reraise_transfer_api_error(err: TransferAPIError) -> NoReturn:
    """Re-raise TransferAPIError as a short human-readable exception (no SDK chain)."""
    msg = err.message or str(err)
    if err.http_status == 404 or err.code == "ClientError.NotFound":
        raise FileNotFoundError(msg) from None
    raise RuntimeError(msg) from None


def _scope_requirements_from_scopes(scopes: Optional[Union[str, List[str]]]) -> Dict[str, List[Scope]]:
    """Group parsed scopes by resource server for UserApp.add_scope_requirements."""
    def _subfn_parse_scope_objects(scopes: Optional[Union[str, List[str]]]) -> List[Scope]:
        """Parse a space-separated scope string or list of scope strings into Scope objects."""
        if not scopes:
            return []
        if isinstance(scopes, str):
            return Scope.parse(scopes)
        parsed: List[Scope] = []
        for item in scopes:
            parsed.extend(Scope.parse(str(item)))
        ## END for item in scopes....

        return parsed

    def _subfn_resource_server_for_scope(scope: Scope) -> str:
        """Map a parsed Scope to its Globus resource server."""
        top = scope.scope_string
        if top in (AuthScopes.openid, AuthScopes.profile, AuthScopes.email):
            return AuthScopes.resource_server
        prefix = 'urn:globus:auth:scope:'
        if top.startswith(prefix):
            resource_server, _sep, _name = top[len(prefix):].rpartition(':')
            if resource_server:
                return resource_server
        return TransferScopes.resource_server

    requirements: Dict[str, List[Scope]] = {}
    for scope in _subfn_parse_scope_objects(scopes):
        requirements.setdefault(_subfn_resource_server_for_scope(scope), []).append(scope)
    ## END for scope in _subfn_parse_scope_objects(scopes)....

    return requirements


def _task_from_api_item(item: Any) -> Task:
    """Build a Task from a Transfer API dict, ignoring unknown/newer fields."""
    raw = dict(item.data) if hasattr(item, "data") else dict(item)
    raw["DATA_TYPE"] = raw.get("DATA_TYPE") or "task"
    known = {f.name for f in Task.__attrs_attrs__}
    return Task(**{k: v for k, v in raw.items() if k in known})


class KnownEndpoints:
    globus_endpoint_gl_homedir:str='e0370902-9f48-11e9-821b-02b7a92d8e58'
    globus_endpoint_kdiba_lab_turbo:str='8c185a84-5c61-4bbc-b12b-11430e20010f'
    endpoint_LNX00052_Fedora:str = 'af3fcfce-f664-11ed-9a7d-83ef71fbf0ae'
    endpoint_Apogee:str = '84991054-07b4-11ed-8d83-a54cf61939f8' # Pho's personal computer
    

@define(slots=False, eq=False)
class TransferRequest:
    """ Defines the source/dest of a transfer from one source to another endpoint 
    from phoglobushelpers.PhoGlobusHelper import TransferRequest
    
    """
    source_endpoint: Bookmark = field()
    dest_endpoint: Bookmark = field()

    source_endpoint_path: str = field(default=None)
    dest_path_root: str = field(default=None) # '/home/halechr/data/collected_outputs/' # rMBP
    
    transfer_label: str = field(default='GL->_ Collected Outputs Files')
    
    def __attrs_post_init__(self):
        """ set the paths to default if they are None. """
        
        if self.source_endpoint_path is None:
            self.source_endpoint_path = self.source_endpoint.path

        if self.dest_path_root is None:
            self.dest_path_root = self.dest_endpoint.path




@define(slots=False, repr=False)
class GlobusConnector:
    """ A wrapper that holds an active connection to Globus and allows object-oriented operations to fetch endpoints, bookmarks, files, and perform operations on them.

    See:
        https://globus-sdk-python.readthedocs.io/en/stable/examples/minimal_transfer_script/index.html#example-minimal-transfer

    Usage:
    
        from phoglobushelpers.PhoGlobusHelper import GlobusConnector, KnownEndpoints
        connect_man = GlobusConnector.login_and_get_transfer_client()
        transfer_client = connect_man.transfer_client
        connect_man.list_endpoints()

    """

    CLIENT_ID = '769d24e1-d1cc-4198-9ff7-2626485da449'
    APP_NAME = 'PhoGlobusHelpers'
    DEFAULT_SCOPES = 'openid profile email urn:globus:auth:scope:transfer.api.globus.org:all'
    HEADLESS_LOGIN_HINT = (
        "No usable Globus tokens in the UserApp JSON cache. "
        "Run once interactively to login, e.g. "
        "`GlobusConnector.login_and_get_transfer_client(interactive=True)` "
        "or `uv run python scripts/copy_gen_scripts_logs.py --login`."
    )

    # authorizer = field(init=False, default=None)
    transfer_client: TransferClient = field() #, default=None) # TransferClient
    app: Optional[UserApp] = field(default=None)
    interactive: bool = field(default=True)


    @classmethod
    def login_and_get_transfer_client(
        cls,
        *,
        scopes: Optional[Union[str, List[str]]] = None,
        copy_to_clipboard=True,
        interactive: bool = True,
    ):
        """Login and return a GlobusConnector.

        Tries UserApp local-server login (browser + cached refresh tokens) first.
        Falls back to the Native App auth-code copy/paste flow if that fails.

        When ``interactive=False``, only cached UserApp tokens are used; missing or
        expired tokens raise RuntimeError instead of opening a browser or prompting.

        Default scopes:
            'openid profile email urn:globus:auth:scope:transfer.api.globus.org:all'
        """
        if scopes is None:
            scopes = cls.DEFAULT_SCOPES
        try:
            transfer_client, app = cls._login_via_user_app(scopes=scopes, interactive=interactive)
            return cls(transfer_client=transfer_client, app=app, interactive=interactive)
        except Exception as err:
            if not interactive:
                raise
            print(f"Browser/local-server login failed ({err}). Falling back to copy/paste auth code.")
            transfer_client = cls._login_via_auth_code(scopes=scopes, copy_to_clipboard=copy_to_clipboard)
            return cls(transfer_client=transfer_client, app=None, interactive=interactive)


    @classmethod
    def _login_via_user_app(
        cls,
        *,
        scopes: Union[str, List[str]],
        interactive: bool = True,
    ) -> Tuple[TransferClient, UserApp]:
        """UserApp login with JSON-cached refresh tokens.

        When ``interactive=False``, refuse to start a browser/local-server flow.
        """
        config = GlobusAppConfig(
            login_flow_manager="local-server",
            token_storage="json",
            request_refresh_tokens=True,
        )
        app = UserApp(
            cls.APP_NAME,
            client_id=cls.CLIENT_ID,
            config=config,
            scope_requirements=_scope_requirements_from_scopes(scopes),
        )
        if app.login_required():
            if not interactive:
                raise RuntimeError(cls.HEADLESS_LOGIN_HINT)
            app.login()
        transfer_client = TransferClient(app=app)
        return transfer_client, app


    @classmethod
    def _new_auth_client(cls) -> globus_sdk.NativeAppAuthClient:
        """Create a fresh Native App client (do not reuse across logins or SDK upgrades)."""
        return globus_sdk.NativeAppAuthClient(cls.CLIENT_ID)


    @classmethod
    def _login_via_auth_code(cls, *, scopes: Union[str, List[str]], copy_to_clipboard=True) -> TransferClient:
        """Native App auth-code grant: print/copy URL, then prompt for the code."""
        requested_scopes = scopes if isinstance(scopes, str) else ' '.join(str(s) for s in scopes)
        auth_client = cls._new_auth_client()
        auth_client.oauth2_start_flow(refresh_tokens=True, requested_scopes=requested_scopes)

        authorize_url = auth_client.oauth2_get_authorize_url()
        print(f'Please go to this URL and login: {authorize_url}')
        if copy_to_clipboard:
            df = pd.DataFrame([authorize_url])
            df.to_clipboard(index=False, header=False, sep=',')
            print(f'\t Copied url to clipboard!')

        auth_code = input('Please enter the code you get after login here: ').strip()
        token_response = auth_client.oauth2_exchange_code_for_tokens(auth_code)

        # get credentials for the Globus Transfer service
        globus_transfer_data = token_response.by_resource_server["transfer.api.globus.org"]
        # the refresh token and access token are often abbreviated as RT and AT
        transfer_rt = globus_transfer_data["refresh_token"]
        transfer_at = globus_transfer_data["access_token"]
        expires_at_s = globus_transfer_data["expires_at_seconds"]

        # construct a RefreshTokenAuthorizer
        # note that `client` is passed to it, to allow it to do the refreshes
        authorizer = globus_sdk.RefreshTokenAuthorizer(transfer_rt, auth_client, access_token=transfer_at, expires_at=expires_at_s)

        # and try using `tc` to make TransferClient calls. Everything should just
        # work -- for days and days, months and months, even years
        return globus_sdk.TransferClient(authorizer=authorizer)


    def _relogin_for_consent(self, required_scopes: Union[str, List[str]], *, copy_to_clipboard=True) -> None:
        """Acquire additional ConsentRequired scopes and update this connector in place."""
        if not self.interactive:
            raise RuntimeError(
                "Additional Globus collection consent is required, but this connector "
                f"was created with interactive=False. {self.HEADLESS_LOGIN_HINT}"
            )
        if self.app is not None:
            self.app.add_scope_requirements(_scope_requirements_from_scopes(required_scopes))
            try:
                self.app.login()
                return
            except Exception as err:
                print(f"Browser/local-server login failed ({err}). Falling back to copy/paste auth code.")
                self.transfer_client = type(self)._login_via_auth_code(scopes=required_scopes, copy_to_clipboard=copy_to_clipboard)
                self.app = None
                return
        extra = type(self).login_and_get_transfer_client(
            scopes=required_scopes,
            copy_to_clipboard=copy_to_clipboard,
            interactive=True,
        )
        self.transfer_client = extra.transfer_client
        self.app = extra.app
        self.interactive = extra.interactive


    def list_endpoints(self):
        # high level interface; provides iterators for list responses
        print("My Endpoints:")
        for ep in self.transfer_client.endpoint_search(filter_scope="my-endpoints"):
            print("[{}] {}".format(ep["id"], ep["display_name"]))


    def get_bookmarks(self) -> BookmarkList: # List[Bookmark]
        """ returns a BookmarkList object, containing """
        transfer_client: TransferClient = self.transfer_client
        response_dict = transfer_client.bookmark_list()
        # Initialize the BookmarkList object
        bookmark_list = BookmarkList(
            DATA_TYPE=response_dict['DATA_TYPE'],
            DATA=[Bookmark(
                bookmark_id=item['id'],
                name=item['name'],
                endpoint_id=item['endpoint_id'],
                path=item['path']
            ) for item in response_dict['DATA']]
        )
        # bookmark_list: List[Bookmark] = [Bookmark(bookmark_id=item['id'], name=item['name'], endpoint_id=item['endpoint_id'], path=item['path'] ) for item in response_dict['DATA']]
        return bookmark_list


    def get_tasks(self) -> TaskList:
        """
        tasks_list = connect_man.get_tasks()
        tasks_list.to_dataframe()

        """
        transfer_client: TransferClient = self.transfer_client
        response_dict = transfer_client.task_list()
        # Initialize the TaskList object
        tasks_list = TaskList(
            DATA_TYPE=response_dict['DATA_TYPE'],
            DATA=[_task_from_api_item(item) for item in response_dict['DATA']],
            length=response_dict['length'],
            limit=response_dict['limit'],
            offset=response_dict['offset'],
            total=response_dict['total']
        )
        return tasks_list


    def get_task(self, task_id: str) -> Task:
        """Fetch a single Globus transfer task by id."""
        return _task_from_api_item(self.transfer_client.get_task(task_id))


    def get_task_status(self, task_id: str) -> Dict[str, Any]:
        """Return a compact status dict for a transfer task."""
        task = self.get_task(task_id)
        fatal = None
        if task.fatal_error is not None:
            if isinstance(task.fatal_error, FatalError):
                fatal = {"code": task.fatal_error.code, "description": task.fatal_error.description}
            else:
                fatal = task.fatal_error
        return {
            "task_id": task.task_id,
            "status": task.status,
            "nice_status": task.nice_status,
            "nice_status_short_description": task.nice_status_short_description,
            "label": task.label,
            "files": task.files,
            "files_transferred": task.files_transferred,
            "files_skipped": task.files_skipped,
            "bytes_transferred": task.bytes_transferred,
            "is_paused": task.is_paused,
            "request_time": task.request_time,
            "completion_time": task.completion_time,
            "fatal_error": fatal,
        }


    def print_task_status(self, task_id: str) -> Dict[str, Any]:
        """Print and return compact status for a transfer task."""
        status = self.get_task_status(task_id)
        label = status.get("label") or ""
        nice = status.get("nice_status") or status.get("nice_status_short_description") or ""
        print(
            f"[{status['task_id']}] {status['status']}"
            + (f" ({nice})" if nice else "")
            + (f" — {label}" if label else "")
        )
        print(
            f"  files={status['files']} transferred={status['files_transferred']} "
            f"skipped={status['files_skipped']} bytes={status['bytes_transferred']}"
        )
        if status.get("fatal_error"):
            print(f"  fatal_error={status['fatal_error']}")
        return status


    def batch_transfer_files(self, source_endpoint:str, destination_endpoint:str, filelist_source:List[str], filelist_dest:List[str], label: str = "Batch Transfer", batch_size: int = 1000, synchronous_wait:bool=False, max_single_file_wait_time_seconds=60, preserve_timestamp: bool = False):
        """ performs a batch transfer for the files specified in the filelists from source to endpoint.

        `preserve_timestamp` defaults False: many servers reject Globus timestamp
        preservation and fail the whole transfer. Prefer post-hoc
        `apply_local_file_timestamps` when the dest is local. Pass True only when
        both endpoints support the feature.
        # Set your source and destination endpoint IDs
        # source_endpoint = "SOURCE_ENDPOINT_ID"
        # destination_endpoint = "DESTINATION_ENDPOINT_ID"
        # # Define the list of source and destination files
        # filelist_source = [
        #     "/path/to/source/file1.txt",
        #     "/path/to/source/file2.txt",
        #     "/path/to/source/file3.txt"
        # ]

        # filelist_dest = [
        #     "/path/to/destination/file1.txt",
        #     "/path/to/destination/file2.txt",
        #     "/path/to/destination/file3.txt"
        # ]


        Usage:

        ## INPUTS: src_lines, dest_lines, apogee_gen_scripts_folder_bookmark, lab_Greatlakes_gen_scripts
        endpoint_relative_src_lines = [a_line for a_line in src_lines]
        endpoint_relative_dest_lines = [a_line for a_line in dest_lines]
        
        # Async:
        _transfer_task = connect_man.batch_transfer_files(source_endpoint=lab_Greatlakes_gen_scripts.endpoint_id, destination_endpoint=apogee_gen_scripts_folder_bookmark.endpoint_id, filelist_source=endpoint_relative_src_lines, filelist_dest=endpoint_relative_dest_lines)
        _transfer_task

        # Waiting for completion:
        pending_tasks, (completed_tasks, failed_tasks) = connect_man.batch_transfer_files(source_endpoint=lab_Greatlakes_gen_scripts.endpoint_id, destination_endpoint=apogee_gen_scripts_folder_bookmark.endpoint_id, filelist_source=endpoint_relative_src_lines, filelist_dest=endpoint_relative_dest_lines, synchronous_wait=True)
        completed_tasks

        """
        pending_tasks = {}
        transfer_client: TransferClient = self.transfer_client

        # Opt-in only: unsupported servers fail the entire transfer if True
        transfer_options = {
            "preserve_timestamp": preserve_timestamp,
        }

        # Turn them all into strings
        filelist_source = [str(path) for path in filelist_source]
        filelist_dest = [str(path) for path in filelist_dest]

        # Verify that the source and destination lists have the same length
        assert len(filelist_source) == len(filelist_dest), "Error: Source and destination file lists must have the same length."

        try:
            total_files: int = len(filelist_source)
            
            # Loop through the file lists and initiate the transfers
            for i in range(0, total_files, batch_size):
                batch_sources = filelist_source[i:i + batch_size]
                batch_dests = filelist_dest[i:i + batch_size]
                
                # Create a TransferData object
                transfer_data = TransferData(
                    transfer_client,
                    source_endpoint,
                    destination_endpoint,
                    label=f"{label} - Batch {i // batch_size + 1}",
                    sync_level="checksum",
                    **transfer_options
                )
                # Add the file transfers to the TransferData object            
                for src_path, dest_path in zip(batch_sources, batch_dests):
                    transfer_data.add_item(src_path, dest_path)
                
                # Initiate the transfer task
                task = transfer_client.submit_transfer(transfer_data)
                print(f"Submitted transfer task {task['task_id']} with {len(batch_sources)} files.")
                pending_tasks[str(task['task_id'])] = task
                
        except TransferAPIError as api_error:
            print(f"Globus API Error: {api_error}")
        except Exception as e:
            print(f"An unexpected error occurred during batch transfer: {e}")


        if synchronous_wait:
            completed_tasks = {}
            failed_tasks = {}
            print(f'because `synchronous_wait == True`, synchronously waiting for {len(pending_tasks)} tasks to complete:')
            for task_id, a_task in pending_tasks.items():
                print(f"Waiting for task {task_id} to complete...")
                did_complete: bool = transfer_client.task_wait(task_id, timeout=max_single_file_wait_time_seconds)
                if did_complete:
                    print(f"Task {task_id} completed.")
                    completed_tasks[task_id] = pending_tasks[task_id] # pending_tasks.pop(task_id)
                else:
                    print(f'Task {task_id} failed or did not complete within max_single_file_wait_time_seconds: {max_single_file_wait_time_seconds}')
                    failed_tasks[task_id] = pending_tasks[task_id] # pending_tasks.pop(task_id)
                    
            print("All transfers completed successfully.")
            return pending_tasks, (completed_tasks, failed_tasks)
        else:
            if pending_tasks:
                ids_arg = " ".join(pending_tasks.keys())
                print(f"Check status with: uv run python scripts/globus_task_status.py {ids_arg}")
            return pending_tasks
        


    def list_files(self, endpoint: str, path: str, start_date: Optional[DateLike] = None, end_date: Optional[DateLike] = None, should_list_recursively: bool = False, max_depth: int = 1, _current_depth: int = 0, filter:Optional[Any]=None) -> FileList:
        """ NOTE: only returns FILES, not FOLDERS/DIRECTORIES
        
        For filter format, see: https://docs.globus.org/api/transfer/file_operations/#dir_listing_filtering
        "filter=type:dir&filter=name:~*.txt" or `filter=["type:=file","type:dir"],`: would match both directories and txt files
        
        """
        if should_list_recursively:
            # make sure that subdirectories are included in the filter
            was_filter_modified: bool = False
            if filter is not None:
                if isinstance(filter, str):
                    filter = [filter,"type:dir"]
                    was_filter_modified = True
                else:
                    # assumed to be a list, tuple, etc
                    if not ("type:dir" in filter):
                        # add it
                        filter.append("type:dir")
                        was_filter_modified = True
                        
            if was_filter_modified:
                print(f'WARNING: filter was modified to include "type:dir" because `should_list_recursively=True`. Otherwise no subdirectories would be returned.')

        transfer_client: TransferClient = self.transfer_client
        ls_kwargs = dict(
            endpoint_id=endpoint,
            path=path,
            orderby=["last_modified DESC", "name"],
            # orderby=["last_modified", "name"],
            # orderby=["type", "name"],
            filter=filter,
        )

        try:
            response_dict = transfer_client.operation_ls(**ls_kwargs)
        except globus_sdk.TransferAPIError as err:
            if not err.info.consent_required:
                _reraise_transfer_api_error(err)

            print("Encountered a ConsentRequired error.\nYou must login a second time to grant consents.\n\n")
            print(f'required scopes:\n{err.info.consent_required.required_scopes}\n')
            self._relogin_for_consent(err.info.consent_required.required_scopes)
            try:
                response_dict = self.transfer_client.operation_ls(**ls_kwargs)
            except globus_sdk.TransferAPIError as retry_err:
                _reraise_transfer_api_error(retry_err)

        data_files = []
        for item in response_dict['DATA']:
            file_item = File(
                group=item['group'],
                last_modified=item['last_modified'],
                link_group=item['link_group'], link_last_modified=item['link_last_modified'], link_size=item['link_size'], link_target=item['link_target'], link_user=item['link_user'],
                name=item['name'],
                permissions=item['permissions'],
                size=item['size'],
                type=FilesystemDataType(item['type']),
                user=item['user'],
                parent_path=path
            )

            if file_item.type == FilesystemDataType('dir') and should_list_recursively and _current_depth < max_depth:
                # subdirectory_path = f"{path.rstrip('/')}/{file_item.name}"
                subdirectory_path = f"{path}/{file_item.name}" if path != '/' else f"/{file_item.name}"
                # Correcting double forward slashes in 'parent_path'
                subdirectory_path = subdirectory_path.replace('//', '/')


                data_files.extend(self.list_files(endpoint=endpoint, path=subdirectory_path, start_date=start_date, end_date=end_date, should_list_recursively=should_list_recursively, max_depth=max_depth, _current_depth=(_current_depth + 1), filter=filter).DATA)
            elif file_item.type == FilesystemDataType('file') and (not start_date and not end_date or self.is_file_within_date_range(file_item, start_date, end_date)):
                data_files.append(file_item)

        file_list = FileList(
            DATA_TYPE=response_dict['DATA_TYPE'],
            DATA=data_files,
            absolute_path=response_dict['absolute_path'],
            endpoint=response_dict['endpoint'],
            length=len(data_files),
            path=response_dict['path'],
            rename_supported=response_dict['rename_supported'],
            symlink_supported=response_dict['symlink_supported'],
            total=response_dict['total'],
        )
        return file_list
    

    

    def is_file_within_date_range(self, file_item: File, start_date: Optional[DateLike], end_date: Optional[DateLike]) -> bool:
        """
        Check if the file's last modification date falls within the specified start and end dates.

        Globus listings keep ``last_modified`` as an ISO string (e.g.
        ``"2023-04-17 23:40:01+00:00"``). Callers may pass a matching string,
        a ``date``, or a ``datetime`` (naive values are treated as UTC).

        :param file_item: The file item to check.
        :param start_date: Inclusive start of the search window.
        :param end_date: Inclusive end of the search window.
        :return: True if the file's last modification date falls within the date range, False otherwise.
        """
        file_mtime = _coerce_utc_datetime(file_item.last_modified)
        if file_mtime is None:
            return False
        start_dt = _coerce_utc_datetime(start_date)
        end_dt = _coerce_utc_datetime(end_date)
        if start_dt is not None and file_mtime < start_dt:
            return False
        if end_dt is not None and file_mtime > end_dt:
            return False
        return True
        

    def get_greatlakes_gen_scripts_log_files(self, max_num_day_ago: int = 4, start_date: Optional[DateLike] = None, n_most_recent_files: int = 1, active_remote_gen_scripts_bookmark: Optional[Bookmark]=None, **kwargs):
        """ Gets the log files produced by `gen_scripts` on Greatlakes
        from phoglobushelpers.PhoGlobusHelper import get_greatlakes_gen_scripts_log_files

        all_log_file_df, most_recent_only_log_file_df = get_greatlakes_gen_scripts_log_files(connect_man)
        most_recent_only_log_file_df
        """
        if start_date is None:
            earliest_search_day_date = (datetime.now() - timedelta(days=max_num_day_ago)).date()
            DAY_DATE_STR: str = earliest_search_day_date.strftime("%Y-%m-%d")
            print(f'earliest_search_day_date: {DAY_DATE_STR}')
            start_date = DAY_DATE_STR
            
        if active_remote_gen_scripts_bookmark is None:
            from phoglobushelpers.lab_bookmarks import get_remote_profile
            active_remote_gen_scripts_bookmark = get_remote_profile("scratch").gen_scripts

        log_file_list: FileList = self.list_files(endpoint=active_remote_gen_scripts_bookmark.endpoint_id, path=active_remote_gen_scripts_bookmark.path, start_date=start_date, end_date=None, should_list_recursively=True, max_depth=1, filter="name:~*.log,~*.err,~*.out")
        all_log_file_df: pd.DataFrame = log_file_list.to_dataframe() #.columns
        
        most_recent_only_log_file_df = get_only_most_recent_log_files(log_file_df=all_log_file_df, n_most_recent_files=n_most_recent_files, **kwargs)
        return all_log_file_df, most_recent_only_log_file_df
    

    def get_greatlakes_collected_outputs_files(self, max_num_day_ago: int = 4, start_date: Optional[DateLike] = None, filter="name:~*.csv,~*.h5", active_remote_collected_outputs_bookmark: Optional[Bookmark]=None, **kwargs):
        """ Gets the log files produced by `gen_scripts` on Greatlakes
        from phoglobushelpers.PhoGlobusHelper import get_greatlakes_gen_scripts_log_files

        all_log_file_df, most_recent_only_log_file_df = get_greatlakes_gen_scripts_log_files(connect_man)
        most_recent_only_log_file_df
        """
        if start_date is None:
            earliest_search_day_date = (datetime.now() - timedelta(days=max_num_day_ago)).date()
            DAY_DATE_STR: str = earliest_search_day_date.strftime("%Y-%m-%d")
            print(f'earliest_search_day_date: {DAY_DATE_STR}')
            start_date = DAY_DATE_STR
            
        if active_remote_collected_outputs_bookmark is None:
            from phoglobushelpers.lab_bookmarks import get_remote_profile
            active_remote_collected_outputs_bookmark = get_remote_profile("scratch").collected_outputs
        file_list: FileList = self.list_files(endpoint=active_remote_collected_outputs_bookmark.endpoint_id, path=active_remote_collected_outputs_bookmark.path, start_date=start_date, end_date=None, should_list_recursively=True, max_depth=2, filter=filter)
        all_file_df: pd.DataFrame = file_list.to_dataframe() #.columns
        
        # most_recent_only_file_df = get_only_most_recent_log_files(log_file_df=all_file_df)
        return all_file_df


    def get_greatlakes_temp_individual_posteriors_files(self, max_num_day_ago: int = 4, start_date: Optional[DateLike] = None, filter="name:~*.png", lab_Turbo_temp_individual_posteriors_bookmark: Optional[Bookmark]=None, max_depth: int=2,
            relative_path: Optional[str] = None,  # e.g. "2026-09-16" or "2026-09-16/*/..." no — just a path segment
        ):
        """ Gets the log files produced by `gen_scripts` on Greatlakes
        from phoglobushelpers.PhoGlobusHelper import get_greatlakes_gen_scripts_log_files

        all_log_file_df, most_recent_only_log_file_df = get_greatlakes_gen_scripts_log_files(connect_man)
        most_recent_only_log_file_df
        """
        if lab_Turbo_temp_individual_posteriors_bookmark is None:
            lab_Turbo_temp_individual_posteriors_bookmark = Bookmark(bookmark_id='b88204e2-b125-11f1-830f-0afff7074b21', name='Turbo _temp_individual_posteriors', endpoint_id='8c185a84-5c61-4bbc-b12b-11430e20010f', path='/umms-kdiba/Data/Output/collected_outputs/figures/_temp_individual_posteriors/')

        if start_date is None:
            earliest_search_day_date = (datetime.now() - timedelta(days=max_num_day_ago)).date()
            DAY_DATE_STR: str = earliest_search_day_date.strftime("%Y-%m-%d")
            print(f'earliest_search_day_date: {DAY_DATE_STR}')
            start_date = DAY_DATE_STR

        if relative_path:
            base = lab_Turbo_temp_individual_posteriors_bookmark.path.rstrip("/")
            path = f"{base}/{relative_path.strip('/')}/"
        else:
            path = lab_Turbo_temp_individual_posteriors_bookmark.path


        file_list: FileList = self.list_files(endpoint=lab_Turbo_temp_individual_posteriors_bookmark.endpoint_id,
            # path=lab_Turbo_temp_individual_posteriors_bookmark.path,
            path=path,  # was: bookmark.path
            start_date=start_date, end_date=None, should_list_recursively=True, max_depth=max_depth, filter=filter)
        all_file_df: pd.DataFrame = file_list.to_dataframe() #.columns
        
        # most_recent_only_file_df = get_only_most_recent_log_files(log_file_df=all_file_df)
        return all_file_df



    # @function_attributes(short_name=None, tags=['_temp_individual_posterior'], input_requires=[], output_provides=[], uses=['.get_greatlakes_temp_individual_posteriors_files'], used_by=[], creation_date='2026-09-16 09:05', related_items=[])
    def build_all_sessions_temp_individual_posterior_files_dir(self, max_num_day_ago: int = 1, start_date: Optional[DateLike] = None, filter="name:~*.png", relative_path: str = "2026-09-16",
        session_relative_desired_path: str = 'ripple/combined/multi',
        active_remote_temp_individual_posteriors_bookmark: Optional[Bookmark] = None,
    ):
        """
            ## `session_relative_desired_path`: folder path to find files in and copy from relative to each session

        Usage:

            all_file_df, all_session_ripple_combined_multi_relative_paths_dict = connect_man.build_all_sessions_temp_individual_posterior_files_dir(relative_path="2026-09-16")
            all_file_df

            ## save .CSV
            outputs_folder = Path('../EXTERNAL/outputs').resolve()
            outputs_folder.mkdir(parents=True, exist_ok=True)
            day_date = '2026-09-16'
            csv_out_path = outputs_folder.joinpath(f'{day_date}_greatlakes_temp_individual_posteriors_image_files.csv').resolve()
            # all_file_df.to_csv('greatlakes_collected_outputs_files.csv')
            all_file_df.to_csv(csv_out_path)


        """
        ## Find the session folders (only top level, non-recurrsive) for today's export date on GL:
        if active_remote_temp_individual_posteriors_bookmark is None:
            active_remote_temp_individual_posteriors_bookmark = Bookmark(bookmark_id='b88204e2-b125-11f1-830f-0afff7074b21', name='Turbo _temp_individual_posteriors', endpoint_id='8c185a84-5c61-4bbc-b12b-11430e20010f', path='/umms-kdiba/Data/Output/collected_outputs/figures/_temp_individual_posteriors/')

        path = f"{active_remote_temp_individual_posteriors_bookmark.path.rstrip('/')}/{relative_path.strip('/')}"

        try:
            response = self.transfer_client.operation_ls(endpoint_id=active_remote_temp_individual_posteriors_bookmark.endpoint_id, path=path, filter="type:dir")
        except TransferAPIError as err:
            if err.info.consent_required:
                raise
            _reraise_transfer_api_error(err)
        all_session_folders_df = pd.DataFrame(response["DATA"])

        ## Build the per-session paths for only the files of interest
        ## INPUTS: session_relative_desired_path, all_session_folders_df
        all_session_ripple_combined_multi_relative_paths = [f'{relative_path}/{a_sess_name}/{session_relative_desired_path}' for a_sess_name in all_session_folders_df['name']]
        all_session_ripple_combined_multi_relative_paths_dict = dict(zip(all_session_folders_df['name'], all_session_ripple_combined_multi_relative_paths))

        ## OUTPUTS: all_session_ripple_combined_multi_relative_paths_dict

        ## for each session folder path, search for the .png files of interest
        ## INPUTS: all_session_ripple_combined_multi_relative_paths_dict
        all_file_df = []
        for a_sess_name, a_session_rel_path in all_session_ripple_combined_multi_relative_paths_dict.items():
            try:
                an_all_file_df: pd.DataFrame = self.get_greatlakes_temp_individual_posteriors_files(max_num_day_ago=max_num_day_ago, start_date=start_date, filter=filter, max_depth=0,
                        relative_path=a_session_rel_path, # like '2026-09-16/gor01_one_2006-6-12_15-55-31/ripple/combined/multi'
                        lab_Turbo_temp_individual_posteriors_bookmark=active_remote_temp_individual_posteriors_bookmark,
                    )
            except FileNotFoundError as err:
                print(f"WARNING: skipping session '{a_sess_name}': {err}")
                continue
            an_all_file_df['sess'] = a_sess_name
            all_file_df.append(an_all_file_df)

        if not all_file_df:
            return pd.DataFrame(), all_session_ripple_combined_multi_relative_paths_dict

        all_file_df = pd.concat(all_file_df, ignore_index=True)
        ## OUTPUTS: all_file_df
        return all_file_df, all_session_ripple_combined_multi_relative_paths_dict


    def build_copy_path_df(self, active_file_df: pd.DataFrame, transfer: TransferRequest) -> pd.DataFrame:
        """Build a DataFrame of source/dest paths that would be transferred.

        Returns a copy of `active_file_df` with `source_path` and `dest_path` columns
        prepended (dest paths replace `transfer.source_endpoint_path` with
        `transfer.dest_path_root` once).

        Usage:
            transfer_path_df = connect_man.build_copy_path_df(active_file_df, transfer=gen_scripts_GL_to_Apogee)
        """
        path_df = active_file_df.copy()
        source_paths = [str(Path(row.parent_path).joinpath(row.name).as_posix()) for row in path_df.itertuples(name='LogFile')]
        dest_paths = [src.replace(transfer.source_endpoint_path, transfer.dest_path_root, 1) for src in source_paths]
        path_df.insert(0, 'source_path', source_paths)
        path_df.insert(1, 'dest_path', dest_paths)
        return path_df


    def perform_copy_files(self, active_file_df: pd.DataFrame, transfer: TransferRequest, synchronous_wait: bool = True, preserve_timestamp: bool = False, dry_run: bool = False) -> pd.DataFrame:
        """Copy files between endpoints; return source/dest path DataFrame.

        `preserve_timestamp` defaults False (unsupported servers fail the whole
        transfer). Preferred for Apogee: leave False, then call
        `apply_local_file_timestamps(transfer_path_df)` after files land locally
        (sets mtime + Windows birth time from listing `last_modified`). When
        `synchronous_wait=True`, that post-hoc apply runs automatically.

        Usage:
            transfer_path_df = connect_man.perform_copy_files(
                active_file_df=active_file_df,
                transfer=gen_scripts_GL_to_Apogee,
                synchronous_wait=False,
                preserve_timestamp=False,
            )
            # after async transfer completes:
            connect_man.apply_local_file_timestamps(transfer_path_df)
            # Preview only:
            transfer_path_df = connect_man.perform_copy_files(..., dry_run=True)
        """
        path_df = self.build_copy_path_df(active_file_df, transfer)
        path_df.attrs["globus_task_ids"] = []
        if dry_run:
            return path_df

        batch_result = self.batch_transfer_files(
            source_endpoint=transfer.source_endpoint.endpoint_id,
            destination_endpoint=transfer.dest_endpoint.endpoint_id,
            filelist_source=path_df["source_path"].tolist(),
            filelist_dest=path_df["dest_path"].tolist(),
            synchronous_wait=synchronous_wait,
            label=transfer.transfer_label,
            preserve_timestamp=preserve_timestamp,
        )
        if synchronous_wait:
            pending_tasks, _completed_failed = batch_result
            task_ids = list(pending_tasks.keys())
            self.apply_local_file_timestamps(path_df)
        else:
            pending_tasks = batch_result
            task_ids = list(pending_tasks.keys())
        path_df.attrs["globus_task_ids"] = task_ids
        return path_df


    def apply_local_file_timestamps(self, path_df: pd.DataFrame, set_creation_time: bool = True) -> Dict[str, int]:
        """Post-hoc set local mtime / Windows creation time from a transfer path DataFrame.

        Call after files have landed on a local path (e.g. `K:/...`). See
        `phoglobushelpers.path_helpers.apply_local_file_timestamps`.
        """
        return apply_local_file_timestamps(path_df, set_creation_time=set_creation_time)


    @classmethod
    def build_globus_web_filemanager_url(cls, origin: Union[str, Bookmark], dest: Union[str, Bookmark], origin_path: Optional[str] = None, destination_path: Optional[str] = None, enable_open_in_browser: bool=True) -> str:
        """ 
            https://app.globus.org/file-manager?destination_id=84991054-07b4-11ed-8d83-a54cf61939f8&destination_path=%2FW%2FData%2FRachel%2FPetunia%2F&origin_id=ab65757f-00f5-4e5b-aa21-133187732a01&origin_path=%2Fumms-dibalab%2FData%2FRachel%2FRecording_Rats%2FPetunia%2F&two_pane=true

        Usage:
            from phoglobushelpers.compatibility_objects.Bookmarks import Bookmark
            from phoglobushelpers.PhoGlobusHelper import GlobusConnector

            connect_man.build_globus_web_filemanager_url(lab_Turbo_collected_outputs_bookmark, lab_Greatlakes_gen_scripts)

                        
        """
        if not isinstance(origin, str):
            ## assume it's a Bookmark passed
            assert isinstance(origin, Bookmark), f"origin is of type: {origin} but expected bookmark or str id"
            if origin_path is None:
                origin_path = origin.path
            origin = origin.endpoint_id
            
        if not isinstance(dest, str):
            ## assume it's a Bookmark passed
            assert isinstance(dest, Bookmark), f"dest is of type: {dest} but expected bookmark or str id"
            if destination_path is None:
                destination_path = dest.path
            dest = dest.endpoint_id

        return build_globus_web_filemanager_url(destination_id=dest, destination_path=destination_path, origin_id=origin, origin_path=origin_path, enable_open_in_browser=enable_open_in_browser)
    

    @classmethod
    def parse_globus_filemanager_url(cls, url: str=None):
        """ 
        
                https://app.globus.org/file-manager?destination_id=8c185a84-5c61-4bbc-b12b-11430e20010f&destination_path=/umms-kdiba/Data/Output/gen_scripts/&origin_id=8c185a84-5c61-4bbc-b12b-11430e20010f&origin_path=/umms-kdiba/Data/Output/collected_outputs/&two_pane=true
                
                {'destination_id': '8c185a84-5c61-4bbc-b12b-11430e20010f',
                 'destination_path': '/umms-kdiba/Data/Output/gen_scripts/',
                 'origin_id': '8c185a84-5c61-4bbc-b12b-11430e20010f',
                 'origin_path': '/umms-kdiba/Data/Output/collected_outputs/',
                 'two_pane': 'true'}
                 
        """
        if url is None:
            ## get from clipboard
            import tkinter as tk
            root = tk.Tk()
            root.withdraw()
            url = root.clipboard_get()
            root.destroy()
            print(f'got url from clipboard: "{url}"')
            
        return parse_globus_filemanager_url(url=url)
    