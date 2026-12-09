---
name: Headless Globus transfers
overview: Extract the notebook’s `run-main` / `run-copy-logs` / `run-copy-collected-outputs` flows into a reusable library API (bookmark profiles + workflow helpers), add headless-safe login and task-status checking, and ship two scripts that submit Scratch→Apogee transfers and exit.
todos:
  - id: lab-bookmarks
    content: Add lab_bookmarks.py registry + Scratch/Turbo/Apogee/Lab/rMBP profiles from notebook
    status: completed
  - id: headless-login-status
    content: Add interactive=False login, task status helpers, and surface task ids from async perform_copy_files
    status: completed
  - id: lab-transfers
    content: Add lab_transfers.copy_gen_scripts_logs and copy_collected_outputs workflow API
    status: completed
  - id: scripts
    content: Add copy_gen_scripts_logs.py, copy_collected_outputs.py, globus_task_status.py CLIs
    status: completed
  - id: readme
    content: Document one-time login + headless submit/status usage in README
    status: completed
isProject: false
---

# Headless Globus transfer automation

## Context

The notebook already drives transfers via [`GlobusConnector`](src/phoglobushelpers/PhoGlobusHelper.py): login → list files → `TransferRequest` → `perform_copy_files`. Defaults today match **Scratch → Apogee** (async for collected outputs; sync for logs). Gaps: bookmark literals live in the notebook, no workflow wrapper, login always tries interactive browser/`input()`, and there is no scripted status check after fire-and-forget submit.

```mermaid
flowchart LR
  scripts[scripts/copy_*.py] --> workflows[lab_transfers API]
  workflows --> bookmarks[KnownLabBookmarks]
  workflows --> connector[GlobusConnector]
  connector --> globus[Globus Transfer API]
  status[scripts/globus_task_status.py] --> connector
```

## Design choices (locked)

- **Defaults:** source `scratch`, dest `apogee`; CLI overrides for `turbo|scratch` and `apogee|lab|rmbp`.
- **Execution:** submit transfer and exit; print task id(s); separate status helper/script.
- **Auth:** reuse UserApp JSON token cache; headless mode refuses interactive browser/`input()` and fails with a clear “login once interactively” message.
- **Local mtimes:** not applied in the default async path (files may not be local on the submitting host). Optional `--wait` later can call `apply_local_file_timestamps` when dest is local.

## 1. Bookmark registry

Add [`src/phoglobushelpers/lab_bookmarks.py`](src/phoglobushelpers/lab_bookmarks.py) with the notebook’s known `Bookmark` literals (Scratch/Turbo gen_scripts + collected_outputs; Apogee/Lab/rMBP destinations), plus helpers:

- `get_remote_profile(name: Literal["scratch","turbo"]) -> RemoteProfile` (data / gen_scripts / collected_outputs)
- `get_dest_profile(name: Literal["apogee","lab","rmbp"]) -> DestProfile` (gen_scripts / collected_outputs)
- Keep endpoint UUIDs/paths centralized so notebook and scripts share one source of truth.

Wire library defaults in `get_greatlakes_*` to prefer Scratch collected_outputs / gen_scripts when no bookmark is passed (align with current notebook; today’s hardcoded Turbo defaults are stale).

## 2. Headless login + task status on `GlobusConnector`

In [`src/phoglobushelpers/PhoGlobusHelper.py`](src/phoglobushelpers/PhoGlobusHelper.py):

- Extend `login_and_get_transfer_client(..., interactive: bool = True)`.
  - `interactive=False`: use UserApp with cached tokens only; if login needs a browser or auth code, raise a clear error (no clipboard/`input()`).
  - `interactive=True`: keep current UserApp → auth-code fallback.
- Add thin status helpers (wrapping existing `get_tasks` / TransferClient):
  - `get_task(task_id) -> Task`
  - `print_task_status(task_id)` / return a small status dict (`status`, `nice_status`, `files`, `bytes`, `fatal_error` if any).

Ensure `batch_transfer_files` / `perform_copy_files` **return or surface submitted task id(s)** when `synchronous_wait=False` (today pending tasks are easy to lose after submit). Prefer returning `(path_df, task_ids)` or attaching task ids on the path_df attrs / a small result dataclass so scripts can print them. Prefer a small result type, e.g. `TransferSubmitResult(path_df, task_ids)`, to avoid breaking callers that only expect a DataFrame — keep `perform_copy_files` returning the DataFrame and add `perform_copy_files_ex` **or** store `task_ids` on `path_df.attrs["globus_task_ids"]` (pandas attrs). Use **`path_df.attrs["globus_task_ids"]`** to minimize API churn.

## 3. Workflow API

Add [`src/phoglobushelpers/lab_transfers.py`](src/phoglobushelpers/lab_transfers.py):

```python
copy_gen_scripts_logs(
    connect_man=None, *,
    source="scratch", dest="apogee",
    max_num_day_ago=0, n_most_recent_files=9,
    synchronous_wait=False, dry_run=False, interactive=False,
) -> pd.DataFrame  # attrs include globus_task_ids

copy_collected_outputs(
    connect_man=None, *,
    source="scratch", dest="apogee",
    max_num_day_ago=0, filter="name:~*.csv,~*.png",
    export_csv_path: Optional[Path] = None,
    synchronous_wait=False, dry_run=False, interactive=False,
) -> pd.DataFrame
```

Each function: login if needed → resolve bookmarks → list/filter → build `TransferRequest` → `perform_copy_files` → return path_df with task ids. Match notebook filters/labels (`GL->Apogee gen_scripts log Files`, `GL->Apogee Collected Outputs Files`).

## 4. Scripts

Under [`scripts/`](scripts/):

| Script | Role |
|--------|------|
| `copy_gen_scripts_logs.py` | CLI for log copy workflow |
| `copy_collected_outputs.py` | CLI for collected_outputs workflow |
| `globus_task_status.py` | `python scripts/globus_task_status.py <task_id> [...]` |

Shared argparse: `--source`, `--dest`, `--dry-run`, `--wait` (optional override of default async), `--max-num-day-ago`, and workflow-specific flags (`--n-most-recent`, `--filter`, `--export-csv`). Default `interactive=False`; add `--login` for one-shot interactive auth on a machine with a browser.

Example:

```bash
uv run python scripts/copy_gen_scripts_logs.py
uv run python scripts/copy_collected_outputs.py --filter "name:~*.csv,~*.png"
uv run python scripts/globus_task_status.py <task_id>
```

## 5. Docs / exports (minimal)

- Short usage section in [`README.md`](README.md): one-time interactive login, then headless script runs; status script.
- Optionally re-export `GlobusConnector` / workflow helpers from [`src/phoglobushelpers/__init__.py`](src/phoglobushelpers/__init__.py) only if that stays light (prefer documenting `from phoglobushelpers.lab_transfers import ...`).

## Out of scope

- Migrating FUSE/`fair-research-login` to UserApp
- Recursive folder sync
- Client-credentials service accounts
- Automatically rewriting the notebook to import the new registry (can optionally note that notebook can later import `lab_bookmarks`)
