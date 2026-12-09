"""Known lab Globus bookmarks and named source/dest profiles.

Centralizes the Bookmark literals used by the Great Lakes file-transfer notebook
so scripts and library workflows share one source of truth.
"""

from __future__ import annotations

from typing import Dict, Literal, Optional

from attrs import define, field

from phoglobushelpers.compatibility_objects.Bookmarks import Bookmark


RemoteName = Literal["scratch", "turbo"]
DestName = Literal["apogee", "lab", "rmbp"]

# Endpoint IDs
EP_TURBO = "8c185a84-5c61-4bbc-b12b-11430e20010f"
EP_SCRATCH = "454f457e-a41b-4807-8775-d132f15a228f"
EP_DATADEN = "ab65757f-00f5-4e5b-aa21-133187732a01"
EP_APOGEE_LEGACY = "84991054-07b4-11ed-8d83-a54cf61939f8"
EP_APOGEE_K = "1ba98f32-1c61-11f1-aca6-0affd5da4067"
EP_LAB = "cee0aaec-3e3b-11ef-9637-453c3ae125a5"
EP_RMBP = "20c84240-1eb1-11eb-81b7-0e2f230cc907"


# ---------------------------------------------------------------------------
# Remote (Great Lakes) bookmarks
# ---------------------------------------------------------------------------

lab_Turbo_data_folder_bookmark = Bookmark(
    bookmark_id="728fb3e8-2597-11ee-80c2-a3018385fcef",
    name="KDIBA Lab Turbo - Data Global Root Folder",
    endpoint_id=EP_TURBO,
    path="/umms-kdiba/Data/",
)
lab_DataDen_data_folder_bookmark = Bookmark(
    bookmark_id="431c951e-96c6-11ed-9b93-19370d280681",
    name="kdiba DataDen Data",
    endpoint_id=EP_DATADEN,
    path="/umms-dibalab/Data/",
)
lab_Turbo_collected_outputs_bookmark = Bookmark(
    bookmark_id="13c76dbf-b090-11f1-b89c-02ce27bde401",
    name="Turbo - collected_outputs",
    endpoint_id=EP_TURBO,
    path="/umms-kdiba/Data/Output/collected_outputs/",
)
gl_Turbo_gen_scripts_bookmark = Bookmark(
    bookmark_id="99efa634-3ead-11ef-888b-2b3122c1d121",
    name="Greatlakes gen_scripts",
    endpoint_id=EP_TURBO,
    path="/umms-kdiba/Data/Output/gen_scripts/",
)
gl_Turbo_collected_figures_bookmark = Bookmark(
    bookmark_id="",
    name="Turbo - collected_figures",
    endpoint_id=EP_TURBO,
    path="/umms-kdiba/Data/Output/collected_figures/",
)

gl_Scratch_gen_scripts_bookmark = Bookmark(
    bookmark_id="8e764a01-ce3e-11f1-b1f3-0effda64b40f",
    name="GL SCRATCH - gen_scripts",
    endpoint_id=EP_SCRATCH,
    path="/scratch/kdiba_root/kdiba99/halechr/Data/Output/gen_scripts/",
)
gl_Scratch_data_folder_bookmark = Bookmark(
    bookmark_id="ce4a33b8-ce3e-11f1-b879-0effda64b40f",
    name="GL SCRATCH - Data Global Root Folder",
    endpoint_id=EP_SCRATCH,
    path="/scratch/kdiba_root/kdiba99/halechr/Data/",
)
gl_Scratch_collected_outputs_bookmark = Bookmark(
    bookmark_id="3b828e7c-ce3f-11f1-bab6-0affd629e535",
    name="GL SCRATCH - CollectedOutputs",
    endpoint_id=EP_SCRATCH,
    path="/scratch/kdiba_root/kdiba99/halechr/Data/Output/collected_outputs/",
)
gl_Scratch_temp_individual_posteriors_bookmark = Bookmark(
    bookmark_id="b88204e2-b125-11f1-830f-0afff7074b21",
    name="GL SCRATCH _temp_individual_posteriors",
    endpoint_id=EP_SCRATCH,
    path="/scratch/kdiba_root/kdiba99/halechr/Data/Output/collected_outputs/figures/_temp_individual_posteriors/",
)
lab_Turbo_temp_individual_posteriors_bookmark = Bookmark(
    bookmark_id="b88204e2-b125-11f1-830f-0afff7074b21",
    name="Turbo _temp_individual_posteriors",
    endpoint_id=EP_TURBO,
    path="/umms-kdiba/Data/Output/collected_outputs/figures/_temp_individual_posteriors/",
)


# ---------------------------------------------------------------------------
# Destination bookmarks
# ---------------------------------------------------------------------------

apogee_gen_scripts_folder_bookmark = Bookmark(
    bookmark_id="a93b9f0e-b1d8-11f1-97eb-0affd5e180af",
    name="Apogee - K - gen_scripts",
    endpoint_id=EP_APOGEE_K,
    path="/K/scratch/gen_scripts/",
)
apogee_collected_outputs_folder_bookmark = Bookmark(
    bookmark_id="f7696a4c-b08f-11f1-82d7-02ce27bde401",
    name="Apogee - K - CollectedOutputs",
    endpoint_id=EP_APOGEE_K,
    path="/K/scratch/collected_outputs/",
)
apogee_collected_figures_folder_bookmark = Bookmark(
    bookmark_id="",
    name="Apogee - K - CollectedFigures",
    endpoint_id=EP_APOGEE_K,
    path="/K/scratch/collected_figures/",
)
apogee_data_folder_bookmark = Bookmark(
    bookmark_id="",
    name="Apogee - W - Data",
    endpoint_id=EP_APOGEE_LEGACY,
    path="/W/Data/",
)

lab_RDLU0039_CollectedOutputs = Bookmark(
    bookmark_id="2cd4df1e-3f94-11ef-9638-453c3ae125a5",
    name="RDLU0039_DibaLabWorkstation - Collected Outputs",
    endpoint_id=EP_LAB,
    path="/home/halechr/FastData/collected_outputs/",
)
lab_RDLU0039_gen_scripts = Bookmark(
    bookmark_id="295f306c-3f96-11ef-888b-2b3122c1d121",
    name="RDLU0039_DibaLabWorkstation - gen_scripts",
    endpoint_id=EP_LAB,
    path="/home/halechr/FastData/gen_scripts/",
)
lab_RDLU0039_data = Bookmark(
    bookmark_id="20d34336-3f94-11ef-9638-453c3ae125a5",
    name="RDLU0039_DibaLabWorkstation - FastData",
    endpoint_id=EP_LAB,
    path="/home/halechr/FastData/",
)

rMBP_collected_outputs = Bookmark(
    bookmark_id="ec5514de-3f9f-11ef-b849-1dd816fe311b",
    name="Pho Personal Laptop - collected_outputs",
    endpoint_id=EP_RMBP,
    path="/Users/pho/data/collected_outputs/",
)
rMBP_gen_scripts = Bookmark(
    bookmark_id="2d8a8110-43af-11ef-b84e-1dd816fe311b",
    name="Pho Personal Laptop - gen_scripts",
    endpoint_id=EP_RMBP,
    path="/Users/pho/data/gen_scripts/",
)
rMBP_data_folder = Bookmark(
    bookmark_id="e44c77aa-3f9f-11ef-b849-1dd816fe311b",
    name="Pho Personal Laptop - Data",
    endpoint_id=EP_RMBP,
    path="/Users/pho/data/",
)


@define(slots=False)
class RemoteProfile:
    """Named Great Lakes remote source layout."""

    name: RemoteName
    data: Bookmark
    gen_scripts: Bookmark
    collected_outputs: Bookmark
    collected_figures: Optional[Bookmark] = field(default=None)
    temp_individual_posteriors: Optional[Bookmark] = field(default=None)


@define(slots=False)
class DestProfile:
    """Named local/lab destination layout."""

    name: DestName
    gen_scripts: Bookmark
    collected_outputs: Bookmark
    data: Optional[Bookmark] = field(default=None)
    collected_figures: Optional[Bookmark] = field(default=None)


_REMOTE_PROFILES: Dict[RemoteName, RemoteProfile] = {
    "scratch": RemoteProfile(
        name="scratch",
        data=gl_Scratch_data_folder_bookmark,
        gen_scripts=gl_Scratch_gen_scripts_bookmark,
        collected_outputs=gl_Scratch_collected_outputs_bookmark,
        collected_figures=gl_Turbo_collected_figures_bookmark,
        temp_individual_posteriors=gl_Scratch_temp_individual_posteriors_bookmark,
    ),
    "turbo": RemoteProfile(
        name="turbo",
        data=lab_Turbo_data_folder_bookmark,
        gen_scripts=gl_Turbo_gen_scripts_bookmark,
        collected_outputs=lab_Turbo_collected_outputs_bookmark,
        collected_figures=gl_Turbo_collected_figures_bookmark,
        temp_individual_posteriors=lab_Turbo_temp_individual_posteriors_bookmark,
    ),
}

_DEST_PROFILES: Dict[DestName, DestProfile] = {
    "apogee": DestProfile(
        name="apogee",
        gen_scripts=apogee_gen_scripts_folder_bookmark,
        collected_outputs=apogee_collected_outputs_folder_bookmark,
        data=apogee_data_folder_bookmark,
        collected_figures=apogee_collected_figures_folder_bookmark,
    ),
    "lab": DestProfile(
        name="lab",
        gen_scripts=lab_RDLU0039_gen_scripts,
        collected_outputs=lab_RDLU0039_CollectedOutputs,
        data=lab_RDLU0039_data,
    ),
    "rmbp": DestProfile(
        name="rmbp",
        gen_scripts=rMBP_gen_scripts,
        collected_outputs=rMBP_collected_outputs,
        data=rMBP_data_folder,
    ),
}


def get_remote_profile(name: RemoteName = "scratch") -> RemoteProfile:
    """Return a named Great Lakes remote profile (`scratch` or `turbo`)."""
    try:
        return _REMOTE_PROFILES[name]
    except KeyError as err:
        raise ValueError(f"Unknown remote profile {name!r}; expected one of {sorted(_REMOTE_PROFILES)}") from err


def get_dest_profile(name: DestName = "apogee") -> DestProfile:
    """Return a named destination profile (`apogee`, `lab`, or `rmbp`)."""
    try:
        return _DEST_PROFILES[name]
    except KeyError as err:
        raise ValueError(f"Unknown dest profile {name!r}; expected one of {sorted(_DEST_PROFILES)}") from err


def dest_label(name: DestName) -> str:
    """Short label used in transfer task titles (e.g. Apogee)."""
    return {"apogee": "Apogee", "lab": "Lab", "rmbp": "rMBP"}[name]
