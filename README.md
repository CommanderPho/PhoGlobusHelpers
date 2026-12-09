# PhoGlobusHelpers
A series of helpers to help the lab with Globus Endpoint related tasks

https://github.com/globus/native-app-examples
https://github.com/globus/globus-cli

To get started, just run `uv sync --all` in your terminal.

## Documentation
- [Globus FUSE Mount](docs/globus_fuse_mount.md) - Learn how to mount remote Globus endpoints locally using FUSE.
- [Globus Notes](docs/GlobusNotes.md) - Installing/Configuring Globus Connect Personal on Linux and transferring files.

## Headless Great Lakes transfers

Programmatic Scratch→Apogee (default) copies that match the notebook tags `run-copy-logs` and `run-copy-collected-outputs`.

**One-time interactive login** (caches UserApp refresh tokens on this machine):

```bash
uv run python scripts/copy_gen_scripts_logs.py --login --dry-run
```

**Submit transfers and exit** (uses cached tokens; no browser):

```bash
uv run python scripts/copy_gen_scripts_logs.py
uv run python scripts/copy_collected_outputs.py --filter "name:~*.csv,~*.png"
```

**Check task status:**

```bash
uv run python scripts/globus_task_status.py <task_id>
```

Library entry points: `phoglobushelpers.lab_transfers.copy_gen_scripts_logs` / `copy_collected_outputs`, bookmark profiles in `phoglobushelpers.lab_bookmarks`. CLI flags: `--source scratch|turbo`, `--dest apogee|lab|rmbp`, `--dry-run`, `--wait`, `--login`.


## TODO
- [ ] authentication for FUSE mount should follow the newer https://globus-sdk-python.readthedocs.io/en/stable/authorization/globus_app/apps.html pattern rather than the older fair-research-use pattern.


# Bookmarks
```
(phoglobushelpers-py3.11) C:\Users\pho\repos\PhoGlobusHelpers>globus bookmark list
Name                                                         | Bookmark ID                          | Endpoint ID                          | Endpoint Name                                        | Path
------------------------------------------------------------ | ------------------------------------ | ------------------------------------ | ---------------------------------------------------- | ------------------------------------------------------------------------------
Diba Lab Workstation 2022 - Cloud                            | 3844ee50-9826-11ed-a849-256017f36728 | f418ea94-07aa-11ed-8d83-a54cf61939f8 | Diba Lab Workstation 2022                            | /home/halechr/cloud/
Diba Lab Workstation 2022 - Cloud - MED-DibaLabDropbox       | 3995215e-b76a-11ed-a982-5f0e34a3cc4f | f418ea94-07aa-11ed-8d83-a54cf61939f8 | Diba Lab Workstation 2022                            | /home/halechr/cloud/Dropbox_Diba_Shared/MED-DibaLabDropbox/
Diba Lab Workstation 2022 - Cloud - MED-DibaLabDropbox/Data/ | 561e4ad0-b76a-11ed-a982-5f0e34a3cc4f | f418ea94-07aa-11ed-8d83-a54cf61939f8 | Diba Lab Workstation 2022                            | /home/halechr/cloud/Dropbox_Diba_Shared/MED-DibaLabDropbox/Data/
Diba Lab Workstation 2022 - greatlakes homedir               | 55246d18-9ce3-11ed-b577-33287ee02ec7 | f418ea94-07aa-11ed-8d83-a54cf61939f8 | Diba Lab Workstation 2022                            | /media/MAX/greatlakes_halechr/
Diba Lab Workstation 2022 - MAX                              | f7bd6c36-9825-11ed-a849-256017f36728 | f418ea94-07aa-11ed-8d83-a54cf61939f8 | Diba Lab Workstation 2022                            | /media/MAX/Data/
kdiba DataDen Data                                           | 431c951e-96c6-11ed-9b93-19370d280681 | ab65757f-00f5-4e5b-aa21-133187732a01 | UMich ARC Non-Sensitive Data Den Volume Collection   | /umms-dibalab/Data/
KDIBA Lab Turbo                                              | 8ce139f8-9d46-11ed-a2a2-8383522b48d9 | 8c185a84-5c61-4bbc-b12b-11430e20010f | UMich ARC Non-Sensitive Turbo Volume Collection      | /umms-kdiba/
UMich Diba Turbo - Pho Directory                             | 99ce1e08-bdf1-11ed-8cec-f9fa098153fc | 8c185a84-5c61-4bbc-b12b-11430e20010f | UMich ARC Non-Sensitive Turbo Volume Collection      | /umms-kdiba/Pho/
umich#greatlakes - halechr home folder                       | b0569b9c-2558-11ec-a0a7-6b21ca6daf73 | e0370902-9f48-11e9-821b-02b7a92d8e58 | umich#greatlakes                                     | /~/

Name                                                         | Bookmark ID                          | Endpoint ID                          | Endpoint Name                                        | Path                                                                          
------------------------------------------------------------ | ------------------------------------ | ------------------------------------ | ---------------------------------------------------- | ------------------------------------------------------------------------------
aleinbook-linux - PhoPy3DPositionAnalysis                    | 9a8eccc8-2558-11ec-a0a7-6b21ca6daf73 | c3a90494-2555-11ec-a47d-a50ad076c282 | aleinbook-linux                                      | /~/repo/PhoPy3DPositionAnalysis/                                              
Apogee greatlakes_halechr Folder                             | caf6bf20-9c14-11ed-a29d-8383522b48d9 | 84991054-07b4-11ed-8d83-a54cf61939f8 | Apogee                                               | /W/Data/greatlakes_halechr/                                                   
Apogee Personal Dropbox Active                               | e1ef1556-4985-11ed-89d5-ede5bae4f491 | 84991054-07b4-11ed-8d83-a54cf61939f8 | Apogee                                               | /E/Dropbox (Personal)/Active/                                                 
Apogee R VMs                                                 | 4152f10a-a17b-11ed-a2a4-8383522b48d9 | 84991054-07b4-11ed-8d83-a54cf61939f8 | Apogee                                               | /R/FastSwap/Virtual Machines/                                                 
Cubix Win10 PhoPy3DPositionAnalysis2021                      | 78ca952e-2586-11ec-9e35-3df4ed83d858 | 6d0251c4-2585-11ec-9e35-3df4ed83d858 | Cubix Win10                                          | /~/repos/PhoPy3DPositionAnalysis2021/                                         
Cubix Win10 - PhoPy3DPositionAnalysis2021 - data             | e5c8531c-3b77-11ec-adf2-0748e6f5ffe3 | 6d0251c4-2585-11ec-9e35-3df4ed83d858 | Cubix Win10                                          | /~/repos/PhoPy3DPositionAnalysis2021/data/                                    
Diba Lab Workstation 2022 - Cloud                            | 3844ee50-9826-11ed-a849-256017f36728 | f418ea94-07aa-11ed-8d83-a54cf61939f8 | Diba Lab Workstation 2022                            | /home/halechr/cloud/                                                          
Diba Lab Workstation 2022 - Cloud - MED-DibaLabDropbox       | 3995215e-b76a-11ed-a982-5f0e34a3cc4f | f418ea94-07aa-11ed-8d83-a54cf61939f8 | Diba Lab Workstation 2022                            | /home/halechr/cloud/Dropbox_Diba_Shared/MED-DibaLabDropbox/                   
Diba Lab Workstation 2022 - Cloud - MED-DibaLabDropbox/Data/ | 561e4ad0-b76a-11ed-a982-5f0e34a3cc4f | f418ea94-07aa-11ed-8d83-a54cf61939f8 | Diba Lab Workstation 2022                            | /home/halechr/cloud/Dropbox_Diba_Shared/MED-DibaLabDropbox/Data/              
Diba Lab Workstation 2022 - GDrive Diba Shared               | ba158112-dfd2-11ed-9b9b-c9bb788c490e | f418ea94-07aa-11ed-8d83-a54cf61939f8 | Diba Lab Workstation 2022                            | /media/MAX/cloud/GDrive_Diba_Shared/Data/                                     
Diba Lab Workstation 2022 - greatlakes homedir               | 55246d18-9ce3-11ed-b577-33287ee02ec7 | f418ea94-07aa-11ed-8d83-a54cf61939f8 | Diba Lab Workstation 2022                            | /media/MAX/greatlakes_halechr/                                                
Diba Lab Workstation 2022 - MAX                              | f7bd6c36-9825-11ed-a849-256017f36728 | f418ea94-07aa-11ed-8d83-a54cf61939f8 | Diba Lab Workstation 2022                            | /media/MAX/Data/                                                              
kdiba DataDen Data                                           | 431c951e-96c6-11ed-9b93-19370d280681 | ab65757f-00f5-4e5b-aa21-133187732a01 | UMich ARC Non-Sensitive Data Den Volume Collection   | /umms-dibalab/Data/                                                           
KDIBA Lab Turbo                                              | 8ce139f8-9d46-11ed-a2a2-8383522b48d9 | 8c185a84-5c61-4bbc-b12b-11430e20010f | UMich ARC Non-Sensitive Turbo Volume Collection      | /umms-kdiba/                                                                  
NYU Langone Health DTN1 - Buzsakilab Public Datasets         | 034e1614-3c19-11ec-90c8-7fa38c35632a | 188a6110-96db-11eb-b7a9-f57b2d55370d | NYU Langone Health DTN1 - Buzsakilab Public Datasets | /                                                                             
Pho Personal Laptop - Hiro_Datasets                          | 0bc636fc-3997-11ec-9f1c-db52857db67d | 20c84240-1eb1-11eb-81b7-0e2f230cc907 | Pho Personal Laptop                                  | /Volumes/iNeo/Data/Rotation_3_Kamran Diba Lab/DataProcessingProject/          
Pho Personal Laptop - PhoMatlabDataScripting Exported Data   | bc4aa210-3b77-11ec-adf2-0748e6f5ffe3 | 20c84240-1eb1-11eb-81b7-0e2f230cc907 | Pho Personal Laptop                                  | /~/repo/Python Projects/PhoNeuronGillespie2021CodeRepo/PhoMatlabDataScripting/
Pho Personal Laptop - PhoPy3DPositionAnalysis                | 8f77467e-2558-11ec-a0a7-6b21ca6daf73 | 20c84240-1eb1-11eb-81b7-0e2f230cc907 | Pho Personal Laptop                                  | /~/repo/Python Projects/PhoPy3DPositionAnalysis/                              
UMich Diba Turbo - Pho Directory                             | 99ce1e08-bdf1-11ed-8cec-f9fa098153fc | 8c185a84-5c61-4bbc-b12b-11430e20010f | UMich ARC Non-Sensitive Turbo Volume Collection      | /umms-kdiba/Pho/                                                              
umich#greatlakes - halechr home folder                       | b0569b9c-2558-11ec-a0a7-6b21ca6daf73 | e0370902-9f48-11e9-821b-02b7a92d8e58 | umich#greatlakes                                     | /~/                                                                           
umms-dibalab DataDen                                         | bef81650-96c5-11ed-9b93-19370d280681 | ab65757f-00f5-4e5b-aa21-133187732a01 | UMich ARC Non-Sensitive Data Den Volume Collection   | /umms-dibalab/

```


# File Manager Links:

https://app.globus.org/file-manager?destination_id=cee0aaec-3e3b-11ef-9637-453c3ae125a5&destination_path=%2Fmedia%2Fhalechr%2FBETAMAX%2FData%2F&origin_id=8c185a84-5c61-4bbc-b12b-11430e20010f&origin_path=%2Fumms-kdiba%2FData%2F&two_pane=true


# Turbo Logs to Lab Logs
https://app.globus.org/file-manager?destination_id=cee0aaec-3e3b-11ef-9637-453c3ae125a5&destination_path=%2Fhome%2Fhalechr%2FFastData%2Fgen_scripts%2F&origin_id=8c185a84-5c61-4bbc-b12b-11430e20010f&origin_path=%2Fumms-kdiba%2FData%2FOutput%2Fgen_scripts%2F&two_pane=true

