# Review: Managing_E3SM_Data_Publication_v0.5.md

Scope: thoroughness (gaps) and consistency (internal contradictions, naming, paths, formatting). Line numbers refer to the v0.5 file.

## 1. Critical consistency errors (fix first)

| # | Location | Issue | Suggested fix |
|---|----------|-------|---------------|
| 1 | L1-2 vs filename | Title is "E3SM CMIP Production Guide"; file is "Managing_E3SM_Data_Publication"; no version/date for "v0.5" | Align title, filename, and add version line |
| 2 | L47, L1089+, L1556 | `conda-env/prod.yml` vs `prod.yaml` (Appendix, `dsm_generate_CMIP6.py`, Migration step 5). Repo contains only `conda-env/prod.yml` | Use `prod.yml` everywhere |
| 3 | L~1090 vs L~1520 | Tool named `latest_data_by_dsid` in the Magic Dataset ID section; repo/appendix tool is `latest_data_location_by_dsid.sh` | Rename; use `.sh` suffix consistently |
| 4 | Multiple | `parent`, `parent_native_dsid`, `parent_native_dsid.sh` used interchangeably; the alias `parent` is never defined in the alias list | Add alias to the .bashrc block or use full tool name |
| 5 | Archive section | `NERSC_Archive_Locator` (Core Resources, NERSC section), `NERSC_Archive_Map` (NERSC Long-Term Storage, `dsm_manage_CMIP6_production.py` appendix entry) and `Archive_Locator` (`archive_path_mapper.py`) are three names for one file | Standardize on `NERSC_Archive_Locator` |
| 6 | Appendix `archive_path_mapper.py` | Refers to `[ARCHIVE_MANAGEMENT]/Archive_Locator` (not NERSC_Archive_Locator) | See #5 |
| 7 | Hard-coded paths | Chrysalis paths (`/lcrc/group/e3sm2/DSM/...`) in the root-paths section vs legacy `/p/user_pub/e3sm/staging/...` in the Magic ID suggestion, appendix, `ensure_status_file_for_dsid.sh`, and `archive_extraction_service.py` | Use `[TAG]` placeholders; mark legacy (LLNL) paths as such, or remove |
| 8 | Magic ID section | Instructs setting `DSM_GETPATH` in `.bashrc` a *second* time (already given in the Root Paths section, and a *third* time in the Appendix) with a different path | Single canonical instruction; reference it elsewhere |
| 9 | Root paths vs Migration | `[STAGING]`, `[DSM_STAGING]`, and `DSM_STAGING` all used; `[STAGING]/Relocation` vs `[DSM_STAGING]/Relocation`. `RELOC/DSM/STAGING/Relocation/...` vs `RELOC/STAGING/Relocation/...` in the same step list | Use `[DSM_STAGING]` (the defined tag); fix the RELOC path inconsistency |
| 10 | `.dsm_get_root_path.sh` vs `dsm_get_root_path.sh` | Hidden/non-hidden name varies; repo file `datasm/Relocation/dsm_get_root_path.sh` is not hidden and deployed copy is | Explain that deployment renames it |
| 11 | Ensemble table (metadata section) | `historical_0161` → `r12i1p1f1` but `historical_0171` and `0181` are both `r13i1p1f1` (duplicate r13). Sequence implies 0161→r11, 0171→r12, 0181→r13. Also ens11 should be r11 | Verify against CMIP6-Metadata and correct; duplicates would be a real data error |
| 12 | Same table | Table "Ensemble" column (ens6=0301 r6 … ens25=0091 r25) vs prose claim that r1..r5 are the majors and r6..r25 interspersed; ens6=0301 is described as non-major yet r6 equals ens6 | Clarify wording |
| 13 | Metadata text | "subtracting 1 from the `_nnnn` value in the parent ensemble name" – the example uses the *historical* case's own branch year (0251) relative to piControl. Wording confuses "parent" and "child" | Rephrase: branch year of the child case, expressed against the parent (piControl) timeline |
| 14 | Metadata text | Example JSON says `"parent_time_units": "days since 0001-01-01"`, "history" is called a "Case ID" but is formally a `history` attribute containing case id | Minor wording |
| 15 | Archive_Map description | "Each line has format `<Campaign>,<native_dataset_id>,<local path>,<pattern>`" (4 fields) – consistent with later text, but the NERSC section says "Archive_Map lines have 4 fields, the third field being local path" – consistent; however `Standard_Datatype_Extraction_Patterns` lines have 4-5 comma fields with trailing `,,` on some (e.g. `atmos.native.fixed`), undocumented | Document the field layout of `Standard_Datatype_Extraction_Patterns` |
| 16 | Dataset spec section | "over 80 experiment branches", "17 unique resolution specs" (main text) vs "reduced from about 60 to 12 as of v3 models" (`dsspec_contract.py`) | Reconcile counts or date them |
| 17 | Dataset spec section | "5200+ lines" presumably dated | Date-stamp or drop |
| 18 | Job tickets / run records | `RUN_RECORDS` (Operations), `RUN_REPORTS` (Monitoring and `produce_dsid_run_record.sh`), `Run_Reports/` (cleanup tar example) | Standardize on `RUN_RECORDS` for the directory; decide whether `Run_Reports/` is a separate archive dir and say so |
| 19 | LOCK dir | `LOCK_<YYYYMMDD>` (text) vs `LOCK-yyyymmdd` (appendix `dsm_manage_CMIP6_production.py`) | Use underscore |
| 20 | `run_dsm_manager.sh` | Described as "overflow logging … calls dsm_manage_CMIP6_production.py" but it is not in `datasm/tools` and not in the appendix; same for `run_dsm_manager_altlock.sh` and `zquickcheck.sh` (the appendix is also missing them) | Document location/deploy path and add to Appendix |
| 21 | `dsm_manage_CMIP6_production.py` appendix | Says Globus transfer is launched "via zstash check"; main text says "zstash/Globus operations" | Clarify actual mechanism |
| 22 | Mapfile section | Says "`dsm_generate_mapfiles.sh`" in appendix; main text says only "the appropriate mapfile generation script" and "appropriate publication script" without naming them | Name them explicitly (and the publish script, which is absent entirely from the Appendix) |
| 23 | `.mapfile-<version>.map` | Main text OK; however `dsm_generate_checksum_manifest.py` default output `<dataset_id>.map` differs, noted only in passing | Add note |
| 24 | Typo-induced command errors | `is ~/.tools` (should be `ls`), `~./tools/...` (should be `~/.tools/...`) in three commands, `cp ~./tools/<tool>` lacks a destination | Fix |
| 25 | Preface (L~25-27) | Escaped `\"` and trailing `\` line-breaks from Word/pandoc conversion remain throughout (`\"archives\"`, `\<ModelVersion\>`, `\[STAGING_TOOLS\]`, `\*`) | Clean up the markdown |
| 26 | Parent alias example | Example uses `parent …` then says alias for `parent_native_dsid.sh`; later `parent_native_dsid <cmip_dsid>` without `.sh` and a `[STAGING_TOOLS]/` prefix | Standardize |
| 27 | Figure references | "Figure 1" referenced, but figures use `![: caption]` plus a separate backtick "[CAPTION: …]" line; no numbering | Number captions or remove "Figure 1" reference |
| 28 | Pandoc image attributes | `{width="6.5in" height="3.69in"}` and a broken line-wrapped attribute for the contracted example | Remove or fix for GitHub rendering |
| 29 | Heading levels | "General Globus Transfer Procedure" and "First-time Globus Use" are `##` but sit inside `####` "Dataset Transfers to ESGF Datanode"; "The Magical Dataset ID" and "Dataset Status Files" are `##` under "Managing the Publication" context | Fix hierarchy |
| 30 | Heading `CMIP_CMOR_TABLES` | The text immediately after says "However, when you git-clone datasm, there are a number of resources that must be deployed manually" and then a different section follows; orphaned sentence | Move or rewrite |
| 31 | Sentence fragments | "Each such case will require its own metadata file" (no period/instruction on how to create); "See" (end of `datasm_pp_sourceroot.sh`) dangling; "(Need to describe how to process publication logfile for errors.)" is a TODO left in text | Complete or mark as TODO |
| 32 | Credential exposure | The ESGF config appendix includes `globus_uuid`, `index_UUID`, `pid_creds` with user, and a (redacted) password field | Verify no secret is present; consider removing `pid_creds` block or referencing a protected location |
| 33 | ESGF config appendix | Formatted as blockquote with escaped HTML URL (`%7b%7d`, `\|`) so it cannot be copy-pasted | Use a fenced yaml block |
| 34 | Config path mismatch | Main text: `~/.esg/esg_<site>.yaml` ("esg_anl.yaml"); config shows `data_roots: /lcrc/...: user_pub_work` while text says new datanode path `css03_data/CMIP6-E3SM-Ext/` (with `user_pub_work` "legacy"). Config appears pre-`css03_data` | Update config to current, or state which is current |
| 35 | Decoupled/Unified | "Currently, Argonne employs the Decoupled configuration" – but `PUBLICATION_DATA:/lcrc/.../css03_data` is a locally-accessible path suggesting data is visible from the warehouse; `datasm_pp_sourceroot.sh` text speaks of access conditions | Clarify |

## 2. Technical accuracy / content issues

- **h-code example (L~690-715):** `aveflag_pertape` is misspelled (should be `avgflag_pertape`; the example itself uses `avgflag_pertape`). The deduced mapping ends with `h5 = mon_cosp ?` – unresolved question mark, and `nhtfrq=0` for h5 would not give "mon_cosp" without further reasoning; the Standard_Datatype table maps `day_cosp` to `h5`. Conflict: `mon_cosp` vs `day_cosp`. `nhtfrq=-1, mfilt=720` is hourly, 30 days/file – yes `1hr_snap`, but the table lists `h4` as 3hr in CRYO-v1 (different campaigns). Say explicitly that the example is illustrative. Also "Ply each run script" is odd wording ("Inspect").
- **h-code in the table:** `atmos.native.3hr_snap` → `h2`; `6hr_snap` → `h2` (different campaigns) fine, but `atmos.native.6hr` DECK-v3 → `h2` while example says h2 is `6hr` — consistent. OK.
- **Extraction pattern table:** `atmos.native.fixed` line ends with `,,` (extra comma); `ocean.native.fixed` has two `namefile` variants (`mpas-o_in`, `mpaso_in`) – fine but should be noted.
- **Dataset ID formats:**
  - Native: `Project.ModelVersion.Experiment.Resolution.Realm.Grid.DataType.Freq.Ensemble` — the first example (`E3SM.1_0.1950-Control.0_25deg_atm_18-6km_ocean...`) has 9 fields OK. The earlier example in "The Model Output" (`E3SM.3_0.piControl.LR.atmos.native.model-output.mon.ens1`) is consistent.
  - Derivative examples (climo / time-series) use `Grid` = `180x360`, `DataType` = `climo|time-series`; format identical – OK.
  - CMIP example `CMIP6.CMIP.E3SM-Project.E3SM-2-0.historical.r3i1p1f1.3hr.pr.gr`: table `3hr` valid; others fine.
  - Statement "The r-value in the VariantLabel corresponds to the native Ensemble number" conflicts with the metadata table (ens11 → r12, etc.). Soften: "usually equals".
- **Parent/child:** "N to 1" relationship wording: CMIP datasets are N-per-native; OK, but the bold block is placed before the three-tree list and is repeated conceptually later; consolidate.
- **Archive retrieval flow:** The text states Archive_Map's third field is "(zstash case archive location, if present)" while in the NERSC section "Whether or not that archive is present locally" – clarify that the path is mandatory even if absent (used only for basename).
- **DataSize "in TB"** – note unit also in the example (39, 12, 13) which seem TB; confirm. "NATV_LINK" vs example header `CMIP_link,NATV_link` – case mismatch.
- **Derivatives conf:** "Each line consist of 5 CSV fields" (typo: consists). The example lists no `sea-ice` `MASK`; appendix tool `derivative_conf.sh` returns `hrz_atm_map_path`, `mapfile`, `region_file`, `file_pattern`, `case_finder`, but the config types are `CASE_FINDER`, `FILE_SELECTOR`, `REGRID`, `MASK` – mapping between them is undocumented. Also the appendix refers to both `derivatives_conf.sh` (in `cmip6_parameters.sh`) and `derivative_conf.sh` (heading).
- **CMOR tables:** "cd to `[STAGING_RESOURCE]/cmor` and git clone" – but `cmip6-cmor-tables` was also listed in the github-repos list under your personal `~/gitrepo`; clarify which is authoritative, and that the ESGF config `cmor_path` points to `Resource/cmor/cmip6-cmor-tables/Tables`.
- **Hung job rule:** "5 times the average" – confirm against code; no mention of what status the dataset ends in.
- **`zquickcheck.sh` semantics:** "If any line other than the last … reports NO_RESULTS" — the example output shows `rsdt` as the last/in-progress entry; also "RUN_REPORTS" naming (see #18).
- **Status files:** Statuses (extracted, validated, generated, published) named but the actual status vocabulary (e.g. `STAGE:...:PASS`) and how they "condition potential operations" is never shown. Add an example status file and list of valid states, since the Preface says state files still drive go/no-go decisions.
- **Publication CMIP6-E3SM-Ext section:** "(via symlink?)" is a tentative statement followed later by a definitive statement that a symlink *is* used; remove the "?" and state the exact command (`ln -s CMIP6 [STAGING_DATA]/CMIP6-E3SM-Ext`). Also says "Eagle Data Node" while config says `eagle.alcf.anl.gov`; fine, but "mip-era"/"mip_era" and "Project (mip_era)" spelled inconsistently.
- **"Publication Operations (NOTE)":** says `verify_publication` utility; appendix names `datasm_verify_publication.py`.
- **Unpublish tool:** the appendix includes the caveat about ESGF federation (Jan 2026); the main text never mentions unpublish/retraction at all. Add procedure.
- **Local_Deployment.sh vs ESGF:** "Local_Deployment_Diff.sh" mention is good; however the 'MANIFEST' file in tools is referenced only in the migration appendix – mention in the main Tools section.
- **`datasm` application:** Preface of section says the app "has fallen out of use" – but conda/pip steps still imply it; ok. "datasm" vs "DSM" vs "DataSM" vs "Data State Machine" used inconsistently (suggest a one-time glossary).
- **Screen section:** "`kill -9`" recommended; prefer `screen -X -S <name> quit`. `ps gx` is non-standard (`ps gx` BSD-style works, but note). "To actually kill the screen session, it must be attached when you issue exit" – add the alternative.
- **Conda section:** "environments inherit utilities from base" is generally not true for conda envs (environments are isolated; only PATH leaks). Reword. Also `conda env create -n <name> -f` uses `prod.yml` – OK. "activate" in migration step 5 should be `conda activate`.
- **Github repos list:** `e3sm_data_docs`, `CMIP6-Metadata`, `SimulationScripts` (used later in h-code procedure, not in the list). `cmip6-cmor-tables` marked `[-]` but also said to be cloned into `[STAGING_RESOURCE]/cmor`. `zstash.git` has `.git` suffix while others do not (cosmetic).
- **Sentence in "About datasm":** "Being primarily responsible … you are the primary developer" – tone/role-specific; fine but unspecific to a successor.
- **"Process Automation Support"** lists 5 core resources; "Standard_Datatype_Extraction_Patterns" and `.dsm_root_paths` are also core (the appendix lists them as important). Add to the list/figure.

## 3. Thoroughness gaps (missing content)

1. **End-to-end quick-start / checklist** for a new wave (update dataset_spec → Archive_Map → Locator → derivatives.conf → metadata → test run → production → authorization → publication). Currently scattered.
2. **Publication commands are not given**: mapfile-generation and publication scripts are only described as "appropriate script". Provide exact invocations, expected outputs, log locations, and error handling (explicit TODO at "Need to describe how to process publication logfile for errors").
3. **Globus**: the generic procedure is boilerplate; missing E3SM-specific endpoint names/UUIDs (or where to find them), the `globus_cli` command used by DSM, how to check transfer status, and the destination path layout.
4. **Unpublish / retraction / versioning** policy; what to do when a dataset needs a new version after publication.
5. **Validation**: no description of checks done on generated CMIP files (e.g., CMOR checks, file counts vs expected year range, `tell_years_dsid.py` usage in verification).
6. **Troubleshooting**: common failure signatures (slurm I/O failures, hung decades, missing regrid maps, metadata version/"midnight" problem, Globus auth expiry) with remedies.
7. **Slurm/HPC specifics**: partitions, account, node counts, where configured; not stated.
8. **Environment / site matrix**: which of Chrysalis (LCRC), NERSC, LLNL, ALCF Eagle is used for what; Argonne vs legacy LLNL (`/p/user_pub`) deployments.
9. **Testing and TEST/WORK run modes**: described only in the appendix (`dsm_generate_CMIP6.py`); promote to Operations, including `--dryrun`.
10. **Adding a new model version/resolution**: steps for adding a map/mask, adding to `derivatives.conf`, adding experiments to dataset_spec with an example diff, and running `dsspec_contract/expand` (no usage workflow shown, only description).
11. **Native (non-CMIP) E3SM publication**: Preface says E3SM native publication is in scope; the guide covers only CMIP6. State explicitly if out of scope.
12. **Permissions / ownership** of shared DSM directories, group settings, disk-space quotas, inode management beyond RUN_RECORDS.
13. **Backup/recovery** of resources (dataset_spec, Archive_Map, etc.) and version control policy for deployed-but-not-committed changes beyond `Local_Deployment_Diff.sh`.
14. **Glossary** (warehouse, wave, case, native, CMORize, RRM, mapfile, datanode, index node, HPSS, DSM/datasm).
15. **Table of contents** and cross-reference links (the repo has a `docs/TOC` file; the guide has none). The section "DSM Operations" is referenced via bold text only.
16. **Appendix: DSM Tools** is flagged "needs serious update for Argonne workflow and v3 processing". Missing from Appendix: `run_dsm_manager.sh`, `run_dsm_manager_altlock.sh`, `zquickcheck.sh`, `parent`/aliases, publish script, Globus transfer script, `set_datafile_metadata_textvalue_by_dsid_list.sh`, `datasm_extract_from_archive.sh`, `list_*` aliases. Conversely, `archive_extraction_service.py` and `datasm_pp_sourceroot.sh` describe legacy LLNL behaviour (`/p/user_pub`) and appear obsolete.
17. **Documents contributions/contacts**: who to ask for ESGF config help (ESGF contact), owners of each repo, and release cadence for e3sm_to_cmip.
18. **Security**: how/where secrets (PID creds, Globus tokens) are stored.

## 4. Style / editorial

- Mixed voice: "you" (second person), "I will deduce", "one must", "we". Standardize on second person.
- Mixed markup: backticks around indented single lines, raw 4-space code blocks, and fenced blocks; Word-conversion artifacts (`\"`, `\<`, `\[`, trailing `\`).
- Capitalization: DSM Manager / dsm_manager; "warehouse" / "Warehouse"; "dataset_id" / "dsid" / "DSID" / "dataset ID".
- Typos: "extaction", "apace" (space), "[ARCHIVE_MANANGEMENT]]" (double bracket, misspelled), "asychronously/asychronicity", "yange", "consist of", "in" for "is" ("whose data in then sought"), "else return" / "of else return", "if updated" (is updated), "directory/" (trailing slash then period), "Github" vs "GitHub", "supercomputer" in NERSC expansion (National Energy Research Scientific Computing Center), "esgpublish" vs "esgpublisher" vs "esg-publisher" vs "ESGFPUB".
- Repeated content: asynchronous-ticket improvement note appears twice (NERSC Archive Locator section and `dsm_manage_CMIP6_production.py` appendix); `metadata_version.py` midnight note appears twice (`locate_user_metadata_for_dsid.sh` and `metadata_version.py`); `DSM_GETPATH` setup appears three times; Conda/pip environment requirements appear in three places.
- Future-looking or opinionated text ("This should be remedied …", "overly ambitious (and overly optimistic)") belongs in a Known Issues / Roadmap section, not operational instructions.
- Dates: "April 2026" (title) but the document mentions Dec 2025 examples and Jan 2026 ESGF changes; add last-updated date and version history.

## 5. Recommended priority

1. Fix factual/command errors: items 2, 3, 5, 11, 18, 19, 24, 32, plus `avgflag_pertape` / `mon_cosp` inconsistency.
2. Fill publication gaps (mapfile + publish commands, log checking, verification, unpublish).
3. Consolidate duplicated setup instructions and normalize path notation to `[TAG]` placeholders.
4. Add TOC, glossary, wave-checklist, troubleshooting.
5. Refresh Appendix: DSM Tools against the actual contents of `datasm/datasm/tools/`.
6. Clean pandoc/Word artifacts and heading hierarchy.

## 6. Verification notes

Checked against the repository: `conda-env/` contains only `prod.yml`; `datasm/tools/` contains `latest_data_location_by_dsid.sh` (no `latest_data_by_dsid`), `parent_native_dsid.sh`, `Local_Deployment.sh`, `Local_Deployment_Diff.sh`, and `MANIFEST`; `run_dsm_manager.sh` and `zquickcheck.sh` are not in `datasm/tools/`; `datasm/Relocation/` contains the non-hidden `dsm_get_root_path.sh` and `dsm_root_paths`; all five images referenced in the guide exist under `docs/media/` (the sixth, publication configurations, also exists). Items not verified against code (e.g., the 5x hung-job threshold, branch-time table values) are flagged as "confirm".
