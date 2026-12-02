# Review: Managing_E3SM_Data_Publication_v0.5.md (second review)

Scope: a fresh read of the current document (2475 lines). Selected script and file names were spot-checked against the repository (`datasm/tools`, `datasm/scripts`, `datasm/resources`, `datasm/Relocation`, `conda-env`).

## Summary

Since the last review the guide has improved. Most of the earlier consistency fixes are in (root-paths script name, `Standard_Datatype_Extraction_Patterns`, `parent_native_dsid`, the tar-extract and import examples, the `caselogs/` indentation). The new CMIP6-E3SM-Ext section and the Globus procedures also help. The remaining problems are:

1. The publication half is still thin and its names are inconsistent.
2. Several names conflict with the code.
3. The document has no way to confirm that the tools it names exist.

## Strengths

- Clear motivation: native vs. CMIP data, and the N-to-1 parent/child relationship.
- The Root Paths system and "Magical Dataset ID" sections are good organizing concepts, with concrete examples.
- The LOCK directory, hung-decade rule (5x average), monitoring (`zquickcheck.sh`, `dspilc`) and cleanup guidance are specific and practical.
- The "Publication Operations (NOTE)" correctly warns that a successful publish or transfer does not prove the files are downloadable.
- Candid notes on design limits (synchronous fetch/extract/generate).
- The CMIP6-E3SM-Ext section states the symlink approach as done.
- The relocation appendix is thorough, and it now has a "Step 0" for reconciling local tool changes.

## Still incomplete (highest priority)

1. **"Metadata Content and Format"** is still a `MUST EXPAND` placeholder (`branch_time_in_parent`, parent/child relationships). It is the only guidance for per-case metadata files.
2. **"Dataset Transfers to ESGF Datanode"** now has generic Globus steps, but it lacks the E3SM specifics:
   - endpoint names or UUIDs;
   - source and destination paths (`css03_data/CMIP6-E3SM-Ext/`);
   - whether `globus_cli` is scripted;
   - how to confirm completion.
   The first-time-use list is generic and could apply to any Globus user.
3. **Publication steps** never name a script. "Generating the Dataset Checksum Manifest" says "the appropriate mapfile generation script", and "Conducting publication" says "the appropriate publication script". The repo has `create_checksum_manifest_for_dsid.sh`, `dsm_generate_mapfiles.sh` and `dsm_generate_checksum_manifest.py`. `dsm_generate_mapfiles.sh` is not in the tools appendix. The publish wrapper is not identified anywhere. "(Need to describe how to process publication logfile for errors.)" is still open.
4. **Tools appendix** is still flagged "needs serious update". It has no entries for:
   - `zquickcheck.sh`, `run_dsm_manager*.sh`, `dspilc`/`dspi` (the last two appear only as aliases);
   - `latest_data_by_dsid`;
   - `dsm_generate_mapfiles.sh`;
   - `ds_paths_info_compact.sh`;
   - `Local_Deployment*.sh`;
   - `set_datafile_metadata_textvalue_by_dsid_list.sh`.
   The unpublish tool is noted as untested after ESGF federation.
5. **Unlocated scripts:** these are named in the text but were not found in `git ls-files`:
   - `run_dsm_manager.sh`, `run_dsm_manager_altlock.sh`, `zquickcheck.sh`;
   - `set_datafile_metadata_textvalue_by_dsid_list.sh`;
   - `latest_data_by_dsid`, `dsm_generate_CMIP.py`.
   Confirm each is deployed from somewhere tracked (for example, `tools/MANIFEST` or `Relocation/UserOps`), or document where it comes from.
6. **Stray "See" in `datasm_pp_sourceroot.sh`:** the entry ends in "See" with nothing after it.

## Inconsistencies and likely errors

| Topic | Issue |
|---|---|
| NERSC file name | Text and diagram say `NERSC_Archive_Locator` (lines ~280 and ~415, ~747). The code (`dsm_manage_CMIP6_production.py:195`) and `datasm/resources` use `NERSC_Archive_Map`. The tools appendix also says `NERSC_Archive_Map` (line ~1889). `archive_path_mapper` references `Archive_Locator`, which is a separate file in `resources`. Decide on one name per file and define the relationship between `Archive_Locator` and `NERSC_Archive_Map`. |
| `dsm_generate_CMIP.py` | Used at ~965 and ~1883; the real script is `dsm_generate_CMIP6.py`. |
| `dsm_manage_CMIP` | Used at ~564; the script is `dsm_manage_CMIP6_production.py`. |
| `RUN_REPORTS` vs `RUN_RECORDS` vs `Run_Reports` | `RUN_REPORTS` is used at ~1046 and ~2054 for the artifact that is otherwise `RUN_RECORDS`. The cleanup tarball directory `Run_Reports/` is a third name. Unify. |
| `[STAGING]` | Used at ~1479, ~1493, ~2428 and ~2429; the defined tag is `[DSM_STAGING]`. |
| Relocation paths | Step 2 uses `RELOC/DSM/STAGING/Relocation/...` and step 3 uses `RELOC/STAGING/Relocation/...`. These cannot both be right; the collection section shows `RELOC/<RootTag>/...`. |
| `prod.yml` vs `prod.yaml` | Early sections use `prod.yml`. The generate-tool note (~1856) and migration (~2453) use `prod.yaml`. The repo file is `prod.yml`. |
| `conda activate` | Migration step 5 uses `activate <env_name>`; should be `conda activate`. |
| `.bashrc` aliases and `~/.tools` | `is ~/.tools` should be `ls`. `~./tools/` should be `~/.tools/`. `alias list_e3sm="python /p/user_pub/..."` points at legacy paths. |
| Legacy paths | Chrysalis `/lcrc/...` paths are mixed with `/p/user_pub/e3sm/staging` (LLNL/legacy) in the Suggestion, appendix and tool descriptions. `archive_extraction_service.py` refers to `/p/user_pub/e3sm/archive/` and `datasm_extract_from_archive.sh`. That script was deleted in the working tree (`git status` shows it as `D`), so the description is stale. Mark or update. |
| Tool usage vs name | The text uses `parent`, `parent_native_dsid` and `parent_native_dsid.sh`, and `list_cmip`, `list_cmip6_dsids.py`. State once that these are aliases for the deployed scripts, and use the real name in code blocks. |
| Preface/Title | Title is "E3SM CMIP Production Guide" while the filename and scope cover native data, publication and relocation. The author line is dated "April 2026"; there is no changelog. |
| Subsection levels | "General Globus Transfer Procedure" and "First-time Globus Use" are `##` inside a `####` section; "ABOUT DATASM" is `##` under "Github Repositories". |
| Time-sensitive counts | "5200+ lines", "over 80 branches", "17 unique resolution specifications" (and "reduced from about 60 to 12" in the tools section, which conflicts with 17). |
| CMIP6-E3SM-Ext | The last paragraph says the symlink "has been" created, while the earlier paragraph says "(via symlink?)". Remove the question mark. Also note: a symlink inside `[STAGING_DATA]` means `assess_pub_volume_by_experiment_CMIP6.sh`, `find_mapfiles.sh` and `du`-style tools may count data twice; state whether that is handled. |
| `h5 = mon_cosp ?` | An unresolved note, and "I will deduce:" reads as an author scratch-note. `aveflag_pertape` should be `avgflag_pertape`. |
| ESGF config | `skip_prepare: true` and `https_url` are shown; explain what the Argonne-specific values mean, or point to the ESGF contact. |

## Typos and wording

- "Im preparation" (In), "wil prompt", "routing creates the manifiest" (routine, manifest).
- "afore-mentioned", "aforementioned" mixed; "Earth Systems Grid Federation" (should be Earth System Grid Federation).
- "recipients/relocatatable", "asychrounously/asychronicity", "environment ...  chosen", "filed" (files) in the pattern note, "identically-names", "supplied" duplicated spacing, "of else return" in `datasm_pp_sourceroot.sh`, "yaml `year-yange`".
- Unmatched quote in `[STAGING_RESOURCE]/dataset_spec.yaml"` (~1488), stray backtick after "illustrate.`" (~1428), "Dataset_Spec" vs "dataset_spec" capitalization.
- The doc mixes "you", "I" and "one".
- `\"` and `\[ \]` escapes and Pandoc attributes `{width=...}` are conversion artifacts that render poorly on GitHub.
- The caption lines (`[CAPTION: ...]`) are inline code rather than real captions.

## Security and hygiene

- The ESGF config appendix includes a Globus UUID, an index UUID and a `pid_creds` user and vhost. The password is redacted. Confirm the identifiers are meant to be public.
- Screen cleanup recommends `kill -9`; suggest plain `kill` first.
- "`pip install .`" into the base-derived environment is explained, but say explicitly that `conda env create` makes an isolated env.

## Structure and usability suggestions

1. Add a short routine-run checklist for a new wave: update dataset_spec, Archive_Map, NERSC map, derivatives.conf, metadata; generate; check with `zquickcheck.sh`; transfer; mapfile; publish; verify by download.
2. Add a glossary (native, CMIP, warehouse, mapfile, wave, case_id, dsid, h-code, HPSS, ESGF) and a table of contents.
3. Add troubleshooting (slurm I/O failures, hung decades, missing native data, Globus failures, publish errors) with recovery steps.
4. Add a version/changelog and ownership/contact section, since this is a handover document.
5. Convert command examples to fenced code blocks consistently, rather than leading-space inline code.
6. Add one end-to-end worked example (one dsid from `list_cmip` through publication).

## Recommended next steps

1. Fill the metadata section and the E3SM-specific Globus, mapfile and publication steps (name scripts, log-checking).
2. Resolve the name conflicts in the table above, starting with `NERSC_Archive_Locator`/`NERSC_Archive_Map` since the code uses the latter.
3. Verify that every named script exists and is deployed (the list in item 5 above), then bring the tools appendix up to date.
4. Update or mark the legacy `/p/user_pub/e3sm/...` paths.
5. Fix the typos and remove the conversion artifacts.
