# Review: Managing_E3SM_Data_Publication_v0.5.md

Scope: document-only review. References to repo files, scripts and paths were not verified against the repository.

## Summary

The guide is a strong operational handbook. It explains the domain, the DSM root-path system, the configuration resources (dataset_spec, Archive_Map, NERSC locator, derivatives.conf, metadata), the production run flow, and relocation. The CMIP production section is the most complete and practical. The publication section is the weakest: it is where the guide's own placeholders are. Several naming and path inconsistencies would mislead a new reader following commands literally.

## Strengths

- Clear motivation: native vs. CMIP data, N-to-1 parent/child dataset relationship.
- The "Magical Dataset ID" section is a useful organizing concept, with good examples.
- The LOCK directory, hung-decade handling (5x average), monitoring and cleanup are practical and specific.
- Candid "IMPORTANT" notes on known design limits (synchronous fetch/extract/generate).
- The publication caveat (a successful publish does not prove files are downloadable) is valuable.
- The relocation/migration appendix is thorough.

## Incomplete content (highest priority)

1. "Metadata Content and Format" is a literal "MUST EXPAND" placeholder (branch_time_in_parent, parent/child relationships).
2. "Dataset Transfers to ESGF Datanode" is a placeholder ("Must describe details of Globus transfers...").
3. "Conducting publication" has no script names, and "Need to describe how to process publication logfile for errors" is open. Mapfile generation also says only "the appropriate script" (the tools appendix lists `create_checksum_manifest_for_dsid.sh`, `dsm_generate_checksum_manifest.py`; the publication script is never named).
4. The Appendix: DSM Tools is flagged as needing "serious update", and the unpublish tool is noted as untested post-ESGF federation.
5. The CMIP6-E3SM-Ext symlink approach is described with "(via symlink?)" and then as already done. State the final procedure definitively.
6. The tools appendix has no entries for publication/transfer scripts (globus, esgpublish wrappers), `zquickcheck.sh`, `run_dsm_manager*.sh`, `Local_Deployment*.sh`, `parent_native_dsid` alias.

## Inconsistencies and likely errors

| Topic | Issue |
|---|---|
| Env file | DONE `conda-env/prod.yml` (early sections) vs `prod.yaml` (generate tool, migration appendix) |
| Tool names | `list_cmip` / `list_cmip_dsids` / `list_cmip6_dsids.py`; `dsm_generate_CMIP.py` vs `dsm_generate_CMIP6.py`; `dsm_manage_CMIP6_production.py` vs "dsm_manage_CMIP" |
| `parent` | Example uses `parent <dsid>`, with the alias not defined; elsewhere `parent_native_dsid(.sh)` |
| Aliases (.bashrc) | DONE `alias list_e3sm="python/p/user_pub/..."` is missing a space after `python`; `is ~/.tools` should be `ls`; `~./tools/` should be `~/.tools/` |
| Config file names | DONE `Standard_Dataset_Extraction_Patterns` vs `Standard_Datatype_Extraction_Patterns`; `NERSC_Archive_Map` vs `NERSC_Archive_Locator` (text, tools appendix); `Archive_Locator` in `archive_path_mapper` |
| Root-paths script | DONE `.dsm_get_root_path.sh` vs `.dsm_get_root_paths.sh` vs `.dsm_get_root_Paths.sh`; `[STAGING]` vs `[DSM_STAGING]` |
| Paths | Chrysalis (`/lcrc/...`) paths and legacy `/p/user_pub/e3sm/staging` paths are mixed. Mark the latter as legacy or LLNL, or update |
| `[ARCHIVE_DATA]` | DONE Used in the Archive_Map description but not defined in the root-paths listing (`ARCHIVE_STORAGE` is) |
| `RUN_REPORTS` vs `RUN_RECORDS` | Both used for the same artifact (cleanup tar example also uses `Run_Reports/`) |
| Layout tree | DONE `caselogs/` is shown at the wrong indentation (appears as sibling of `<case_id>/` but its contents are listed under it) |
| tar extract example | DONE `tar xvf <tar_path_for_dataset_id> Run_Reports/v3_LR_historical.tar` has arguments reversed (archive first, then member path) |
| Dataset_spec example | DONE `import datasm.util` then calls `get_dsm_paths()` unqualified; use `from datasm.util import get_dsm_paths` |
| `conda create env` | In generate tool note: should be `conda env create` |
| Dataset ID | Closing parenthesis typos: `<variable)` in CMIP6-E3SM-Ext paths and dsid pattern |
| Counts | "17 unique resolution specifications" and "about 60 to 12" reduction; 5200+ lines, 80+ branches. Time-sensitive numbers will age |
| Dates in docs | Title says "April 2026"; the example version `v20251204` and "federalized circa Jan 2026" are fine, but add a version/changelog |

## Typos

"Noreven/Noreover" (Moreover), "essense", "condicting", "DatsSM", "fromn", "wich", "dataset_spec.yam", "POSIC tar", "whan", "relevent", "this have been", "Earth Systems Grid Federation" (Earth System Grid Federation), "updated.o" (stray "o"), "fore a version" (force), "reams" (realms), "eam.h4 ... hr_snap" mapping, "is moved to i`[STAGING_DATA]`", "sources/tools" typos in Step headings, "Relocation_Deployment.sh" path `RELOC/STAGING/...` vs `RELOC/DSM_STAGING/...`.

## Security and hygiene

- The ESGF config appendix includes the Globus UUID, index UUID and a pid_creds user/vhost (password redacted). Confirm these identifiers are intended to be public, and keep the redaction.
- `kill -9` is recommended for screen cleanup; prefer plain `kill` first.
- Recommends `pip install .` into base-derived environments while advising against base modification; clarify that `conda env create` produces an isolated env.

## Structure and usability suggestions

1. Add a short "Quick start / Routine run" checklist (new wave: update dataset_spec → Archive_Map → NERSC locator → derivatives.conf → metadata → generate → verify → publish).
2. Add a glossary (native, CMIP, warehouse, mapfile, wave, case_id, dsid, h-codes) and an ESGF/Globus/HPSS acronym list.
3. Add a table of contents and consistent heading levels (mixed `#`/`##` for peers, e.g. "ABOUT DATASM" under "Github Repositories").
4. The Archive_Map h-code procedure ("I will deduce:") reads as an author note; convert to a table and mark h5 `mon_cosp ?` as resolved or unresolved. The guide mixes "you", "I", and "one".
5. Add troubleshooting (common failures: slurm I/O, hung decades, missing native data, Globus failures) and recovery steps.
6. Add a version/changelog and ownership/contact section, given the handover purpose.
7. Pandoc-style image attributes (`{width=...}`) and `\"` escapes are conversion artifacts. Clean them for GitHub rendering.
8. Convert the real CLI examples to consistent fenced blocks; many commands are inline code with leading spaces.

## Recommended next steps

1. Fill the three publication placeholders and the metadata section.
2. Run a consistency pass on names and paths (table above).
3. Fix the code and command errors (tar example, aliases, import).
4. Verify each script and path named exists in the repo and is in `tools/MANIFEST`.
5. Spell-check and add a changelog.
