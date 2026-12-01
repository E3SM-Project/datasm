# Review: `dsm_generate_CMIP6.py` and local dependencies

Scope: `datasm/scripts/dsm_generate_CMIP6.py` (987 lines), the parts of `datasm/util.py` it imports
(`get_dsm_paths`, `dsid_to_dict`, `parent_native_dsid`, `latest_data_vdir`, `ensure_status_file_for_dsid`,
`slurm_dirs_prep`, `slurm_srun_manager`, `get_srun_status`, `force_srun_scancel`, logging and file helpers),
and the shell/Python helpers it invokes (`tools/metadata_version.py`, `tools/produce_dsid_run_record.sh`).
The review is static; nothing was executed.

## 1. What it does (as read)

1. `main()` parses args, creates `<workspace>/{info_yaml,dsmgen_logs}`, reads a list of CMIP6 dataset IDs.
2. `process_dsids()`, per dsid:
   - derives freq/realm/var-type, the parent native dsid, native source dir, caseid and year range
     (from `dataset_spec.yaml`);
   - runs `e3sm_to_cmip --info` to learn the native E3SM variables;
   - finds regrid map/mask/restart/namefile; rebuilds `<ws>/<caseid>/{native_data,native_out,rgr,rgr_vert,product,...}`;
   - copies the CMIP6 metadata JSON and stamps today's version via `metadata_version.py`;
   - **writes a standalone per-dataset script** (`<caseid>/scripts/<dsid>-gen_CMIP6.py`) assembled from
     f-string fragments `DynaCode_1..6`, runs it (unless `--dryrun`), runs the run-reporter,
     and in WORK mode moves `*.nc` products into the staging warehouse.
3. The generated script splits data into per-decade segment dirs (`slurm_dirs_prep`), launches each segment under
   `srun` (`slurm_srun_manager`) for NCO (`ncclimo`/`ncremap`, then `ncks` vertical regrid for 3-D atm) and then
   `e3sm_to_cmip`, polling `sacct` and cancelling hung jobs, and appends status lines to the dataset status file.

The design matches the overview: per-variable regenerable scripts, decadal parallelism, hang management.

## 2. Defects (ordered by severity)

### High
1. **Hang / deadlock risk in `slurm_srun_manager` (util.py).** `srun` is started with `stdout=PIPE, stderr=PIPE`
   and the pipes are never read. A chatty `ncclimo`/`e3sm_to_cmip` (especially `--debug` on MPAS) can fill the
   64 KB pipe buffer and block forever; the job then looks "RUNNING" until the absolute timeout cancels it.
   Redirect to per-segment log files (or `DEVNULL`) instead. Output is also lost, which hinders diagnosis.
2. **Possible infinite polling loop.** If `sacct` returns nothing/fails for a job, `get_srun_status` returns False
   (or raises `IndexError` on empty stdout, because `splitlines()[-1]` is evaluated before the emptiness check).
   The manager counts these as `stat_fail`, and `if not (running or pending or stat_fail)` never exits while any
   job stays unqueryable. Add a retry cap/timeout and fix the empty-output check.
3. **`sacct --name=` is ambiguous.** It returns all jobs with that name (including earlier runs and job steps such as
   `.batch`/`.0`); the code takes the *last line*. Re-runs of the same caseid/var/segment can therefore report a
   stale state or a step's state. Filter by the job id of the launched `srun` (e.g. `--starttime`, `-X`, or capture the
   id from `SLURM_JOB_ID`/`squeue`) and use `-X` to exclude steps.
4. **`slurm_dirs_prep` PER_FILES fragility (util.py).**
   - `yearlist[1]` raises `IndexError` when only one regridded file exists (e.g. TEST mode, single-variable, 1 year).
   - `re.search(r'\d{4}', afile)` matches the *first* 4-digit run in the name; caseids such as
     `20221125.v2.LR...` or any date prefix yield the wrong "year", merging all files into one segment.
   - `opt_ypd = yearlist[1]-yearlist[0]` is 0 when two files share a year (several variables), giving a nonsense
     `final`. It is unused for e2c today, but misleading.
   - It *moves* (not links) files out of `rgr_dir`; a failed run cannot be re-run from `rgr` without re-running NCO.
5. **`extpath` can be undefined or stale in generated NCO loop.** `extpath` is only assigned `if 'extpath' in segspec`;
   otherwise the f-string uses `extpath` from a previous iteration or raises `NameError`.
   (`extpath` is only provided when `extdir` is an existing dir; true today, but brittle.)
6. **Wrong/duplicated `--clm_md=hfs` handling.** For `atm_day`/`atm_3hr` the generator does
   `cmdflags.extend(["--clm_md=hfs"])` *before* serializing `cmdflags = {cmdflags}` into the script, and the generated
   script extends it again, so the flag appears twice. Harmless today but evidence of duplicated logic.
7. **Dead code at end of generated script.** `DynaCode_5` ends with `sys.exit(0)`, so `DynaCode_6` is unreachable.
   Duplicate success markers (`E2C:Pass`) are written once only, but the intent is unclear. Remove one.
8. **Missing import:** the local `def tss()` in `dsm_generate_CMIP6.py` calls `datetime`, which is never imported.
   It shadows the working `datasm.util.tss`. Not called today, but any use raises `NameError`. Delete the local copy.

### Medium
9. **`--runmode` is not validated.** Anything other than `TEST`/`WORK` (e.g. `work`) silently runs the full year range
   with `ypf=1`, no status file, no product move. Use `choices=["TEST","WORK"]`.
10. **TEST mode leaves stale products.** `result_dir` is only wiped in WORK mode, so successive TEST runs accumulate
    output (and the reporter lists it). `native_data` links are rebuilt, but `product` is not.
11. **Unchecked prerequisites crash instead of skipping.** `latest_data_vdir()` returns the string `"NONE"`;
    `get_caseid("NONE")` then calls `get_first_nc_file` (returns `None` if no `*.nc`) and `os.path.basename(None)` raises
    `TypeError`, aborting the whole list rather than skipping the dsid. `get_sim_years` raises `KeyError` for unknown
    experiments. Same for `get_namefile/get_restfile`, which rely on `os.path.exists("NONE")` being false in the cwd.
    Wrap per-dsid work in `try/except` and `continue` with a logged error.
12. **Status-file inconsistencies.**
    - Component names vary: `DSM_Generate_CMIP6` vs `GenerateCMIP6` (subprocess failure line).
    - On empty product output the parent writes only `COMM:...:Fail`; the child had already written `STAT:...:Pass`,
      so the final status remains "Pass" for a dataset with no products.
    - Failures before script launch (`continue` paths) leave no status record in WORK mode.
    - `ensure_status_file_for_dsid` leaves `sf_root` undefined for non-`CMIP6` projects (`UnboundLocalError`).
13. **Segment-failure semantics.** `failed = len(records) - hist_completed` counts CANCELLED/unknown as failures (good),
    but a job whose `sacct` record never appears at launch is `continue`d with status `UNKNOWN` and later hits the
    polling issue in #2. Also the "relative-timeout" cancel (>5× mean) needs `hist_completed > 2`, so a
    systematically hung first batch is only caught by the absolute limit (2–3 h non-ocean default; 7 h mpaso; 10 h zhalfo).
14. **`linex()` uses substring matching** for `derivatives.conf` (`keyv in aline`) and for `E3SM Variables`. A key such as
    `ocean,E3SM,LR,REGRID` could match unintended longer entries; the first match wins silently. Also returns `""` for
    both "not found" and "empty", and `split(delim)[pos]` raises `IndexError` on short lines.
15. **`parent_native_dsid` limitations.** For `hist-bgc`/`historical`/`ssp585*` under model `1_1*` any other experiment leaves
    `experiment` unbound (`UnboundLocalError`); only `E3SM-Project`/`UCSB` institutions are handled; unsupported
    tables return `"NONE"`, which the caller does not check before use.
16. **Year-count log is wrong** for non-monthly or fx data: `in_count/12` assumes 12 files per year (also true only for
    monthly native files). Cosmetic but misleading for `day`/`3hr`/`fx`.
17. **Quoting bug in `cmd_1b`** (generator copy): `f"""{rgr_dir_vert}/f"{{afile}}" """` embeds literal quotes and a
    stray `f`. It is only logged, but it is incorrect; the generated script has the correct version.

### Low / maintainability
18. **Duplicated command construction.** `cmd_1/cmd_1b/cmd_2` are built in the generator purely for logging, while the
    real commands are rebuilt inside the generated text. They have already drifted (`--debug`, `--realm`, segments).
    Build once and serialize, or log the generated ones.
19. **Code-in-string generation** (f-strings with doubled braces) is hard to review/test. Prefer a single
    template file (`string.Template`/Jinja) or a real module with a CLI that takes parameters (JSON) so the generated
    script is a thin invocation. The imports in the template include several unused names (`tss`, `fnmatch`, `shutil`, etc.).
20. **Side effects at import time:** `get_dsm_paths()` (requires `DSM_GETPATH`, shells out), `os.makedirs("RUN_REPORTS")`
    in the cwd, module-global mutable state (`gv_*`, `global` in `main`). Prevents unit testing/importing.
21. **Help text mismatch:** `helptext` documents `dsmgen_cmip <runmode> <file> [--dryrun] [spec]`, but the CLI requires
    `-w`, `-i`, `--runmode`; `--dryrun` is placed in the "required" group (it is optional); `--ds_spec` optional OK.
22. **Unused/odd items:** `gv_workdir`, `table_freq` entries for 6hr/1hr that have no var-type mapping,
    `suggested_ypf` returns 10 on both branches (commented-out 50), `ts2` assigned but unused, unused imports
    (`glob` is used; `shutil`, `sleep` fine; `fnmatch` used) and many `DEBUG` log lines at INFO level.
    `log_message` writes to file only (console output commented out); invalid levels `print` an error.
23. **Hard-coded shell tools:** `subprocess.run(["python", ...])` uses whichever `python` is first on PATH rather than
    `sys.executable`; the metadata script and the generated script may run in a different environment than the parent.
24. **Report invocation ignores result:** `produce_dsid_run_record.sh` exit code and output are not checked; the fixed
    `sleep(5)` is unexplained. The script also relies on other `$DSM_GETPATH` helpers (`parent_native_dsid.sh`,
    `first_file_for_latest_by_dsid.sh`) and `case_id` derivation that can differ from `get_caseid()`.
25. **Concurrency/safety:** several dsids with the same caseid reuse and `delete_dir` the same `<caseid>/native_data`,
    `rgr`, etc. Running two variables of one case in the same workspace concurrently will clobber each other. Note that
    `product` is only per-caseid too. Either namespace by dsid/var or document "one at a time per workspace".
26. **Environment-dependent hard-coding:** `ncks --rgr` with `vrt_remap_plev19.nc`, `maxw` special cases (`mpaso`,
    `zhalfo`), and the `CV*` variable lists are code constants; consider moving to the resource config.
27. **Minor `util.py` notes:** `force_symlink` only unlinks existing *symlinks* (a regular file/dir at the name raises
    `FileExistsError`); a broken-race `islink` check could use `try/except`. `load_file_lines` takes the last non-empty
    split element of each line (comments/blank handling is implicit). `slurm_dirs_prep` deletes every subdirectory of
    `parent` without safeguards (an incorrect `parent` argument is destructive). `get_dsm_paths` splits on `:` and fails
    on paths containing a colon.

## 3. Positive observations
- Clear separation: generator vs. independently re-runnable per-dataset script; logs and per-case dirs are retained.
- Decadal segmentation with srun plus an elapsed-time-based cancel policy is a sensible answer to real hangs.
- TEST mode (first year only, no status updates, no product move) is a useful safety net.
- MPAS inputs (restart, namefile, region mask) are linked into every segment, which `e3sm_to_cmip` requires.
- Status file entries are appended (`COMM:`/`STAT:`) with UTC timestamps, giving an audit trail.

## 4. Recommended priorities
1. Fix pipe handling and `sacct` job identification/termination in `slurm_srun_manager` / `get_srun_status` (#1–3).
2. Harden `slurm_dirs_prep` PER_FILES (year parsing, single file, link vs move) (#4).
3. Validate `--runmode`; skip (not crash) on missing native data/spec/restart; define `extpath` safely (#5, #9, #11).
4. Make status-file reporting consistent and reflect product-empty failures (#12).
5. Remove dead/duplicated code (local `tss`, `DynaCode_6`, generator-side `cmd_*`) and consider templating (#7, #8, #18, #19).
6. Add unit tests for the pure functions (`var_type_code`, `table_*`, `parent_native_dsid`, `slurm_dirs_prep`) once
   import-time side effects are removed (#20).
