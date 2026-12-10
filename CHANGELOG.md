# Changelog

## 0.10.2 — 2026-12-10

### Action required
- **Reinstall MetisWISE if you use the archive:** click *Install MetisWISE* on
  the Archive tab. MTR now needs MetisWISE 0.0.6, which requires a METIS_Pipeline
  ref from 2026-11-04 or later.

### Changed
- **Installing MetisWISE** is refused for older METIS_Pipeline refs, for which pip
  would replace the pipeline's pymetis with an unrelated package.

### Fixed
- **Uploading pipeline products** works with MetisWISE 0.0.6.
- **Raw files** are found by the archive's duplicate check and by downloads even
  where a commonwise bug hides them from the general search.
- **Archive downloads** no longer leave a second copy in the folder MTR was
  started from, nor return a file of the same name found there instead of the
  archive's.
- **A failed MetisWISE install** says so when its package index listed no
  packages, e.g. because it blocks your VPN.

## 0.10.1 — 2026-12-01

### Fixed
- **Ref autocompletion** no longer garbles a partly typed branch name (e.g.
  `adari` became `adariari-reports`); matches now appear in a popup.

## 0.10.0 — 2026-11-24

### Added
- **Guided tour:** on first launch, MTR walks through each tab, highlighting its
  main controls with an arrow and a short explanation. The new *Tour* toolbar
  button replays it; afterwards the Install tab is open.

### Changed
- **`--pipeline-input` replaces `METIS_PIPELINE_INPUT`** instead of adding to it;
  the variable applies only when the option is not given.
- **Fetched calibrations go to `<output>/archive_calibs/`:**
  `--auto-fetch-calibrations` no longer writes into your input folders. EDPS
  reads that folder too.
- **A simulating run refuses an output folder whose `sim/` already holds
  frames** from an earlier run, which would have been mixed into this one.
- **Mixed YAML + CSV runs** take their EDPS targets from the simulated FITS
  headers, like CSV-only runs.
- **Data flow window:** a missing master has a dotted border and a present
  input a double one, so states no longer depend on colour alone.
- **Reports tab:** bordered buttons, a rounded report tree and larger text.
- **Bundled snapshot follows METIS_Pipeline `ae4e72de`:** `metis_lm_lss_lingain`
  / `metis_n_lss_lingain` no longer take `LM_WCU_OFF_RAW` / `N_WCU_OFF_RAW`.

### Fixed
- **No more freezes** while the Reports tab loads a run or the Data flow window
  scans the workflows: both now work in the background, and reports are cached
  per run.
- **Install** keeps local and detached-HEAD commits in MTR's clones, removes a
  clone that failed half-way, never overwrites your EDPS config with a backup,
  and stops pip downloads that hang.
- **Uninstall** deletes only what MTR created in the data directory. If
  `METIS_DATA_DIR` names a folder without MTR's marker, it lists what it would
  delete and asks first.
- **Archive credentials** are no longer passed on to the simulation and
  pipeline processes, and archive database connections are closed after each
  operation.

## 0.9.0 — 2026-11-20

### Added
- **ADARI reports:** EDPS now makes the pipeline's QC report images for every
  task (`--report-type`, default `all`: raw inputs and products). The new
  *Reports* tab shows a run's images where EDPS left them; right-click a task in
  the *Data flow* window to see just its reports. The `default` runner sets
  `ADARI_REPORTS_DIR` to the pipeline checkout's reports; with `native`, set it
  yourself. Needs a METIS_Pipeline that defines ADARI reports (not yet on its
  `main`); until then the tab stays empty and runs are unaffected.

### Changed
- **Bundled snapshot follows METIS_Pipeline `134c9bf`:** `metis_lm_img_background_sci`
  / `_std` no longer take `LM_SKY_BASIC_REDUCED` from `metis_lm_img_basic_reduce_sky`.

## 0.8.1 — 2026-11-11

### Action required
- **Run tab, `default` runner:** *Simulations dir* now applies only to the
  `native`, `docker` and `podman` runners. If you used it with the `default`
  runner, select that checkout under *Own METIS_Simulations* on the Install tab
  instead, then click *Install / Update*.

### Added
- **Own checkouts on the Install tab:** *Own METIS_Pipeline* / *Own
  METIS_Simulations* select a checkout you edit yourself, which MTR then never
  updates or deletes. This is what `METIS_PIPELINE_DIR` / `METIS_SIMULATIONS_DIR`
  did, and those still win. The choice is saved in `settings.json` in the data
  directory, so `mtr-cli` and `mtr-exec` use it too. It applies without a restart.
- **README links in error messages:** the "uncommitted changes" prompt and other
  install, uninstall and run errors link to the README section that explains
  them. The prompt also says how to keep local edits.

### Changed
- **Easier to read:** grey hint and placeholder text has at least 4.5:1 contrast in
  every theme (was about 2:1 except in pink). The Run tab's path and status
  lines are larger (12 px, was 10 px), and so is the Install tab's introduction.
  The output paths line shows its full paths in a tooltip.
- **Bundled snapshot follows METIS_Pipeline `5653669`:** `metis_n_img_flat_twilight`
  takes `N_FLAT_TWILIGHT_RAW` instead of `N_FLAT_LAMP_RAW`.

### Fixed
- **Install failed for METIS_Simulations:** it now takes its version from Git
  tags and refuses to build from a shallow clone, so MTR clones it with full
  history, like METIS_Pipeline. An existing clone is deepened on the next Install.
- **Disabled buttons look disabled:** their style used `opacity`, which Qt
  ignores, so they looked clickable. The Install tab's "currently:" lines
  now line up with the version fields, and the ↻ symbol is larger.
- **`uv tool` installs:** the update prompt suggested `uv tool upgrade`, which
  removes the pipeline from MTR's venv. It now gives a `uv pip install` command
  that upgrades only MTR. If you already ran `uv tool upgrade`, run Install again.

## 0.8.0 — 2026-11-08

### Action required
- **macOS:** MTR's data folder moved to `~/.local/share/metis-test-runner`,
  because EDPS cannot handle the space in `Application Support`. Run Install
  again, then delete `~/Library/Application Support/metis-test-runner`.

### Added
- **Data flow window** (toolbar button): a zoomable, pannable diagram from the
  simulations through the Pipeline's tasks to the archive, built from the EDPS
  workflow files. It can highlight what the Run tab's input would run. The
  workflow parser and bundled snapshot gain a `graph` entry for it.
- **CI runs the Install tab for real** on Linux and macOS, Python 3.12 and 3.13.
- **Update button**: the toolbar offers newer PyPI releases (checked at most
  once a day, in the background) and upgrades MTR in place, keeping the
  pipeline, then restarts. Set `MTR_NO_UPDATE_CHECK=1` to turn the check off.
- **What's new window**: after any update, the first start shows the changes
  since the version you last used, with `### Action required` notes first.
  The wheel now ships `CHANGELOG.md`, and `packaging` is a new dependency.

### Changed
- **No more `--no-deps` installs.** METIS_Pipeline #240 replaced pymetis's
  `pycpl==1.0.3.post11` pin with `>=1.0.4.post4,<1.0.5`, which admits the
  pycpl MTR installs, so the editable pymetis and MetisWISE now install with
  normal resolution. The Archive tab requires `metiswise>=0.0.5` (depends on
  `pymetis`, not `eso-pymetis`) in a single `pip install`, which also brings
  in its new `dataserverwise` dependency.
- **Pipeline dependencies come from pymetis's `pyproject.toml`.** *Install*
  reads the cloned ref's `[project] dependencies` (`pycpl` range, `edps`,
  `pyesorex`, `adari_core`, …) instead of MTR's own list, so each ref gets its
  own pycpl directly; `scopesim` / `scopesim_templates` stay MTR's pins. Refs
  before 2025-11-29 declare none and are refused.
- **Bundled snapshot follows Pipeline #240**: the twilight-flat raws are
  `LM_FLAT_TWILIGHT_RAW` / `N_FLAT_TWILIGHT_RAW`. The workflow parser no longer
  drops tasks that re-reduce an ancestor's raws, which only the pre-#240 IFU
  telluric tasks did: with a pre-#240 checkout, IFU standard-star input now
  targets `metis_ifu_std_telluric` rather than `metis_ifu_std_reduce`.
- *Uninstall* removes only MetisWISE's own packages (`metiswise`,
  `commonwise`, `metis-drld`, `dataserverwise`, `psycopg2-binary`), no longer
  generic ones like `numpy` or `astropy`.
- **Bundled snapshot follows Pipeline #246**: `metis_{lm,n}_img_flat` split into
  `*_flat_lamp` and `*_flat_twilight`.
- **Releases are gated on the upstream contract tests**, which used to run only
  weekly or by hand. A tag push now fails if MTR has drifted from upstream.

### Removed
- **OmegaCEN pip credentials.** The entropynaut index now serves `metiswise`
  and `commonwise` without a login, so the Archive tab's credentials field is
  gone and *Install MetisWISE* (now a larger button) works with one click.
  Uninstall still deletes an `omegacen-pip` keyring entry left by older
  releases.

### Fixed
- **Data flow window was empty with a current Pipeline.** Pipeline #247 changed
  `metis_wkf.py` to `from . import x as x`, which the workflow parser did not
  follow. It reads both forms now; a checkout that yields no sub-workflows falls
  back to the bundled snapshot with a warning, and regenerating from one fails.

## 0.7.2 — 2026-10-19

### Fixed
- **Simulations work with METIS_Simulations from 2026-10-19 on** (PR #216).
  It requires `progID` / `subDir`, which MTR now sets (`ESO PROG ID` stays
  empty), and its argparse defaults overwrote MTR's settings: `--calib N` made no
  calibration frames and `--csv-to-yaml` ran the simulation. Older checkouts
  still work. The weekly upstream contract job now runs MTR's simulation script
  against Simulations main, with ScopeSim stubbed out.

## 0.7.1 — 2026-10-16

### Changed
- **Classification tags, task chains and master products now come from
  METIS_Pipeline** instead of tables copied by hand. MTR parses the EDPS
  workflow files (no EDPS import needed): the `workflow_dir` EDPS is configured
  with, else the Pipeline checkout. Without one, and always for `docker` /
  `podman`, it uses a snapshot bundled with MTR, which the weekly CI job checks
  against Pipeline main. Runs print the source as `Tables :`.
- **`mode` routes through the instrument package.** A block without a known
  `tech` now gets its workflow from the tech irdb assigns to its `mode`, which
  adds `wcu_lss_l` / `wcu_lss_m` / `wcu_lss_n`, `lms_cube` and the `leiden_*`
  modes.
- **ScopeSim 0.12.0, scopesim_templates 0.9.0 and the METIS instrument package
  2026-09-23.** The `default` runner replaces an older package release in its
  own folder on the next run (checked via the package's `version.yaml`); in a
  folder set with `--inst-pkgs` / `METIS_INST_PKGS` or the `native` runner's
  `./inst_pkgs`, it only warns.
- **Auto-fetch also fetches `IFU_STD_COMBINED`** (from `metis_ifu_std_reduce`)
  for IFU science input.
- Masters of a multi-product task are listed and fetched in alphabetical order.

### Fixed
- **YAML blocks are classified by their DPR keywords**, as the Pipeline
  classifies the simulated frames, not by Simulations' `do.catg` file label.
  Slit-loss blocks (`do.catg: LM_SLITLOSSES_RAW`) now trigger
  `-m qc1calib`; `DARK_LM_RAW`, `LM_FLAT_TWILIGHT_RAW` and similar labels map to
  the Pipeline's tags.
- **LM sky frames are reduced**: `metis_lm_img_basic_reduce_sky`
  (`LM_IMAGE_SKY_RAW`) joins the LM imaging, RAVC and APP chains, so sky-only
  input runs `-m science`.

## 0.7.0 — 2026-10-13

### Added
- **`METIS_PIPELINE_DIR`** — use your own METIS_Pipeline checkout instead of
  the one the Install tab clones. See README → *Using your own METIS_Pipeline /
  METIS_Simulations checkout*.

### Changed
- **A repository set via `METIS_PIPELINE_DIR` / `METIS_SIMULATIONS_DIR` is now
  treated as the user's own.** Install / `mtr-install` runs no git in it
  (and fails if it does not exist instead of cloning into it), refuses a ref
  for it, and Uninstall no longer deletes it. Previously an external
  `METIS_SIMULATIONS_DIR` was cloned into, updated, and removed by Uninstall.
- **`--csv-to-yaml` refuses to overwrite an existing YAML** next to the CSV.
  With `--csv-lines`, the YAML is now written next to the original CSV as
  `<name>_lines<START>-<END>.yaml` instead of under `<output>/sliced_inputs/`.
  It no longer creates empty `sim/` / `pipeline/` output directories.
- **Static calibration prototypes moved.** They are cached in
  `<data dir>/static_calibs/` (was `<output-dir>/../static_calibs/`, so
  `-o /output` meant `/static_calibs`), or in `<output-dir>/static_calibs/` for
  `docker` / `podman`, which the host can actually see. The cache is
  regenerated when METIS_Simulations' `makeCalibPrototypes.py` changes.
- **The bundled `LMS_RAD_06.yaml` uses the current Simulations names**
  (`tech: IFU`, `nd_filter_name`); `tech: LMS` and `ndfilter_name` no longer
  simulate. `tech: LMS` in a YAML is still mapped to the IFU workflow, with a
  warning. The README quickstart uses `small_test.yaml`; `LMS_RAD_06.yaml` is a
  160-block DETLIN series, not a full calibration + science chain.
- **`mtr --version` / `mtr --help`** print and exit instead of opening the GUI,
  and `python -m metis_test_runner` goes through the same launcher as `mtr`.

### Fixed
- **Stop now cleans up.** SIGTERM (the Run tab's Stop) used Python's default
  action, which skips every `finally`: `edps -s`, restoring
  `application.properties` and removing the temp script never ran, and the
  simulation / EDPS children kept running. `run_metis` now unwinds on SIGTERM
  like on Ctrl-C (exit 143), and every child runs in its own process group that
  is stopped with it. Stop no longer freezes the window while waiting, and the
  grace period before the kill is 20 s (the cleanup can take up to 18 s).
- **Closing the window stops a running install, uninstall or MetisWISE
  install.** No worker checked for the stop request; the commands now do, and
  their process groups are killed. An uninstall stops before the next step
  instead of carrying on into deleting the data directory.
- **Install / Uninstall can no longer start during a run** (or an archive
  job), and a run or the MetisWISE install not during an install.
- **Run-tab log**: a multi-byte character or an escape sequence split across
  two reads is no longer garbled.
- **Archive auto-fetch and Archive tab used product names that do not exist**
  (`MASTER_IFU_RSRF`, `LM_LSS_MASTER_RSRF`, `*_LSS_TRACE_TABLE`,
  `*_LSS_WAVECAL`, …); they now match METIS_Pipeline and the DRLD (`RSRF_IFU`,
  `MASTER_{LM,N}_LSS_RSRF`, `{LM,N}_LSS_TRACE`, `LM_LSS_DIST_SOL` +
  `LM_LSS_WAVE_GUESS`), and the ADC slit-loss products can be fetched too. The
  N LSS chain no longer lists `metis_n_lss_wave`, which is not a task.
- **FITS classification** knows the twilight-flat, chop-home, off-axis-PSF, LSS
  sky and N-band pupil frames, and accepts sky frames with DPR.CATG `CALIB` as
  well as `SCIENCE`, as the pipeline does.
- **A YAML with only std or pupil frames gets `-m science`**, like the same data
  run with `--no-sim`; it was given no EDPS target.
- **Malformed YAML** (a syntax error, an empty `properties:`) gives an `Error:`
  message instead of a traceback.
- **Without astropy**, `--no-sim`, CSV-only and auto-fetch runs say astropy is
  missing instead of "could not identify any METIS sub-workflow".
- **An apostrophe in the instrument-packages path** no longer breaks the
  generated simulation script.
- **`--prefer-masters` writes `application.properties` atomically**, keeping
  its permissions and a symlink.
- **Uninstall refuses an unsafe EDPS `base_dir`** (relative, `/`, `$HOME`, …)
  instead of deleting it.
- **Download / Upload report failures as failures**; they always said success.
- README / `--help` corrections: the `--simulations-dir` default, the container
  path for it, where archive credentials live, the docker example (`-dit`, same
  bind-mount path), and examples paths that only worked from the repository.

### Developer
- `tests/test_upstream_contract.py` checks MTR's task chains, classification
  tags, archive product names and bundled examples against METIS_Pipeline /
  METIS_Simulations checkouts. It is skipped unless `METIS_PIPELINE_DIR` /
  `METIS_SIMULATIONS_DIR` are set, and runs in the weekly CI job against both
  main branches.
- CI enforces `ruff format`. Removed unused code: `infer_workflow`,
  `infer_workflow_from_fits`, `known_workflows`, `collect_tags_from_fits`,
  `paths.venv_python`, `indexes.EXTRA_INDEX_URLS`.

## 0.6.0 — 2026-09-30

### Added
- **`mtr-install` / `mtr-uninstall`** — headless equivalents of the Install
  tab's buttons, for servers reached over SSH. `--pipeline-ref` /
  `--simulations-ref` pick a branch, tag or commit, `--list-refs` shows the
  current checkouts and available refs, `--discard-changes` / `--yes` replace
  the confirmation dialogs. The install logic moved out of `gui.py` into the
  Qt-free `installer.py`, which the GUI now uses too, so neither command needs
  Qt's graphics libraries (libGL, libEGL, libX11). Refs are per run and are not
  shared with the Install tab's saved selections.
- **MTR installs on ARM Linux, without the GUI.** The pinned PyQt6 6.6.0 has no
  Linux aarch64 build, so pip could not install MTR there at all. PyQt6 is now
  skipped on that platform only (an environment marker; every other platform
  installs exactly as before), and the headless commands work.
- **`mtr` explains why the GUI cannot start** instead of printing a traceback:
  PyQt6 not installed (ARM Linux), or a Qt system library missing (e.g. a
  server without libGL/libEGL). `mtr-install` likewise says when `git` is
  missing.
- **README Troubleshooting section**: problems from past versions (with how to
  clean up after them) and common pitfalls. The README's Python-version and
  instrument-package tips were corrected: on Python 3.14 `pipx install` itself
  fails, and only the `native` runner re-downloads instrument packages per
  directory.

### Changed
- The Archive tab installs `metiswise>=0.0.4` from the entropynaut index
  instead of the v0.0.4 GitHub tag tarball, now that the index publishes it.

### Fixed
- **Uninstall no longer leaves MTR's EDPS config behind.** If you had no EDPS
  config of your own, a re-install backed up MTR's config as if it were yours,
  and Uninstall "restored" it, leaving `~/.edps` and `~/EDPS_data` pointing at
  the deleted clone. MTR now marks the config it writes with a checksum and
  replaces it on re-install; a hand-edited or unmarked config is still backed
  up as yours. Configs from older versions carry no marker; README →
  Troubleshooting explains how to clean them up.
- **Uninstall no longer reports success when the data directory survives.**
  A refused removal (see README → Troubleshooting) or files it could not delete
  were logged in red, but the run still ended with "Uninstall complete". It now
  reports "finished with errors", and running it from the data directory itself
  says so instead of blaming `METIS_DATA_DIR`.
- **An output folder on another filesystem no longer yields an empty result.**
  EDPS hardlinks its products from `~/EDPS_data` into the output folder, which
  fails across filesystems (e.g. `mtr-cli` run from `/tmp` or a scratch disk).
  EDPS only logged that, so the run printed "Done" for an empty folder. The
  run now stops before the simulation with an explanation, and warns if it
  still ends with no products.
- Uninstall now removes the editable pymetis clone, which upstream renamed from
  `eso-pymetis` to `pymetis` on 2026-07-13. Both names are uninstalled.

## 0.5.0 — 2026-09-19

### Fixed
- **`mtr-cli` with no arguments crashed.** The "input files are required" check
  referenced the argparse parser from inside `main()`, where that name is not
  bound, so the most common first-run mistake produced an `UnboundLocalError`
  traceback instead of a usage message and exit 2. The check now lives in
  `parse_args()` where the parser is in scope. It went unnoticed because
  `main()` had no test coverage at all; it does now.
- **`--calib obs1.yaml` no longer eats the input file.** Both `--calib` and
  `--static` used `nargs="?"`, so a following positional was consumed as the
  option's value — including in the README's own example, which failed with
  `invalid int value: 'obs1.yaml'`. Both flags now take their value
  explicitly, and `--no-calib` / `--no-static` are the shorthand for `0`. A
  stray input file in that position gets an actionable error rather than an
  integer-parsing complaint. `--calib N` keeps its integer: it is forwarded to
  METIS_Simulations as `doCalib`, which sets `nObs` per calibration config.
  `--static` is documented as the `{0,1}` switch it always was — MTR only ever
  tested it for truthiness.
- **Re-installing no longer destroys the backup of your EDPS config.** On the
  second install the file in place is MTR's own, so backing it up again
  overwrote the pristine original — which Uninstall would then "restore". The
  first backup is now kept.
- **Uninstall refuses to delete implausible directories.** `METIS_DATA_DIR` was
  passed to `shutil.rmtree` with no validation, so a typo (or
  `METIS_DATA_DIR=$HOME`) could remove a home directory. Partial failures are
  now reported instead of being silently ignored.
- **The archive database password no longer reaches child processes.** It is
  injected into `os.environ` for commonwise's benefit, and every pipeline
  subprocess — `edps`, `pyesorex`, ScopeSim, and the interactive `mtr-shell` —
  inherited it. `env.resolve_runtime_env()` now strips it for every runner.
- **OmegaCEN pip credentials are percent-encoded.** A space in a password split
  `PIP_EXTRA_INDEX_URL` into two bogus indexes, and an `@` re-split the URL
  authority so pip would contact a host named by the password, carrying the
  rest of the credential. Credentials still never appear in `argv`.
- **`--auto-fetch-calibrations` works for science-only input, and stops
  claiming false success.** `has_science` was accepted by
  `identify_missing_calibrations` and never read, so an input set of only
  science raws — the case the feature exists for — fetched nothing and
  reported "All required calibrations already present". The caller also passed
  YAML-derived tags that are empty for CSV-only and stale under `--no-sim`; it
  now resolves them from the FITS actually on disk, and distinguishes "checked,
  nothing missing" from "could not check".
- **Install/uninstall timeouts now work.** The worker drained the subprocess's
  stdout to EOF *before* calling `wait(timeout=…)`, so the timeout could never
  fire: a hung pip download or a `git fetch` against a dead mirror hung the
  worker forever. A watchdog now enforces the deadline and kills the whole
  process group, so pip's and git's own children go too.
- **Stop no longer orphans the EDPS server.** The Run tab sent `SIGKILL`
  immediately, skipping `run_metis`'s cleanup; it now sends `SIGTERM`, waits,
  and only then kills. A user-initiated stop is reported as stopped rather than
  as a failure exit code. *(Correction: this was not achieved. `run_metis` had
  no SIGTERM handler, so the cleanup still never ran and its children kept
  running; fixed in 0.7.0.)*
- **Closing the window during a job is safe.** Only the ref workers were
  stopped, so quitting mid-install destroyed a tab out from under a live
  `QThread`. All workers are now tracked, the window asks before quitting on a
  running job, and the pipeline process is stopped. *(Correction: no worker
  acted on the stop request, so pip/git kept running; fixed in 0.7.0.)*
- **A second archive action can no longer abort the first.** The Archive tab
  kept one worker slot and only disabled the button for the action in flight,
  so e.g. "Save & Test" during a MetisWISE install dropped the last reference
  to a running thread.
- **The Run tab recovers if the process fails to start.** `FailedToStart` never
  reaches `finished`, so Run stayed disabled and Stop enabled until restart.
- **The GUI respects the selected runner when building the environment.** It
  always resolved the `default` runner's environment, contradicting `env.py`,
  which deliberately returns the bare parent environment for
  `native`/`docker`/`podman`.
- **Ctrl-C no longer leaves EDPS patched and running.** The
  `association_preference` override and the daemon are now owned by a context
  manager entered before anything global is touched; the restore runs before
  the stop, and a hanging stop can no longer skip it or mask the real error.
  `mtr-cli` exits 130 on interrupt instead of printing a traceback.
- **Downloads are atomic.** Files were copied directly onto the final name, so
  an interrupted copy left a truncated `.fits` that the pipeline's FITS scan
  would accept as a valid master. Downloads now land on a temp name, are
  size-checked, and are renamed into place. Archive-supplied filenames can no
  longer escape the destination directory.
- **`~/.awe/Environment.cfg` is written atomically and always `0600`.** Only
  the creation path chmod-ed, so updating a pre-existing world-readable legacy
  file left the password readable by every local user. Values containing
  newlines are rejected — one could inject configuration lines and, for
  example, downgrade the archive transport to cleartext.
- **EDPS config patching handles backslashes.** The replacement text was passed
  to `re.subn` as a string, which interprets `\g<…>` and escapes, so a data
  directory containing a backslash produced a corrupted config.
- **Corrupt FITS files are reported instead of silently skipped**, so a
  truncated download no longer looks identical to a frame without DPR keywords.
- **Workers log a traceback for unexpected errors** rather than only
  `str(exc)`, which rendered a `KeyError` as `✗ Failed: 'foo'`.

### Added
- **Download and upload progress is shown.** Both workers already emitted a
  `progress` signal and nothing was ever connected to it.
- **`mtr-cli --examples-dir` and `--copy-examples DIR`.** The bundled examples
  ship inside the package, so after a `pipx install` the README's
  `mtr-cli examples/LMS_RAD_06.yaml` could not work — there is no `examples/`
  in the working directory.
- **`mtr-cli --version`**, and the EDPS command line is now echoed before the
  pipeline runs — it was the hardest part of a run to reproduce by hand and the
  one thing never printed.
- `SECURITY.md`, documenting how the two kinds of credential are handled and
  which invariants must hold when adding a new subprocess call.
- **Screenshots of all three tabs** (`docs/images/`), referenced by absolute URL
  so they render on GitHub and PyPI alike.
- Ruff configuration, a lint job, a `dependabot.yml`, `.editorconfig` and
  `.gitattributes`.

### Changed
- **`--prefer-masters` now says when it cannot do anything, and stays
  CLI-only.** The Install tab already pins
  `association_preference=master_per_quality_level`, so on a standard install
  the flag rewrites the value it already has — a complete no-op. For
  `--runner docker`/`podman` it is worse: it patches
  `~/.edps/application.properties` on the *host* while EDPS reads the
  container's own configuration. It now warns in both cases, and reports the
  real before/after when it does change something. The flag remains useful only
  where EDPS was configured outside MTR (typically `--runner native`), which is
  why it is deliberately *not* surfaced on the Run tab: that tab is
  overwhelmingly driven with the `default` runner, where it does nothing.
- **`__version__` is derived from the installed package metadata.** It was
  hardcoded and had been stale at `0.3.1` for four releases. `pyproject.toml`
  is now the single source of truth.
- **`astropy` is declared in the `dev` extra.** It is a real test dependency —
  `tests/test_archive.py` cannot even be imported without it — but was only
  installed ad hoc by CI, so a clean `pip install -e .[dev] && pytest` failed.
- **CI covers Python 3.13**, which the project advertises but never tested; adds
  a lint job, coverage, a packaging job that verifies the wheel actually
  contains the bundled examples and installs it, concurrency cancellation, pip
  caching, `permissions: contents: read` and job timeouts. All four console
  scripts are smoke-tested, including that bare `mtr-cli` fails cleanly.
- **Publishing is gated on the test suite** and on a check that the tag, the
  `pyproject.toml` version and the CHANGELOG heading agree. A tag push
  previously published even if tests were red. (`v0.4.1` was released in the
  changelog but never tagged, so it never reached PyPI.)
- `pyproject.toml`: SPDX license metadata, a `PyYAML>=6.0` floor, `py.typed`,
  explicit wheel `artifacts` for the examples, and an expanded `dev` extra. The
  `PyQt6==6.6.0` pin is kept, now with the reasoning, how to re-test it, and its
  known cost for Python 3.13 recorded next to it.
- `.gitignore` covers the test, lint and coverage caches.
- **The README leads with a Quickstart and folds the reference material into
  collapsible sections.** It had grown to 461 lines with no quickstart: a new
  user read ~85 lines of install variants and Qt system libraries, then 93 lines
  of prose describing a UI they could simply be shown, before learning what to
  actually do. Now ~148 visible lines, with system dependencies, runner modes,
  the input-format spec, the `mtr-cli` option table and the worked examples
  behind `<details>`. Nothing was deleted.
- **The README no longer documents a control that does not exist.** The Run tab
  walkthrough still described picking a workflow from a *Workflow* dropdown,
  removed in 0.4.0 along with `--workflow`.
- **Example paths in the README are reachable.** They pointed at a relative
  `examples/` directory that does not exist after a `pipx install`, and the two
  Markdown links to it 404'd on both GitHub and PyPI.

### Removed
- **`container/`.** The image's `CMD` referenced a `launch.sh` deleted four
  releases ago, and the image never installed MTR at all — its launcher was a
  `uv sync` against a `src/gui.py` that the PyPI restructure moved. Its original
  purpose (a local archive pod) disappeared when the archive moved to MetisWISE.
  Nothing documented it beyond a repository-layout line, and it is unrelated to
  the `docker`/`podman` *runner* modes, which target a pipeline container you
  build yourself from `METIS_Pipeline/toolbox/`.

### Added — Install tab
- **Pin a branch, tag or commit per repository in the Install tab.** A new
  *Repository version (advanced)* group gives `METIS_Pipeline` and
  `METIS_Simulations` an editable dropdown, populated in the background from
  `git ls-remote` (↻ reloads), plus a line showing what the local clone is
  currently on. Blank keeps the previous behaviour — track the default branch —
  so nothing changes for anyone who ignores the new fields. Intended for people
  developing *on* those repos, who until now could only install `main`.
  Selections persist in QSettings and are cleared by Uninstall.

  Clicking the field opens the list (an editable combo normally opens only from
  its arrow), except once something hand-typed is in it — a commit SHA stays
  cursor-editable. The list opens on button *release*, so it stays up after a
  normal click rather than only while the button is held.

  An existing clone is overwritten with the selection: a dirty working tree is
  itemised in a confirmation dialog first, and declining cancels the install.
  The reset is `git clean -fd` (never `-x`), so gitignored build artefacts,
  simulation `*.fits` output and `inst_pkgs/` survive. Branches become a real
  local branch tracking `origin`; tags and commits give a detached HEAD.
  Clearing a pinned field returns the clone to the remote's default branch —
  including from the detached HEAD a previous pin left behind.

### Fixed — Install tab
- **`git pull --ff-only` failures are no longer silently ignored.** The update
  path ran the pull through a bare `subprocess.run` whose return code was never
  checked, so a diverged branch, a dirty tree or a network error left the rest
  of the install running against the wrong commit while reporting success. It
  now raises with an actionable message. The same call also never passed
  `env=_child_env()`, unlike every other subprocess in the module.
- **The Install tab's settings were never saved.** `MainWindow` constructed
  `InstallTab()` inline without keeping a reference, so `closeEvent` could not
  reach it.
- The installer now verifies `metisp/pymetis`, `metisp/pyrecipes` and the
  simulations `pyproject.toml` exist after checkout. A ref predating the current
  layout previously failed deep inside `pip install --editable`, or — worse —
  silently produced a pipeline with zero recipes because `PYCPL_RECIPE_DIR`
  pointed at a directory that did not exist.
- A clone whose `origin` points somewhere other than the expected URL is now
  reported in the log instead of being fetched from silently.
- **Combo boxes had no visible dropdown arrow.** The theme styled
  `QComboBox::drop-down`, and styling that subcontrol at all suppresses Qt's
  native chevron. Harmless for the existing read-only combos (clicking anywhere
  opens those), but it left the new editable ref combos with no mouse affordance
  at all — the list was reachable only with the arrow keys. The rule is gone, so
  every combo in the app shows its arrow again.

## 0.4.5

### Changed
- Temporarily **unpinned** `pycpl` — ivh's index is churning (0.4.4's
  `1.0.4.post6` has since been withdrawn from it), so the Install tab now takes
  whatever is newest. Added `--upgrade` so re-installs actually move; this also
  lets `edps`/`pyesorex`/`adari_core` advance on re-install.

## 0.4.4

### Changed
- Bumped `pycpl` pin from `1.0.3.post11` to `1.0.4.post6` — the newest release
  on ivh's index. Note it sorts *above* `1.0.3.post11` under PEP 440 despite the
  lower post number, and ships the same cp312/cp313/cp314 Linux+macOS wheels.
  Upstream `pymetis` still pins `1.0.3.post11`, so MTR is deliberately ahead of
  it; the `--no-deps` pymetis/metiswise installs keep that pin out of pip's
  resolver, so nothing can downgrade us. ESO's own 1.0.4 changelog lists only
  additive API changes, but ivh's wheel also bundles PyHDRL 1.0.0 (was 0.2.0),
  which drops `hdrl.core.Parameter` and reworks `Spectrum1D`/`Efficiency` — the
  METIS recipes use none of those, only `hdrl.core.Image`/`ImageList` and
  `hdrl.func.Flat`/`Collapse`/`BPM`.

## 0.4.3

### Fixed
- **pip bootstrap for pipx installs.** pipx creates each application's venv
  *without* pip (it installs the app via an external/shared pip), so the Install
  tab, the Uninstall button, and the Archive (MetisWISE) installer — all of which
  run `python -m pip …` in MTR's own interpreter — failed immediately with
  `No module named pip` on every pipx-installed MTR, i.e. the recommended install
  method. MTR now probes for pip and, when it is absent, bootstraps it with
  `python -m ensurepip --upgrade` (stdlib, bundled wheels, no network) before its
  pip calls. A no-op when pip already exists (e.g. a plain-`venv` install), so an
  existing, possibly newer pip is never touched.

### Changed
- Install-instructions note in the README: MTR supports Python 3.12–3.13; on a
  newer interpreter (e.g. 3.14) the ESO pipeline dependencies have no wheels, so
  pin MTR with `pipx install metis-test-runner --python python3.12`.

## 0.4.2

### Added
- **Uninstall button** on the Install tab (red, next to Install / Update).
  Clicking it shows a confirmation dialog, then reverses every change the
  installer made: pip-uninstalls the pipeline packages (`pycpl`, `edps`,
  `pyesorex`, `adari_core`, `scopesim`, `scopesim_templates`, `eso-pymetis`,
  `metis_simulations`) and the Archive-tab MetisWISE packages (`metiswise` plus
  its runtime deps), deletes the entire METIS data directory
  (`~/.local/share/metis-test-runner`), cleans up the EDPS configuration
  (restores a pre-existing config from backup if one exists, otherwise removes
  `~/.edps` and the EDPS bookkeeping directory), and clears the stored archive
  credentials from the OS keyring. Both buttons are disabled during the
  operation. Uninstall is resilient — a failure in one step is logged but does
  not abort the remaining steps.
- **Clear buttons** on the Run-tab input lists — one click empties the file
  list or the pipeline-directory list (success role). In pipeline-only mode the
  pipeline list is top-aligned and sized to the button column so the list and
  button edges line up.

### Changed
- Bumped `pycpl` pin from `1.0.3.post10` to `1.0.3.post11`, matching the
  upstream `pymetis` `[project]` pin. post11 ships prebuilt macOS wheels on
  ivh's index; post10 remains compatible but post11 is now the upstream
  baseline.

## 0.4.1

### Changed
- **Archive credentials now live in the OS keyring** (macOS Keychain / Windows
  Credential Locker / Linux Secret Service via the `keyring` package) instead
  of plaintext files. Both the OmegaCEN pip credentials and the five database
  fields are stored under the `metis-test-runner` keyring service after a
  successful install / connection test, and are injected into the process
  environment for MetisWISE at connect time — `~/.awe/Environment.cfg` is no
  longer written. A legacy `Environment.cfg` is still read as a fallback
  (e.g. on keyring-less headless machines) and is scrubbed of credentials on
  the first successful **Save & Test Connection** after the upgrade. The
  keyring is only ever touched when installing MetisWISE or connecting to the
  archive, never at GUI startup, so local-only workflows see no unlock prompt.
  In the Archive tab, leave the credential fields blank to use the stored
  values.
- The MetisWISE pip install now passes the credentialed index URL via the
  `PIP_EXTRA_INDEX_URL` environment variable instead of the command line, so
  the OmegaCEN password no longer appears in `/proc/<pid>/cmdline` (visible
  to all local users while pip runs) or in the GUI log echo.

## 0.4.0

### Added
- `mtr-exec` and `mtr-shell` console scripts for direct, env-file-free access to
  the pipeline environment. `mtr-exec -- <cmd>` runs a single command (e.g.
  `mtr-exec -- edps -lw`) and `mtr-shell` opens an interactive shell with `edps`,
  `pyesorex`, and `python`+ScopeSim resolved. Both are runner-aware
  (`default`/`native`/`docker`/`podman`); container runners wrap the command in
  `docker exec` / `podman exec`. These replace the old `uv run --env-file .env …`
  workflow.
- `--csv-lines START:END` (CLI flag + GUI Run-tab field): restrict CSV inputs to
  a range of 1-based file lines (`6:12`, `6:`, `:12`). The fixed 4-row AIT header
  block is always preserved; MTR writes a header-preserving sliced copy under
  `<output>/sliced_inputs/` and feeds that to the simulation.
- `metis_test_runner.env.resolve_runtime_env()` — a single source of truth for
  the runtime environment, shared by the GUI, `mtr-cli`, and `mtr-exec` /
  `mtr-shell`.

### Changed
- The `default` runner now **derives** its environment (`PYTHONPATH`, recipe
  directories, `METIS_INST_PKGS`, venv `bin/` on `PATH`) from the install
  locations instead of a generated `.env` file. An optional
  `~/.local/share/metis-test-runner/.env` is read only to *override* the derived
  defaults. The Install tab no longer writes `.env`, and the default-runner
  readiness checks now look for the pipeline clone rather than that file.

### Removed
- The `--workflow` override — both the CLI flag and the long-hidden GUI dropdown.
  The EDPS workflow is auto-detected for every input type (YAML pre-simulation,
  CSV from the simulated FITS headers); for manual control over the EDPS /
  pyesorex invocation, use `mtr-exec` / `mtr-shell`.

## 0.3.2

### Changed
- The Install tab now editable-installs the cloned `pymetis` as `eso-pymetis`
  (`--no-deps`) so MetisWISE reuses the same checkout instead of pulling a
  second `pymetis` copy from the index.
- The Archive tab installs MetisWISE in two steps — its runtime deps
  (`commonwise`, `metis-drld`, …) with normal resolution, then `metiswise`
  itself with `--no-deps` — so the cloned `eso-pymetis`'s `pycpl==1.0.3.post4`
  pin can't downgrade our `pycpl==1.0.3.post10` (post10 ships the prebuilt
  macOS wheels). This also skips MetisWISE's jupyter/sphinx/pytest dev deps.

### Fixed
- Archive connection no longer fails with `No module named 'codes.drld_parser'`.
  MetisWISE now installs at **0.0.4** (from its GitHub tag), which imports the
  `metis-drld` pip package — installed from the credentialed private index.
  Removed the `METIS_DRLD` `git clone` and the legacy `codes.drld_parser`
  import path.

## 0.3.1

### Added
- DETLIN ON/OFF examples (IFU/LM/N, YAML + CSV) so the det-lin/gain + dark steps complete.
- `--csv-to-yaml` dry-run (CLI flag + GUI checkbox): translate a CSV test sheet to YAML, no simulation/pipeline.

### Changed
- `--workflow` is now optional for CSV-only runs (auto-detected from the simulated FITS).
- EDPS products are hardlinked into the per-run output dir instead of copied (no disk duplication).
- GUI log renders carriage-return progress (download bars, FOV steps) in place.

### Fixed
- CSV-only combined runs no longer create 0 EDPS jobs (target inferred from simulated FITS).

## 0.3.0

### Removed
- `metapkg` runner mode, the `--meta-pkg` CLI flag, and the `METIS_META_PKG`
  env var. The new `default` runner runs subprocesses inside MTR's own pipx/venv
  (where the Install tab installs pipeline dependencies), making `uv` and the
  standalone `metis-meta-package` checkout obsolete.
- `paths.meta_pkg_dir()` helper and the "Meta-package dir" field from the Run
  tab. Existing GUI settings that saved `runner=metapkg` will silently fall
  back to `default` on first launch.

### Changed
- Default runner is now `default` (was `metapkg`). It runs simulations and
  EDPS with `sys.executable` (the MTR venv's interpreter) and merges the
  Install-tab `.env` from `~/.local/share/metis-test-runner/.env` into the
  subprocess environment, prepending the venv's `bin/` to `PATH` so `edps`
  and `pyesorex` resolve to the venv copies.

## 0.2.0

First PyPI release as `metis-test-runner`.

### Changed
- Restructured the project as a proper Python package under
  `src/metis_test_runner/`. Modules are now imported as
  `from metis_test_runner import gui, run_metis, archive`.
- Switched the build backend from `uv` to `hatchling`. The `[tool.uv]` and
  `[dependency-groups]` sections are gone. Pipeline dependencies that live on
  ESO mirrors (`pycpl`, `edps`, `pyesorex`, `adari_core`) are still installed
  at runtime by the GUI's Install tab — they are not in `[project.dependencies]`
  because they are not on PyPI.
- The GUI's Install tab and the Archive tab's MetisWISE installer now shell
  out to `pip` (via `sys.executable -m pip`) with `--extra-index-url` for the
  ESO and pycpl mirrors. `uv` is no longer required to use MTR.
- Runtime data (the `METIS_Pipeline` and `METIS_Simulations` clones, `.env`,
  instrument packages, DRLD) now lives in a user data directory resolved via
  `platformdirs` — `~/.local/share/metis-test-runner/` on Linux. Override the
  location with the `METIS_DATA_DIR` environment variable. The per-asset env
  vars (`METIS_SIMULATIONS_DIR`, `METIS_INST_PKGS`) still work for back-compat.
- The CLI is now invoked as `mtr-cli` (or `python -m metis_test_runner.run_metis`)
  instead of `python src/run_metis.py`.

### Added
- `mtr` and `mtr-cli` console-script entry points. After installation, both
  are on `PATH` and can be invoked from any directory.
- `metis_test_runner.paths` — a single seam for every filesystem location MTR
  reads or writes outside the package itself.
- `metis_test_runner.indexes` — ESO mirror URL constants.
- BSD-3-Clause `LICENSE` file.
- Trusted-publishing GitHub workflow (`.github/workflows/publish.yml`)
  publishes to PyPI on `v*.*.*` tag pushes.

### Removed
- `launch.sh` — superseded by the `mtr` console script. Developers now use
  `pip install -e .[dev]` to set up a working copy.

### Notes / known limitations
- `gui.REPO_ROOT` is kept as a back-compat alias pointing at `paths.data_dir()`
  so existing test monkeypatches continue to work. To be removed in a future
  release.

## 0.1.0

Internal pre-PyPI release. Distributed via `git clone` + `./launch.sh`.
