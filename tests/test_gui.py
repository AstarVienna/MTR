"""
Unit tests for the gui package.

Covers:
  - append_log helper
  - MainWindow / tab construction (3 tabs: Run, Install, Archive)
  - Runner-dependent field visibility
  - _build_cmd_args argument construction (including auto-fetch flag)
  - InstallTab ref combos, QSettings round-trip, and the dirty-tree dialog
    (the install logic itself is covered in test_installer.py)
  - ArchiveTab construction

All tests run with QT_QPA_PLATFORM=offscreen (set in conftest.py) so no
display is required.
"""

# PyQt6 stubs type most widget getters as Optional; they are never None here.
# pyright: reportOptionalMemberAccess=false

import subprocess
from pathlib import Path

import pytest
from PyQt6.QtCore import QThread

from metis_test_runner import gui, installer, paths

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_run_tab(qapp):
    from metis_test_runner.gui import RunTab

    return RunTab()


def _argv_text(args):
    """argv as a string with absolute paths dropped.

    tmp_path names contain the very words the assertions look for (a test
    called test_unshallow_… produces a dir with "unshallow" in it), so paths
    must never take part in matching.
    """
    return " ".join(str(a) for a in args if not str(a).startswith("/"))


def _cp(stdout="", returncode=0, stderr=""):
    """A CompletedProcess standing in for one gui._git() call."""
    return subprocess.CompletedProcess([], returncode, stdout, stderr)


def _fake_git(responses, recorder=None):
    """Replacement for gui._git driven by a {substring: CompletedProcess} map.

    The first key that appears anywhere in the argv wins; anything unmatched
    comes back as a successful empty result. Pass *recorder* to capture argv.
    """

    def fake(args, cwd=None, timeout=30):
        if recorder is not None:
            recorder.append(list(args))
        joined = _argv_text(args)
        for needle, result in responses.items():
            if needle in joined:
                return result
        return _cp("")

    return fake


# ---------------------------------------------------------------------------
# append_log
# ---------------------------------------------------------------------------


class TestAppendLog:
    def test_plain_text_appended(self, qapp):
        from PyQt6.QtWidgets import QTextEdit

        from metis_test_runner.gui import log_append

        w = QTextEdit()
        log_append(w, "hello world")
        assert "hello world" in w.toPlainText()

    def test_multiple_appends_accumulate(self, qapp):
        from PyQt6.QtWidgets import QTextEdit

        from metis_test_runner.gui import log_append

        w = QTextEdit()
        log_append(w, "line one\n")
        log_append(w, "line two\n")
        text = w.toPlainText()
        assert "line one" in text
        assert "line two" in text

    def test_coloured_text_appended(self, qapp):
        from PyQt6.QtWidgets import QTextEdit

        from metis_test_runner.gui import log_append

        w = QTextEdit()
        log_append(w, "error message", "red")
        assert "error message" in w.toPlainText()

    def test_empty_colour_treated_as_no_colour(self, qapp):
        from PyQt6.QtWidgets import QTextEdit

        from metis_test_runner.gui import log_append

        w = QTextEdit()
        log_append(w, "neutral", "")  # empty string — no crash, text still added
        assert "neutral" in w.toPlainText()


# ---------------------------------------------------------------------------
# MainWindow / tab construction
# ---------------------------------------------------------------------------


class TestWindowConstruction:
    def test_main_window_creates(self, qapp):
        from metis_test_runner.gui import MainWindow

        win = MainWindow()
        assert win is not None
        win.close()

    def test_window_has_four_tabs(self, qapp):
        from PyQt6.QtWidgets import QTabWidget

        from metis_test_runner.gui import MainWindow

        win = MainWindow()
        tabs = win.findChild(QTabWidget)
        assert tabs is not None
        assert tabs.count() == 4
        win.close()

    def test_tab_labels(self, qapp):
        from PyQt6.QtWidgets import QTabWidget

        from metis_test_runner.gui import MainWindow

        win = MainWindow()
        tabs = win.findChild(QTabWidget)
        labels = [tabs.tabText(i) for i in range(tabs.count())]
        assert "Install" in labels
        assert "Run" in labels
        assert "Archive" in labels
        assert "Reports" in labels
        win.close()


# ---------------------------------------------------------------------------
# Runner field visibility
# ---------------------------------------------------------------------------


class TestRunnerFieldVisibility:
    def test_default_hides_container(self, qapp):
        tab = _make_run_tab(qapp)
        tab.runner_combo.setCurrentText("default")
        assert tab.container_row.isHidden()

    def test_native_hides_container(self, qapp):
        tab = _make_run_tab(qapp)
        tab.runner_combo.setCurrentText("native")
        assert tab.container_row.isHidden()

    def test_docker_shows_container(self, qapp):
        tab = _make_run_tab(qapp)
        tab.runner_combo.setCurrentText("docker")
        assert not tab.container_row.isHidden()

    def test_podman_shows_container(self, qapp):
        tab = _make_run_tab(qapp)
        tab.runner_combo.setCurrentText("podman")
        assert not tab.container_row.isHidden()

    def test_switching_runner_updates_visibility(self, qapp):
        tab = _make_run_tab(qapp)
        tab.runner_combo.setCurrentText("default")
        assert tab.container_row.isHidden()
        tab.runner_combo.setCurrentText("docker")
        assert not tab.container_row.isHidden()


# ---------------------------------------------------------------------------
# Instrument packages placeholder text
# ---------------------------------------------------------------------------


class TestInstPkgsPlaceholder:
    def test_default_runner_placeholder_shows_resolved_path(self, qapp):

        tab = _make_run_tab(qapp)
        tab.runner_combo.setCurrentText("default")
        assert tab.inst_edit.placeholderText() == str(paths.inst_pkgs_dir())

    def test_native_runner_placeholder_shows_resolved_path(self, qapp):

        tab = _make_run_tab(qapp)
        tab.runner_combo.setCurrentText("native")
        assert tab.inst_edit.placeholderText() == str(paths.inst_pkgs_dir())

    def test_docker_runner_placeholder_indicates_container(self, qapp):
        tab = _make_run_tab(qapp)
        tab.runner_combo.setCurrentText("docker")
        assert "container" in tab.inst_edit.placeholderText()

    def test_podman_runner_placeholder_indicates_container(self, qapp):
        tab = _make_run_tab(qapp)
        tab.runner_combo.setCurrentText("podman")
        assert "container" in tab.inst_edit.placeholderText()

    def test_switching_runner_updates_placeholder(self, qapp):

        tab = _make_run_tab(qapp)
        tab.runner_combo.setCurrentText("default")
        assert tab.inst_edit.placeholderText() == str(paths.inst_pkgs_dir())
        tab.runner_combo.setCurrentText("docker")
        assert "container" in tab.inst_edit.placeholderText()


# ---------------------------------------------------------------------------
# _build_cmd_args
# ---------------------------------------------------------------------------


class TestBuildCmdArgs:
    def _tab_with_inputs(self, qapp, *paths):
        """Build a RunTab and populate input_list with the given paths.
        Caller can mix .yaml / .yml / .csv extensions freely."""
        tab = _make_run_tab(qapp)
        for p in paths:
            tab.input_list.addItem(p)
        return tab

    def test_yaml_files_appear_in_args(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs1.yaml", "obs2.yaml")
        args = tab._build_cmd_args()
        assert "obs1.yaml" in args
        assert "obs2.yaml" in args

    def test_csv_files_appear_in_args(self, qapp):
        tab = self._tab_with_inputs(qapp, "seq1.csv", "seq2.csv")
        args = tab._build_cmd_args()
        assert "seq1.csv" in args
        assert "seq2.csv" in args

    def test_mixed_yaml_and_csv_preserved_in_order(self, qapp):
        tab = self._tab_with_inputs(qapp, "a.yaml", "b.csv", "c.yaml")
        args = tab._build_cmd_args()
        # The three input paths should appear in the order they were added,
        # tail of the args list (positional args go last).
        assert args[-3:] == ["a.yaml", "b.csv", "c.yaml"]

    def test_inputs_are_last(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.csv")
        args = tab._build_cmd_args()
        assert args[-1] == "obs.csv"

    def test_runner_always_included(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.runner_combo.setCurrentText("native")
        args = tab._build_cmd_args()
        assert "--runner" in args
        assert args[args.index("--runner") + 1] == "native"

    def test_cores_always_included(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.cores_spin.setValue(2)
        args = tab._build_cmd_args()
        assert "--cores" in args
        assert args[args.index("--cores") + 1] == "2"

    def test_csv_lines_omitted_when_both_unset(self, qapp):
        tab = self._tab_with_inputs(qapp, "seq.csv")
        # Default spin values are 0 (= unset).
        assert "--csv-lines" not in tab._build_cmd_args()

    def test_csv_lines_both_bounds(self, qapp):
        tab = self._tab_with_inputs(qapp, "seq.csv")
        tab.csv_start_spin.setValue(6)
        tab.csv_end_spin.setValue(12)
        args = tab._build_cmd_args()
        assert args[args.index("--csv-lines") + 1] == "6:12"

    def test_csv_lines_open_end(self, qapp):
        tab = self._tab_with_inputs(qapp, "seq.csv")
        tab.csv_start_spin.setValue(6)
        args = tab._build_cmd_args()
        assert args[args.index("--csv-lines") + 1] == "6:"

    def test_csv_lines_open_start(self, qapp):
        tab = self._tab_with_inputs(qapp, "seq.csv")
        tab.csv_end_spin.setValue(12)
        args = tab._build_cmd_args()
        assert args[args.index("--csv-lines") + 1] == ":12"

    def test_calib_flag_when_checked(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.calib_cb.setChecked(True)
        args = tab._build_cmd_args()
        assert "--calib" in args
        assert args[args.index("--calib") + 1] == "1"

    def test_calib_flag_zero_when_unchecked(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.calib_cb.setChecked(False)
        args = tab._build_cmd_args()
        assert "--calib" in args
        assert args[args.index("--calib") + 1] == "0"

    def test_static_flag_when_checked(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.static_cb.setChecked(True)
        args = tab._build_cmd_args()
        assert "--static" in args
        assert args[args.index("--static") + 1] == "1"

    def test_static_flag_zero_when_unchecked(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.static_cb.setChecked(False)
        args = tab._build_cmd_args()
        assert "--static" in args
        assert args[args.index("--static") + 1] == "0"

    def test_static_checked_by_default(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        assert tab.static_cb.isChecked()

    def test_no_pipeline_flag_for_sim_only_mode(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.rb_sim_only.setChecked(True)
        args = tab._build_cmd_args()
        assert "--no-pipeline" in args
        assert "--no-sim" not in args

    def test_no_sim_flag_for_pipeline_only_mode(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.rb_pipe_only.setChecked(True)
        args = tab._build_cmd_args()
        assert "--no-sim" in args
        assert "--no-pipeline" not in args

    def test_neither_flag_for_both_mode(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.rb_both.setChecked(True)
        args = tab._build_cmd_args()
        assert "--no-sim" not in args
        assert "--no-pipeline" not in args

    def test_output_dir_included_when_set(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.output_edit.setText("/tmp/myrun")
        args = tab._build_cmd_args()
        assert "-o" in args
        assert args[args.index("-o") + 1] == "/tmp/myrun"

    def test_output_dir_omitted_when_empty(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.output_edit.setText("")
        assert "-o" not in tab._build_cmd_args()

    def test_container_included_for_docker_runner(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.runner_combo.setCurrentText("docker")
        tab.container_edit.setText("my-container")
        args = tab._build_cmd_args()
        assert "--container" in args
        assert args[args.index("--container") + 1] == "my-container"

    def test_container_omitted_for_native_runner(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.runner_combo.setCurrentText("native")
        tab.container_edit.setText("ignored")
        assert "--container" not in tab._build_cmd_args()

    def test_meta_pkg_flag_never_emitted(self, qapp):
        # The --meta-pkg flag was removed when the metapkg runner was retired.
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        for runner in ("default", "native", "docker", "podman"):
            tab.runner_combo.setCurrentText(runner)
            assert "--meta-pkg" not in tab._build_cmd_args()

    def test_simulations_dir_included_when_set(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.runner_combo.setCurrentText("native")
        tab.sim_dir_edit.setText("/data/sims")
        args = tab._build_cmd_args()
        assert "--simulations-dir" in args
        assert args[args.index("--simulations-dir") + 1] == "/data/sims"

    def test_default_runner_uses_the_install_tab_simulations(self, qapp):
        # The default runner's checkout is set on the Install tab; a stale
        # per-run value must not override it.
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.runner_combo.setCurrentText("default")
        tab.sim_dir_edit.setText("/data/sims")
        assert "--simulations-dir" not in tab._build_cmd_args()
        assert tab.sim_dir_row.isHidden() and not tab.sim_dir_row_default.isHidden()
        assert str(paths.simulations_dir()) in tab.sim_dir_info.text()

    def test_inst_pkgs_included_when_set(self, qapp):
        tab = self._tab_with_inputs(qapp, "obs.yaml")
        tab.inst_edit.setText("/data/inst_pkgs")
        args = tab._build_cmd_args()
        assert "--inst-pkgs" in args
        assert args[args.index("--inst-pkgs") + 1] == "/data/inst_pkgs"

    def test_multiple_input_files_all_present(self, qapp):
        tab = self._tab_with_inputs(qapp, "a.yaml", "b.yaml", "c.yaml")
        args = tab._build_cmd_args()
        assert args[-3:] == ["a.yaml", "b.yaml", "c.yaml"]

    def test_workflow_arg_never_emitted(self, qapp):
        """The --workflow override was removed; the GUI never emits it."""
        tab = self._tab_with_inputs(qapp, "obs.csv")
        assert "--workflow" not in tab._build_cmd_args()

    # --- Input status line ---

    def test_input_status_counts_yaml_and_csv(self, qapp):
        tab = self._tab_with_inputs(qapp, "a.yaml", "b.csv", "c.yml")
        tab._refresh_input_status()
        assert tab.input_status.text() == "2 YAML  ·  1 CSV"

    def test_input_status_zero_when_empty(self, qapp):
        tab = _make_run_tab(qapp)
        assert tab.input_status.text() == "0 YAML  ·  0 CSV"


# ---------------------------------------------------------------------------
# Auto-fetch checkbox in RunTab
# ---------------------------------------------------------------------------


class TestAutoFetchCheckbox:
    def test_auto_fetch_flag_when_checked(self, qapp):
        tab = _make_run_tab(qapp)
        tab.input_list.addItem("obs.yaml")
        tab.auto_fetch_cb.setChecked(True)
        args = tab._build_cmd_args()
        assert "--auto-fetch-calibrations" in args

    def test_auto_fetch_flag_absent_when_unchecked(self, qapp):
        tab = _make_run_tab(qapp)
        tab.input_list.addItem("obs.yaml")
        tab.auto_fetch_cb.setChecked(False)
        args = tab._build_cmd_args()
        assert "--auto-fetch-calibrations" not in args

    def test_auto_fetch_unchecked_by_default(self, qapp):
        tab = _make_run_tab(qapp)
        assert not tab.auto_fetch_cb.isChecked()


class TestCsvToYamlCheckbox:
    def test_flag_when_checked(self, qapp):
        tab = _make_run_tab(qapp)
        tab.input_list.addItem("seq.csv")
        tab.csv_to_yaml_cb.setChecked(True)
        assert "--csv-to-yaml" in tab._build_cmd_args()

    def test_flag_absent_when_unchecked(self, qapp):
        tab = _make_run_tab(qapp)
        tab.input_list.addItem("seq.csv")
        tab.csv_to_yaml_cb.setChecked(False)
        assert "--csv-to-yaml" not in tab._build_cmd_args()

    def test_unchecked_by_default(self, qapp):
        tab = _make_run_tab(qapp)
        assert not tab.csv_to_yaml_cb.isChecked()

    def test_disables_mode_and_calib_options_when_checked(self, qapp):
        tab = _make_run_tab(qapp)
        tab.csv_to_yaml_cb.setChecked(True)
        for w in (
            tab.rb_both,
            tab.rb_sim_only,
            tab.rb_pipe_only,
            tab.calib_cb,
            tab.static_cb,
            tab.auto_fetch_cb,
            tab.cores_spin,
        ):
            assert not w.isEnabled()
        tab.csv_to_yaml_cb.setChecked(False)
        for w in (
            tab.rb_both,
            tab.rb_sim_only,
            tab.rb_pipe_only,
            tab.calib_cb,
            tab.static_cb,
            tab.auto_fetch_cb,
            tab.cores_spin,
        ):
            assert w.isEnabled()


# ---------------------------------------------------------------------------
# ArchiveTab construction
# ---------------------------------------------------------------------------


class TestArchiveTab:
    def test_archive_tab_creates(self, qapp):
        from metis_test_runner.gui import ArchiveTab

        tab = ArchiveTab()
        assert tab is not None

    def test_archive_tab_has_stacked_widget(self, qapp):
        from PyQt6.QtWidgets import QStackedWidget

        from metis_test_runner.gui import ArchiveTab

        tab = ArchiveTab()
        stack = tab.findChild(QStackedWidget)
        assert stack is not None
        assert stack.count() == 3


# ---------------------------------------------------------------------------
# ArchiveTab — upload page (page 2)
# ---------------------------------------------------------------------------


class TestArchiveTabUploadPage:
    """Exercise the Page 2 staging table, add/remove handlers, and upload
    gating on unresolved rows.  Classification is stubbed out so the tests
    don't depend on astropy."""

    def _make_tab(self, qapp, monkeypatch, classify=None):
        """Create an ArchiveTab with classify_fits_file patched."""
        from metis_test_runner import run_metis

        if classify is None:
            classify = lambda _p: "LM_FLAT_LAMP_RAW"
        monkeypatch.setattr(run_metis, "classify_fits_file", classify)
        from metis_test_runner.gui import ArchiveTab

        return ArchiveTab()

    def test_page_upload_table_has_three_columns(self, qapp, monkeypatch):
        tab = self._make_tab(qapp, monkeypatch)
        assert tab._stage_table.columnCount() == 3
        headers = [tab._stage_table.horizontalHeaderItem(c).text() for c in range(3)]
        assert headers == ["Filename", "DataItem class", "Full path"]

    def test_add_staged_file_appends_row_with_auto_class(
        self,
        qapp,
        tmp_path,
        monkeypatch,
    ):
        tab = self._make_tab(qapp, monkeypatch, classify=lambda _p: "LM_FLAT_LAMP_RAW")
        fits = tmp_path / "flat.fits"
        fits.write_bytes(b"")
        tab._add_staged_file(fits)
        assert tab._stage_table.rowCount() == 1
        assert tab._stage_table.item(0, 0).text() == "flat.fits"
        assert tab._stage_table.item(0, 1).text() == "LM_FLAT_LAMP_RAW"
        assert tab._stage_table.item(0, 2).text() == str(fits)

    def test_add_staged_file_unknown_uses_placeholder(
        self,
        qapp,
        tmp_path,
        monkeypatch,
    ):
        tab = self._make_tab(qapp, monkeypatch, classify=lambda _p: None)
        fits = tmp_path / "u.fits"
        fits.write_bytes(b"")
        tab._add_staged_file(fits)
        assert tab._stage_table.item(0, 1).text() == tab._UNKNOWN_CLASS_PLACEHOLDER

    def test_add_staged_file_dedupes_by_full_path(
        self,
        qapp,
        tmp_path,
        monkeypatch,
    ):
        tab = self._make_tab(qapp, monkeypatch)
        fits = tmp_path / "x.fits"
        fits.write_bytes(b"")
        tab._add_staged_file(fits)
        tab._add_staged_file(fits)
        assert tab._stage_table.rowCount() == 1

    def test_on_remove_staged_removes_selected_rows(
        self,
        qapp,
        tmp_path,
        monkeypatch,
    ):
        tab = self._make_tab(qapp, monkeypatch)
        for n in ("a.fits", "b.fits", "c.fits"):
            p = tmp_path / n
            p.write_bytes(b"")
            tab._add_staged_file(p)
        assert tab._stage_table.rowCount() == 3
        tab._stage_table.selectRow(1)
        tab._on_remove_staged()
        remaining = [tab._stage_table.item(r, 0).text() for r in range(tab._stage_table.rowCount())]
        assert remaining == ["a.fits", "c.fits"]

    def test_candidate_class_names_includes_raw_tags_and_masters(
        self,
        qapp,
        monkeypatch,
    ):
        tab = self._make_tab(qapp, monkeypatch)
        candidates = tab._candidate_class_names()
        # Covers raw tags (from DPR_TO_TAG) and master pro_catgs.
        assert "LM_FLAT_LAMP_RAW" in candidates
        assert "DARK_IFU_RAW" in candidates
        assert "MASTER_DARK_2RG" in candidates

    def test_on_upload_blocks_unresolved_rows(
        self,
        qapp,
        tmp_path,
        monkeypatch,
    ):
        from unittest.mock import patch as mock_patch

        tab = self._make_tab(qapp, monkeypatch, classify=lambda _p: None)
        fits = tmp_path / "u.fits"
        fits.write_bytes(b"")
        tab._add_staged_file(fits)
        # Select the one unresolved row, then click Upload.
        tab._stage_table.selectRow(0)
        with mock_patch("metis_test_runner.gui.archive_tab.QMessageBox.warning") as warn:
            tab._on_upload()
        warn.assert_called_once()
        # Upload button stays enabled when the guard fires (no worker dispatched).
        assert tab._upload_btn.isEnabled()

    def test_on_upload_dispatches_worker_when_all_resolved(
        self,
        qapp,
        tmp_path,
        monkeypatch,
    ):
        from unittest.mock import MagicMock
        from unittest.mock import patch as mock_patch

        tab = self._make_tab(qapp, monkeypatch, classify=lambda _p: "LM_FLAT_LAMP_RAW")
        fits = tmp_path / "ok.fits"
        fits.write_bytes(b"")
        tab._add_staged_file(fits)

        captured = {}

        class StubWorker:
            def __init__(self, entries):
                captured["entries"] = entries
                self.log = MagicMock()
                self.done = MagicMock()
                self.finished = MagicMock()
                self.progress = MagicMock()
                self.log.connect = MagicMock()
                self.done.connect = MagicMock()
                self.finished.connect = MagicMock()
                self.progress.connect = MagicMock()

            def start(self):
                captured["started"] = True

            def isRunning(self):
                return False

            def deleteLater(self):
                pass

        with mock_patch("metis_test_runner.gui.archive_tab.UploadWorker", StubWorker):
            tab._on_upload()
        assert captured.get("started") is True
        assert captured["entries"] == [(fits, "LM_FLAT_LAMP_RAW")]

    def test_page_1_has_continue_to_upload_button(self, qapp, monkeypatch):
        tab = self._make_tab(qapp, monkeypatch)
        assert hasattr(tab, "_to_upload_btn")
        # Clicking the button moves the stack to index 2 (upload page).
        tab._to_upload_btn.click()
        assert tab._stack.currentIndex() == 2


# ---------------------------------------------------------------------------
# UploadWorker
# ---------------------------------------------------------------------------


class TestUploadWorker:
    """Run the worker's body synchronously (call .run() directly) so we can
    observe signal emissions without a Qt event loop."""

    def _connect(self, worker):
        emitted = {"log": [], "progress": [], "done": []}
        worker.log.connect(lambda t, c: emitted["log"].append((t, c)))
        worker.progress.connect(lambda i, n: emitted["progress"].append((i, n)))
        worker.done.connect(lambda ok: emitted["done"].append(ok))
        return emitted

    def test_all_succeed(self, qapp, tmp_path):
        from unittest.mock import patch as mock_patch

        from metis_test_runner.gui import UploadWorker

        entries: list[tuple[Path, str | None]] = [
            (tmp_path / "a.fits", "LM_FLAT_LAMP_RAW"),
            (tmp_path / "b.fits", "DARK_IFU_RAW"),
        ]
        worker = UploadWorker(entries)
        emitted = self._connect(worker)
        with mock_patch("metis_test_runner.archive.upload_file", return_value=True):
            worker.run()
        assert emitted["done"] == [True]
        # Summary log mentions 2/2.
        summary = "".join(t for t, _ in emitted["log"])
        assert "2/2" in summary

    def test_partial_failure_reports_failure(self, qapp, tmp_path):
        """A duplicate counts as success (upload_file returns True), so a
        False is a real failure and must not end in a green success."""
        from unittest.mock import patch as mock_patch

        from metis_test_runner.gui import UploadWorker

        entries: list[tuple[Path, str | None]] = [
            (tmp_path / "a.fits", "X"),
            (tmp_path / "b.fits", "Y"),
            (tmp_path / "c.fits", "Z"),
        ]
        worker = UploadWorker(entries)
        emitted = self._connect(worker)
        with mock_patch("metis_test_runner.archive.upload_file", side_effect=[True, False, True]):
            worker.run()
        assert emitted["done"] == [False]
        assert ("\n✗ Uploaded 2/3 file(s).\n", "red") in emitted["log"]

    def test_exception_emits_false_done(self, qapp, tmp_path):
        from unittest.mock import patch as mock_patch

        from metis_test_runner.gui import UploadWorker

        worker = UploadWorker([(tmp_path / "a.fits", "X")])
        emitted = self._connect(worker)
        with mock_patch("metis_test_runner.archive.upload_file", side_effect=RuntimeError("boom")):
            worker.run()
        assert emitted["done"] == [False]
        log_text = "".join(t for t, _ in emitted["log"])
        assert "Upload failed" in log_text

    def test_progress_emits_per_file(self, qapp, tmp_path):
        from unittest.mock import patch as mock_patch

        from metis_test_runner.gui import UploadWorker

        entries: list[tuple[Path, str | None]] = [(tmp_path / f"{n}.fits", "X") for n in ("a", "b", "c")]
        worker = UploadWorker(entries)
        emitted = self._connect(worker)
        with mock_patch("metis_test_runner.archive.upload_file", return_value=True):
            worker.run()
        assert emitted["progress"] == [(1, 3), (2, 3), (3, 3)]


# ---------------------------------------------------------------------------
# InstallTab — ref selection UI
# ---------------------------------------------------------------------------


def _install_tab(qapp):
    from metis_test_runner.gui import InstallTab

    return InstallTab()


def _start_and_settle(qapp, tab):
    """Click Install and wait for the dirty-check worker, so its dialogs have run."""
    tab._start()
    _wait_for(qapp, lambda: not any(isinstance(w, gui.workers.DirtyWorker) for w in tab._workers))


class _FakeWorker:
    """Stands in for InstallWorker so _start can be driven without a thread."""

    constructed = []

    def __init__(self, refs=None, force=None):
        self.refs, self.force = refs, force
        type(self).constructed.append(self)
        self.log = self.done = None
        # WorkerHost.track_worker uses these; real QThreads have them.
        self.finished = _Sig()

    def start(self):
        pass

    def isRunning(self):
        return False

    def deleteLater(self):
        pass


def _stub_worker(monkeypatch):
    _FakeWorker.constructed = []

    class W(_FakeWorker):
        def __init__(self, refs=None, force=None):
            super().__init__(refs, force)
            # _start connects to these before calling start().
            self.log = _Sig()
            self.done = _Sig()

    monkeypatch.setattr(gui.install_tab, "InstallWorker", W)
    return _FakeWorker


class _Sig:
    def connect(self, *_a, **_k):
        pass


class TestInstallTabRefWidgets:
    def test_both_repos_get_an_editable_combo(self, qapp):
        tab = _install_tab(qapp)
        assert set(tab.ref_combos) == {"pipeline_ref", "simulations_ref"}
        for combo in tab.ref_combos.values():
            assert combo.isEditable()

    def test_enter_does_not_append_typed_text_to_the_dropdown(self, qapp):
        from PyQt6.QtWidgets import QComboBox

        tab = _install_tab(qapp)
        for combo in tab.ref_combos.values():
            assert combo.insertPolicy() == QComboBox.InsertPolicy.NoInsert

    def test_defaults_to_blank_meaning_default_branch(self, qapp):
        tab = _install_tab(qapp)
        for combo in tab.ref_combos.values():
            assert combo.currentText() == ""

    def test_populate_preserves_text_the_user_typed(self, qapp):
        # addItems() on an editable combo with currentIndex == -1 silently
        # snaps the line edit to items[0].
        tab = _install_tab(qapp)
        combo = tab.ref_combos["pipeline_ref"]
        combo.setCurrentText("my/topic-branch")
        tab._populate(combo, ["main", "develop"])
        assert combo.currentText() == "my/topic-branch"
        assert [combo.itemText(i) for i in range(combo.count())] == ["main", "develop"]

    def test_populate_leaves_an_untouched_combo_blank(self, qapp):
        tab = _install_tab(qapp)
        combo = tab.ref_combos["simulations_ref"]
        tab._populate(combo, ["main", "develop"])
        assert combo.currentText() == ""

    def test_refs_round_trip_through_qsettings(self, qapp):
        tab = _install_tab(qapp)
        tab.ref_combos["pipeline_ref"].setCurrentText("feature/x")
        tab.ref_combos["simulations_ref"].setCurrentText("v2025.05.15")
        tab._save_settings()

        fresh = _install_tab(qapp)
        assert fresh.ref_combos["pipeline_ref"].currentText() == "feature/x"
        assert fresh.ref_combos["simulations_ref"].currentText() == "v2025.05.15"
        # leave the shared store clean for other tests
        for c in fresh.ref_combos.values():
            c.setCurrentText("")
        fresh._save_settings()

    def test_ref_failure_is_reported_inline_not_in_the_install_log(self, qapp):
        tab = _install_tab(qapp)
        tab._on_ref_failed("pipeline_ref", "could not resolve host")
        assert "unavailable" in tab.ref_status["pipeline_ref"].text()
        assert tab.log_view.toPlainText() == ""
        assert "could not resolve host" in tab.ref_combos["pipeline_ref"].toolTip()


class TestInstallTabStart:
    def test_invalid_ref_blocks_the_install(self, qapp, monkeypatch):
        from PyQt6.QtWidgets import QMessageBox

        tab = _install_tab(qapp)
        fake = _stub_worker(monkeypatch)
        warned = []
        monkeypatch.setattr(QMessageBox, "warning", lambda *a, **k: warned.append(a))
        tab.ref_combos["pipeline_ref"].setCurrentText("--upload-pack=echo")
        _start_and_settle(qapp, tab)
        assert warned, "expected a warning dialog"
        assert fake.constructed == []

    def test_clean_trees_are_never_questioned(self, qapp, monkeypatch):
        from PyQt6.QtWidgets import QMessageBox

        tab = _install_tab(qapp)
        fake = _stub_worker(monkeypatch)
        asked = []
        monkeypatch.setattr(QMessageBox, "question", lambda *a, **k: asked.append(a))
        monkeypatch.setattr(gui.workers, "_dirty_files", lambda t: [])
        _start_and_settle(qapp, tab)
        assert asked == []
        assert len(fake.constructed) == 1
        assert fake.constructed[0].force == set()

    def test_declining_the_discard_dialog_aborts(self, qapp, monkeypatch):
        from PyQt6.QtWidgets import QMessageBox

        tab = _install_tab(qapp)
        fake = _stub_worker(monkeypatch)
        monkeypatch.setattr(gui.workers, "_dirty_files", lambda t: [" M x.py"])
        monkeypatch.setattr(QMessageBox, "question", lambda *a, **k: QMessageBox.StandardButton.No)
        _start_and_settle(qapp, tab)
        assert fake.constructed == []

    def test_accepting_the_dialog_forces_only_that_repo(self, qapp, monkeypatch):
        from PyQt6.QtWidgets import QMessageBox

        tab = _install_tab(qapp)
        fake = _stub_worker(monkeypatch)
        # Only the pipeline clone is dirty; confirming it must NOT authorise
        # discarding work in the simulations clone.
        monkeypatch.setattr(
            gui.workers, "_dirty_files", lambda t: [" M x.py"] if t == paths.pipeline_dir() else []
        )
        monkeypatch.setattr(QMessageBox, "question", lambda *a, **k: QMessageBox.StandardButton.Yes)
        _start_and_settle(qapp, tab)
        assert len(fake.constructed) == 1
        assert fake.constructed[0].force == {paths.pipeline_dir()}

    def test_dirty_tree_is_checked_even_when_the_ref_is_unchanged(self, qapp, monkeypatch):
        # checkout -f discards tracked edits whether or not the ref moved, so
        # the dialog must not be gated on a ref change.
        from PyQt6.QtWidgets import QMessageBox

        tab = _install_tab(qapp)
        _stub_worker(monkeypatch)
        asked = []
        monkeypatch.setattr(gui.workers, "_dirty_files", lambda t: [" M x.py"])
        monkeypatch.setattr(
            QMessageBox, "question", lambda *a, **k: (asked.append(a), QMessageBox.StandardButton.Yes)[1]
        )
        _start_and_settle(qapp, tab)  # every combo left blank — no ref change at all
        assert asked, "a dirty tree must be questioned even with a blank ref"

    def test_unreadable_status_asks_rather_than_assuming_clean(self, qapp, monkeypatch):
        from PyQt6.QtWidgets import QMessageBox

        tab = _install_tab(qapp)
        fake = _stub_worker(monkeypatch)

        def boom(_t):
            raise RuntimeError("index corrupt")

        monkeypatch.setattr(gui.workers, "_dirty_files", boom)
        monkeypatch.setattr(QMessageBox, "question", lambda *a, **k: QMessageBox.StandardButton.No)
        _start_and_settle(qapp, tab)
        assert fake.constructed == []

    def test_user_owned_repo_is_left_alone(self, qapp, monkeypatch):
        from PyQt6.QtWidgets import QMessageBox

        monkeypatch.setenv("METIS_PIPELINE_DIR", str(paths.pipeline_dir()))
        tab = _install_tab(qapp)
        fake = _stub_worker(monkeypatch)
        asked = []
        monkeypatch.setattr(
            gui.workers, "_dirty_files", lambda t: [" M x.py"] if t == paths.pipeline_dir() else []
        )
        monkeypatch.setattr(QMessageBox, "question", lambda *a, **k: asked.append(a))
        assert not tab.ref_combos["pipeline_ref"].isEnabled()
        assert not tab.ref_buttons["pipeline_ref"].isEnabled()
        assert "METIS_PIPELINE_DIR" in tab.ref_status["pipeline_ref"].text()
        _start_and_settle(qapp, tab)
        assert asked == []  # its local changes are the user's business
        assert paths.pipeline_dir() not in fake.constructed[0].refs
        assert fake.constructed[0].force == set()

    def test_selected_refs_reach_the_worker(self, qapp, monkeypatch):
        from PyQt6.QtWidgets import QMessageBox

        tab = _install_tab(qapp)
        fake = _stub_worker(monkeypatch)
        monkeypatch.setattr(gui.workers, "_dirty_files", lambda t: [])
        monkeypatch.setattr(QMessageBox, "question", lambda *a, **k: QMessageBox.StandardButton.Yes)
        tab.ref_combos["pipeline_ref"].setCurrentText("  feature/x  ")
        _start_and_settle(qapp, tab)
        assert fake.constructed[0].refs[paths.pipeline_dir()] == "feature/x"
        assert fake.constructed[0].refs[paths.simulations_dir()] == ""
        for c in tab.ref_combos.values():
            c.setCurrentText("")
        tab._save_settings()


class TestRefWorker:
    def test_status_is_emitted_before_the_network_call(self, qapp, monkeypatch):
        seen = []
        monkeypatch.setattr(gui.workers, "_describe_head", lambda t: "main @ abc")
        monkeypatch.setattr(installer, "_git", _fake_git({"ls-remote": _cp("aaa\trefs/heads/main\n")}))
        w = gui.RefWorker("k", "http://x.invalid/r.git", Path("/nope"))
        w.status.connect(lambda k, s: seen.append(("status", s)))
        w.refs.connect(lambda k, r: seen.append(("refs", r)))
        w.run()
        assert seen[0] == ("status", "main @ abc")
        assert seen[1] == ("refs", ["main"])

    def test_ls_remote_failure_emits_failed_not_refs(self, qapp, monkeypatch):
        seen = []
        monkeypatch.setattr(gui.workers, "_describe_head", lambda t: "not cloned")
        monkeypatch.setattr(
            installer,
            "_git",
            _fake_git(
                {
                    "ls-remote": _cp("", 128, "fatal: could not read Username"),
                }
            ),
        )
        w = gui.RefWorker("k", "http://x.invalid/r.git", Path("/nope"))
        w.refs.connect(lambda k, r: seen.append("refs"))
        w.failed.connect(lambda k, r: seen.append(("failed", r)))
        w.run()
        assert seen == [("failed", "fatal: could not read Username")]


class TestWorkersDelegate:
    """The QThread workers are thin wrappers over installer.Installer/Uninstaller."""

    @staticmethod
    def _stub(result, built):
        class Stub:
            def __init__(self, **kw):
                self.kw = kw
                built.append(self)

            def run(self):
                self.kw["log"]("hello\n", "cyan")
                return result

        return Stub

    def test_install_worker_forwards_refs_force_and_log(self, qapp, monkeypatch):
        built, logs, done = [], [], []
        monkeypatch.setattr(gui.workers, "Installer", self._stub(True, built))
        refs, force = {paths.pipeline_dir(): "develop"}, {paths.pipeline_dir()}
        w = gui.InstallWorker(refs=refs, force=force)
        w.log.connect(lambda text, colour: logs.append((text, colour)))
        w.done.connect(done.append)
        w.run()  # same thread: direct connections fire synchronously
        assert built[0].kw["refs"] == refs and built[0].kw["force"] == force
        assert logs == [("hello\n", "cyan")]
        assert done == [True]

    def test_uninstall_worker_reports_failure(self, qapp, monkeypatch):
        built, done = [], []
        monkeypatch.setattr(gui.workers, "Uninstaller", self._stub(False, built))
        w = gui.UninstallWorker()
        w.done.connect(done.append)
        w.run()
        assert len(built) == 1
        assert done == [False]


class TestSmokeTestGuard:
    def test_smoke_test_suppresses_the_network_probe(self, qapp, monkeypatch):
        # main() sets this; CI runs `mtr --smoke-test`, which shows the window
        # (firing showEvent) and then quits immediately.
        tab = _install_tab(qapp)
        monkeypatch.setattr(gui.widgets, "SMOKE_TEST", True)
        tab._refresh_refs()
        assert tab._ref_workers == {}


class TestMainWindowKeepsInstallTab:
    def test_install_tab_handle_exists_for_close_event(self, qapp):
        # MainWindow used to construct InstallTab inline, so closeEvent could
        # not save its settings or stop its ref-list thread.
        from metis_test_runner.gui import InstallTab, MainWindow

        win = MainWindow()
        assert isinstance(win._install_tab, InstallTab)
        win.close()


# ---------------------------------------------------------------------------
# RefComboBox — mouse access to the dropdown
# ---------------------------------------------------------------------------


class TestRefComboBox:
    def _click(self, qapp, combo):
        """A REAL click: press *and* release.

        Sending only the press hid a bug where the popup opened and the
        unhandled release immediately closed it again, so the list survived
        only while the button was held down.
        """
        from PyQt6.QtCore import QEvent, QPointF, Qt
        from PyQt6.QtGui import QMouseEvent

        def send(widget, typ):
            qapp.sendEvent(
                widget,
                QMouseEvent(
                    typ,
                    QPointF(10, 10),
                    QPointF(10, 10),
                    Qt.MouseButton.LeftButton,
                    Qt.MouseButton.LeftButton,
                    Qt.KeyboardModifier.NoModifier,
                ),
            )

        send(combo.lineEdit(), QEvent.Type.MouseButtonPress)
        # A real release goes wherever the popup now is.
        target = combo.view() if combo.view().isVisible() else combo.lineEdit()
        send(target, QEvent.Type.MouseButtonRelease)
        qapp.processEvents()

    def _combo(self, qapp, text=""):
        c = gui.RefComboBox()
        c.addItems(["main", "AIT_Templates"])
        c.setCurrentText(text)
        c.show()
        return c

    def test_is_editable_so_a_sha_can_be_pasted(self, qapp):
        assert self._combo(qapp).isEditable()

    def test_enter_does_not_append_typed_text_to_the_list(self, qapp):
        from PyQt6.QtWidgets import QComboBox

        assert self._combo(qapp).insertPolicy() == QComboBox.InsertPolicy.NoInsert

    def test_click_on_blank_field_opens_the_list(self, qapp):
        # An editable combo normally only opens from the arrow, which left the
        # branch list reachable by keyboard alone.
        c = self._combo(qapp)
        assert not c.view().isVisible()
        self._click(qapp, c)
        assert c.view().isVisible()
        c.hidePopup()

    def test_list_stays_open_after_the_button_is_released(self, qapp):
        # Regression: the popup used to close on the release, so it survived
        # only while the left button was held down.
        c = self._combo(qapp)
        self._click(qapp, c)
        qapp.processEvents()
        assert c.view().isVisible()
        c.hidePopup()

    def test_click_on_a_value_from_the_list_reopens_it(self, qapp):
        c = self._combo(qapp, "AIT_Templates")
        self._click(qapp, c)
        assert c.view().isVisible()
        c.hidePopup()

    def test_click_on_hand_typed_text_keeps_it_editable(self, qapp):
        # A pasted SHA must stay cursor-editable rather than being hijacked.
        c = self._combo(qapp, "8a50c60d4a54")
        self._click(qapp, c)
        assert not c.view().isVisible()

    def test_a_second_click_lands_on_the_list_not_the_text_field(self, qapp):
        # Once the popup is up it grabs the mouse, so the next click dismisses
        # it rather than being swallowed by the line edit and re-opening it.
        # (Synthetic events can't faithfully drive item activation, so this
        # asserts dismissal only; the keyboard path below covers selection.)
        c = self._combo(qapp)
        self._click(qapp, c)
        assert c.view().isVisible()
        self._click(qapp, c)
        assert not c.view().isVisible()

    def test_picking_from_the_open_list_sets_the_value(self, qapp):
        from PyQt6.QtCore import QEvent, Qt
        from PyQt6.QtGui import QKeyEvent

        c = self._combo(qapp)
        self._click(qapp, c)
        assert c.view().isVisible()
        for key in (Qt.Key.Key_Down, Qt.Key.Key_Return):
            qapp.sendEvent(c.view(), QKeyEvent(QEvent.Type.KeyPress, key, Qt.KeyboardModifier.NoModifier))
        qapp.processEvents()
        assert not c.view().isVisible()
        assert c.currentText() in ("main", "AIT_Templates")

    def test_typing_part_of_a_name_keeps_the_typed_text(self, qapp):
        # Regression: inline completion turned "adari" into "adariari-reports".
        from PyQt6.QtTest import QTest

        c = gui.RefComboBox()
        c.addItems(["main", "be/adari-reports", "reports-adari"])
        c.setCurrentText("")
        c.show()
        c.activateWindow()
        c.lineEdit().setFocus()
        QTest.qWaitForWindowActive(c)
        for ch in "adari":
            QTest.keyClick(c.lineEdit(), ch)
        qapp.processEvents()
        assert c.lineEdit().text() == "adari"
        popup = c.completer().popup()
        assert [popup.model().index(i, 0).data() for i in range(popup.model().rowCount())] == [
            "be/adari-reports",
            "reports-adari",
        ]
        popup.hide()

    def test_empty_list_does_not_pop_an_empty_box(self, qapp):
        c = gui.RefComboBox()
        c.show()
        self._click(qapp, c)
        assert not c.view().isVisible()


class TestComboArrowIsNotSuppressed:
    def test_theme_does_not_style_the_drop_down_subcontrol(self, qapp):
        # Styling QComboBox::drop-down at all suppresses Qt's native chevron,
        # which is an editable combo's only mouse affordance for its list.
        import re

        gui.apply_theme(qapp, "dark")
        # Strip /* … */ comments: the stylesheet explains this rule's absence
        # by naming the subcontrol.
        qss = re.sub(r"/\*.*?\*/", "", qapp.styleSheet(), flags=re.S)
        assert "QComboBox::drop-down" not in qss
        assert "QComboBox::down-arrow" not in qss


# ---------------------------------------------------------------------------
# WorkerHost — real QThreads (nothing else in this suite starts one)
# ---------------------------------------------------------------------------


class _SleepyWorker(QThread):
    """A worker that runs until interrupted, so lifetime can be observed."""

    def run(self):
        while not self.isInterruptionRequested():
            self.msleep(10)


class _Host(gui.WorkerHost):
    WORKER_STOP_MS = 3_000


class TestWorkerHost:
    def test_tracks_a_running_worker(self, qapp):
        host, worker = _Host(), _SleepyWorker()
        host.track_worker(worker)
        worker.start()
        try:
            assert worker in host.live_workers()
            assert host.busy()
        finally:
            host.stop_workers()

    def test_stop_workers_joins_them(self, qapp):
        host, worker = _Host(), _SleepyWorker()
        host.track_worker(worker)
        worker.start()
        host.stop_workers()
        assert not worker.isRunning()
        assert not host.busy()

    def test_finished_worker_is_untracked(self, qapp):
        host, worker = _Host(), _SleepyWorker()
        host.track_worker(worker)
        worker.start()
        host.stop_workers()
        worker.wait(3000)
        qapp.processEvents()  # let the queued finished handler run
        assert not host.busy()

    def test_tracking_survives_a_second_worker(self, qapp):
        """Two live workers must both be tracked — the old single-slot design
        dropped the first one's last reference and aborted the process."""
        host = _Host()
        a, b = _SleepyWorker(), _SleepyWorker()
        host.track_worker(a)
        host.track_worker(b)
        a.start()
        b.start()
        try:
            assert len(host.live_workers()) == 2
        finally:
            host.stop_workers()
        assert not a.isRunning() and not b.isRunning()

    def test_idle_host_is_not_busy(self, qapp):
        assert not _Host().busy()


class TestArchiveTabBusyGuard:
    """A second archive action must be refused, not allowed to clobber the
    running worker's slot."""

    def _tab(self, qapp, monkeypatch):
        monkeypatch.setattr(gui.main_window, "_installation_complete", lambda: True)
        monkeypatch.setattr(
            "metis_test_runner.archive.metiswise_available",
            lambda: True,
        )
        monkeypatch.setattr(
            "metis_test_runner.archive.read_env_cfg",
            lambda: {},
        )
        return gui.ArchiveTab()

    def test_second_action_is_refused_while_busy(self, qapp, monkeypatch):
        from PyQt6.QtWidgets import QMessageBox

        tab = self._tab(qapp, monkeypatch)
        worker = _SleepyWorker()
        tab.track_worker(worker)
        worker.start()
        infos = []
        monkeypatch.setattr(QMessageBox, "information", lambda *a, **k: infos.append(a))
        try:
            assert tab._reject_if_busy() is True
            assert infos, "expected a 'busy' dialog"
        finally:
            tab.stop_workers()

    def test_action_allowed_when_idle(self, qapp, monkeypatch):
        tab = self._tab(qapp, monkeypatch)
        assert tab._reject_if_busy() is False

    @pytest.mark.parametrize("pymetis", [False, True])
    def test_metiswise_install_needs_the_pipeline_pymetis(self, qapp, monkeypatch, pymetis):
        from unittest.mock import MagicMock

        from PyQt6.QtWidgets import QMessageBox

        tab = self._tab(qapp, monkeypatch)
        monkeypatch.setattr("metis_test_runner.archive.pipeline_pymetis_installed", lambda: pymetis)
        worker_cls = MagicMock()
        monkeypatch.setattr(gui.archive_tab, "MetisWISEInstallWorker", worker_cls)
        monkeypatch.setattr(tab, "track_worker", lambda w: w)
        warned = []
        monkeypatch.setattr(QMessageBox, "warning", lambda *a, **k: warned.append(a))
        tab._on_install_metiswise()
        assert bool(warned) is not pymetis
        assert worker_cls.return_value.start.called is pymetis


# ---------------------------------------------------------------------------
# GUI argv <-> CLI parser contract
# ---------------------------------------------------------------------------


class TestGuiArgsParseAsCli:
    """The GUI hand-builds an argv list that run_metis's argparse must accept.

    Nothing type-checks that coupling, so a renamed flag would pass every
    string-membership test and only fail at runtime. This closes the loop —
    it is how --prefer-masters stayed GUI-unreachable unnoticed.
    """

    def _tab(self, qapp):
        tab = _make_run_tab(qapp)
        tab.input_list.addItem("a.yaml")
        return tab

    def test_default_args_round_trip(self, qapp):
        from metis_test_runner.run_metis import parse_args

        parsed = parse_args(self._tab(qapp)._build_cmd_args())
        assert parsed.input_files == ["a.yaml"]

    def test_edps_target_round_trips(self, qapp):
        from metis_test_runner.run_metis import parse_args

        tab = self._tab(qapp)
        assert "--edps-target" not in tab._build_cmd_args()
        tab._edps_target = "metis_ifu_dark"
        assert parse_args(tab._build_cmd_args()).edps_target == ["metis_ifu_dark"]

    def test_every_toggle_combination_round_trips(self, qapp):
        from metis_test_runner.run_metis import parse_args

        tab = self._tab(qapp)
        for cb in (tab.calib_cb, tab.static_cb, tab.auto_fetch_cb):
            for state in (True, False):
                cb.setChecked(state)
                parse_args(tab._build_cmd_args())  # must not SystemExit

    def test_prefer_masters_is_not_exposed_in_the_gui(self, qapp):
        """Deliberately CLI-only: the Install tab already pins
        association_preference, so the flag is a no-op for the `default`
        runner the Run tab is overwhelmingly used with."""
        tab = self._tab(qapp)
        assert not hasattr(tab, "prefer_masters_cb")
        assert "--prefer-masters" not in tab._build_cmd_args()

    def test_csv_to_yaml_suppresses_pipeline_only_flags(self, qapp):
        tab = self._tab(qapp)
        tab.auto_fetch_cb.setChecked(True)
        tab.csv_to_yaml_cb.setChecked(True)
        args = tab._build_cmd_args()
        assert "--csv-to-yaml" in args
        assert "--auto-fetch-calibrations" not in args

    def test_runner_and_container_round_trip(self, qapp):
        from metis_test_runner.run_metis import parse_args

        tab = self._tab(qapp)
        tab.runner_combo.setCurrentText("docker")
        tab.container_edit.setText("metis-pipeline")
        parsed = parse_args(tab._build_cmd_args())
        assert parsed.runner == "docker"
        assert parsed.container == "metis-pipeline"

    def test_pipeline_only_mode_round_trips(self, qapp):
        from metis_test_runner.run_metis import parse_args

        tab = self._tab(qapp)
        tab.rb_pipe_only.setChecked(True)
        tab.pipeline_input_list.addItem("/data/fits")
        parsed = parse_args(tab._build_cmd_args())
        assert parsed.no_sim is True
        assert parsed.pipeline_input == ["/data/fits"]


# ---------------------------------------------------------------------------
# Run tab Stop, worker cancellation, cross-tab guard
# ---------------------------------------------------------------------------


def _wait_for(qapp, condition, timeout=15.0):
    import time

    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out waiting"
        qapp.processEvents()
        time.sleep(0.01)


def _pid_alive(pid):
    import os

    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


class TestRunTabStop:
    """Stop used to block the GUI thread for up to 12 s."""

    def _start(self, qapp, monkeypatch, code):
        import sys

        tab = _make_run_tab(qapp)
        tab.input_list.addItem("a.yaml")
        monkeypatch.setattr(
            gui.run_tab, "_resolve_run_metis_command", lambda: [sys.executable, "-u", "-c", code]
        )
        monkeypatch.setattr(tab, "_build_cmd_args", lambda: [])
        tab._run()
        # The echoed command contains the code, so wait for output only it prints.
        _wait_for(qapp, lambda: "READY" in tab.log_view.toPlainText())
        return tab

    def test_stop_returns_at_once_and_reports_the_cleanup(self, qapp, monkeypatch):
        import time

        code = (
            "import signal, sys, time\n"
            "def bye(*a):\n"
            "    time.sleep(0.5); print('cleaned up'); sys.exit(143)\n"
            "signal.signal(signal.SIGTERM, bye)\n"
            "print('ready'.upper()); time.sleep(30)\n"
        )
        tab = self._start(qapp, monkeypatch, code)
        start = time.monotonic()
        tab._stop()
        assert time.monotonic() - start < 0.4
        assert not tab.stop_btn.isEnabled()
        _wait_for(qapp, lambda: tab.run_btn.isEnabled())
        log = tab.log_view.toPlainText()
        assert "cleaned up" in log and "Stopped." in log
        assert not tab._kill_timer.isActive()

    def test_kills_a_run_that_ignores_sigterm(self, qapp, monkeypatch):
        code = "import signal, time\nsignal.signal(signal.SIGTERM, signal.SIG_IGN)\nprint('ready'.upper()); time.sleep(30)\n"
        tab = self._start(qapp, monkeypatch, code)
        monkeypatch.setattr(tab, "STOP_GRACE_MS", 200)
        tab._stop()
        _wait_for(qapp, lambda: tab.run_btn.isEnabled())
        assert "killing the process" in tab.log_view.toPlainText()


class TestMetisWISEInstallWorker:
    @pytest.mark.parametrize(
        ("output", "hinted"),
        [
            ("ERROR: … metiswise>=0.0.6 (from versions: none)\n", True),
            ("ERROR: … metiswise>=0.0.6 (from versions: 0.0.5)\n", False),
        ],
    )
    def test_empty_index_is_explained(self, qapp, monkeypatch, output, hinted):
        def fail(_cmd, *, on_line, **_kw):
            on_line(output, "")
            raise RuntimeError("Command exited 1")

        monkeypatch.setattr(gui.workers, "ensurepip_command_if_needed", lambda: None)
        monkeypatch.setattr(gui.workers, "stream_subprocess", fail)
        logs, done = [], []
        worker = gui.MetisWISEInstallWorker()
        worker.log.connect(lambda text, _colour: logs.append(text))
        worker.done.connect(done.append)
        worker.run()
        assert done == [False]
        assert any("VPN" in text for text in logs) is hinted


class TestInstallWorkerCancellation:
    """No worker polled isInterruptionRequested, so closing the window
    mid-install could not stop pip/git."""

    def test_stop_workers_ends_the_install_and_its_children(self, qapp, monkeypatch, tmp_path):
        import sys

        pid_file = tmp_path / "pid"
        code = (
            "import subprocess, time\n"
            f"p = subprocess.Popen(['sleep', '60']); open({str(pid_file)!r}, 'w').write(str(p.pid))\n"
            "time.sleep(60)\n"
        )

        class FakeInstaller:
            def __init__(self, *, refs, force, log, should_stop):
                self._log, self._should_stop = log, should_stop

            def run(self):
                try:
                    installer.stream_subprocess(
                        [sys.executable, "-c", code], on_line=self._log, should_stop=self._should_stop
                    )
                except installer.Cancelled:
                    return False
                return True

        monkeypatch.setattr(gui.workers, "Installer", FakeInstaller)
        host, worker = _Host(), gui.InstallWorker()
        done = []
        worker.done.connect(done.append)
        host.track_worker(worker)
        worker.start()
        _wait_for(qapp, lambda: pid_file.exists() and pid_file.read_text())
        host.stop_workers()
        assert not worker.isRunning()
        qapp.processEvents()
        assert done == [False]
        _wait_for(qapp, lambda: not _pid_alive(int(pid_file.read_text())), timeout=5)


class TestDownloadWorker:
    def _run(self, qapp, results):
        from unittest.mock import patch as mock_patch

        worker = gui.DownloadWorker(["a.fits", "b.fits"], Path("/tmp"))
        done, log = [], []
        worker.done.connect(done.append)
        worker.log.connect(lambda t, c: log.append((t, c)))
        with mock_patch("metis_test_runner.archive.download_file", side_effect=results):
            worker.run()
        return done, log

    def test_all_downloaded(self, qapp):
        done, log = self._run(qapp, [Path("a"), Path("b")])
        assert done == [True]
        assert ("\n✓ Downloaded 2/2 file(s).\n", "green") in log

    def test_failed_download_is_not_reported_as_success(self, qapp):
        done, log = self._run(qapp, [None, None])
        assert done == [False]
        assert ("\n✗ Downloaded 0/2 file(s).\n", "red") in log


class TestCrossTabGuard:
    """Install/Uninstall could run underneath a live pipeline run, and the
    MetisWISE pip install next to the Install tab's pip."""

    def test_busy_install_blocks_a_run_and_the_metiswise_install(self, qapp, monkeypatch):
        from PyQt6.QtWidgets import QMessageBox

        win = gui.MainWindow()
        worker = _SleepyWorker()
        win._install_tab.track_worker(worker)
        worker.start()
        infos = []
        monkeypatch.setattr(QMessageBox, "information", lambda *a, **k: infos.append(a))
        try:
            win._run_tab.input_list.addItem("a.yaml")
            win._run_tab._run()
            assert win._run_tab._process is None
            assert win._archive_tab.reject_if_blocked("the MetisWISE install") is True
            assert len(infos) == 2 and "an install/uninstall" in infos[0][2]
        finally:
            win._install_tab.stop_workers()
            win.close()

    def test_busy_archive_blocks_install_but_not_a_run(self, qapp):
        win = gui.MainWindow()
        worker = _SleepyWorker()
        win._archive_tab.track_worker(worker)
        worker.start()
        try:
            assert win._install_tab.jobs_blocking("the install") == ["an archive operation"]
            assert win._run_tab.jobs_blocking("a pipeline run") == []
        finally:
            win._archive_tab.stop_workers()
            win.close()


class TestDataFlowWindow:
    def _open(self, monkeypatch, installed=True):
        monkeypatch.setattr("metis_test_runner.archive.metiswise_available", lambda: installed)
        win = gui.MainWindow()
        win._flow_btn.click()
        return win, win._flow_window

    def test_button_opens_one_window_and_close_closes_it(self, qapp, monkeypatch):
        win, flow_win = self._open(monkeypatch)
        try:
            assert flow_win is not None and flow_win.isVisible()
            win._flow_btn.click()
            assert win._flow_window is flow_win
        finally:
            win.close()
        assert not flow_win.isVisible()

    def test_archive_shown_only_when_metiswise_is_installed(self, qapp, monkeypatch):
        from metis_test_runner import flow

        win, flow_win = self._open(monkeypatch, installed=False)
        try:
            assert flow.ARCHIVE_ID not in flow_win.flow.nodes
            monkeypatch.setattr("metis_test_runner.archive.metiswise_available", lambda: True)
            flow_win.rebuild()
            assert flow.ARCHIVE_ID in flow_win.flow.nodes
        finally:
            win.close()

    def test_theme_toggle_reaches_the_window(self, qapp, monkeypatch):
        win, flow_win = self._open(monkeypatch)
        try:
            win._toggle_theme()
            assert flow_win.colors is gui.THEMES[win._current_theme]
        finally:
            win._toggle_theme()
            win.close()

    def test_highlight_follows_the_run_tab(self, qapp, monkeypatch):
        win, flow_win = self._open(monkeypatch)
        try:
            # Earlier tests' saved settings may have left another mode selected.
            examples = Path(gui.__file__).parent.parent / "examples"
            win._run_tab.input_list.clear()
            win._run_tab.input_list.addItem(str(examples / "small_test.yaml"))
            win._run_tab.rb_both.setChecked(True)
            win._run_tab.csv_to_yaml_cb.setChecked(False)
            flow_win.overlay_cb.setChecked(True)  # the overlay is scanned in the background
            _wait_for(qapp, lambda: flow_win.flow.nodes["group:metis.metis_ifu_wkf"].state == "target")
            flow_win.toggle_lane("metis.metis_ifu_wkf")  # same input: the cached overlay
            assert flow_win.flow.nodes["task:metis_ifu_dark"].state == "target"
            win._run_tab.rb_sim_only.setChecked(True)
            flow_win.rebuild()
            _wait_for(qapp, lambda: flow_win.flow.nodes["task:metis_ifu_dark"].state == "idle")
        finally:
            win.close()

    def test_clicking_a_lane_expands_and_collapses_it(self, qapp, monkeypatch):
        from metis_test_runner import flow
        from metis_test_runner.flow_view import _LaneHeader

        lane = "metis.metis_n_img_wkf"
        win, flow_win = self._open(monkeypatch)
        try:
            assert not any(n.kind == "task" for n in flow_win.flow.nodes.values())
            flow_win.click(flow_win._nodes[f"group:{lane}"])
            assert "task:metis_n_img_dark" in flow_win.flow.nodes
            assert "task:metis_ifu_dark" not in flow_win.flow.nodes
            header = next(i for i in flow_win.scene.items() if isinstance(i, _LaneHeader) and i.lane == lane)
            flow_win.click(header)
            assert f"group:{lane}" in flow_win.flow.nodes
            flow_win.set_expanded(set(flow.lanes()))
            assert "task:metis_ifu_dark" in flow_win.flow.nodes
        finally:
            win.close()

    def test_pin_traces_a_task(self, qapp, monkeypatch):
        win, flow_win = self._open(monkeypatch)
        try:
            flow_win.toggle_lane("metis.metis_n_img_wkf")
            flow_win.pin("task:metis_n_img_dark")
            items = flow_win._nodes
            assert items["task:metis_n_img_lingain"].opacity() == 1.0
            assert items["task:metis_n_img_flat_lamp"].opacity() == 1.0
            assert items["raw:n_image_sci_raw"].opacity() < 1.0
            flow_win.pin("task:metis_n_img_dark")
            assert items["raw:n_image_sci_raw"].opacity() == 1.0
        finally:
            win.close()

    def test_trace_waits_for_the_pointer_to_rest(self, qapp, monkeypatch):
        from PyQt6.QtTest import QTest

        from metis_test_runner.flow_view import HOVER_MS

        win, flow_win = self._open(monkeypatch)
        try:
            flow_win.toggle_lane("metis.metis_n_img_wkf")

            # Fit redraws the scene when the window settles, so look the item up each time.
            def unrelated():
                return flow_win._nodes["raw:n_image_sci_raw"].opacity()

            flow_win.hover("task:metis_n_img_dark")
            assert unrelated() == 1.0
            QTest.qWait(HOVER_MS + 150)
            assert unrelated() < 1.0
            # Leaving clears it at once.
            flow_win.hover(None)
            assert unrelated() == 1.0
            # Passing over a node quicker than the delay shows nothing.
            flow_win.hover("task:metis_n_img_dark")
            flow_win.hover(None)
            QTest.qWait(HOVER_MS + 150)
            assert unrelated() == 1.0
        finally:
            win.close()

    def test_fit_fills_the_view(self, qapp, monkeypatch):
        from metis_test_runner import flow

        win, flow_win = self._open(monkeypatch)
        try:
            flow_win.resize(1600, 1000)
            qapp.processEvents()
            viewport = flow_win.view.viewport().rect()
            for expanded in (set(), {"metis.metis_ifu_wkf"}, set(flow.lanes())):
                flow_win.set_expanded(expanded)
                shown = flow_win.view.mapFromScene(flow_win.scene.itemsBoundingRect()).boundingRect()
                assert shown.width() > 0.85 * viewport.width(), expanded
                assert shown.height() > 0.85 * viewport.height(), expanded
        finally:
            win.close()

    def test_fit_holds_through_resizes_until_the_user_zooms(self, qapp, monkeypatch):
        from PyQt6.QtTest import QTest

        from metis_test_runner.flow_view import RESIZE_MS

        win, flow_win = self._open(monkeypatch)
        try:
            flow_win.resize(1600, 1000)
            QTest.qWait(RESIZE_MS + 150)
            big = flow_win.view.transform().m11()
            assert flow_win.fit_btn.isChecked()
            flow_win.resize(900, 600)
            QTest.qWait(RESIZE_MS + 150)
            assert flow_win.view.transform().m11() < big
            flow_win.view.zoom(1.25)
            zoomed = flow_win.view.transform().m11()
            assert not flow_win.fit_btn.isChecked()
            flow_win.resize(1600, 1000)
            QTest.qWait(RESIZE_MS + 150)
            assert flow_win.view.transform().m11() == zoomed
            flow_win.fit_btn.click()
            assert flow_win.fit_btn.isChecked()
            assert flow_win.view.transform().m11() == pytest.approx(big, rel=0.02)
        finally:
            win.close()

    def test_run_pinned_task_runs_only_what_the_input_feeds(self, qapp, monkeypatch):
        from PyQt6.QtWidgets import QMessageBox

        win, flow_win = self._open(monkeypatch)
        try:
            examples = Path(gui.__file__).parent.parent / "examples"
            win._run_tab.input_list.clear()
            win._run_tab.input_list.addItem(str(examples / "small_test.yaml"))
            win._run_tab.rb_both.setChecked(True)
            win._run_tab.csv_to_yaml_cb.setChecked(False)
            runs = []
            monkeypatch.setattr(win._run_tab, "_run", lambda: runs.append(win._run_tab._build_cmd_args()))
            warned = []
            monkeypatch.setattr(QMessageBox, "warning", lambda *a: warned.append(a[2]))
            monkeypatch.setattr(QMessageBox, "question", lambda *a: QMessageBox.StandardButton.Yes)
            assert not flow_win.run_task_btn.isEnabled()
            flow_win.toggle_lane("metis.metis_ifu_wkf")
            flow_win.pin("task:metis_ifu_rsrf")
            assert flow_win.run_task_btn.isEnabled()
            flow_win.run_task_btn.click()
            assert flow_win.run_task_btn.text() == "Checking…" and not flow_win.run_task_btn.isEnabled()
            _wait_for(qapp, lambda: warned)
            assert runs == [] and "IFU_RSRF_RAW" in warned[0]
            assert flow_win.run_task_btn.isEnabled()
            flow_win.pin("task:metis_ifu_lingain")
            flow_win.run_task_btn.click()
            _wait_for(qapp, lambda: runs)
            assert runs[0][runs[0].index("--edps-target") + 1] == "metis_ifu_lingain"
            assert win._run_tab._edps_target is None
        finally:
            win.close()

    def test_run_pinned_task_drops_a_check_for_a_task_no_longer_pinned(self, qapp, monkeypatch):
        from PyQt6.QtWidgets import QMessageBox

        from metis_test_runner import flow

        win, flow_win = self._open(monkeypatch)
        try:
            monkeypatch.setattr(flow, "task_check", lambda task, run: (True, "", []))
            asked = []
            monkeypatch.setattr(
                QMessageBox, "question", lambda *a: asked.append(a) or QMessageBox.StandardButton.No
            )
            flow_win.toggle_lane("metis.metis_ifu_wkf")
            flow_win.pin("task:metis_ifu_lingain")
            flow_win.run_task_btn.click()
            flow_win.pin("task:metis_ifu_rsrf")  # before the check's result arrives
            assert flow_win.run_task_btn.isEnabled()
            _wait_for(qapp, lambda: flow_win._check is None)
            assert asked == []
        finally:
            win.close()


@pytest.fixture
def own_data(tmp_path, monkeypatch):
    """A fresh data dir; gui/installer paths are re-resolved after the test."""
    from metis_test_runner import paths

    monkeypatch.setenv("METIS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.delenv(paths.PIPELINE_ENV, raising=False)
    monkeypatch.delenv(paths.SIMULATIONS_ENV, raising=False)
    monkeypatch.setattr(gui.workers, "_describe_head", lambda t: "main @ abc12345")
    yield tmp_path


def _pipeline_checkout(root):
    (root / "metisp" / "pymetis").mkdir(parents=True)
    (root / "metisp" / "pymetis" / "pyproject.toml").write_text("")
    (root / "metisp" / "pyrecipes").mkdir()
    return root


class TestInstallTabOwnCheckout:
    def _tab(self, qapp, monkeypatch):
        tab = _install_tab(qapp)
        monkeypatch.setattr(tab, "_refresh_refs", lambda **k: None)  # no network
        return tab

    def test_selecting_a_checkout_applies_live(self, qapp, monkeypatch, own_data):
        from metis_test_runner import installer, paths

        own = _pipeline_checkout(own_data / "own")
        tab = self._tab(qapp, monkeypatch)
        changed = []
        tab.checkouts_changed.connect(lambda: changed.append(1))
        tab._set_checkout("pipeline_ref", str(own))
        assert paths.pipeline_dir() == installer.repos()[0][3] == own
        assert {own: paths.INSTALL_TAB} == paths.user_owned_repos()
        assert paths.load_repo_dirs() == {"pipeline": own}
        assert not tab.ref_combos["pipeline_ref"].isEnabled()
        assert "Install tab" in tab.ref_status["pipeline_ref"].text()
        assert tab.checkout_edits["pipeline_ref"].text() == str(own)
        assert not tab.checkout_note.isHidden() and changed == [1]

    def test_clear_hands_the_repo_back(self, qapp, monkeypatch, own_data):
        from metis_test_runner import paths

        own = _pipeline_checkout(own_data / "own")
        tab = self._tab(qapp, monkeypatch)
        tab._set_checkout("pipeline_ref", str(own))
        tab._set_checkout("pipeline_ref", "")
        assert paths.user_owned_repos() == {} and paths.load_repo_dirs() == {}
        assert tab.ref_combos["pipeline_ref"].isEnabled()
        assert tab.checkout_edits["pipeline_ref"].text() == ""

    def test_invalid_checkout_is_refused(self, qapp, monkeypatch, own_data):
        from PyQt6.QtWidgets import QMessageBox

        from metis_test_runner import paths

        (own_data / "empty").mkdir()
        tab = self._tab(qapp, monkeypatch)
        warned = []
        monkeypatch.setattr(QMessageBox, "warning", lambda *a, **k: warned.append(a[2]))
        tab._set_checkout("pipeline_ref", str(own_data / "empty"))
        tab._set_checkout("simulations_ref", "relative/path")
        assert len(warned) == 2 and "pyproject.toml" in warned[0]
        assert paths.load_repo_dirs() == {} and paths.user_owned_repos() == {}
        assert tab.checkout_edits["pipeline_ref"].text() == ""

    def test_env_var_locks_the_field(self, qapp, monkeypatch, own_data):
        from metis_test_runner import paths

        monkeypatch.setenv(paths.PIPELINE_ENV, str(own_data / "env"))
        tab = self._tab(qapp, monkeypatch)
        edit = tab.checkout_edits["pipeline_ref"]
        assert edit.isReadOnly() and edit.text() == str(own_data / "env")
        assert not any(b.isEnabled() for b in tab.checkout_buttons["pipeline_ref"])
        tab._set_checkout("pipeline_ref", "")
        assert paths.load_repo_dirs() == {}

    def test_discard_dialog_links_to_the_readme(self, qapp, monkeypatch, own_data):
        from PyQt6.QtWidgets import QMessageBox

        from metis_test_runner import docs

        tab = self._tab(qapp, monkeypatch)
        _stub_worker(monkeypatch)
        texts = []
        monkeypatch.setattr(
            gui.workers, "_dirty_files", lambda t: [" M x.py"] if t == paths.pipeline_dir() else []
        )
        monkeypatch.setattr(
            QMessageBox, "question", lambda *a, **k: (texts.append(a[2]), QMessageBox.StandardButton.No)[1]
        )
        _start_and_settle(qapp, tab)
        assert f'<a href="{docs.url("own-checkout")}">' in texts[0]
        assert "&nbsp;" not in texts[0] and " M x.py" in texts[0]

    def test_late_ref_probe_keeps_reload_disabled(self, qapp, monkeypatch, own_data):
        # A probe started before the switch must not re-enable ↻ when it ends.
        own = _pipeline_checkout(own_data / "own")
        tab = self._tab(qapp, monkeypatch)
        tab._set_checkout("pipeline_ref", str(own))
        tab._ref_worker_done("pipeline_ref")
        assert not tab.ref_buttons["pipeline_ref"].isEnabled()
        tab._ref_worker_done("simulations_ref")
        assert tab.ref_buttons["simulations_ref"].isEnabled()


def _contrast(a: str, b: str) -> float:
    """WCAG contrast ratio of two #rrggbb colours."""

    def lum(h: str) -> float:
        rgb = [int(h.lstrip("#")[i : i + 2], 16) / 255 for i in (0, 2, 4)]
        r, g, b = [c / 12.92 if c <= 0.03928 else ((c + 0.055) / 1.055) ** 2.4 for c in rgb]
        return 0.2126 * r + 0.7152 * g + 0.0722 * b

    hi, lo = sorted((lum(a), lum(b)), reverse=True)
    return (hi + 0.05) / (lo + 0.05)


@pytest.mark.parametrize("theme", gui.THEMES)
def test_muted_text_is_readable(theme):
    # WCAG AA asks 4.5:1 for normal text; hints and placeholders are read, not decoration.
    t = gui.THEMES[theme]
    for fg in ("log_gray", "placeholder"):
        for bg in ("window", "base", "alt_base"):
            assert _contrast(t[fg], t[bg]) >= 4.5, (fg, bg)


# ---------------------------------------------------------------------------
# Off-thread git/FITS work, tables cache, per-thread DB sessions
# ---------------------------------------------------------------------------


class TestInstallTabOffThread:
    def test_head_probe_result_is_applied(self, qapp, monkeypatch, own_data):
        tab = _install_tab(qapp)
        target = paths.pipeline_dir()
        tab._probe_head("pipeline_ref", target)
        assert tab.ref_status["pipeline_ref"].text() == "currently: …"
        _wait_for(qapp, lambda: "main @ abc12345" in tab.ref_status["pipeline_ref"].text())
        tab.stop_workers()

    def test_stale_head_result_is_ignored(self, qapp, monkeypatch, own_data):
        tab = _install_tab(qapp)
        target = paths.pipeline_dir()
        tab._probe_head("pipeline_ref", target)
        tab.stop_workers()
        seq = tab._head_seq["pipeline_ref"]
        before = tab.ref_status["pipeline_ref"].text()
        tab._on_head("pipeline_ref", "old", target, seq - 1)  # superseded probe
        tab._on_head("pipeline_ref", "old", Path("/elsewhere"), seq)  # target changed
        assert tab.ref_status["pipeline_ref"].text() == before

    def test_head_probe_does_not_make_the_tab_busy(self, qapp, monkeypatch, own_data):
        tab = _install_tab(qapp)
        tab._probe_head("pipeline_ref", paths.pipeline_dir())
        assert not tab.busy()
        tab.stop_workers()

    def test_install_and_uninstall_are_disabled_while_checking(self, qapp, monkeypatch):
        import threading

        tab = _install_tab(qapp)
        _stub_worker(monkeypatch)
        gate = threading.Event()
        monkeypatch.setattr(gui.workers, "_dirty_files", lambda t: (gate.wait(5), [])[1])
        tab._start()
        try:
            assert not tab.install_btn.isEnabled() and not tab.uninstall_btn.isEnabled()
            assert tab.busy()
        finally:
            gate.set()
        _wait_for(qapp, lambda: not tab.busy())

    def test_declined_dialog_reenables_the_buttons(self, qapp, monkeypatch):
        from PyQt6.QtWidgets import QMessageBox

        tab = _install_tab(qapp)
        _stub_worker(monkeypatch)
        monkeypatch.setattr(gui.workers, "_dirty_files", lambda t: [" M x.py"])
        monkeypatch.setattr(QMessageBox, "question", lambda *a, **k: QMessageBox.StandardButton.No)
        _start_and_settle(qapp, tab)
        assert tab.install_btn.isEnabled() and tab.uninstall_btn.isEnabled()

    def test_confirm_discard_decides_from_collected_results(self, qapp, monkeypatch):
        from PyQt6.QtWidgets import QMessageBox

        tab = _install_tab(qapp)
        monkeypatch.setattr(QMessageBox, "question", lambda *a, **k: QMessageBox.StandardButton.Yes)
        pipe, sims = paths.pipeline_dir(), paths.simulations_dir()
        assert tab._confirm_discard({pipe: [" M x"], sims: []}) == {pipe}
        assert tab._confirm_discard({pipe: "boom", sims: []}) == set()
        monkeypatch.setattr(QMessageBox, "question", lambda *a, **k: QMessageBox.StandardButton.No)
        assert tab._confirm_discard({pipe: "boom"}) is None

    def test_done_resets_tables_and_signals(self, qapp, monkeypatch, own_data):
        from metis_test_runner import tables

        calls = []
        monkeypatch.setattr(tables, "reset", lambda: calls.append("reset"))
        tab = _install_tab(qapp)
        monkeypatch.setattr(tab, "_refresh_status_labels", lambda: None)
        tab.pipeline_changed.connect(lambda: calls.append("signal"))
        tab._last_action = "install"
        tab._on_done(False)
        assert calls == []
        tab._on_done(True)
        assert calls == ["reset", "signal"]

    def test_checkout_change_resets_tables_and_signals(self, qapp, monkeypatch, own_data):
        from metis_test_runner import tables

        calls = []
        monkeypatch.setattr(tables, "reset", lambda: calls.append("reset"))
        tab = _install_tab(qapp)
        monkeypatch.setattr(tab, "_refresh_refs", lambda **k: None)
        tab.pipeline_changed.connect(lambda: calls.append("signal"))
        tab._set_checkout("pipeline_ref", str(_pipeline_checkout(own_data / "own")))
        assert calls == ["reset", "signal"]
        tab.stop_workers()


class TestMainWindowPipelineChanged:
    def test_archive_and_flow_window_refresh(self, qapp, monkeypatch):
        win = gui.MainWindow()
        try:
            calls = []
            monkeypatch.setattr(win._archive_tab, "refresh_categories", lambda: calls.append("archive"))

            class Flow:
                def isVisible(self):
                    return True

                def rebuild(self, refresh=False):
                    calls.append(("flow", refresh))

            win._flow_window = Flow()
            win._install_tab.pipeline_changed.emit()
            assert calls == ["archive", ("flow", True)]
            win._flow_window = None
        finally:
            win.close()


class TestArchiveCategories:
    def test_built_lazily_and_rebuilt_keeping_the_selection(self, qapp):
        tab = gui.ArchiveTab()
        assert tab._catg_combo.count() == 1  # not built in __init__
        tab._stack.setCurrentIndex(1)
        tab.show()
        try:
            texts = [tab._catg_combo.itemText(i) for i in range(tab._catg_combo.count())]
            assert texts[0] == "(all)" and "LM_FLAT_LAMP_RAW" in texts and "MASTER_DARK_2RG" in texts
            tab._catg_combo.setCurrentText("MASTER_DARK_2RG")
            tab._catg_combo.addItem("stale")
            tab.refresh_categories()
            assert tab._catg_combo.findText("stale") == -1
            assert tab._catg_combo.currentText() == "MASTER_DARK_2RG"
        finally:
            tab.hide()


class TestFolderStaging:
    def _tab(self, qapp, monkeypatch, tmp_path, names, classify=lambda _p: "LM_FLAT_LAMP_RAW"):
        from PyQt6.QtWidgets import QFileDialog

        from metis_test_runner import run_metis

        monkeypatch.setattr(run_metis, "classify_fits_file", classify)
        (tmp_path / "sub").mkdir(exist_ok=True)
        for n in names:
            (tmp_path / n).write_bytes(b"")
        monkeypatch.setattr(QFileDialog, "getExistingDirectory", lambda *a, **k: str(tmp_path))
        return gui.ArchiveTab()

    def _add_folder(self, qapp, tab):
        tab._on_add_upload_folder()
        assert not tab._add_folder_btn.isEnabled()  # conflicting buttons stay off meanwhile
        _wait_for(qapp, lambda: tab._add_folder_btn.isEnabled() and not tab.busy())

    def test_files_are_classified_off_thread_and_added(self, qapp, monkeypatch, tmp_path):
        tab = self._tab(qapp, monkeypatch, tmp_path, ["a.fits", "sub/b.fits.gz", "c.txt"])
        self._add_folder(qapp, tab)
        assert sorted(tab._stage_table.item(r, 0).text() for r in range(tab._stage_table.rowCount())) == [
            "a.fits",
            "b.fits.gz",
        ]
        assert tab._staged == {str(tmp_path / "a.fits"), str(tmp_path / "sub" / "b.fits.gz")}
        assert tab._stage_table.item(0, 1).text() == "LM_FLAT_LAMP_RAW"
        assert tab._upload_btn.isEnabled() and tab._remove_staged_btn.isEnabled()

    def test_staged_set_follows_removal_and_duplicates_are_skipped(self, qapp, monkeypatch, tmp_path):
        tab = self._tab(qapp, monkeypatch, tmp_path, ["a.fits", "b.fits"])
        tab._add_staged_file(tmp_path / "a.fits")
        self._add_folder(qapp, tab)
        assert tab._stage_table.rowCount() == 2
        tab._stage_table.selectRow(0)
        tab._on_remove_staged()
        assert len(tab._staged) == 1 and tab._stage_table.rowCount() == 1

    def test_missing_astropy_is_reported_once(self, qapp, monkeypatch, tmp_path):
        import sys

        monkeypatch.setitem(sys.modules, "astropy.io.fits", None)  # makes the import raise
        calls = []
        tab = self._tab(qapp, monkeypatch, tmp_path, ["a.fits", "b.fits"], classify=lambda p: calls.append(p))
        self._add_folder(qapp, tab)
        tab._add_staged_file(tmp_path / "new.fits")
        text = tab._log.toPlainText()
        assert text.count("astropy is not installed") == 1
        assert calls == []  # classification is not even attempted
        assert tab._stage_table.item(0, 1).text() == tab._UNKNOWN_CLASS_PLACEHOLDER


class TestArchiveWorkersUseDbSession:
    @pytest.mark.parametrize("fail", [False, True])
    def test_query_worker_closes_its_connection(self, qapp, monkeypatch, fail):
        import contextlib

        from metis_test_runner import archive

        events = []

        @contextlib.contextmanager
        def session():
            events.append("enter")
            try:
                yield
            finally:
                events.append("exit")

        def query(**_k):
            events.append("query")
            if fail:
                raise RuntimeError("down")
            return []

        monkeypatch.setattr(archive, "db_session", session)
        monkeypatch.setattr(archive, "query_archive", query)
        gui.QueryWorker().run()
        assert events == ["enter", "query", "exit"]

    def _failing_probe(self, monkeypatch):
        from metis_test_runner import archive

        def fail(**_k):
            raise RuntimeError("bad creds")

        monkeypatch.setattr(archive, "query_archive", fail)

    def test_failed_test_connection_deactivates_new_credentials(self, qapp, monkeypatch):
        from unittest.mock import patch

        from metis_test_runner import archive

        self._failing_probe(monkeypatch)
        monkeypatch.setattr(archive, "_db_creds_applied", False)
        monkeypatch.setattr(archive, "reset_db_connection", lambda: None)
        with patch.dict("os.environ"):
            gui.workers.TestConnectionWorker(dict.fromkeys(archive.ENV_CFG_FIELDS, "x")).run()
        assert archive._db_creds_applied is False

    def test_failed_test_connection_restores_previous_credentials(self, qapp, monkeypatch):
        import os
        from unittest.mock import patch

        from metis_test_runner import archive

        self._failing_probe(monkeypatch)
        monkeypatch.setattr(archive, "reset_db_connection", lambda: None)
        good = {k: f"good-{k}" for k in archive.ENV_CFG_FIELDS}
        with patch.dict("os.environ"):
            monkeypatch.setattr(archive, "_db_creds_applied", False)
            archive.apply_db_credentials(good)
            bad = {k: f"typo-{k}" for k in archive.ENV_CFG_FIELDS}
            gui.workers.TestConnectionWorker(bad).run()
            assert all(os.environ[k] == good[k] for k in archive.ENV_CFG_FIELDS)
            assert archive._db_creds_applied is True

    def test_every_archive_worker_enters_a_session(self, qapp, monkeypatch, tmp_path):
        import contextlib

        from metis_test_runner import archive

        entered = []

        @contextlib.contextmanager
        def session():
            entered.append(1)
            yield

        monkeypatch.setattr(archive, "db_session", session)
        monkeypatch.setattr(archive, "download_file", lambda *a, **k: None)
        monkeypatch.setattr(archive, "upload_file", lambda *a, **k: False)
        monkeypatch.setattr(archive, "apply_db_credentials", lambda f: None)
        monkeypatch.setattr(archive, "query_archive", lambda **k: [])
        monkeypatch.setattr(archive, "scrub_env_cfg", lambda: False)
        from metis_test_runner import credentials

        monkeypatch.setattr(credentials, "set_db_credentials", lambda f: None)
        gui.DownloadWorker(["a"], tmp_path).run()
        gui.UploadWorker([(tmp_path / "a.fits", "X")]).run()
        gui.workers.TestConnectionWorker({"a": "1"}).run()
        assert len(entered) == 3


# ---------------------------------------------------------------------------
# First-run tour
# ---------------------------------------------------------------------------


class TestTour:
    @pytest.fixture
    def win(self, qapp):
        from PyQt6.QtCore import QSettings

        from metis_test_runner.gui import MainWindow, tour

        QSettings("METIS", "TestRunner").remove(tour.SETTINGS_KEY)
        win = MainWindow()
        win.show()
        qapp.processEvents()
        yield win
        if win._tour is not None:
            win._tour.finish()
        win.close()
        QSettings("METIS", "TestRunner").remove(tour.SETTINGS_KEY)

    def test_first_launch_runs_once_and_ends_on_install(self, qapp, win):
        from metis_test_runner.gui import tour

        win._tabs.setCurrentIndex(2)
        win.maybe_start_tour()
        overlay = win._tour
        assert overlay is not None and overlay.isVisible()
        for _ in range(len(overlay._steps)):
            overlay.next()
        assert win._tour is None
        assert tour.completed()
        assert win._tabs.currentWidget() is win._install_tab
        win.maybe_start_tour()
        assert win._tour is None  # not shown again

    def test_skip_marks_completed(self, qapp, win):
        from metis_test_runner.gui import tour

        win.start_tour()
        win._tour.finish()
        assert win._tour is None and tour.completed()

    def test_toolbar_button_replays(self, qapp, win):
        from metis_test_runner.gui import tour

        tour.mark_completed()
        win._tour_btn.click()
        assert win._tour is not None

    def test_every_targeted_step_finds_its_widget(self, qapp, win):
        from metis_test_runner.gui import tour

        steps = tour.build_steps(win)
        for step in steps:
            if step.prepare is not None:
                step.prepare()
            qapp.processEvents()
            if step.target is not None:
                rect = step.target()
                assert rect is not None and not rect.isEmpty(), step.title
                assert win.rect().intersects(rect), step.title

    def test_popup_stays_inside_small_window(self, qapp, win):
        win.resize(600, 400)
        win.start_tour()
        overlay = win._tour
        for _ in range(len(overlay._steps)):
            qapp.processEvents()
            assert overlay.rect().contains(overlay._popup.geometry()), overlay.current_step()
            overlay.next()
