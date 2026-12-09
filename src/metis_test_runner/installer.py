"""Qt-free install / uninstall logic, shared by the GUI and ``mtr-install``.

The GUI's Install tab runs :class:`Installer` / :class:`Uninstaller` on a
QThread; the ``mtr-install`` / ``mtr-uninstall`` console scripts run them in the
foreground. Nothing here may import PyQt6: QtGui links libGL/libEGL/libX11,
which headless servers often lack.
"""

from __future__ import annotations

import argparse
import codecs
import hashlib
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import tomllib
import traceback
from collections.abc import Callable
from pathlib import Path

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

from . import __version__, docs, edps_config, paths
from .env import ensurepip_command_if_needed, resolve_runtime_env
from .indexes import ESO_INDEX, PIPELINE_INDEX_PACKAGES, PYCPL_INDEX

#: ``log(text, colour)`` — the GUI passes a signal's ``emit``, the CLI prints.
LogFn = Callable[[str, str], None]

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
#
# Locations come from paths.py at the time of use, never from module copies:
# the Install tab can change a checkout while the GUI runs.

REPO_A_URL = "https://github.com/AstarVienna/METIS_Pipeline.git"
REPO_B_URL = "https://github.com/AstarVienna/METIS_Simulations.git"

#: (key, label, repo URL) of the two repositories MTR manages.
REPO_SPECS = (
    ("pipeline", "METIS_Pipeline", REPO_A_URL),
    ("simulations", "METIS_Simulations", REPO_B_URL),
)


def repos() -> tuple[tuple[str, str, str, Path], ...]:
    """(key, label, repo URL, clone target) for the two repositories, resolved now."""
    targets = {"pipeline": paths.pipeline_dir(), "simulations": paths.simulations_dir()}
    return tuple((key, label, url, targets[key]) for key, label, url in REPO_SPECS)


# Files a checkout must contain, relative to its root, per repo key. Missing
# ones mean an old ref, or a directory that is not that repository.
REQUIRED_FILES = {
    "pipeline": ("metisp/pymetis/pyproject.toml", "metisp/pyrecipes"),
    "simulations": ("pyproject.toml",),
}


def checkout_problem(key: str, target: Path) -> str | None:
    """Why *target* is not a usable checkout of repo *key*, or None."""
    for rel in REQUIRED_FILES[key]:
        if not (target / rel).exists():
            return f"{target / rel} does not exist"
    return None


# ---------------------------------------------------------------------------
# EDPS config ownership
# ---------------------------------------------------------------------------
#
# ~/.edps/application.properties is either the user's own (back it up once,
# restore it on Uninstall) or MTR's (just replace it). MTR's copy carries a
# marker with a checksum of the rest of the file, so a hand-edited MTR config
# counts as the user's. A config from an MTR predating the marker is
# indistinguishable from a personal one and is treated as such.

#: The user's own config, which Uninstall restores.
_EDPS_BACKUP = "application.properties_backup"
#: MTR's previous config, while ``edps`` writes a new one.
_EDPS_PREVIOUS = "application.properties.mtr-previous"
_EDPS_MARKER = "# Written by metis-test-runner (install bookkeeping, keep this line) sha256="
_EDPS_MARKER_RE = re.compile(r"\A# Written by metis-test-runner\b.*\bsha256=([0-9a-f]{64})\n")


def _mark_edps_config(text: str) -> str:
    """*text* with MTR's ownership marker (re)written as its first line."""
    body = _EDPS_MARKER_RE.sub("", text, count=1)
    return f"{_EDPS_MARKER}{hashlib.sha256(body.encode()).hexdigest()}\n{body}"


def _is_pristine_mtr_config(text: str) -> bool:
    """True if *text* is an EDPS config MTR wrote and nobody has edited since."""
    m = _EDPS_MARKER_RE.match(text)
    return bool(m) and hashlib.sha256(text[m.end() :].encode()).hexdigest() == m.group(1)


# ---------------------------------------------------------------------------
# Safety / logging helpers
# ---------------------------------------------------------------------------


def _assert_safe_to_remove(target: Path, *, follow_symlink: bool = False) -> None:
    """Refuse to delete from anything that isn't plausibly MTR's or EDPS's own directory.

    The data dir is ``METIS_DATA_DIR`` verbatim (see paths.py) and EDPS's
    base_dir comes from a user-editable file, so a typo or a stray
    ``METIS_DATA_DIR=$HOME`` would otherwise point Uninstall at the user's home.
    """
    if target.is_symlink() and not follow_symlink:
        raise RuntimeError(f"Refusing to remove {target}: it is a symlink. {docs.see('uninstall-refusing')}")
    resolved = target.resolve()
    if not resolved.is_dir():
        raise RuntimeError(
            f"Refusing to remove {resolved}: not a real directory. {docs.see('uninstall-refusing')}"
        )
    home = Path.home().resolve()
    shallow = min(len(resolved.parts), len(target.absolute().parts)) < 3  # /tmp → /private/tmp on macOS
    if resolved in {Path("/"), home, *home.parents} or shallow:
        raise RuntimeError(
            f"Refusing to remove {resolved}: this does not look like an MTR "
            f"data directory. Check METIS_DATA_DIR. {docs.see('uninstall-refusing')}"
        )
    cwd = Path.cwd().resolve()
    if resolved == cwd or resolved in cwd.parents:
        raise RuntimeError(
            f"Refusing to remove {resolved}: it is or contains the current working directory. "
            f"Run the uninstall from another directory. {docs.see('uninstall-refusing')}"
        )


#: What MTR creates in its data directory. Uninstall deletes these and nothing else.
DATA_DIR_ENTRIES = frozenset(
    {
        "METIS_Pipeline",
        "METIS_Simulations",
        "inst_pkgs",
        "static_calibs",
        "output",
        "settings.json",
        ".env",
        "update-check.json",
        paths.DATA_DIR_MARKER,
    }
)
#: Names other software uses too: in an unmarked METIS_DATA_DIR, deleted only once the user has seen them.
GENERIC_DATA_DIR_ENTRIES = frozenset({"output", "settings.json", ".env"})
# Leftovers of an interrupted static-calibs rebuild or atomic settings write.
_DATA_DIR_LEFTOVER_RE = re.compile(r"\Astatic_calibs\.(tmp|old)\d+\Z|\A\.(settings|update-check)\.json\..+\Z")


def _is_mtr_entry(name: str) -> bool:
    return name in DATA_DIR_ENTRIES or bool(_DATA_DIR_LEFTOVER_RE.match(name))


def _log_exception(log: LogFn, label: str, exc: BaseException) -> None:
    """Report *exc* to *log*, with a traceback for unexpected errors.

    Workers used to log only ``str(exc)``, so a KeyError deep in a helper
    surfaced as ``✗ Failed: 'foo'`` with nothing to debug from. RuntimeError is
    how this code reports *expected* failures with a written-for-humans
    message, so those stay short.
    """
    log(f"\n✗ {label}: {exc}\n", "red")
    if not isinstance(exc, RuntimeError):
        log(traceback.format_exc(), "red")


# ---------------------------------------------------------------------------
# Git helpers
# ---------------------------------------------------------------------------
#
# Two ways to run git in this module:
#   * ``_git`` — captures, never raises, usable from the GUI thread. For probes
#     (is it dirty? what is HEAD? which refs does the remote have?) where a
#     failure is information rather than an error.
#   * ``Installer._run`` — streams to the log and raises on non-zero. For
#     the install steps themselves, where a failure must abort.

# Deliberately stricter than git's own check-ref-format: a pragmatic allowlist
# is easier to reason about than replicating git's rules, and it produces a far
# better message than git's "fatal: couldn't find remote ref".
_REF_OK = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._/+@-]{0,254}\Z")

# Branches hoisted to the top of the ref dropdown, in this order.
_DEFAULT_FIRST = ("main", "master", "develop", "dev")


def _git(args: list[str], cwd: Path | None = None, timeout: int = 30) -> subprocess.CompletedProcess:
    """Run git, capture output, never raise.

    A missing binary, a timeout, or any OSError comes back as returncode 127
    with the reason in ``.stderr``, so callers only ever branch on returncode.
    ``GIT_TERMINAL_PROMPT=0`` guarantees a private/renamed repo can never block
    the caller on an interactive credential prompt.
    """
    env = resolve_runtime_env()
    env["GIT_TERMINAL_PROMPT"] = "0"
    try:
        return subprocess.run(
            ["git", *args],
            cwd=str(cwd) if cwd else None,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",  # one stray byte must not hide git's real error
            timeout=timeout,
            env=env,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return subprocess.CompletedProcess(args, 127, "", str(exc))


def _validate_ref(ref: str | None) -> str:
    """Return the cleaned ref; ``""`` means the remote's default branch.

    Raises ``ValueError`` with a user-facing message on anything else. Argument
    injection is already closed by ``--end-of-options`` at every call site and
    by argv lists (never ``shell=True``); this exists to catch typos early and
    to keep a leading ``-`` out of argv even if a future call site forgets the
    flag.
    """
    ref = (ref or "").strip()
    if not ref:
        return ""
    if not _REF_OK.match(ref) or ".." in ref or ref.endswith((".lock", "/", ".")):
        raise ValueError(
            f"{ref!r} is not a valid branch, tag or commit.\n\n"
            "Use letters, digits and . _ / + @ - with no spaces — for example "
            "'main', 'feature/my-branch', 'v0.4.2', or a full 40-character "
            "commit SHA."
        )
    return ref


def _looks_like_abbrev_sha(ref: str) -> bool:
    """True for a short hex string.

    GitHub serves ``fetch origin <sha>`` only for *full* 40-character SHAs, so
    an abbreviated one is a guaranteed round-trip failure — better to skip
    straight to the full-history fallback than pay for it.
    """
    return bool(re.fullmatch(r"[0-9a-fA-F]{4,39}", ref))


def _same_remote(a: str, b: str) -> bool:
    """Compare remote URLs ignoring a trailing slash and the .git suffix."""

    def norm(u: str) -> str:
        return u.strip().rstrip("/").removesuffix(".git")

    return norm(a) == norm(b)


def _parse_ls_remote(text: str) -> list[str]:
    """Ref names from ``git ls-remote --heads --tags`` output.

    Strips the ``refs/heads/`` / ``refs/tags/`` prefixes, drops the peeled
    ``^{}`` duplicates annotated tags emit, hoists the usual default branches,
    and dedupes globally (a repo can have a branch and a tag of the same name).
    """
    heads: list[str] = []
    tags: list[str] = []
    for line in text.splitlines():
        _sha, _tab, ref = line.partition("\t")
        ref = ref.strip()
        if not ref or ref.endswith("^{}"):
            continue
        if ref.startswith("refs/heads/"):
            heads.append(ref[len("refs/heads/") :])
        elif ref.startswith("refs/tags/"):
            tags.append(ref[len("refs/tags/") :])
    hoisted = [b for b in _DEFAULT_FIRST if b in heads]
    rest = sorted((b for b in heads if b not in hoisted), key=str.lower)
    # Reverse-lexicographic is a good-enough "newest first" for vN.N.N tags.
    ordered = hoisted + rest + sorted(set(tags), key=str.lower, reverse=True)
    return list(dict.fromkeys(ordered))


def _dirty_files(target: Path) -> list[str]:
    """``git status --porcelain`` lines for *target*; [] when clean/not a repo.

    Raises ``RuntimeError`` when git cannot answer (corrupt index, NFS stall)
    so the caller can ask the user rather than assuming a clean tree.
    """
    if not (target / ".git").exists():
        return []
    cp = _git(["-C", str(target), "status", "--porcelain"], timeout=15)
    if cp.returncode != 0:
        raise RuntimeError(cp.stderr.strip() or "git status failed")
    return cp.stdout.splitlines()


def _describe_head(target: Path) -> str:
    """Short human description of what a clone is checked out at.

    e.g. ``main @ d2d257c5 · shallow``, ``v0.4.2 (tag) @ 8a50c604 · modified``,
    ``detached @ 8a50c604``, ``not cloned``.
    """
    if not (target / ".git").exists():
        return "not cloned"
    sha = _git(["-C", str(target), "rev-parse", "--short=8", "HEAD"])
    if sha.returncode != 0:
        return "not a git repository"

    name = _git(["-C", str(target), "symbolic-ref", "--quiet", "--short", "HEAD"])
    if name.returncode == 0:
        label = name.stdout.strip()
    else:
        tag = _git(["-C", str(target), "describe", "--tags", "--exact-match", "HEAD"])
        label = f"{tag.stdout.strip()} (tag)" if tag.returncode == 0 else "detached"

    try:
        dirty = " · modified" if _dirty_files(target) else ""
    except RuntimeError:
        dirty = " · status unknown"
    # Worth surfacing: a shallow clone is why an abbreviated SHA needs a slow
    # full-history fetch.
    shallow = ""
    if _git(["-C", str(target), "rev-parse", "--is-shallow-repository"]).stdout.strip() == "true":
        shallow = " · shallow"
    return f"{label} @ {sha.stdout.strip()}{dirty}{shallow}"


# ---------------------------------------------------------------------------
# Subprocess streaming
# ---------------------------------------------------------------------------


_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def strip_ansi(text: str) -> str:
    """Remove ANSI colour/cursor escapes from subprocess output."""
    return _ANSI_RE.sub("", text)


class StreamDecoder:
    """Decode a byte stream read in arbitrary chunks and strip ANSI escapes.

    Decoding each chunk on its own turned a multi-byte character split across
    two reads into U+FFFD, and let an escape split across reads leak into the
    log; both are carried over to the next chunk instead.
    """

    _MAX_ESCAPE = 16

    def __init__(self) -> None:
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        self._pending = ""

    def feed(self, data: bytes) -> str:
        text = self._pending + self._decoder.decode(data)
        self._pending = ""
        esc = text.rfind("\x1b")
        if esc != -1 and len(text) - esc < self._MAX_ESCAPE and not _ANSI_RE.match(text, esc):
            text, self._pending = text[:esc], text[esc:]
        return strip_ansi(text)

    def flush(self) -> str:
        text = self._pending + self._decoder.decode(b"", final=True)
        self._pending = ""
        return strip_ansi(text)


class Cancelled(Exception):
    """The job was stopped on request (e.g. the window was closed)."""


#: How often the watchdog polls ``should_stop``.
_STOP_POLL_S = 0.2
#: How long a timed-out or stopped process group gets after SIGTERM before SIGKILL.
_TERM_GRACE_S = 5


def stream_subprocess(
    cmd: list,
    *,
    on_line,
    cwd: Path | None = None,
    stdin_text: str | None = None,
    timeout: int = 300,
    idle_timeout: int | None = None,
    env: dict[str, str] | None = None,
    should_stop: Callable[[], bool] | None = None,
) -> None:
    """Run *cmd*, stream its output to *on_line*, and enforce the timeouts.

    *timeout* caps the total run time; *idle_timeout*, if given, the time
    without an output line, so a slow but progressing command is not killed.
    Raises ``RuntimeError`` on a non-zero exit, ``TimeoutError`` once a timeout
    expires, and :class:`Cancelled` once *should_stop* returns true (the
    process group is stopped first: SIGTERM, then SIGKILL).

    The timeout is enforced by a watchdog rather than ``proc.wait(timeout=…)``:
    draining ``proc.stdout`` blocks until EOF, so by the time ``wait`` is
    reached the process has always already exited and the timeout could never
    fire. A hung pip download or a ``git fetch`` against a dead mirror used to
    hang the worker thread forever, with no cancel path.

    The child gets its own session so the watchdog can kill the whole process
    group — pip and git spawn their own children, which a bare ``proc.kill()``
    would orphan.
    """
    on_line(f"$ {' '.join(str(c) for c in cmd)}\n", "")
    timed_out: list[str] = []  # why, once a timeout fired
    cancelled = threading.Event()
    finished = threading.Event()
    last_output = [time.monotonic()]

    with subprocess.Popen(
        [str(c) for c in cmd],
        cwd=str(cwd) if cwd else None,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        stdin=subprocess.PIPE if stdin_text is not None else subprocess.DEVNULL,
        text=True,
        encoding="utf-8",
        errors="replace",  # one stray byte must not abort an install
        env=env if env is not None else resolve_runtime_env(),
        start_new_session=True,
    ) as proc:

        def _watch() -> None:
            deadline = time.monotonic() + timeout
            while not finished.wait(_STOP_POLL_S):
                now = time.monotonic()
                if should_stop is not None and should_stop():
                    cancelled.set()
                elif now >= deadline:
                    timed_out.append(f"timed out after {timeout}s")
                elif idle_timeout is not None and now - last_output[0] >= idle_timeout:
                    timed_out.append(f"timed out: no output for {idle_timeout}s")
                else:
                    continue
                _kill_process_group(proc, grace=_TERM_GRACE_S)
                return

        watchdog = threading.Thread(target=_watch, daemon=True)
        watchdog.start()
        try:
            if stdin_text is not None:
                try:
                    proc.stdin.write(stdin_text)  # pyright: ignore[reportOptionalMemberAccess]  # stdin is a PIPE here
                    proc.stdin.flush()  # pyright: ignore[reportOptionalMemberAccess]
                except BrokenPipeError:
                    pass
                finally:
                    try:
                        proc.stdin.close()  # pyright: ignore[reportOptionalMemberAccess]
                    except BrokenPipeError:
                        pass
            for line in proc.stdout:  # pyright: ignore[reportOptionalIterable]  # stdout is a PIPE
                last_output[0] = time.monotonic()
                on_line(strip_ansi(line), "")
            proc.wait()
        finally:
            finished.set()
            if proc.poll() is None:  # loop exited early (e.g. an error)
                _kill_process_group(proc)

    if cancelled.is_set():
        raise Cancelled(f"Stopped: {' '.join(str(c) for c in cmd)}")
    if timed_out:
        raise TimeoutError(f"Command {timed_out[0]}: {' '.join(str(c) for c in cmd)}")
    if proc.returncode not in (0, None):
        raise RuntimeError(f"Command exited {proc.returncode}: {' '.join(str(c) for c in cmd)}")


def _kill_process_group(proc: subprocess.Popen, grace: float = 0) -> None:
    """Stop *proc* and any children it spawned; never raises.

    With *grace*, SIGTERM first (so pip can clean up), and SIGKILL only if the
    process is still there after *grace* seconds.
    """
    signals = (signal.SIGTERM, signal.SIGKILL) if grace else (signal.SIGKILL,)
    for sig in signals:
        try:
            os.killpg(os.getpgid(proc.pid), sig)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.send_signal(sig)
            except OSError:
                pass
        if sig == signal.SIGKILL:
            return
        try:
            proc.wait(timeout=grace)
            return
        except subprocess.TimeoutExpired:
            continue


# ---------------------------------------------------------------------------
# Install
# ---------------------------------------------------------------------------


class Installer:
    """Executes all install steps sequentially, reporting through *log*."""

    # MTR's own pins, installed alongside pymetis's dependencies. Bumped
    # together with run_metis.IRDB_RELEASES: each irdb release names the
    # oldest ScopeSim that loads it.
    PIP_REQUIREMENTS = [
        "scopesim==0.12.0",
        "scopesim_templates==0.9.0",
    ]

    #: Build backend of the ESO sdists (edps, pyesorex, adari_core), from the default index.
    BUILD_REQUIREMENTS = ["setuptools>=45", "wheel"]

    #: A pip install is stopped after this long in total, or this long without output.
    PIP_TIMEOUT_S = 3600
    PIP_IDLE_TIMEOUT_S = 600

    @classmethod
    def _pip_deps_commands(cls) -> list[list[str]]:
        """``pip install`` argvs for the cloned pymetis's dependencies plus MTR's pins.

        The ESO packages come from their indexes alone (``--no-deps``), the rest from the
        default index alone; the editable pymetis install then fetches their own dependencies.
        """
        # pymetis's pyproject.toml names the pipeline dependencies (pycpl,
        # edps, pyesorex, adari_core, ...) and the pycpl range for this ref.
        # --upgrade makes a re-install track their newest releases: a bare
        # ``pip install edps`` leaves an already-installed older one in place.
        pyproject = paths.pipeline_dir() / "metisp" / "pymetis" / "pyproject.toml"
        deps = tomllib.loads(pyproject.read_text()).get("project", {}).get("dependencies")
        if not deps:
            raise RuntimeError(
                f"{pyproject} declares no [project] dependencies: the selected "
                f"ref predates 2025-11-29 — pick a newer one."
            )
        ours = [d for d in deps if canonicalize_name(Requirement(d).name) in PIPELINE_INDEX_PACKAGES]
        public = [d for d in deps if d not in ours]
        pip = [sys.executable, "-m", "pip", "install", "--upgrade"]
        cmds = [[*pip, *public, *cls.PIP_REQUIREMENTS]]
        if ours:
            # ESO ships sdists only; their setuptools comes from PyPI beforehand, since an
            # isolated build would fetch it from the vendor indexes, which lack it.
            cmds[:0] = [
                [*pip, *cls.BUILD_REQUIREMENTS],
                [
                    *pip,
                    "--no-deps",
                    "--no-build-isolation",
                    "--index-url",
                    PYCPL_INDEX,
                    "--extra-index-url",
                    ESO_INDEX,
                    *ours,
                ],
            ]
        return cmds

    # ── public ──────────────────────────────────────────────────────────────

    def __init__(
        self,
        refs: dict[Path, str] | None = None,
        force: set[Path] | None = None,
        log: LogFn | None = None,
        should_stop: Callable[[], bool] | None = None,
    ) -> None:
        """*refs* maps a clone target to a branch/tag/commit ("" = default).

        *force* is the set of targets whose local modifications the user has
        explicitly agreed to discard.  A **set**, not a single flag: confirming
        a reset of one clone must never authorise destroying the other.

        *should_stop* is polled during commands and between steps; once it
        returns true the install stops (see :class:`Cancelled`).
        """
        self._refs = refs or {}
        self._force = force or set()
        self._log: LogFn = log or (lambda _text, _colour: None)
        self._should_stop = should_stop or (lambda: False)

    def run(self) -> bool:
        """Run every step; return True on success. Failures are logged, not raised."""
        try:
            pipeline, sims, data = paths.pipeline_dir(), paths.simulations_dir(), paths.data_dir()
            paths.mark_data_dir(data)  # installing into it makes it MTR's, for Uninstall
            self._step(f"Cloning / updating METIS_Pipeline  →  {pipeline}")
            # pymetis and (since METIS_Simulations c0ae153) metis_simulations
            # derive their version from Git tags and refuse to build in a
            # shallow clone, so both need history.
            self._clone_or_update(
                REPO_A_URL, pipeline, self._refs.get(pipeline, ""), pipeline in self._force, full_history=True
            )

            self._step(f"Cloning / updating METIS_Simulations  →  {sims}")
            self._clone_or_update(
                REPO_B_URL, sims, self._refs.get(sims, ""), sims in self._force, full_history=True
            )

            self._check_layout()

            self._ensure_pip()

            self._step("Installing pipeline Python dependencies via pip…")
            # ESO-mirror dependencies are installed into the same interpreter
            # that hosts MTR (sys.executable points at pipx's isolated venv or
            # whatever venv the user installed MTR into). The recipe dirs reach
            # pip through resolve_runtime_env, not os.environ.
            for cmd in self._pip_deps_commands():
                self._pip(cmd, cwd=data)

            self._step("Installing pymetis (editable)…")
            # metiswise (Archive tab) depends on ``pymetis``, which is just the
            # pip build of the clone above; installing it editable makes it
            # importable in-process and satisfies that dependency.  Only the ESO
            # packages' own dependencies are fetched here, from the default index.
            self._pip(
                [sys.executable, "-m", "pip", "install", "--editable", str(pipeline / "metisp" / "pymetis")],
                cwd=data,
            )

            self._step("Installing METIS_Simulations (editable)…")
            # METIS_Simulations is cloned at install time (above) and pip-
            # installed editable so changes to the working tree are picked up
            # without a re-install.
            self._pip(
                [sys.executable, "-m", "pip", "install", "--editable", str(sims)],
                cwd=data,
            )

            self._configure_edps()

            self._log("\n✓ Installation complete.\n", "green")
            return True
        except Cancelled:
            self._log("\n■ Installation stopped.\n", "yellow")
            return False
        except Exception as exc:
            _log_exception(self._log, "Failed", exc)
            return False

    # ── private helpers ──────────────────────────────────────────────────────

    def _step(self, msg: str) -> None:
        if self._should_stop():
            raise Cancelled(msg)
        self._log(f"\n── {msg}\n", "cyan")

    def _ensure_pip(self) -> None:
        """Bootstrap pip into MTR's interpreter if it is missing (pipx venvs)."""
        boot = ensurepip_command_if_needed()
        if boot:
            self._step("Bootstrapping pip (pipx app venvs ship without it)…")
            self._run(boot)

    def _run(
        self,
        cmd: list,
        cwd: Path | None = None,
        stdin_text: str | None = None,
        timeout: int = 300,
        idle_timeout: int | None = None,
    ) -> None:
        stream_subprocess(
            cmd,
            on_line=self._log,
            cwd=cwd,
            stdin_text=stdin_text,
            timeout=timeout,
            idle_timeout=idle_timeout,
            should_stop=self._should_stop,
        )

    def _pip(self, cmd: list, cwd: Path) -> None:
        """A pip install: slow links and source builds may take long, so only silence counts."""
        self._run(cmd, cwd=cwd, timeout=self.PIP_TIMEOUT_S, idle_timeout=self.PIP_IDLE_TIMEOUT_S)

    def _clone_or_update(
        self, url: str, target: Path, ref: str = "", force: bool = False, *, full_history: bool = False
    ) -> None:
        """Put *target* on *ref* ("" = the remote's default branch).

        *force* permits discarding uncommitted local changes; the GUI collects
        that confirmation per-repo before the worker starts, and this method
        re-checks rather than trusting it, so it stays safe to call directly.

        *full_history* un-shallows the result and fetches its tags.

        A user-owned target (see ``paths.user_owned_repos``) is used as-is: no git at all.
        """
        owned = paths.user_owned_repos()
        if target in owned:
            if not target.is_dir():
                raise RuntimeError(
                    f"{target} (set via {owned[target]}) does not exist. "
                    f"{paths.change_hint(owned[target])}. {docs.see('own-checkout')}"
                )
            self._log(
                f"Using your own checkout at {target} (set via {owned[target]}) — not cloned or updated.\n",
                "yellow",
            )
            return

        try:
            ref = _validate_ref(ref)
        except ValueError as exc:
            raise RuntimeError(str(exc)) from exc

        # .git can be a directory (normal clone) OR a file pointing at
        # .git/modules/<name>/ (submodule or worktree checkout); both are
        # valid git repos.
        is_repo = (target / ".git").exists()

        # Hoisted above the ref dispatch: the pinned path runs `git init`,
        # which would otherwise happily initialise over a non-empty foreign
        # directory. If the dir is empty (a common leftover from an aborted
        # install) we can safely use it. Otherwise refuse — silently skipping
        # would leave the rest of the install referencing a bad checkout.
        if not is_repo and target.is_dir() and any(target.iterdir()):
            raise RuntimeError(
                f"{target} exists but is not a git repo and is not empty. "
                f"Remove or rename it and re-run the install."
            )

        if ref:
            self._checkout_ref(url, target, ref, force)
        elif is_repo:
            self._update_default_branch(url, target, force)
        else:
            self._run(["git", "clone", "--depth", "1", url, str(target)])

        # After the ref handling: its `fetch --depth 1` re-shallows a full repo.
        if full_history:
            self._deepen(target)

        self._log_head(target)

    # ── git plumbing ─────────────────────────────────────────────────────────

    def _checkout_ref(self, url: str, target: Path, ref: str, force: bool) -> None:
        """Move *target* onto *ref*, cloning from scratch if need be.

        A clone this call starts is removed again if it fails: the empty
        repository a mistyped ref left behind used to pass for a clone, and
        every later default-branch install then failed in it.
        """
        made = None
        if not (target / ".git").exists():
            made = target / ".git" if target.exists() else target
            try:
                # `init` + `remote add` + `fetch <ref>` reaches an arbitrary commit,
                # which `git clone --branch` cannot; it also collapses the "no
                # clone yet" and "clone exists" cases into one path.
                self._run(["git", "init", str(target)])
                self._run(["git", "-C", str(target), "remote", "add", "origin", url])
            except BaseException:
                self._discard_new_clone(made)
                raise
        else:
            self._check_origin(target, url)
        try:
            self._move_to_ref(url, target, ref, force)
        except BaseException:
            if made is not None:
                self._discard_new_clone(made)
            raise

    def _discard_new_clone(self, made: Path) -> None:
        shutil.rmtree(made, ignore_errors=True)
        self._log(f"Removed the unfinished clone {made}.\n", "yellow")

    def _move_to_ref(self, url: str, target: Path, ref: str, force: bool) -> None:
        # Before any fetch: the remote-tracking refs still show what the remote had.
        local_only = self._local_only_commits(target, ref)
        detached = self._detached_commits(target)

        # An abbreviated SHA cannot be fetched by name, so don't pay for a
        # round trip that is guaranteed to fail.
        ok = not _looks_like_abbrev_sha(ref) and self._try_fetch(target, ref, depth=1)

        if ok:
            # FETCH_HEAD is only meaningful after a *successful* fetch (a failed
            # one truncates it), so the checkout happens here and nowhere else.
            want = _git(["-C", str(target), "rev-parse", "FETCH_HEAD"]).stdout.strip()
            if self._already_at(target, ref, want):
                return
            # A branch fetch also creates refs/remotes/origin/<ref>, so this
            # tells branch from tag/commit with no extra network call.
            is_branch = self._has_remote_branch(target, ref)
            if is_branch:
                self._refuse_to_drop(target, ref, local_only)
            self._refuse_to_orphan(target, detached)
            self._make_room(target, force)
            if is_branch:
                self._run(["git", "-C", str(target), "checkout", "-f", "-B", ref, "FETCH_HEAD"])
                _git(["-C", str(target), "branch", "--set-upstream-to", f"origin/{ref}", ref])
            else:
                self._run(["git", "-C", str(target), "checkout", "-f", "--detach", "FETCH_HEAD"])
            return

        # Fallback: an abbreviated SHA, or a commit that is not at any ref tip.
        # Only a full-history fetch can resolve those locally — and only a hex
        # commit id ever needs one, so a mistyped branch name fails immediately
        # instead of downloading the whole history first.
        if not re.fullmatch(r"[0-9a-fA-F]{4,40}", ref):
            raise RuntimeError(
                f"'{ref}' is not a branch or tag in {url}. Check the spelling, "
                f"or reload the ref list (the Install tab's ↻ button, or "
                f"`mtr-install --list-refs`)."
            )
        self._log(
            f"'{ref}' cannot be fetched directly — falling back to a full "
            f"history fetch (slow; paste the full 40-character SHA to avoid "
            f"this).\n",
            "yellow",
        )
        self._deepen(target)
        self._run(["git", "-C", str(target), "fetch", "--tags", "--force", "origin"], timeout=900)
        self._checkout_local(target, url, ref, force, local_only, detached)

    def _local_only_commits(self, target: Path, branch: str) -> list[str]:
        """``<sha> <subject>`` of the commits on local *branch* that no remote branch has."""
        if (
            _git(["-C", str(target), "rev-parse", "--verify", "--quiet", f"refs/heads/{branch}"]).returncode
            != 0
        ):
            return []
        cp = _git(["-C", str(target), "log", "--format=%h %s", f"refs/heads/{branch}", "--not", "--remotes"])
        if cp.returncode != 0:
            raise RuntimeError(
                f"Could not check {target} for local commits on '{branch}': {cp.stderr.strip() or 'git log failed'}"
            )
        return cp.stdout.splitlines()

    def _detached_commits(self, target: Path) -> list[str]:
        """``<sha> <subject>`` of commits made on a detached HEAD that no ref has; [] if on a branch.

        A tag or SHA pin creates no ref, so the base is where the last checkout left HEAD (the reflog);
        without one it cannot tell, and git's own "leaving N commits behind" warning has to do.
        """
        if self._current_branch(target) is not None:
            return []
        reflog = _git(["-C", str(target), "reflog", "--format=%H %gs", "HEAD"]).stdout.splitlines()
        base = next((ln.split()[0] for ln in reflog if ln.split()[1:2] == ["checkout:"]), None)
        if base is None or _git(["-C", str(target), "cat-file", "-e", f"{base}^{{commit}}"]).returncode:
            return []
        cp = _git(
            ["-C", str(target), "log", "--format=%h %s", "HEAD"]
            + ["--not", base, "--branches", "--tags", "--remotes"]
        )
        if cp.returncode != 0:
            raise RuntimeError(
                f"Could not check {target} for commits on its detached HEAD: "
                f"{cp.stderr.strip() or 'git log failed'}"
            )
        return cp.stdout.splitlines()

    @staticmethod
    def _listed(commits: list[str]) -> str:
        shown = [f"  {c}" for c in commits[:10]]
        if len(commits) > 10:
            shown.append(f"  … and {len(commits) - 10} more")
        return "\n".join(shown)

    def _refuse_to_drop(self, target: Path, branch: str, commits: list[str]) -> None:
        """Refuse to reset *branch*, which would lose *commits*; like the blank ref's ``pull --ff-only``."""
        if not commits:
            return
        raise RuntimeError(
            f"{target}: branch '{branch}' has {len(commits)} commit(s) that no remote branch has, "
            f"and installing '{branch}' would reset the branch and lose them:\n"
            + self._listed(commits)
            + f"\nPush them (or keep them on another branch), then re-run the install. To work on "
            f"the repository yourself, use your own checkout instead. {docs.see('own-checkout')}"
        )

    def _refuse_to_orphan(self, target: Path, commits: list[str]) -> None:
        """Refuse to move a detached HEAD away from *commits*, which no branch would keep."""
        if not commits:
            return
        raise RuntimeError(
            f"{target}: {len(commits)} commit(s) were made on the detached HEAD and are on no branch, "
            f"so this install would leave them behind:\n"
            + self._listed(commits)
            + f"\nKeep them on a branch (git -C {target} branch <name>), then re-run the install. To work "
            f"on the repository yourself, use your own checkout instead. {docs.see('own-checkout')}"
        )

    def _update_default_branch(self, url: str, target: Path, force: bool) -> None:
        """Blank ref: fast-forward the checked-out branch, as MTR always has."""
        if _git(["-C", str(target), "rev-parse", "--verify", "--quiet", "HEAD"]).returncode != 0:
            # No commit checked out: an install (before MTR removed failed
            # clones) stopped between `git init` and its first checkout.
            default = self._remote_default_branch(url) or "HEAD"
            self._log(
                f"{target} has no commits yet; checking out the default branch ({default}).\n", "yellow"
            )
            self._checkout_ref(url, target, default, force)
            return
        self._run(["git", "-C", str(target), "fetch", "--all", "--prune"])

        branch = self._current_branch(target)
        if branch is None:
            # Detached HEAD left behind by an earlier pinned install. There is
            # no upstream to fast-forward, and blank means "back to normal".
            default = self._remote_default_branch(url) or "HEAD"
            self._log(
                f"Clone is on a detached HEAD; returning to the remote's default branch ({default}).\n",
                "yellow",
            )
            self._checkout_ref(url, target, default, force)
            return

        cp = _git(["-C", str(target), "pull", "--ff-only"])
        self._log(cp.stdout + cp.stderr, "")
        if cp.returncode == 0:
            return
        if not force:
            raise RuntimeError(
                f"'git pull --ff-only' failed in {target} (see above). If you "
                f"have local commits, push or drop them; if you have local "
                f"edits, re-run the install and confirm the reset when asked. "
                f"To keep them, use your own checkout instead. {docs.see('own-checkout')}"
            )
        self._make_room(target, force)
        self._run(["git", "-C", str(target), "pull", "--ff-only"])

    def _make_room(self, target: Path, force: bool) -> None:
        """Discard local modifications so a checkout can move HEAD."""
        if not (target / ".git").exists() or not _dirty_files(target):
            return
        if not force:
            raise RuntimeError(
                f"{target} has uncommitted changes and the reset was not "
                f"confirmed. Re-run the install and confirm when asked, or use "
                f"your own checkout to keep them. {docs.see('own-checkout')}"
            )
        self._run(["git", "-C", str(target), "reset", "--hard"])
        # No -x: gitignored build artefacts, simulation *.fits output and
        # inst_pkgs/ are user data and must survive. Single -f also makes git
        # refuse to recurse into a nested repository.
        self._run(["git", "-C", str(target), "clean", "-fd"])

    def _try_fetch(self, target: Path, ref: str, depth: int = 1) -> bool:
        """Fetch exactly *ref*; return False instead of raising on failure."""
        args = ["-C", str(target), "fetch"]
        if depth:
            args += ["--depth", str(depth)]
        args += ["--end-of-options", "origin", ref]
        self._log(f"$ git {' '.join(args)}\n", "")
        cp = _git(args, timeout=600)
        self._log(cp.stdout + cp.stderr, "")
        return cp.returncode == 0

    def _deepen(self, target: Path) -> None:
        """Un-shallow *target*, but only if it actually is shallow."""
        # `fetch --unshallow` errors out on an already-complete repo, and a
        # freshly `git init`ed one is not shallow either.
        if _git(["-C", str(target), "rev-parse", "--is-shallow-repository"]).stdout.strip() == "true":
            self._run(
                ["git", "-C", str(target), "fetch", "--unshallow", "--tags", "--force", "origin"], timeout=900
            )

    def _has_remote_branch(self, target: Path, ref: str) -> bool:
        return (
            _git(
                ["-C", str(target), "rev-parse", "--verify", "--quiet", f"refs/remotes/origin/{ref}"]
            ).returncode
            == 0
        )

    def _already_at(self, target: Path, ref: str, want: str) -> bool:
        """True when the checkout already matches, so nothing need be touched."""
        if not want:
            return False
        head = _git(["-C", str(target), "rev-parse", "HEAD"]).stdout.strip()
        if head != want:
            return False
        branch = self._current_branch(target)
        if self._has_remote_branch(target, ref) and branch != ref:
            return False
        self._log(f"Already at {want[:8]}; working tree left untouched.\n", "")
        return True

    def _checkout_local(
        self,
        target: Path,
        url: str,
        ref: str,
        force: bool,
        local_only: list[str] | None = None,
        detached: list[str] | None = None,
    ) -> None:
        """Check out a ref that is already present in the local object store."""
        # ^{commit} peels annotated tags and rejects a ref naming a tree/blob.
        cp = _git(
            ["-C", str(target), "rev-parse", "--verify", "--quiet", "--end-of-options", f"{ref}^{{commit}}"]
        )
        if cp.returncode != 0:
            raise RuntimeError(
                f"'{ref}' is not a branch, tag or commit in {url}. Check the "
                f"spelling, or reload the ref list (the Install tab's ↻ button, "
                f"or `mtr-install --list-refs`)."
            )
        want = cp.stdout.strip()
        if self._already_at(target, ref, want):
            return
        is_branch = self._has_remote_branch(target, ref)
        if is_branch:
            self._refuse_to_drop(target, ref, local_only or [])
        self._refuse_to_orphan(target, detached or [])
        self._make_room(target, force)
        if is_branch:
            self._run(["git", "-C", str(target), "checkout", "-f", "-B", ref, f"origin/{ref}"])
        else:
            self._run(["git", "-C", str(target), "checkout", "-f", "--detach", want])

    def _check_origin(self, target: Path, url: str) -> None:
        """Warn — never fail — when the clone points somewhere unexpected.

        Developers on these repos legitimately point the clone at their own
        fork, which is the whole reason this feature exists, so a mismatch is
        reported and honoured rather than "corrected".
        """
        cp = _git(["-C", str(target), "remote", "get-url", "origin"])
        if cp.returncode != 0:
            self._run(["git", "-C", str(target), "remote", "add", "origin", url])
            return
        have = cp.stdout.strip()
        if not _same_remote(have, url):
            self._log(
                f"⚠ {target.name}: origin is {have}, not {url}. Fetching the "
                f"requested ref from that remote instead.\n",
                "yellow",
            )

    def _current_branch(self, target: Path) -> str | None:
        """Checked-out branch name, or None when HEAD is detached."""
        cp = _git(["-C", str(target), "symbolic-ref", "--quiet", "--short", "HEAD"])
        return cp.stdout.strip() if cp.returncode == 0 else None

    def _remote_default_branch(self, url: str) -> str | None:
        cp = _git(["ls-remote", "--symref", "--end-of-options", url, "HEAD"], timeout=20)
        for line in cp.stdout.splitlines():
            if line.startswith("ref: refs/heads/"):
                return line[len("ref: refs/heads/") :].split("\t")[0].strip()
        return None

    def _log_head(self, target: Path) -> None:
        """Log exactly which commit landed, so it can be quoted in a bug report."""
        if not (target / ".git").exists():
            return
        self._log(f"→ {target.name}: {_describe_head(target)}\n", "green")
        cp = _git(["-C", str(target), "log", "-1", "--format=%H  %cs  %s"])
        if cp.returncode == 0:
            self._log(f"   {cp.stdout.strip()}\n", "")

    def _check_layout(self) -> None:
        """Fail early when the selected refs predate the current repo layout.

        Without this, an old ref sails through checkout and then either dies
        inside `pip install --editable` with an opaque backend traceback, or —
        worse — silently yields a pipeline with zero recipes because
        PYCPL_RECIPE_DIR points at a directory that does not exist.
        """
        owned = paths.user_owned_repos()
        for key, _label, _url, target in repos():
            for rel in REQUIRED_FILES[key]:
                needed = target / rel
                if needed.exists():
                    continue
                if target in owned:
                    raise RuntimeError(
                        f"{needed} does not exist: {target} (set via "
                        f"{owned[target]}) does not look like a current checkout "
                        f"of that repository. {paths.change_hint(owned[target])}. "
                        f"{docs.see('own-checkout')}"
                    )
                raise RuntimeError(
                    f"{needed} does not exist at the selected ref. That ref "
                    f"probably predates the current repository layout — pick "
                    f"a newer one."
                )

    def _configure_edps(self) -> None:
        """Set the current EDPS config aside, let ``edps`` write a new one, and patch it.

        If that fails, the config that was there is put back.
        """
        self._step("Checking for existing EDPS configuration…")
        moved = self._backup_edps_config()
        try:
            self._step("Initialising EDPS…")
            self._init_edps()
            self._step("Patching ~/.edps/application.properties…")
            self._patch_edps_config()
        except BaseException:
            self._restore_edps_config(moved)
            raise
        if moved is not None and moved.name == _EDPS_PREVIOUS:
            moved.unlink(missing_ok=True)

    def _backup_edps_config(self) -> Path | None:
        """Move the current application.properties aside so ``edps`` writes a fresh one.

        MTR's own, unedited config goes to a temporary name and is deleted once
        the new one is in place: backing it up would make Uninstall "restore" it
        as if it were the user's. The user's config becomes the backup that
        Uninstall restores; if one exists already, it is kept and this config
        is set aside under a timestamped name instead, never deleted.

        Returns where the config went, or None if there was none.
        """
        props = edps_config.path()
        if not props.exists():
            return None
        try:
            ours = _is_pristine_mtr_config(props.read_text())
        except (OSError, UnicodeDecodeError):
            ours = False
        if ours:
            moved = props.with_name(_EDPS_PREVIOUS)
            props.replace(moved)
            self._log(f"Replacing MTR's own {props}\n", "")
            return moved
        moved = props.with_name(_EDPS_BACKUP)
        if moved.exists():
            stamp = time.strftime("%Y%m%dT%H%M%S")
            moved = props.with_name(f"{_EDPS_BACKUP}.{stamp}")
            n = 1
            while moved.exists():
                moved, n = props.with_name(f"{_EDPS_BACKUP}.{stamp}-{n}"), n + 1
            self._log(
                f"{props.with_name(_EDPS_BACKUP)} already holds your original config, which "
                f"Uninstall restores; the current one is kept as {moved}\n",
                "yellow",
            )
        else:
            self._log(f"Existing {props} found — backed up to {moved}\n", "yellow")
        props.rename(moved)
        return moved

    def _restore_edps_config(self, moved: Path | None) -> None:
        """Undo _backup_edps_config after a failed EDPS set-up; never raises."""
        if moved is None or not moved.exists():
            return
        props = edps_config.path()
        try:
            moved.replace(props)
            self._log(f"Put your EDPS configuration back in {props}.\n", "yellow")
        except OSError as exc:
            self._log(f"✗ Could not put {moved} back as {props}: {exc}\n", "red")

    def _init_edps(self) -> None:
        """Run edps once to generate ~/.edps/application.properties.

        With no config present (``_backup_edps_config`` ensures that), edps only
        prompts for a bookkeeping directory (we send a newline to accept the
        default), writes the config and exits without starting a server. Don't
        follow up with ``edps -s``: that would *start* a server on the config's
        default port and then fail to stop it.
        """
        edps_bin = Path(sys.executable).parent / "edps"
        self._run([str(edps_bin)], cwd=paths.data_dir(), stdin_text="\n", timeout=60)

    def _patch_edps_config(self) -> None:
        props = edps_config.path()
        if not props.exists():
            raise RuntimeError(f"{props} not found — did EDPS initialise correctly?")
        # fmt: off
        updates = {
            "port":                   "4444",
            "workflow_dir":           f"{paths.pipeline_dir()}/metisp/workflows",
            "esorex_path":            "pyesorex",
            "association_preference": "master_per_quality_level",
            "categories":             ".*",
            "pattern":                "$TASK/$TIMESTAMP/$object$_$pro.catg$.$EXT",
            # Hardlink products into the per-run output dir instead of copying
            # them, so they don't consume disk twice (once in the EDPS working
            # store ~/EDPS_data, once under the run's output folder). Requires
            # both to be on the same filesystem (true by default — both under
            # $HOME); use "symlink" instead if the output dir is on another mount.
            "mode":                   "link",
            # Wipe EDPS bookkeeping on every server startup. Without this, a
            # stale db.json entry whose on-disk outputs have been removed will
            # collide with a fresh submission's deterministic job UUID and make
            # EDPS short-circuit the run with a FileNotFoundError.
            "truncate":               "True",
        }
        # fmt: on
        text, old = edps_config.patch_text(props.read_text(), updates)
        for key, value in old.items():
            if value is None:
                raise RuntimeError(
                    f"{props} has no '{key}=' line to patch — EDPS config "
                    f"format may have changed; re-run EDPS initialisation."
                )
        paths.write_text_atomic(props, _mark_edps_config(text))
        self._log(f"Patched {props}\n", "")


# ---------------------------------------------------------------------------
# Uninstall
# ---------------------------------------------------------------------------


class Uninstaller:
    """Reverses every change made by Installer (and the Archive-tab
    MetisWISE install).

    Steps: pip-uninstall the installed packages, delete the whole user data
    directory, restore or remove the EDPS configuration, and clear the stored
    archive credentials from the OS keyring.

    Each step is isolated in its own ``try/except`` so a single failure (e.g. a
    keyring backend that is unavailable, or a directory that is busy) is logged
    but does not abort the remaining steps.  ``run()`` returns False if any
    step failed.
    """

    # Top-level packages the Install tab installs: the pipeline deps plus the
    # two editable installs, by their distribution names (the pymetis clone
    # registers as ``pymetis``, or ``eso-pymetis`` for refs before 2026-07-13;
    # METIS_Simulations as ``metis_simulations``).
    PIPELINE_PACKAGES = [
        "pycpl",
        "edps",
        "pyesorex",
        "adari_core",
        "scopesim",
        "scopesim_templates",
        "pymetis",
        "eso-pymetis",
        "metis_simulations",
    ]

    def __init__(
        self,
        log: LogFn | None = None,
        should_stop: Callable[[], bool] | None = None,
        confirmed: bool = False,
    ) -> None:
        """*confirmed*: the user saw uninstall_summary() (which lists unmarked entries) and agreed."""
        self._log: LogFn = log or (lambda _text, _colour: None)
        self._should_stop = should_stop or (lambda: False)
        self._confirmed = confirmed

    def run(self) -> bool:
        """Run every step; return False if any of them failed or it was stopped.

        A stop request ends the uninstall before the next step rather than
        letting it carry on into deleting the data directory.
        """
        try:
            return self._run_steps()
        except Cancelled:
            self._log("\n■ Uninstall stopped.\n", "yellow")
            return False

    def _run_steps(self) -> bool:
        from keyring import errors as keyring_errors

        from . import archive
        from . import credentials as credstore
        from .archive import METISWISE_PACKAGES

        ok = True

        # ── pip uninstall ─────────────────────────────────────────────────
        self._step("Uninstalling Python packages via pip…")
        self._log(
            "Only the explicitly-installed packages are removed; their "
            "transitive sub-dependencies are left in place.\n",
            "yellow",
        )
        packages = [*self.PIPELINE_PACKAGES, *METISWISE_PACKAGES]
        try:
            # pipx venvs have no pip; bootstrap it so the uninstall can run
            # (the packages live in the venv even when pip itself is absent).
            self._ensure_pip()
            # pip exits 0 for not-installed names ("WARNING: Skipping …"), so a
            # single call is safe whether or not MetisWISE was ever installed.
            self._run([sys.executable, "-m", "pip", "uninstall", "-y", *packages])
        except Cancelled:
            raise
        except Exception as exc:
            ok = False
            self._log(f"✗ pip uninstall failed: {exc}\n", "red")

        # ── delete the user data directory ────────────────────────────────
        self._step(f"Removing MTR's files from the data directory  →  {paths.data_dir(create=False)}")
        try:
            if not self._remove_data_dir():
                ok = False
        except Cancelled:
            raise
        except Exception as exc:
            ok = False
            self._log(f"✗ Failed to remove data directory: {exc}\n", "red")

        # ── restore / remove EDPS configuration ───────────────────────────
        self._step("Cleaning up EDPS configuration…")
        try:
            self._cleanup_edps()
        except Exception as exc:
            ok = False
            self._log(f"✗ EDPS cleanup failed: {exc}\n", "red")

        # ── clear keyring credentials ─────────────────────────────────────
        self._step("Clearing stored archive credentials…")
        for label, deleter in (
            ("legacy OmegaCEN pip", credstore.delete_pip_credentials),
            ("archive DB",   credstore.delete_db_credentials),
        ):  # fmt: skip
            try:
                deleter()
                self._log(f"Removed {label} credentials from the keyring.\n", "")
            except credstore.CredentialsUnavailable as exc:
                if isinstance(exc.__cause__, keyring_errors.NoKeyringError):
                    # No backend at all: nothing was ever persisted.
                    self._log(f"Could not clear {label} credentials: {exc}\n", "yellow")
                else:
                    ok = False
                    self._log(f"✗ Could not clear {label} credentials: {exc}\n", "red")

        try:
            cfg = archive.scrub_env_cfg()
            if cfg:
                self._log(f"Removed archive credentials from {cfg}\n", "")
        except Exception as exc:
            ok = False
            self._log(f"✗ Failed to scrub Environment.cfg: {exc}\n", "red")

        if ok:
            self._log("\n✓ Uninstall complete.\n", "green")
        else:
            self._log(
                "\n⚠ Uninstall finished with errors (see above).\n",
                "yellow",
            )
        return ok

    # ── private helpers ───────────────────────────────────────────────────

    def _step(self, msg: str) -> None:
        if self._should_stop():
            raise Cancelled(msg)
        self._log(f"\n── {msg}\n", "cyan")

    def _ensure_pip(self) -> None:
        """Bootstrap pip into MTR's interpreter if it is missing (pipx venvs)."""
        boot = ensurepip_command_if_needed()
        if boot:
            self._step("Bootstrapping pip (pipx app venvs ship without it)…")
            self._run(boot)

    def _run(self, cmd: list, timeout: int = 300) -> None:
        stream_subprocess(cmd, on_line=self._log, timeout=timeout, should_stop=self._should_stop)

    def _remove_data_dir(self) -> bool:
        """Delete what MTR created in the data dir, then the dir itself if that left it empty.

        Only the entries in ``DATA_DIR_ENTRIES`` are deleted, so a mistyped
        ``METIS_DATA_DIR`` cannot take unrelated files with it. A user-owned
        checkout (env var or Install tab) is never removed, nor anything holding one.

        Returns False if anything was refused or could not be deleted.
        """
        owned = paths.user_owned_repos()
        for kept, var in owned.items():
            self._log(f"Keeping your own checkout {kept} (set via {var}).\n", "yellow")
        root = paths.data_dir(create=False)
        if not root.exists():
            self._log(f"{root} does not exist — nothing to remove.\n", "")
            return True
        try:
            _assert_safe_to_remove(root, follow_symlink=True)
        except RuntimeError as exc:
            self._log(f"✗ {exc}\n", "red")
            return False
        real = root.resolve()
        kept = [t.resolve() for t in owned if t.exists()]
        if any(real == t or t in real.parents for t in kept):
            self._log(f"{root} is (inside) a user-owned checkout — not removed.\n", "yellow")
            return True

        def holds_kept(e: Path) -> bool:
            return not e.is_symlink() and any(e.resolve() == t or e.resolve() in t.parents for t in kept)

        unsure = set() if self._confirmed or paths.data_dir_is_mtrs() else GENERIC_DATA_DIR_ENTRIES
        ok = True
        left: list[str] = []
        unsure_left: list[str] = []
        marker = root / paths.DATA_DIR_MARKER
        for entry in sorted(root.iterdir()):
            if entry.name in unsure:
                unsure_left.append(entry.name)
                continue
            if not _is_mtr_entry(entry.name) or holds_kept(entry) or entry == marker:
                left.append(entry.name)
                continue
            if entry.is_symlink() or not entry.is_dir():
                entry.unlink()  # unlinking a symlink never touches its target
                self._log(f"Removed {entry}\n", "")
                continue
            failures: list[str] = []
            shutil.rmtree(entry, onexc=lambda _f, path, exc, _acc=failures: _acc.append(f"{path}: {exc}"))
            if failures:
                ok = False
                left.append(entry.name)
                self._log(f"✗ Could not fully remove {entry} ({len(failures)} item(s) left):\n", "red")
                for line in failures[:10]:
                    self._log(f"    {line}\n", "red")
            else:
                self._log(f"Removed {entry}\n", "")
        if marker.name in left and ok:  # last: a failed uninstall still trusts the dir when re-run
            marker.unlink()
            left.remove(marker.name)
        if unsure_left:
            self._log(
                f"Kept {', '.join(unsure_left)} in {root}: METIS_DATA_DIR points at a folder MTR did not "
                f"mark as its own ({paths.DATA_DIR_MARKER}), so they may not be MTR's. Check METIS_DATA_DIR, "
                f"then delete them yourself, or run mtr-uninstall without --yes to confirm them.\n",
                "yellow",
            )
        if left:
            self._log(
                f"Left in {root} (not created by MTR, or not removable): {', '.join(left)}\n",
                "yellow",
            )
        if left or unsure_left:
            return ok
        if root.is_symlink():
            self._log(f"{root} is a symlink; it and its (now empty) target are left in place.\n", "yellow")
        else:
            root.rmdir()
            self._log(f"Removed {root}\n", "")
        return ok

    def _cleanup_edps(self) -> None:
        """If the install backed up a pre-existing config, restore it; otherwise, if
        the config is MTR's and unedited, remove the whole EDPS state (config dir +
        the base_dir bookkeeping/data directory). Any other config is the user's and is kept.

        Later configs the install set aside (``application.properties_backup.<time>``)
        are always kept, and listed.
        """
        edps_dir = Path.home() / ".edps"
        props = edps_dir / "application.properties"
        backup = props.with_name(_EDPS_BACKUP)
        later = sorted(edps_dir.glob(f"{_EDPS_BACKUP}.*"))
        if later:
            self._log(
                "Kept configs set aside by later installs: " + ", ".join(str(p) for p in later) + "\n",
                "yellow",
            )
        if backup.exists():
            if props.exists():
                props.unlink()
            backup.rename(props)
            self._log(f"Restored original {props} from backup.\n", "green")
            return
        # No backup: only MTR's unedited config proves the install made this EDPS state
        # (a restored, hand-edited or pre-marker config is the user's).
        if not props.exists():
            self._log(f"{props} does not exist — nothing to remove.\n", "")
            return
        try:
            ours = _is_pristine_mtr_config(props.read_text())
        except (OSError, UnicodeDecodeError):
            ours = False
        if not ours:
            self._log(
                f"{props} is not MTR's unedited config, so {edps_dir} and its EDPS data are left in place.\n",
                "yellow",
            )
            return
        # Resolve the bookkeeping dir from the config *before* deleting it.
        base_dir = self._edps_base_dir(props)
        # base_dir comes from a user-editable file: vet both targets before
        # deleting either, with the same guard as the data directory.
        if not base_dir.is_absolute():
            raise RuntimeError(f"Refusing to remove base_dir={base_dir}: not an absolute path (see {props})")
        targets = [base_dir] if later else [edps_dir, base_dir]
        for target in targets:
            if target.exists():
                _assert_safe_to_remove(target)
        if later and props.exists():
            props.unlink()
            self._log(f"Removed {props}\n", "")
        for target in targets:
            if target.exists():
                shutil.rmtree(target)
                self._log(f"Removed {target}\n", "")
            else:
                self._log(f"{target} does not exist — nothing to remove.\n", "")

    @staticmethod
    def _edps_base_dir(props: Path) -> Path:
        """``base_dir`` from the EDPS config; falls back to ~/EDPS_data."""
        value = (edps_config.get("base_dir", props=props) or "").strip()
        return Path(value).expanduser() if value else Path.home() / "EDPS_data"


def remote_refs(url: str) -> list[str]:
    """Branches and tags of *url* (see ``_parse_ls_remote``).

    Raises ``RuntimeError`` carrying git's last stderr line when the remote is
    unreachable, so callers can report "offline?" instead of an empty list.
    """
    cp = _git(["ls-remote", "--heads", "--tags", "--end-of-options", url], timeout=20)
    if cp.returncode != 0:
        raise RuntimeError((cp.stderr.strip().splitlines() or ["git ls-remote failed"])[-1])
    return _parse_ls_remote(cp.stdout)


# ---------------------------------------------------------------------------
# Confirmation texts — shared by the GUI dialogs and the CLI prompts
# ---------------------------------------------------------------------------


def discard_summary(label: str, target: Path, entries: list) -> str:
    modified = [e for e in entries if not e.startswith("?")]
    untracked = [e for e in entries if e.startswith("?")]
    parts = [f"{label} ({target}) has uncommitted changes.\n"]
    for title, group in (("Will be reverted:", modified), ("Will be deleted:", untracked)):
        if not group:
            continue
        parts.append(title)
        parts.extend(f"  {e}" for e in group[:20])
        if len(group) > 20:
            parts.append(f"  … and {len(group) - 20} more")
        parts.append("")
    parts.append(
        "Ignored build artefacts (__pycache__, build/, *.fits, inst_pkgs/) "
        "are kept.\n"
        "These changes are discarded only if the checkout has to move.\n\n"
        f"{own_checkout_hint(label)}\n\n"
        "Continue?"
    )
    return "\n".join(parts)


def own_checkout_hint(label: str) -> str:
    """How to keep local edits to repo *label*: run MTR against your own checkout."""
    key = next(k for k, lbl, _url in REPO_SPECS if lbl == label)
    return (
        f"To keep local edits, clone {label} elsewhere and select it as your own "
        f"checkout on the Install tab (or set {paths.REPO_ENV[key]}); MTR never "
        f"changes your own checkout.\n{docs.see('own-checkout')}"
    )


def _unmarked_entries() -> list[str]:
    """What uninstall would delete from a METIS_DATA_DIR that MTR did not mark as its own."""
    root = paths.data_dir(create=False)
    if paths.data_dir_is_mtrs() or not root.is_dir():
        return []
    try:
        return sorted(e.name + "/" * e.is_dir() for e in root.iterdir() if _is_mtr_entry(e.name))
    except OSError:
        return []


def uninstall_summary() -> str:
    """The uninstall confirmation; agreeing to it is what Uninstaller(confirmed=True) means."""
    root = paths.data_dir(create=False)
    notes = "".join(
        f"\nYour own checkout {t} (set via {var}) is kept." for t, var in paths.user_owned_repos().items()
    )
    unsure = _unmarked_entries()
    if unsure:
        notes += (
            f"\n\n⚠ METIS_DATA_DIR ({root}) has no {paths.DATA_DIR_MARKER} marker, so MTR cannot tell "
            "whether it made these. Check that they are MTR's before you continue:\n"
            + "\n".join(f"  {name}" for name in unsure)
        )
    return (
        "This will permanently:\n"
        "• pip-uninstall all pipeline and MetisWISE packages\n"
        f"• delete MTR's files in its data directory ({root}),\n"
        "  including the runs under output/ (other files there are kept)\n"
        "• restore or remove the EDPS configuration\n"
        "• delete stored archive credentials from the OS keyring and ~/.awe/Environment.cfg\n"
        "  (other settings there are kept)\n"
        f"{notes}\n\n"
        "Transitive sub-dependencies are not removed. Continue?"
    )


# ---------------------------------------------------------------------------
# Command line: mtr-install / mtr-uninstall
# ---------------------------------------------------------------------------
#
# Headless counterparts of the Install tab's two buttons, for servers reached
# over SSH. Refs are stateless: they apply to one run and are never read from
# or written to the GUI's saved settings (which would need Qt).

_ANSI_CODES = {"cyan": "36", "green": "32", "yellow": "33", "red": "31"}


def _console_log(text: str, colour: str) -> None:
    """Print a log chunk, coloured only on a terminal and unless NO_COLOR is set."""
    code = _ANSI_CODES.get(colour)
    if code and sys.stdout.isatty() and not os.environ.get("NO_COLOR"):
        text = f"\x1b[{code}m{text}\x1b[0m"
    sys.stdout.write(text)
    sys.stdout.flush()


def _interactive() -> bool:
    return sys.stdin.isatty()


def _confirm(question: str) -> bool:
    """y/N prompt; EOF counts as no."""
    try:
        return input(f"{question} [y/N] ").strip().lower() in ("y", "yes")
    except EOFError:
        return False


def _collect_force(discard_changes: bool) -> set[Path] | None:
    """Targets whose local changes may be discarded, or None to abort.

    CLI counterpart of ``InstallTab._confirm_discard``: every dirty clone is
    checked, whether or not its ref changes, because ``checkout -f`` discards
    tracked edits either way.
    """
    force: set[Path] = set()
    owned = paths.user_owned_repos()
    for _key, label, _url, target in repos():
        if target in owned:
            continue
        try:
            entries = _dirty_files(target)
        except RuntimeError as exc:
            question = f"Could not determine whether {label} ({target}) has local changes:\n\n{exc}\n\nContinue anyway?"
            if _interactive() and _confirm(question):
                continue
            print(f"mtr-install: could not check {target} for local changes: {exc}", file=sys.stderr)
            return None
        if not entries:
            continue
        if not discard_changes:
            if not _interactive():
                print(
                    f"mtr-install: {label} ({target}) has uncommitted changes. Commit or stash "
                    f"them, or re-run with --discard-changes to discard them.\n"
                    f"{own_checkout_hint(label)}",
                    file=sys.stderr,
                )
                return None
            if not _confirm(discard_summary(label, target, entries)):
                return None
        force.add(target)
    return force


def _list_refs() -> int:
    owned = paths.user_owned_repos()
    for _key, label, url, target in repos():
        print(f"{label}  ({target})")
        print(f"  currently: {_describe_head(target)}")
        if target in owned:
            print(f"  your own checkout (set via {owned[target]}) — not managed by MTR")
            continue
        try:
            refs = remote_refs(url)
        except RuntimeError as exc:
            print(f"  available: unknown — offline? ({exc})")
            continue
        print("  available:")
        for ref in refs:
            print(f"    {ref}")
    return 0


def _install_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="mtr-install",
        description="Headless equivalent of the GUI's Install tab: clone or update "
        "METIS_Pipeline and METIS_Simulations into MTR's data directory, pip-install "
        "the pipeline dependencies into MTR's own venv, and configure EDPS. "
        "Safe to re-run: existing clones are updated, not re-cloned.",
        epilog="Example: mtr-install --pipeline-ref develop --simulations-ref v0.4.2",
    )
    for key, label, _url in REPO_SPECS:
        p.add_argument(
            f"--{key}-ref",
            metavar="REF",
            default="",
            help=f"{label} branch, tag or full 40-character commit SHA. Omitted: the "
            "default branch — a checked-out branch is fast-forwarded, a clone on a "
            "tag/commit returns to the default branch.",
        )
    p.add_argument(
        "--discard-changes",
        action="store_true",
        help="Discard uncommitted changes in the clones without asking (gitignored "
        "files are kept). Otherwise you are asked, or the install aborts when not on "
        "a terminal.",
    )
    p.add_argument(
        "--list-refs",
        action="store_true",
        help="Show what each clone is checked out at and the branches/tags available upstream, then exit.",
    )
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


def _install(argv: list[str] | None) -> int:
    p = _install_parser()
    args = p.parse_args(argv)
    if not shutil.which("git"):
        print(
            "mtr-install: git is not installed; install it first (e.g. `sudo apt install git`).",
            file=sys.stderr,
        )
        return 1
    if args.list_refs:
        return _list_refs()
    try:
        refs = {target: _validate_ref(getattr(args, f"{key}_ref")) for key, _label, _url, target in repos()}
    except ValueError as exc:
        p.error(str(exc))
    owned = paths.user_owned_repos()
    for key, _label, _url, target in repos():
        if refs[target] and target in owned:
            p.error(
                f"--{key}-ref cannot be used with your own checkout (set via {owned[target]}): MTR does not change it."
            )
    force = _collect_force(args.discard_changes)
    if force is None:
        print("mtr-install: aborted.", file=sys.stderr)
        return 2
    return 0 if Installer(refs=refs, force=force, log=_console_log).run() else 1


def _uninstall(argv: list[str] | None) -> int:
    p = argparse.ArgumentParser(
        prog="mtr-uninstall",
        description="Headless equivalent of the GUI's Uninstall button. "
        + uninstall_summary().split("\n\n")[0],
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("-y", "--yes", action="store_true", help="Do not ask for confirmation.")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    args = p.parse_args(argv)
    if not args.yes:
        if not _interactive():
            print("mtr-uninstall: not on a terminal; re-run with --yes to confirm.", file=sys.stderr)
            return 2
        if not _confirm(uninstall_summary()):
            print("mtr-uninstall: aborted.", file=sys.stderr)
            return 2
    return 0 if Uninstaller(log=_console_log, confirmed=not args.yes).run() else 1


def install_main(argv: list[str] | None = None) -> int:
    """Entry point for the ``mtr-install`` console script."""
    try:
        return _install(argv)
    except KeyboardInterrupt:
        print("\nAborted.", file=sys.stderr)
        return 130


def uninstall_main(argv: list[str] | None = None) -> int:
    """Entry point for the ``mtr-uninstall`` console script."""
    try:
        return _uninstall(argv)
    except KeyboardInterrupt:
        print("\nAborted.", file=sys.stderr)
        return 130
