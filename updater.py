# =============================================================================
#  updater.py  -  Self-update for ScalpAI.exe via GitHub Releases
# -----------------------------------------------------------------------------
#  1. check_latest()   asks the GitHub API for the newest published release
#  2. download()       streams ScalpAI.exe next to the running one and
#                      verifies its SHA-256 against the checksum GitHub publishes
#  3. apply_and_restart()  renames the running exe (Windows allows renaming a
#                      running program), moves the new one into its place,
#                      starts it, and lets the old process exit.
# =============================================================================

import hashlib
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import requests

APP_STEM = "ScalpAI"
ASSET_NAME = APP_STEM + ".exe"
CHECKSUM_NAME = ASSET_NAME + ".sha256"
TIMEOUT = 15


class UpdateError(Exception):
    pass


@dataclass
class UpdateInfo:
    version: str
    tag: str
    notes: str
    url: str
    sha256: str
    size: int
    page_url: str


def parse_version(text: str) -> tuple:
    nums = [int(n) for n in re.findall(r"\d+", text or "")[:3]]
    return tuple(nums + [0] * (3 - len(nums)))


def is_newer(remote: str, local: str) -> bool:
    return parse_version(remote) > parse_version(local)


def is_frozen() -> bool:
    """True when running as the packaged .exe (only then can it replace itself)."""
    return bool(getattr(sys, "frozen", False))


def valid_repo(repo: str) -> bool:
    return bool(re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo or ""))


def _headers(current_version):
    return {"Accept": "application/vnd.github+json",
            "User-Agent": f"{APP_STEM}/{current_version}"}


def check_latest(repo: str, current_version: str):
    """Return UpdateInfo for the latest release, or None if there is none."""
    if not valid_repo(repo):
        raise UpdateError("Update source is not set (expected owner/repo).")
    r = requests.get(f"https://api.github.com/repos/{repo}/releases/latest",
                     headers=_headers(current_version), timeout=TIMEOUT)
    if r.status_code == 404:
        return None                                     # no releases yet (or repo is private)
    if r.status_code == 403 and "rate limit" in r.text.lower():
        raise UpdateError("GitHub rate limit reached; will retry later.")
    r.raise_for_status()
    j = r.json()
    if j.get("draft") or j.get("prerelease"):
        return None
    assets = {a.get("name"): a for a in j.get("assets") or []}
    exe = assets.get(ASSET_NAME)
    if not exe:
        return None
    sha = ""
    digest = exe.get("digest") or ""
    if digest.startswith("sha256:"):
        sha = digest.split(":", 1)[1]
    elif CHECKSUM_NAME in assets:
        t = requests.get(assets[CHECKSUM_NAME]["browser_download_url"],
                         headers=_headers(current_version), timeout=TIMEOUT)
        t.raise_for_status()
        sha = t.text.strip().split()[0] if t.text.strip() else ""
    sha = sha.lower()
    if not re.fullmatch(r"[0-9a-f]{64}", sha):
        raise UpdateError("Release has no valid SHA-256 checksum; refusing to install it.")
    tag = j.get("tag_name") or ""
    return UpdateInfo(version=".".join(map(str, parse_version(tag))), tag=tag,
                      notes=(j.get("body") or "").strip(), url=exe["browser_download_url"],
                      sha256=sha, size=int(exe.get("size") or 0),
                      page_url=j.get("html_url") or f"https://github.com/{repo}/releases")


def download(info: UpdateInfo, dest_dir: Path, current_version: str, progress=None) -> Path:
    """Download to dest_dir/<app>.new.exe and verify size + SHA-256."""
    dest_dir = Path(dest_dir)
    part = dest_dir / f"{APP_STEM}.new.exe.part"
    final = dest_dir / f"{APP_STEM}.new.exe"
    h, got = hashlib.sha256(), 0
    try:
        with requests.get(info.url, headers=_headers(current_version), stream=True,
                          timeout=TIMEOUT) as r:
            r.raise_for_status()
            total = info.size or int(r.headers.get("Content-Length") or 0)
            with open(part, "wb") as fh:
                for chunk in r.iter_content(chunk_size=1 << 16):
                    if not chunk:
                        continue
                    fh.write(chunk)
                    h.update(chunk)
                    got += len(chunk)
                    if progress and total:
                        progress(min(100, int(got * 100 / total)))
        if info.size and got != info.size:
            raise UpdateError(f"Download incomplete ({got} of {info.size} bytes).")
        if h.hexdigest() != info.sha256:
            raise UpdateError("Downloaded file failed its checksum check; discarded.")
        os.replace(part, final)
        return final
    except Exception:
        try:
            part.unlink()
        except OSError:
            pass
        raise


def clean_env() -> dict:
    """Environment for launching another copy of this onefile exe. Without the reset,
    PyInstaller makes the child reuse this process's temp folder, which is deleted
    when we exit, so the new version crashes on startup."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("_PYI_") and k != "_MEIPASS2"}
    env["PYINSTALLER_RESET_ENVIRONMENT"] = "1"
    return env


def self_test(exe: Path, timeout: int = 240) -> None:
    """Run `exe --self-test`; raise UpdateError unless it exits cleanly."""
    flags = subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0
    try:
        r = subprocess.run([str(exe), "--self-test"], env=clean_env(), timeout=timeout,
                           creationflags=flags, stdin=subprocess.DEVNULL,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except subprocess.TimeoutExpired:
        raise UpdateError("The new version didn't finish its startup self-test.") from None
    if r.returncode != 0:
        raise UpdateError(f"The new version failed its startup self-test (code {r.returncode}).")


def apply_and_restart(new_exe: Path, extra_args=()) -> None:
    """Swap the running exe for new_exe and launch it. Caller must then quit."""
    if not is_frozen():
        raise UpdateError("Self-install only works in the packaged .exe.")
    exe = Path(sys.executable)
    new_exe = Path(new_exe)
    old = exe.with_name(f"{exe.stem}.old-{int(time.time())}.exe")
    os.replace(exe, old)                     # renaming a running exe is allowed on Windows
    try:
        os.replace(new_exe, exe)
    except OSError:
        os.replace(old, exe)                 # roll back
        raise
    flags = 0
    if sys.platform == "win32":
        flags = subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP
    subprocess.Popen([str(exe), *extra_args], cwd=str(exe.parent), close_fds=True,
                     creationflags=flags, env=clean_env())


def cleanup_old_versions() -> None:
    """Delete leftovers from a previous update (runs at startup)."""
    if not is_frozen():
        return
    folder = Path(sys.executable).parent
    for pattern in (f"{APP_STEM}.old-*.exe", f"{APP_STEM}.new.exe.part", f"{APP_STEM}.new.exe"):
        for f in folder.glob(pattern):
            try:
                f.unlink()
            except OSError:
                pass                         # still locked by the exiting old process; next time
