import os
import subprocess
from pathlib import Path

# labels for paths
repo_name = "aiidalab-alps-files"
home_dir = Path("/home/jovyan")  # Explicitly set /home/jovyan
target_dir = home_dir / "opt"
config_files = Path(os.environ.get("EMPA_SETUP_CONFIG_REPO", str(target_dir / repo_name)))
config_path = Path(os.environ.get("EMPA_SETUP_SSH_DIR", str(home_dir / ".ssh")))
configuration_file = config_files / "config.yml"
GIT_REPO_PATH = config_files
GIT_URL = "https://github.com/nanotech-empa/aiidalab-alps-files.git"  # files needed on daint
GIT_REMOTE = "origin"
BRANCH = "main"
PAIRED_SOURCE = "Recommended for this Setup"
PAIRED_REVISION = "4448f0d483322c145cc3ccfcdc26f4dd286dcf5b"


def _run_git(args, cwd=None, check=True):
    """Run a git command and return the completed process."""
    return subprocess.run(
        ["git", *args],
        cwd=GIT_REPO_PATH if cwd is None else cwd,
        capture_output=True,
        text=True,
        check=check,
    )


def clone_repository(branch=BRANCH):
    """Clone the repository if it does not exist."""
    try:
        GIT_REPO_PATH.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            ["git", "clone", "-b", branch, GIT_URL, GIT_REPO_PATH],
            capture_output=True,
            text=True,
            check=True,
        )
        return True  # Repo was successfully cloned
    except (OSError, subprocess.CalledProcessError):
        return False  # Failed to clone


def get_latest_remote_commit(branch=BRANCH):
    """Fetch the latest commit hash from the remote repository."""
    try:
        result = _run_git(
            ["ls-remote", "--heads", GIT_REMOTE, f"refs/heads/{branch}"],
            cwd=GIT_REPO_PATH,
        )
        return result.stdout.split()[0] if result.stdout else None
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None


def get_local_commit(path=None):
    """Get the latest local commit hash."""
    try:
        result = _run_git(["rev-parse", "HEAD"], cwd=path)
        return result.stdout.strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None


def get_current_branch():
    """Return the currently checked out branch in the config repository."""
    try:
        result = _run_git(["branch", "--show-current"], cwd=GIT_REPO_PATH)
        return result.stdout.strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None


def preferred_catalog_source(branches, current):
    if PAIRED_SOURCE not in branches:
        return current if current in branches else BRANCH
    if current and current != BRANCH and current in branches:
        return current
    if current == BRANCH and _run_git(["merge-base", "--is-ancestor", PAIRED_REVISION, "HEAD"], check=False).returncode == 0:
        return BRANCH
    return PAIRED_SOURCE


def checkout_paired_catalog():
    if repository_has_uncommitted_changes():
        return False, "The catalog has uncommitted changes. Commit or stash them before inspecting the recommended revision."
    if get_local_commit() != PAIRED_REVISION:
        try:
            if _run_git(["cat-file", "-e", PAIRED_REVISION + "^{commit}"], check=False).returncode:
                _run_git(["fetch", "--no-tags", GIT_REMOTE, PAIRED_REVISION])
            _run_git(["switch", "--detach", PAIRED_REVISION])
        except (OSError, subprocess.CalledProcessError):
            return False, f"Could not check out the recommended catalog revision {PAIRED_REVISION}."
    return True, f"Recommended catalog {PAIRED_REVISION[:7]} ready."


def get_local_branches():
    """Return local branches available in the config repository."""
    try:
        result = _run_git(
            ["for-each-ref", "--format=%(refname:short)", "refs/heads"],
            cwd=GIT_REPO_PATH,
        )
        return [branch.strip() for branch in result.stdout.splitlines() if branch.strip()]
    except (subprocess.CalledProcessError, FileNotFoundError):
        return []


def get_remote_branches():
    """Return remote branches available in the config repository."""
    try:
        result = _run_git(["ls-remote", "--heads", GIT_REMOTE], cwd=GIT_REPO_PATH)
    except (subprocess.CalledProcessError, FileNotFoundError):
        return []

    branches = []
    for line in result.stdout.splitlines():
        if "refs/heads/" in line:
            branches.append(line.rsplit("refs/heads/", 1)[1].strip())
    return branches


def available_config_branches(include_remote=False):
    """List cached branches; contact the remote only on an explicit inspection."""
    branches = [PAIRED_SOURCE, BRANCH]
    if GIT_REPO_PATH.exists():
        current = get_current_branch()
        branches.extend(branch for branch in [current] if branch)
        branches.extend(get_local_branches())
        try:
            cached = _run_git([
                "for-each-ref", "--format=%(refname:strip=3)",
                f"refs/remotes/{GIT_REMOTE}",
            ])
            branches.extend(name for name in cached.stdout.splitlines() if name != "HEAD")
        except (subprocess.CalledProcessError, FileNotFoundError):
            pass
        if include_remote:
            branches.extend(get_remote_branches())

    return list(dict.fromkeys(branches))


def repository_has_uncommitted_changes():
    """Return True if the config repository has uncommitted changes."""
    try:
        result = _run_git(["status", "--porcelain"], cwd=GIT_REPO_PATH)
        return bool(result.stdout.strip())
    except (subprocess.CalledProcessError, FileNotFoundError):
        return False


def switch_config_branch(branch=BRANCH):
    """Switch the config repository to a local or remote branch."""
    current_branch = get_current_branch()
    if current_branch == branch:
        return True, ""

    if repository_has_uncommitted_changes():
        return (
            False,
            "The config repository has uncommitted changes. Commit or stash them "
            f"before switching from '{current_branch}' to '{branch}'.",
        )

    try:
        if branch in get_local_branches():
            _run_git(["switch", branch], cwd=GIT_REPO_PATH)
            return True, ""
        if branch in get_remote_branches():
            _run_git(
                ["fetch", GIT_REMOTE, f"refs/heads/{branch}:refs/remotes/{GIT_REMOTE}/{branch}"],
                cwd=GIT_REPO_PATH,
            )
            # A single-branch clone can fetch this ref without being able to
            # track it. Subsequent inspections pull the selected branch explicitly.
            _run_git(["switch", "-c", branch, f"refs/remotes/{GIT_REMOTE}/{branch}"])
            return True, ""
    except subprocess.CalledProcessError as error:
        return False, error.stderr.strip()

    return False, f"Config branch '{branch}' was not found locally or on {GIT_REMOTE}."


def pull_latest_changes(branch=BRANCH):
    """Pull the latest changes from the remote repository."""
    try:
        _run_git(["pull", "--ff-only", GIT_REMOTE, branch], cwd=GIT_REPO_PATH)
        return True
    except subprocess.CalledProcessError:
        return False
