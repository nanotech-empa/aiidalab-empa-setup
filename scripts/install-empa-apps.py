#!/usr/bin/env python3
"""Install the EMPA apps in a fresh AiiDAlab container using its notebook Python."""

# Install Quantum ESPRESSO (aiidalab-qe) and CSCS MFA (aiidalab-mfa-cscs)
# separately from the AiiDAlab App Store. Those two apps are manual steps.
# The EMPA BandUPpy frontend is included. The optional QE-PP property can be
# enabled separately in Quantum ESPRESSO if needed.
# Works with the container's Python on Intel/AMD x86_64 and ARM64 Linux.
# Run as the notebook user. Scientific executables are provisioned in Setup.

import argparse
import hashlib
import os
import platform
import re
import subprocess
import sys
import tarfile
import tempfile
from contextlib import nullcontext
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from urllib.request import urlopen

# (AiiDAlab launcher directory, GitHub repository, release tag or commit)
APPS = [
    ("aiidalab-ai-assistant", "nanotech-empa/aiidalab-ai-assistant", "v0.4.0"),
    ("aiidalab-eln", "aiidalab/aiidalab-eln", "81fe5c58fcc47f15dc0932e58090e1d1e4e44fbc"),
    ("aiidalab-openbis", "nanotech-empa/aiidalab-openbis", "v26.11.0"),
    ("pythtb", "nanotech-empa/aiidalab-tb", "v0.1.0"),
    ("orca", "nanotech-empa/aiidalab-orca", "v0.1.0"),
    ("surfaces", "nanotech-empa/aiidalab-empa-surfaces", "v2.1.0"),
    ("nanoribbons", "nanotech-empa/aiidalab-empa-nanoribbons", "v2.3.1"),
    ("qe-postprocess", "nanotech-empa/aiidalab-empa-qe-postprocess", "v0.1.1"),
    ("empa-setup", "nanotech-empa/aiidalab-empa-setup", "v2026.0218"),
]

CODEX_RELEASE = "0.171.0-alpha.13"
# Linux packages include the companion executables as well as the CLI.
CODEX_ASSETS = {
    "aarch64": (
        199314530,
        "a1cff9df90784974bed7fe468b83d8ffefd91f6f030efe324a6c8dfb2b5ac0b5",
    ),
    "x86_64": (
        197779171,
        "1887b68a11238013ed357e0c458ae7370c3a406338226fc24810a90e598a1b65",
    ),
}


def codex_target(machine):
    machine = machine.lower()
    machine = {"arm64": "aarch64", "amd64": "x86_64"}.get(machine, machine)
    if machine not in CODEX_ASSETS:
        raise ValueError(
            f"The optional Codex installer supports Linux ARM64 and AMD64, found {machine}."
        )
    return f"codex-package-{machine}-unknown-linux-musl", *CODEX_ASSETS[machine]


def codex_binary_directory(executable):
    resolved = Path(executable).resolve()
    if resolved.name != "codex.js":
        return resolved.parent

    # Follow the official npm launcher's native-package lookup on Linux.
    archive, *_ = codex_target(platform.machine())
    target = archive.removeprefix("codex-package-")
    arch = "arm64" if target.startswith("aarch64-") else "x64"
    try:
        manifest = subprocess.check_output(
            [
                "node",
                "-p",
                "require.resolve(process.argv[1], {paths: [process.argv[2]]})",
                f"@openai/codex-linux-{arch}/package.json",
                str(resolved.parent),
            ],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=10,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        vendor = resolved.parent.parent / "vendor"
    else:
        vendor = Path(manifest).parent / "vendor"
    return vendor / target / "bin"


def probe_codex(executable):
    description = subprocess.check_output(
        [executable, "--version"], text=True, timeout=10
    ).strip()
    version = re.fullmatch(r"codex-cli (\d+)\.(\d+)\.(\d+)[^\s]*", description)
    if version is None:
        raise ValueError(f"Unexpected CLI at {executable}.")
    if tuple(map(int, version.groups())) >= (0, 171, 0):
        host = codex_binary_directory(executable) / "codex-code-mode-host"
        if not host.is_file() or not os.access(host, os.X_OK):
            raise ValueError(
                f"Missing executable {host.name} in {host.parent}. "
                "Install the matching full official Codex package."
            )
    subprocess.run(
        [executable, "app-server", "--stdio", "--help"],
        stdout=subprocess.DEVNULL,
        check=True,
        timeout=10,
    )
    return description


def resolve_codex():
    # Pip can add a user site or a .pth file. Use a fresh notebook interpreter.
    return subprocess.check_output(
        [
            sys.executable,
            "-c",
            """
from aiidalab_ai_assistant.codex_client import AIServiceError, find_codex

try:
    executable = find_codex()
except AIServiceError as error:
    if "Codex is not installed" not in str(error):
        raise SystemExit(str(error)) from None
else:
    print(executable)
""",
        ],
        text=True,
        timeout=30,
    ).strip()


def install_codex(target):
    if existing := resolve_codex():
        print(f"Reusing {probe_codex(existing)} at {existing}.")
        return

    filename, size, digest = target
    destination = Path.home() / ".local/bin/codex"
    bundle = Path.home() / ".local/share/aiidalab/codex" / f"{filename}-{CODEX_RELEASE}"
    for path in (destination, bundle):
        if path.exists() or path.is_symlink():
            raise FileExistsError(
                f"Review the existing Codex path before installing: {path}"
            )
    destination.parent.mkdir(parents=True, exist_ok=True)
    bundle.parent.mkdir(parents=True, exist_ok=True)
    url = f"https://github.com/openai/codex/releases/download/rust-v{CODEX_RELEASE}/{filename}.tar.gz"
    with tempfile.TemporaryDirectory(prefix=".codex-stage-", dir=bundle.parent) as tmp:
        archive = Path(tmp) / "release.tar.gz"
        actual = hashlib.sha256()
        received = 0
        with urlopen(url, timeout=45) as response, archive.open("wb") as output:
            for chunk in iter(lambda: response.read(1024 * 1024), b""):
                received += len(chunk)
                if received > size:
                    raise ValueError("Codex archive exceeds the official asset size.")
                actual.update(chunk)
                output.write(chunk)
        if received != size or actual.hexdigest() != digest:
            raise ValueError(
                "Codex archive size or SHA-256 differs from the official release."
            )

        staged = Path(tmp) / "package"
        with tarfile.open(archive, "r:gz") as release:
            release.extractall(staged, filter="data")
        for relative in (
            "bin/codex",
            "bin/codex-code-mode-host",
            "bin/codex-exec-server",
            "codex-path/rg",
            "codex-resources/bwrap",
        ):
            path = staged / relative
            if not path.is_file() or not os.access(path, os.X_OK):
                raise ValueError(
                    f"Official Codex package is missing an executable: {relative}"
                )
        version = probe_codex(staged / "bin/codex")
        if version != f"codex-cli {CODEX_RELEASE}":
            raise ValueError(
                f"Unexpected version in the verified Codex archive: {version}"
            )
        staged.rename(bundle)
        try:
            destination.symlink_to(bundle / "bin/codex")
        except OSError:
            bundle.rename(staged)
            raise
    print(f"Installed {version} at {destination} with its runtime in {bundle}.")


def checkout(path, repo, branch):
    url = f"https://github.com/{repo}.git"
    pinned_commit = bool(re.fullmatch(r"[0-9a-f]{40}", branch))
    # Allow a detached Setup release to advance to the SIESTA-compatible
    # main snapshot with the same local-change checks as a tagged update.
    snapshot = pinned_commit or branch == "refs/heads/main"
    if path.exists():

        def git_output(*args):
            return subprocess.check_output(
                ["git", "-C", path, *args], text=True
            ).strip()

        if not (path / ".git").exists() or git_output(
            "config", "--get", "remote.origin.url"
        ).removesuffix(".git") != url.removesuffix(".git"):
            sys.exit(f"Existing directory has a different origin: {path}")
        if git_output("status", "--porcelain", "--untracked-files=no"):
            sys.exit(f"Tracked files have changes at {path}.")
        if snapshot or branch.startswith("v"):
            ref = branch if snapshot else f"refs/tags/{branch}"
            subprocess.run(["git", "-C", path, "fetch", "origin", ref], check=True)
            expected = branch if pinned_commit else git_output("rev-parse", "FETCH_HEAD^{commit}")
            if git_output("rev-parse", "HEAD") != expected:
                same_tree = git_output("rev-parse", "HEAD^{tree}") == git_output(
                    "rev-parse", f"{expected}^{{tree}}"
                )
                if not same_tree and subprocess.run(
                    ["git", "-C", path, "merge-base", "--is-ancestor", "HEAD", expected]
                ).returncode:
                    sys.exit(f"Local commits at {path} need review before switching to {branch}.")
                subprocess.run(["git", "-C", path, "switch", "--detach", expected], check=True)
            print(f"{repo}  {branch}  {expected}", flush=True)
            return
        if git_output("branch", "--show-current") != branch:
            sys.exit(f"Expected a clean checkout of {branch} at {path}.")
        subprocess.run(
            ["git", "-C", path, "fetch", "origin", f"refs/heads/{branch}"], check=True
        )
        if subprocess.run(
            ["git", "-C", path, "merge-base", "--is-ancestor", "HEAD", "FETCH_HEAD"]
        ).returncode:
            sys.exit(f"Local commits at {path} need review before updating.")
        subprocess.run(
            ["git", "-C", path, "merge", "--ff-only", "FETCH_HEAD"], check=True
        )
    elif snapshot:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=path.parent) as temp:
            source = Path(temp) / "source"
            subprocess.run(["git", "init", "-q", source], check=True)
            subprocess.run(["git", "-C", source, "remote", "add", "origin", url], check=True)
            subprocess.run(["git", "-C", source, "fetch", "--depth=1", "origin", branch], check=True)
            target = branch if pinned_commit else "FETCH_HEAD"
            subprocess.run(["git", "-C", source, "switch", "--detach", target], check=True)
            source.rename(path)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            ["git", "clone", "--single-branch", "--branch", branch, url, path],
            check=True,
        )
    sha = subprocess.check_output(
        ["git", "-C", path, "rev-parse", "HEAD"], text=True
    ).strip()
    print(f"{repo}  {branch}  {sha}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="clone in a temporary directory and ask pip to resolve without installing",
    )
    parser.add_argument(
        "--with-codex",
        action="store_true",
        help="reuse or install the full official Codex package for optional ChatGPT sign-in",
    )
    parser.add_argument(
        "--with-siesta",
        metavar="COMMIT",
        help="include a reviewed SIESTA development revision (full 40-character commit)",
    )
    args = parser.parse_args()
    if sys.version_info < (3, 12) or platform.system() != "Linux":
        sys.exit("Run inside the Linux AiiDAlab container with Python 3.12 or newer.")
    try:
        core, lab = version("aiida-core"), version("aiidalab")
    except PackageNotFoundError:
        sys.exit("Use the notebook Python of an existing AiiDAlab full-stack image.")
    from aiidalab.config import AIIDALAB_APPS
    from packaging.version import Version

    if not (Version("2.9.4") <= Version(core) < Version("3")) or Version(lab) < Version(
        "26.9.0"
    ):
        sys.exit(
            f"Need AiiDA >=2.9.4,<3 and AiiDAlab >=26.9.0; found {core} and {lab}."
        )
    staging = (
        tempfile.TemporaryDirectory(prefix="empa-app-plan-")
        if args.dry_run
        else nullcontext()
    )
    with staging as tmp:
        apps = Path(tmp) / "apps" if tmp else Path(AIIDALAB_APPS).expanduser().resolve()
        support = Path(tmp) / "opt" if tmp else Path.home() / "opt"
        install(
            apps,
            support,
            core,
            lab,
            args.dry_run,
            with_codex=args.with_codex,
            siesta_revision=args.with_siesta,
        )


def install(
    apps, support, core, lab, dry_run, *, with_codex=False, siesta_revision=None
):
    if siesta_revision is not None and not re.fullmatch(
        r"[0-9a-f]{40}", siesta_revision
    ):
        raise ValueError(
            "Select a reviewed immutable SIESTA commit, not a moving branch."
        )
    arch = platform.machine()
    action = "Planning" if dry_run else "Installing"
    print(f"{action} apps in {apps} with {sys.executable} on Linux {arch}", flush=True)
    target = codex_target(arch) if with_codex else None
    if target:
        print(
            f"ChatGPT / Codex selected. Reuse a compatible CLI or install {target[0]} from {CODEX_RELEASE}."
        )

    checkout(support / "aiida-aiidalab-dev", "nanotech-empa/aiida-aiidalab-dev", "main")
    packages = []
    applications = list(APPS)
    if siesta_revision:
        applications.append(
            ("siesta", "nanotech-empa/aiidalab-empa-siesta", siesta_revision)
        )
    for name, repo, branch in applications:
        path = apps / name
        if name == "empa-setup" and siesta_revision:
            # The stable Setup release pins a catalog without SIESTA.
            branch = "refs/heads/main"
        checkout(path, repo, branch)
        if name == "orca":
            packages.append(str(path / "backend"))
        packages.append(
            str(path) + ("[unfolding-preview]" if name == "surfaces" else "")
        )

    # Resolve the frontends and backends together, keeping the base platform.
    # pip selects wheels for the running interpreter and CPU (Intel/AMD or ARM).
    pip = [sys.executable, "-m", "pip"]
    flags = ["--dry-run"] if dry_run else []
    subprocess.run(
        [*pip, "install", *flags, f"aiida-core=={core}", f"aiidalab=={lab}", *packages],
        check=True,
    )
    if dry_run:
        print(
            "Dependency resolution completed. Run again without --dry-run to install."
        )
        return
    subprocess.run([*pip, "check"], check=True)
    if target:
        install_codex(target)
        print(
            "In the assistant, choose ChatGPT / Codex and complete Sign in with ChatGPT with your own account."
        )
    print(
        "OpenAI API, Anthropic API and CSCS Inference use their own API keys in the assistant's Connection settings."
    )

    print(
        "Reload the app tabs. If the AiiDA daemon is running, restart it with: verdi daemon restart"
    )
    print(
        "In AiiDAlab Config App, Inspect updates with Recommended for this Setup fetches nanotech-empa/aiidalab-alps-files."
    )
    if arch.lower() in {"aarch64", "arm64"}:
        print(
            "Review the Linux ARM64 plan. Setup can download ORCA through your licensed access on Apply."
        )
    elif arch.lower() in {"x86_64", "amd64"}:
        print("Review the Linux x86_64 Localhost plan. Setup can download native ORCA through your licensed access and lists deferred codes.")
    else:
        print(
            f"On {arch}, use existing compatible Codes or a configured remote computer."
        )
        print(
            "Select a computer with a native recipe for the requested software."
        )


if __name__ == "__main__":
    main()
