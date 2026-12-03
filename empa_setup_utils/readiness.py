"""Runtime preflight checks for selected codes; never repair remote permissions."""

import hashlib
import io
import json
import platform
import re
import shlex
import struct
from contextlib import redirect_stdout
from pathlib import Path

from . import wannier90
from .aiida_and_ssh_utils import run_command, run_command_capture
from .runtime_metadata import verified_code_metadata, verified_remote_provider

UENV_GUIDE = "https://docs.cscs.ch/software/uenv/management/#migration-to-ritom"


def remote_command(host, arguments, *, capture=False):
    # OpenSSH joins its remaining arguments into a shell command on the remote.
    command = ["ssh", host, shlex.join(arguments)]
    return run_command_capture(command) if capture else run_command(command)


def code_runtimes(config, code_keys):
    """Return only plain runtime requirements, deduplicated by host/image/view/path."""
    requirements = []
    for key in sorted(code_keys):
        code = config["codes"][key]
        computer = config["computers"][code["computer"]]
        text = code.get("prepend_text", "")
        image = re.search(r"^\s*#SBATCH\s+--uenv(?:=|\s+)(\S+)", text, re.MULTILINE)
        view = re.search(r"^\s*#SBATCH\s+--view(?:=|\s+)(\S+)", text, re.MULTILINE)
        requirement = {
            "host": computer.get("ssh_host", computer["setup"]["hostname"]),
            "transport": computer["setup"].get("transport", "core.ssh"),
            "image": image.group(1) if image else None,
            "view": view.group(1) if view else None,
            "executable": code["filepath_executable"],
            "prepend": text,
            "checks": code.get("runtime_checks", []),
            "manifest": code.get("manifest"),
            "code_key": key,
            "code_config": code,
        }
        requirements.append(requirement)
    return requirements


def report_uenv_failure(host, image, output):
    """Give actionable diagnostics without changing files, ownership or modes."""
    print(f"❌ Runtime check failed on {host} for {image}:\n{output}")
    lower = output.lower()
    if "permission denied" in lower and ("squashfs" in lower or "/ritom/" in lower):
        print(
            "The image is listed but cannot be mounted. On Ritom, an obsolete "
            "group on a parent directory can cause root-squash access failures. "
            "CSCS documents correcting ownership to your current primary group; "
            "uenv 10.2.0 includes a fix. Ask CSCS to check ownership if needed. "
            "The app does not make your scratch directory world-accessible."
        )
    elif "quota" in lower or "no space left" in lower:
        print(
            "The repository may be full or over quota. Free space or contact CSCS, then inspect again."
        )
    elif "squashfs" in lower or "not found" in lower or "inconsistent" in lower:
        print(
            "Check for a missing/corrupt image or incomplete repository migration. "
            "Resume an interrupted migration using the same source and destination. "
            "A work-directory update does not migrate uenv images or old calculations."
        )
    else:
        print(
            "Check the selected uenv version, view, repository and remote executable."
        )
    print(f"CSCS guidance: {UENV_GUIDE}")
    for args in (["uenv", "--version"], ["id"], ["uenv", "repo", "status"]):
        detail, _ = remote_command(host, args)
        print(f"$ {shlex.join(args)}\n{detail}")
    match = re.search(r"(/[^\s:]+/store\.squashfs)", output)
    if match:
        detail, _ = remote_command(host, ["namei", "-l", match.group(1)])
        print(f"Path access diagnostics:\n{detail}")


def manage_uenv_images(requirements, *, missing_images=None):
    """Pull missing selected images and test the mount/view even when already listed.

    A login-node mount check cannot certify Slurm/compute-node launch readiness.
    With a missing_images set, inspection records absent images without pulling.
    Accept historical (host, image) pairs as well as full runtime requirements.
    """
    available = {}
    mounted = set()
    for item in requirements:
        if isinstance(item, dict):
            config = item.get("code_config", {})
            config.pop("_checked_code_extras", None)
            host, image, view, executable = (
                item[name] for name in ("host", "image", "view", "executable")
            )
            local = item["transport"] == "core.local"
            prepend = item.get("prepend", "")
        else:
            host, image = item[:2]
            view, executable = item[2:] if len(item) == 4 else (None, None)
            local, prepend = False, ""

        if local and executable:
            try:
                with Path(executable).open("rb") as stream:
                    header = stream.read(20)
                if header[:4] in {
                    b"\xfe\xed\xfa\xce",
                    b"\xce\xfa\xed\xfe",
                    b"\xfe\xed\xfa\xcf",
                    b"\xcf\xfa\xed\xfe",
                    b"\xca\xfe\xba\xbe",
                }:
                    print(
                        f"❌ {executable} is a macOS executable. Select a native Linux executable inside Docker."
                    )
                    return False
                if header[:4] == b"\x7fELF":
                    endian = "<" if header[5] == 1 else ">"
                    machine = struct.unpack(endian + "H", header[18:20])[0]
                    expected = {"aarch64": 183, "x86_64": 62}.get(platform.machine())
                    if machine != expected:
                        print(
                            f"❌ {executable} has the wrong native architecture for {platform.machine()}."
                        )
                        return False
            except (OSError, IndexError, struct.error) as error:
                print(f"❌ Local executable is unavailable: {executable}: {error}")
                return False
        if image:
            if host not in available:
                status, ok = remote_command(host, ["uenv", "repo", "status"])
                print(f"uenv repository on {host}:\n{status}")
                missing_repo = any(
                    term in status.lower()
                    for term in (
                        "no repository",
                        "not found",
                        "does not exist",
                    )
                )
                if not ok and not missing_repo:
                    report_uenv_failure(host, image, status)
                    return False
                listed, ok = remote_command(host, ["uenv", "image", "ls"])
                if not ok and not missing_repo:
                    report_uenv_failure(host, image, listed)
                    return False
                available[host] = {
                    line.split()[0] for line in listed.splitlines() if line.strip()
                }
            if image not in available[host]:
                if missing_images is not None:
                    missing_images.add(item["code_key"])
                    return False
                # Do not require registry access for an image already installed.
                output, ok = remote_command(host, ["uenv", "image", "pull", image])
                if not ok and not image.startswith("service::"):
                    listing, found = remote_command(
                        host, ["uenv", "image", "find", f"service::{image}"]
                    )
                    names = {
                        line.split()[0].removeprefix("service::")
                        for line in listing.splitlines()
                        if line.strip()
                    }
                    if found and image in names:
                        output, ok = remote_command(
                            host, ["uenv", "image", "pull", f"service::{image}"]
                        )
                if not ok:
                    report_uenv_failure(host, image, output)
                    return False
                available[host].add(image)
            launch = ["uenv", "run"]
            if view:
                launch.append(f"--view={view}")
            launch += [image, "--"]
            if (host, image, view) not in mounted:
                output, ok = remote_command(host, [*launch, "/bin/true"])
                if not ok:
                    report_uenv_failure(host, image, output)
                    return False
                mounted.add((host, image, view))
        else:
            launch = []

        def probe(
            arguments,
            host=host,
            local=local,
            prepend=prepend,
            launch=launch,
            *,
            capture=False,
        ):
            # Slurm activates the uenv/view before running the Code prepend text.
            body = prepend + "\n" + shlex.join(arguments)
            if missing_images is not None:
                body = "export PYTHONDONTWRITEBYTECODE=1\n" + body
            args = [*launch, "/bin/bash", "-ec", body]
            if local:
                return run_command_capture(args) if capture else run_command(args)
            return (
                remote_command(host, args, capture=True)
                if capture
                else remote_command(host, args)
            )

        if executable:
            output, ok = probe(["test", "-x", executable])
            if not ok:
                print(
                    f"❌ Not executable or environment unavailable: {executable} on {host}. {output}"
                )
                if isinstance(item, dict):
                    print(
                        item["code_config"].get(
                            "install_help",
                            "Install the selected runtime, then inspect again.",
                        )
                    )
                return False
        if isinstance(item, dict):
            if config.get("default_calc_job_plugin") == wannier90.PLUGIN:
                output, ok = probe([executable, "-v"])
                if not ok or not wannier90.supported_version(output):
                    print(f"❌ {executable} on {host} must report Wannier90 4 or newer. Output: {output}")
                    return False
            checked_extras = {}
            checks = list(item.get("checks", []))
            manifest_spec = item.get("manifest")
            if manifest_spec:
                checks.append({"arguments": [executable, "manifest"], "manifest": True})
            for check in checks:
                if check.get("manifest"):
                    result = probe(check["arguments"], capture=True)
                    output, ok = result.stdout, result.returncode == 0
                    if result.stderr:
                        print(f"Worker probe stderr: {result.stderr.rstrip()}")
                else:
                    output, ok = probe(check["arguments"])
                if (
                    not ok
                    or check.get("contains", "") not in output
                    or (check.get("not_contains") and check["not_contains"] in output)
                ):
                    print(
                        f"❌ Dependency/capability check failed for {item['code_key']}: {output}"
                    )
                    return False
                checked_extras.update(check.get("code_extras", {}))
                if check.get("manifest"):
                    try:
                        manifest = json.loads(output)
                    except (ValueError, TypeError):
                        print("❌ Worker did not emit a valid JSON manifest.")
                        return False
                    if (
                        not isinstance(manifest, dict)
                        or manifest.get("source_sha256")
                        != manifest_spec["source_sha256"]
                        or manifest.get("protocol") != "quantum-energy/v1"
                    ):
                        print(
                            "❌ Worker source identity/protocol differs from the selected deployment."
                        )
                        return False
                    item["code_config"]["_runtime_manifest"] = manifest
            if item["code_config"].get("runtime_provider"):
                try:
                    item["code_config"]["_runtime_extras"] = verified_remote_provider(
                        item["code_config"], run_command
                    )
                except (OSError, ValueError, KeyError, TypeError) as error:
                    print(f"❌ Selected module provider check failed: {error}")
                    return False
            if item["code_config"].get("runtime_receipt"):
                spec = item["code_config"]["runtime_receipt"]
                if not local and (
                    spec.get("host") != host
                    or spec.get("image") != image
                    or spec.get("view") != view
                ):
                    print("❌ Local runtime receipts cannot qualify a remote Code.")
                    return False
                try:
                    item["code_config"]["_runtime_extras"] = verified_code_metadata(
                        item["code_config"], run_command
                    )
                except (OSError, ValueError, KeyError, TypeError) as error:
                    print(f"❌ Runtime metadata check failed: {error}")
                    return False
            if checked_extras:
                config["_checked_code_extras"] = checked_extras
    print(
        "✅ Selected runtime checks passed on login hosts. Compute-node validation remains separate."
    )
    return True


def inspect_runtimes(config, keys, available_computers):
    """Check the selected capabilities without installing or pulling anything."""
    ready, missing_images, diagnostics = set(), set(), {}
    for item in code_runtimes(config, keys):
        key = item["code_key"]
        computer = item["code_config"]["computer"]
        if item["transport"] != "core.local" and computer not in available_computers:
            continue
        # The Apply checks save verified metadata in code_config for registration.
        # Keep those transient fields out of the inspected catalog and the plan.
        item["code_config"] = dict(item["code_config"])
        with redirect_stdout(io.StringIO()) as output:
            if manage_uenv_images([item], missing_images=missing_images):
                ready.add(key)
            else:
                diagnostics[key] = output.getvalue().strip()
    return ready, missing_images, diagnostics


def task_is_current(task, config, ready, selected, available_computers):
    """Require evidence for both the selected executables and their installer."""
    keys = set(task.get("codes", ())) & selected
    if "installed_when" in task or "installed_tree" in task:
        computer = config["computers"][task["computer"]]
        if task["computer"] not in available_computers:
            return False
        host = computer.get("ssh_host", computer["setup"]["hostname"])
        if "installed_when" in task:
            _, ok = remote_command(host, task["installed_when"])
            return ok
        tree = task["installed_tree"]
        source, destination = Path(tree["source"]), Path(tree["destination"])
        expected = []
        paths = []
        for path in sorted(source.rglob("*")):
            if path.is_file():
                name = str(destination / path.relative_to(source))
                with path.open("rb") as stream:
                    expected.append(f"{hashlib.file_digest(stream, 'sha256').hexdigest()}  {name}")
                paths.append(name)
        if not paths:
            return False
        result = remote_command(host, ["sha256sum", "--", *paths], capture=True)
        return result.returncode == 0 and result.stdout.splitlines() == expected
    if not keys or not keys <= ready:
        return False
    # The native catalog installers have a read-only planning mode which verifies
    # the selected recipe and prefix. ORCA also has a separate MPI receipt.
    checked = set()
    for command in task.get("commands", []):
        args = command.get("arguments", [])
        if command.get("type") != "local" or len(args) < 2 or Path(args[1]).name not in {
            "install-local-runtime.py", "install-local-conda-runtime.py", "install-orca-runtime.py",
            "apply-local-pythtb.py", "prepare-itensor-runtime.py",
        }:
            continue
        script_dir = Path(config["variables"]["config_files"]) / "scripts"
        if Path(args[1]).parent != script_dir or args[0] != config["variables"]["local_python"]:
            return False
        probe = tuple(arg for arg in args if arg != "--execute")
        if probe in checked:
            continue
        checked.add(probe)
        result = run_command_capture(list(probe))
        try:
            receipt = json.loads(result.stdout)
        except (TypeError, ValueError):
            return False
        if result.returncode or not isinstance(receipt, dict) or receipt.get("status") not in {
            "MATCHING_EXISTING_RUNTIME", "INSTALLED_AND_CHECKED",
        }:
            return False
    return True
