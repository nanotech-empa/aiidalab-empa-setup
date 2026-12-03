"""Qualify Wannier90 on its target and reuse binaries supplied by the QE image."""

import re
import subprocess
import tempfile
from pathlib import Path

from aiida.orm import InstalledCode, load_node

PLUGIN = "wannier90.wannier90"


def supported_version(output):
    match = re.search(r"^\s*Wannier90:\s*(\d+(?:\.\d+){1,2})\s*$", output, re.MULTILINE)
    if match and int(match[1].split(".")[0]) >= 4:
        return match[1]
    return None


def qe_paths():
    for root in (Path("/opt/conda/envs"), Path.home() / ".conda/envs"):
        yield from sorted(root.glob("quantum-espresso-*/bin/wannier90.x"), reverse=True)
    yield Path("/opt/conda/bin/wannier90.x")


def local_qe_wannier90(config, selected, active_computers, active_codes):
    """Return a verified local QE executable and its active Code PK if registered."""
    key = "local_wannier90"
    if key not in selected:
        return None
    spec = config["codes"][key]
    computer = config["computers"][spec["computer"]]["setup"]
    if (
        computer.get("transport") != "core.local"
        or spec.get("default_calc_job_plugin") != PLUGIN
    ):
        return None
    paths = list(dict.fromkeys(path for path in qe_paths() if path.is_file()))
    if not paths:
        return None
    registered = {}
    if computer["label"] in active_computers:
        for label, target, pk in sorted(active_codes):
            if target != computer["label"]:
                continue
            code = load_node(pk)
            if (
                isinstance(code, InstalledCode)
                and code.computer.transport_type == "core.local"
                and code.default_calc_job_plugin == PLUGIN
                and code.with_mpi is not False
                and not (code.prepend_text or "").strip()
                and not (code.append_text or "").strip()
            ):
                registered.setdefault(Path(code.filepath_executable), (label, pk))
    with tempfile.TemporaryDirectory() as directory:
        for path in sorted(paths, key=lambda p: p not in registered):
            try:
                result = subprocess.run(
                    [path, "-v"],
                    cwd=directory,
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    errors="replace",
                    timeout=10,
                )
            except (OSError, subprocess.TimeoutExpired):
                continue
            version = supported_version(result.stdout + "\n" + result.stderr)
            if result.returncode == 0 and version:
                label, pk = registered.get(path, (f"wannier90-{version}-qe", None))
                return {
                    "label": label,
                    "pk": pk,
                    "path": str(path),
                    "version": version,
                    "computer": computer["label"],
                }
    return None
