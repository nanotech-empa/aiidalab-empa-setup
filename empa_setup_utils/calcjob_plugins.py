"""Install the reviewed SKEAF CalcJob provider in the AiiDAlab interpreter."""

import importlib
import sys
from importlib.metadata import PackageNotFoundError, version
from tempfile import NamedTemporaryFile

from .aiida_and_ssh_utils import run_command

SKEAF_PLUGINS = {"skeaf.skeaf", "skeaf.wan2skeaf"}
SKEAF = "aiida-skeaf @ git+https://github.com/aiidaplugins/aiida-skeaf.git@bc3fe5af8e7090e47584771a70671d6873639dd8"
WANNIER_WORKFLOWS = "aiida-wannier90-workflows @ git+https://github.com/aiidateam/aiida-wannier90-workflows.git@1c0115cb7c77541a0bd549bc05005df435d651b6"


def install_skeaf_plugins():
    requirements = [SKEAF]
    try:
        version("aiida-wannier90-workflows")
    except PackageNotFoundError:
        requirements.append(WANNIER_WORKFLOWS)
    # Keep the running AiiDA, its workflow plugins and numerics at their versions.
    with NamedTemporaryFile(mode="w", suffix=".txt") as constraints:
        for name in ("aiida-core", "aiidalab", "aiida-pseudo", "aiida-quantumespresso",
                     "aiida-wannier90", "aiida-wannier90-workflows", "numpy", "scipy"):
            try:
                constraints.write(f"{name}=={version(name)}\n")
            except PackageNotFoundError:
                continue
        constraints.flush()
        output, ok = run_command([
            sys.executable, "-m", "pip", "install", "--no-input",
            "--constraint", constraints.name, *requirements,
        ])
    if not ok:
        print(f"❌ Could not install the SKEAF calculation plugins: {output}")
        return False
    importlib.invalidate_caches()
    output, ok = run_command([
        sys.executable, "-c",
        "from aiida.plugins import CalculationFactory; "
        "CalculationFactory('skeaf.skeaf'); CalculationFactory('skeaf.wan2skeaf')",
    ])
    if not ok:
        print(f"❌ Could not load the SKEAF calculation plugins: {output}")
    return ok
