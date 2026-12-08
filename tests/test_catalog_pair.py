"""Exercise the actual companion YAML when its reviewed checkout is supplied.

Run with EMPA_SETUP_CATALOG=/path/to/aiidalab-alps-files/config.yml. No native
task, SSH operation or live AiiDA profile is used by these bundle contracts.
"""

import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from empa_setup_utils import control
from empa_setup_utils.selection import (
    installation_tasks,
    select_resources,
    selected_ssh_config,
)

CATALOG = os.environ.get("EMPA_SETUP_CATALOG")
pytestmark = pytest.mark.skipif(
    not CATALOG,
    reason="Supply the exact companion catalog checkout for paired-source tests",
)


def rendered(monkeypatch, arch="aarch64", **kwargs):
    # Render the selected target on any host without executing its native tasks.
    monkeypatch.setattr("empa_setup_utils.selection.platform.machine", lambda: arch)
    monkeypatch.setattr(
        control, "get_local_commit", lambda: "reviewed-fixture-revision"
    )
    ok, message, config = control.get_config(
        file_path=Path(CATALOG),
        deployment="personal",
        selected_computers=["mac-localhost"],
        config_widgets={"cscsuser": SimpleNamespace(value="select")},
        **kwargs,
    )
    assert ok, message
    return config


@pytest.mark.parametrize("arch", ["aarch64", "x86_64"])
def test_siesta_selection_uses_its_native_recipe_and_shared_mpi(monkeypatch, arch):
    config = rendered(monkeypatch, arch)
    from empa_setup_utils.applications import codes_for_applications

    selected = codes_for_applications(config, ["siesta"], ["mac-localhost"])
    assert selected == {"local_siesta"}
    tasks = installation_tasks(config, {"mac-localhost"}, selected)
    assert [task["name"] for task in tasks] == ["local_siesta_runtime"]
    code = config["codes"]["local_siesta"]
    assert code["default_calc_job_plugin"] == "siesta.siesta"
    assert code["filepath_executable"].endswith(f"siesta-5.4.2-{arch}/bin/siesta-empa")
    arguments = tasks[0]["commands"][0]["arguments"]
    assert any(f"siesta-5.4.2-linux-{arch}.json" in argument for argument in arguments)


def test_siesta_discovery_requires_the_frontend(monkeypatch, tmp_path):
    from empa_setup_utils.applications import discover_applications

    config = rendered(monkeypatch)
    assert "siesta" not in discover_applications(config, apps_path=tmp_path)
    app = tmp_path / "siesta"
    app.mkdir()
    (app / "start.py").write_text("# frontend entry point\n")
    (app / "setup.cfg").write_text("[metadata]\nname = siestaApp\nversion = 0.1.0a1\n")
    assert "siesta" in discover_applications(config, apps_path=tmp_path)


@pytest.mark.parametrize(
    "codes,expected",
    [
        (["local_pythonjob"], ["local_python_worker_runtime"]),
        (["local_banduppy"], ["local_banduppy_runtime"]),
        (
            ["local_cp2k", "local_stm", "local_sparse_overlap"],
            ["local_cp2k_spm_runtime"],
        ),
        (["local_block2"], ["local_block2_runtime"]),
        (["local_phonopy"], ["local_phonopy_runtime"]),
        (["local_wan2skeaf"], ["local_wan2skeaf_runtime"]),
        (
            ["local_cubehandler", "local_orca_cube_render"],
            ["local_cube_render_runtime"],
        ),
        (
            ["local_itensor_gs", "local_itensor_segment"],
            ["local_julia_runtime", "local_itensor_project"],
        ),
        (["local_orca", "local_orca_plot"], ["local_orca_runtime"]),
        (["local_orca_tools", "local_orca_dyson", "local_orca_character"], ["local_orca_helpers"]),
        (["local_bader", "local_ppafm", "local_critic2"], ["local_bader_runtime", "local_ppafm_runtime", "local_critic2_runtime"]),
    ],
)
@pytest.mark.parametrize("arch", ["x86_64", "aarch64"])
def test_selected_real_catalog_has_only_its_own_tasks(
    monkeypatch, codes, expected, arch
):
    config = rendered(monkeypatch, arch)
    computers, codes = select_resources(config, None, ["mac-localhost"], codes)
    tasks = installation_tasks(config, computers, codes)
    assert [t["name"] for t in tasks] == expected
    assert selected_ssh_config(config, computers) == {}
    for code in codes:
        assert config["codes"][code]["filepath_executable"].startswith("/")
        assert "{" not in config["codes"][code]["filepath_executable"]


def test_selected_tigu_support_module_reuses_legacy_paths_only_when_present(monkeypatch):
    from empa_setup_utils.retained_runtimes import retained_support_codes, use_retained_codes

    ok, message, config = control.get_config(
        file_path=CATALOG, deployment="personal", selected_computers=["tigu-modules"],
        computer_grants={"tigu-modules": "free"}, config_widgets={"cscsuser": SimpleNamespace(value="cpi")},
    )
    assert ok, message
    key = "tigu_module_bader"
    computer = config["computers"]["tigu-modules"]["setup"]["label"]
    def found(command):
        assert command[0] == "ssh" and "receipts/support.json" in command[-1]
        return "present", True
    kept = retained_support_codes(config, {key}, {computer}, set(), found)
    old = use_retained_codes(config, kept)["codes"][key]
    assert old["runtime_provider"]["family"] == "support"
    assert old["filepath_executable"].endswith("/support-20261116-4e038d5cf9/bin/bader")
    assert not installation_tasks(config, {"tigu-modules"}, {key} - kept.keys())
    assert not retained_support_codes(config, {key}, {computer}, set(), lambda _: ("absent", True))
    assert config["codes"][key]["runtime_provider"]["family"] == "bader"


def test_selected_apps_cannot_run_unscoped_support_from_an_older_catalog(monkeypatch):
    config = rendered(monkeypatch)
    config["_selected_applications"] = {"mac-localhost": ["surfaces"]}
    config["setup_tasks"] = {"local_native_support": {"computer": "mac-localhost", "codes": ["local_bader", "local_critic2"]}}
    with pytest.raises(ValueError, match="entire support bundle"):
        installation_tasks(config, {"mac-localhost"}, {"local_bader"})


def test_existing_programs_mode_skips_only_local_installers(monkeypatch):
    config = rendered(monkeypatch, install_local_runtimes=False)
    assert (
        installation_tasks(config, {"mac-localhost"}, {"local_cp2k", "local_block2"})
        == []
    )


@pytest.mark.parametrize("old_schema", [2, 3, 4])
def test_older_consumer_refuses_new_protocol_before_apply(monkeypatch, old_schema):
    monkeypatch.setattr(control, "SUPPORTED_SCHEMA_VERSION", old_schema)
    ok, message, config = control.get_config(file_path=CATALOG, deployment="personal")
    assert not ok and f"schema {old_schema}" in message and "schema 5" in message
    assert config == {}


def test_exact_local_resources_and_paths_are_rendered(monkeypatch):
    config = rendered(
        monkeypatch, settings={"local_default_mpi": "4", "local_memory_kib": "12582912"}
    )
    setup = config["computers"]["mac-localhost"]["setup"]
    assert setup["mpiprocs_per_machine"] == "4"
    assert setup["default_memory_per_machine"] == "12582912"
    assert setup["transport"] == "core.local" and setup["scheduler"] == "core.direct"
    assert "2026.2" in config["codes"]["local_cp2k"]["filepath_executable"]
    assert not any(key.startswith("local_qe_") for key in config["codes"])


@pytest.mark.parametrize(
    "setting,value",
    [
        ("local_default_mpi", "0"),
        ("local_memory_kib", "oops"),
        ("local_python_worker_prefix", "/tmp/$(whoami)"),
    ],
)
def test_invalid_paths_and_resources_fail_at_inspection(monkeypatch, setting, value):
    ok, _, config = control.get_config(
        file_path=CATALOG,
        deployment="personal",
        selected_computers=["mac-localhost"],
        settings={setting: value},
    )
    assert not ok and config == {}


@pytest.mark.parametrize(
    "code,family",
    [
        ("tigu_module_banduppy", "banduppy"),
        ("tigu_module_cp2k", "cp2k"),
        ("tigu_module_block2", "block2"),
        ("tigu_module_itensor_gs", "model"),
        ("tigu_module_phonopy", "phonopy"),
        ("tigu_module_orca", "orca"),
        ("tigu_module_pythonjob", "python"),
        ("tigu_module_pythtb", "pythtb"),
        ("tigu_module_quantum", "quantum"),
    ],
)
def test_real_module_catalog_is_scoped_and_has_no_local_paths(
    monkeypatch, code, family
):
    monkeypatch.setattr(
        control, "get_local_commit", lambda: "reviewed-fixture-revision"
    )
    ok, message, config = control.get_config(
        file_path=CATALOG,
        deployment="hosted",
        selected_computers=["tigu-modules"],
        computer_grants={"tigu-modules": "free"},
        config_widgets={"cscsuser": SimpleNamespace(value="cpi")},
    )
    assert ok, message
    computers, codes = select_resources(config, "free", ["tigu-modules"], [code])
    tasks = installation_tasks(config, computers, codes)
    assert [task["name"] for task in tasks] == ["tigu_modules_" + family]
    selected = config["codes"][code]
    assert selected["computer"] == "tigu-modules"
    assert selected["runtime_provider"]["family"] == family
    assert "module load empa/" in selected["prepend_text"]
    for path in [
        selected["filepath_executable"],
        selected["runtime_provider"]["checker"],
        selected["runtime_provider"]["root"],
    ]:
        assert "{" not in path and not path.startswith("/home/jovyan")
    assert (
        config["computers"]["tigu-modules"]["setup"]["mpirun_command"]
        == "mpirun -np {tot_num_mpiprocs}"
    )
    assert set(selected_ssh_config(config, computers)) <= {"tigu", "ela.cscs.ch"}


def test_daint_private_model_uses_selected_account_and_shared_native_image(monkeypatch):
    monkeypatch.setattr(
        control, "get_local_commit", lambda: "reviewed-fixture-revision"
    )
    ok, message, config = control.get_config(
        file_path=CATALOG,
        deployment="hosted",
        selected_computers=["daint.alps"],
        computer_grants={"daint.alps": "mr820"},
        config_widgets={
            "cscsuser": SimpleNamespace(value="cpi"),
            "grant": SimpleNamespace(value="unrelated-global-account"),
        },
    )
    assert ok, message
    tasks = installation_tasks(config, {"daint.alps"}, {"daint_itensor_gs"})
    assert {task["name"] for task in tasks} == {
        "daint_directories",
        "daint_mps_wrapper",
        "daint_model_runtime",
    }
    model_task = next(task for task in tasks if task["name"] == "daint_model_runtime")
    args = model_task["commands"][0]["arguments"]
    assert args[args.index("--account") + 1] == "mr820"
    assert args[args.index("--root") + 1] == "/users/cpi/opt/empa-native-20261116"
    for key in ("daint_itensor_gs", "daint_itensor_segment"):
        code = config["codes"][key]
        assert code["runtime_receipt"]["host"] == "daint.alps.cscs.ch"
        assert code["runtime_receipt"]["image"] in code["prepend_text"]
        assert (
            "/users/cpi/opt/empa-native-20261116/model-4f7f2f963b/"
            in code["filepath_executable"]
        )


def test_complete_machine_policy_and_modern_worker_task(monkeypatch):
    config = rendered(monkeypatch)
    codes = config["codes"]
    assert all(
        not (
            item["computer"] == "daint.alps"
            and item["default_calc_job_plugin"]
            in {"orca.orca", "empa_tb.calculate", "gaussian"}
        )
        for item in codes.values()
    )
    assert codes["local_pythonjob"]["default_calc_job_plugin"] == "pythonjob.pythonjob"
    assert codes["tigu_pythonjob"]["default_calc_job_plugin"] == "pythonjob.pythonjob"
    assert codes["python"]["default_calc_job_plugin"] == "pythonjob.pythonjob"
    tasks = installation_tasks(config, {"mac-localhost"}, {"local_quantum_energy"})
    assert [task["name"] for task in tasks] == ["local_quantum_runtime"]
    assert codes["local_quantum_energy"]["manifest"]["extra"] == "quantum_energy_tools"
    assert not any(key.startswith("local_qe_") for key in codes)


def test_qe_pp_python_workers_are_separate_from_native_banduppy(monkeypatch):
    config = rendered(monkeypatch)
    python = config["codes"]["local_pythonjob"]
    assert python["default_calc_job_plugin"] == "pythonjob.pythonjob"
    assert python["label"] == "python"
    assert "pymatgen.io.common" in str(python["runtime_checks"])
    assert "skimage.transform" in str(python["runtime_checks"])
    assert (
        config["codes"]["local_banduppy"]["default_calc_job_plugin"]
        == "nanotech_empa.qe_banduppy"
    )
    assert not any(name.startswith("local_qe_") for name in config["codes"])
    assert "local_qe75_runtime" not in config["setup_tasks"]


def test_banduppy_actual_code_environment_is_headless(monkeypatch):
    import os
    import shlex
    import subprocess
    import sys

    config = rendered(monkeypatch)
    notebook = "module://matplotlib_inline.backend_inline"
    monkeypatch.setenv("MPLBACKEND", notebook)
    selected = config["codes"]["local_banduppy"]
    command = (
        selected["prepend_text"]
        + "\n"
        + shlex.join(
            [
                sys.executable,
                "-c",
                "import os; assert os.environ['MPLBACKEND']=='Agg'",
            ]
        )
    )
    subprocess.run(["/bin/bash", "-ec", command], check=True)
    assert os.environ["MPLBACKEND"] == notebook
    native = [
        code
        for code in config["codes"].values()
        if code["default_calc_job_plugin"] == "nanotech_empa.qe_banduppy"
    ]
    assert len(native) == 4
    assert all("export MPLBACKEND=Agg" in code["prepend_text"] for code in native)


def test_critic2_source_tag_banner_and_receipt_qualify_together(monkeypatch, tmp_path):
    import hashlib
    import json

    from empa_setup_utils import readiness

    original = rendered(monkeypatch)["codes"]["local_critic2"]
    source = json.loads(
        (
            Path(CATALOG).parent / "runtime-recipes/support-aarch64/critic2.json"
        ).read_text()
    )
    assert (
        original["runtime_receipt"]["recipe_sha256"]
        == hashlib.sha256(
            (
                Path(CATALOG).parent
                / "runtime-recipes/support-aarch64/critic2.json"
            ).read_bytes()
        ).hexdigest()
    )
    assert any(
        "c478bcb530aaf783788c21c85ddedc719b3d16a2" in artifact["url"]
        for artifact in source["artifacts"]
    )
    exe = tmp_path / "bin/critic2"
    exe.parent.mkdir()
    exe.write_text("#!/bin/sh\necho 'critic2 (development), version 1.4.339'\n")
    exe.chmod(0o755)
    receipt = {
        "status": "INSTALLED_AND_CHECKED",
        "prefix": str(tmp_path),
        "recipe_sha256": original["runtime_receipt"]["recipe_sha256"],
        "verified_files": {"bin/critic2": hashlib.sha256(exe.read_bytes()).hexdigest()},
    }
    path = tmp_path / "empa-runtime.json"
    path.write_text(json.dumps(receipt))
    code = {
        **original,
        "filepath_executable": str(exe),
        "prepend_text": "",
        "runtime_receipt": {**original["runtime_receipt"], "path": str(path)},
        "runtime_checks": [
            {
                "arguments": [str(exe), "--version"],
                "contains": "critic2 (development), version 1.4.339",
            }
        ],
    }
    request = {
        "host": "localhost",
        "transport": "core.local",
        "image": None,
        "view": None,
        "executable": str(exe),
        "code_key": "critic2",
        "checks": code["runtime_checks"],
        "code_config": code,
    }
    assert readiness.manage_uenv_images([request])
    receipt["recipe_sha256"] = "0" * 64
    path.write_text(json.dumps(receipt))
    assert not readiness.manage_uenv_images([request])


def test_tigu_transport_uses_supported_openssh_without_paramiko_pin(monkeypatch):
    config = rendered(monkeypatch)
    for key in ("tigu", "tigu-modules"):
        computer = config["computers"][key]
        assert computer["setup"]["transport"] == "core.ssh_async"
        assert computer["config"]["host"] == "tigu"
        assert computer["config"]["backend"] == "openssh"
    assert (
        "-oStrictHostKeyChecking=yes" in config["ssh_config"]["tigu"]["proxy_command"]
    )


def test_wannier_property_has_target_specific_mpi_codes(monkeypatch):
    data = rendered(monkeypatch)
    plugin = data["applications"]["qe_wannier90"]
    assert plugin["distributions"] == ["aiidalab-qe-wannier90"]
    assert plugin["requires_applications"] == ["qe"]
    roles = {
        "quantumespresso.pw",
        "quantumespresso.projwfc",
        "quantumespresso.pw2wannier90",
        "wannier90.wannier90",
        "skeaf.skeaf",
        "skeaf.wan2skeaf",
    }
    for computer in ("daint.alps", "tigu-modules"):
        assert {
            data["codes"][key]["default_calc_job_plugin"]
            for key in plugin["codes"]
            if data["codes"][key]["computer"] == computer
        } == roles
    for key in ("wannier90", "tigu_module_wannier90"):
        assert data["codes"][key]["with_mpi"]
        assert key not in data["applications"]["qe"]["codes"]
    assert data["variables"]["wannier90_uenv"].startswith("empa-wannier90/4.0.4:")
    assert (
        data["codes"]["wannier90"]["filepath_executable"]
        == "/user-environment/native/wannier90/bin/wannier90.x"
    )
    assert data["variables"]["wannier90_uenv"] in data["codes"]["wannier90"]["prepend_text"]
    assert data["variables"]["qe_uenv"] in data["codes"]["pw2wannier90"]["prepend_text"]
