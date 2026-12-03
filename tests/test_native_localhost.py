"""Install, register and run native Codes through the localhost Apply steps."""

import os
import sys
from pathlib import Path

import pytest
from aiida import orm
from aiida.cmdline.commands.cmd_verdi import verdi
from aiida.engine import run_get_node
from click.testing import CliRunner

from empa_setup_utils import aiida_and_ssh_utils, control
from empa_setup_utils.readiness import code_runtimes, manage_uenv_images

pytest_plugins = ["aiida.tools.pytest_fixtures"]


def apply_twice(aiida_profile, tmp_path, monkeypatch, *, codes, task, prefix_setting):
    prefix = tmp_path / "native-worker"
    ok, message, config = control.get_config(
        file_path=Path(os.environ["EMPA_SETUP_CATALOG"]),
        deployment="personal",
        selected_computers=["mac-localhost"],
        settings={"local_python": sys.executable, prefix_setting: str(prefix)},
    )
    assert ok, message
    config["computers"]["mac-localhost"]["setup"]["work_dir"] = str(tmp_path / "jobs")
    runner = CliRunner()
    run_command = aiida_and_ssh_utils.run_command

    def in_profile(command, **kwargs):
        if command[0] == "verdi":
            result = runner.invoke(
                verdi, ["--profile", aiida_profile.name, *command[1:]], input=""
            )
            return result.output, result.exit_code == 0
        return run_command(command, **kwargs)

    monkeypatch.setattr(aiida_and_ssh_utils, "run_command", in_profile)
    assert not prefix.exists()
    ids = []
    for _ in range(2):
        ok, message, plan = control.process_aiida_configuration(
            config,
            tmp_path / "ssh",
            None,
            selected_computers=["mac-localhost"],
            selected_codes=codes,
        )
        assert ok and not plan["blocked"], message
        assert [task["name"] for task in plan["tasks"]] == [task]
        assert aiida_and_ssh_utils.execute_setup_tasks(plan["tasks"], config)
        assert manage_uenv_images(code_runtimes(config, codes))
        assert control.setup_computers(plan.get("computers", {}), config["computers"])
        assert control.setup_codes(plan["codes"], config)[0]
        current = {}
        for key in codes:
            spec = config["codes"][key]
            code = orm.load_code(spec["label"] + "@localhost")
            assert code.default_calc_job_plugin == spec["default_calc_job_plugin"]
            assert Path(code.filepath_executable) == Path(spec["filepath_executable"])
            assert Path(code.filepath_executable).is_relative_to(prefix)
            current[key] = str(code.uuid)
        ids.append(current)
    assert ids[0] == ids[1]
    return {key: orm.load_code(uuid) for key, uuid in ids[1].items()}


@pytest.mark.skipif(
    os.getenv("TEST_NATIVE_ORCA_HELPERS") != "1",
    reason="requires native helper downloads",
)
def test_clean_install_and_repeat_keep_localhost_orca_helpers(
    aiida_profile, tmp_path, monkeypatch
):
    codes = apply_twice(
        aiida_profile,
        tmp_path,
        monkeypatch,
        codes=["local_orca_tools", "local_orca_dyson", "local_orca_character"],
        task="local_orca_helpers",
        prefix_setting="local_orca_helpers_prefix",
    )
    assert {Path(code.filepath_executable).name for code in codes.values()} == {
        "orca-tools",
        "orca-dyson",
        "orca-character",
    }
    from aiida_empa_orca.pdos_workflow import available_codes

    worker = codes["local_orca_character"]
    assert available_codes(worker.computer.uuid)["character"] == [
        (worker.full_label, str(worker.uuid))
    ]


@pytest.mark.skipif(
    os.getenv("TEST_NATIVE_CP2K") != "1",
    reason="requires the native CP2K and MPI runtime",
)
def test_cp2k_registered_code_runs_h2_on_two_ranks(
    aiida_profile, tmp_path, monkeypatch
):
    codes = apply_twice(
        aiida_profile,
        tmp_path,
        monkeypatch,
        codes=["local_cp2k", "local_stm", "local_overlap", "local_sparse_overlap", "local_cp2k_unfolding"],
        task="local_cp2k_spm_runtime",
        prefix_setting="local_cp2k_prefix",
    )
    builder = codes["local_cp2k"].get_builder()
    structure = orm.StructureData(cell=[[10, 0, 0], [0, 10, 0], [0, 0, 10]])
    structure.append_atom(position=(5, 5, 5), symbols="H")
    structure.append_atom(position=(5, 5, 5.74), symbols="H")
    builder.structure = structure
    builder.parameters = orm.Dict(
        dict={
            "GLOBAL": {"RUN_TYPE": "ENERGY"},
            "FORCE_EVAL": {
                "METHOD": "Quickstep",
                "DFT": {
                    "BASIS_SET_FILE_NAME": "BASIS_MOLOPT",
                    "POTENTIAL_FILE_NAME": "POTENTIAL",
                    "MGRID": {"CUTOFF": 250},
                    "SCF": {"EPS_SCF": 1e-7},
                    "XC": {"XC_FUNCTIONAL": {"_": "PBE"}},
                },
                "SUBSYS": {
                    "KIND": {
                        "_": "H",
                        "BASIS_SET": "DZVP-MOLOPT-GTH",
                        "POTENTIAL": "GTH-PBE-q1",
                    }
                },
            },
        }
    )
    builder.metadata.disable_cache = True
    builder.metadata.options.resources = {
        "num_machines": 1,
        "num_mpiprocs_per_machine": 2,
    }
    builder.metadata.options.withmpi = True
    builder.metadata.options.max_wallclock_seconds = 180
    results, node = run_get_node(builder)
    assert node.is_finished_ok, (
        node.exit_status,
        node.exit_message,
        node.get_scheduler_stderr(),
    )
    assert not node.base.caching.is_created_from_cache
    output = results["retrieved"].base.repository.get_object_content("aiida.out")
    assert "SCF run converged" in output
    report = results["output_parameters"].get_dict()
    assert report["energy_units"] == "a.u."
    assert report["energy"] == pytest.approx(-1.165892755244395, abs=1e-7, rel=0)
    print(
        "Registered two-rank CP2K H2",
        node.uuid,
        report["energy"],
        report["energy_units"],
    )


@pytest.mark.skipif(os.getenv("TEST_NATIVE_SKEAF_WIDGET") != "1", reason="requires native downloads")
def test_fresh_widget_installs_missing_plugins_and_registers_executables(
    aiida_profile_clean, tmp_path, monkeypatch,
):
    import start
    from empa_setup_utils import repo_utils
    from empa_setup_utils.calcjob_plugins import SKEAF_PLUGINS
    from empa_setup_utils.configuration import load_config_bundle

    keys = ["local_skeaf", "local_wan2skeaf", "local_orca_tools", "local_orca_dyson"]
    checkout = tmp_path / "catalog"
    app = tmp_path / "apps" / "fixture"
    app.mkdir(parents=True)
    (app / "start.py").touch()
    monkeypatch.setattr("aiidalab.config.AIIDALAB_APPS", app.parent)
    monkeypatch.setattr(repo_utils, "GIT_REPO_PATH", checkout)
    monkeypatch.setattr(control, "GIT_REPO_PATH", checkout)
    monkeypatch.setattr(control, "config_path", tmp_path / "ssh")
    monkeypatch.setattr(start, "config_path", tmp_path / "ssh")
    monkeypatch.setattr(start, "configuration_file", checkout / "config.yml")
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)

    def test_bundle(path):
        data = load_config_bundle(path)
        data["applications"] = {"fixture": {"title": "Test app", "app_ids": ["fixture"], "codes": keys}}
        data["variables"].update(
            local_python=sys.executable, local_orca_helpers_prefix=str(tmp_path / "helpers"),
            local_wan2skeaf_prefix=str(tmp_path / "converter"), local_support_prefix=str(tmp_path / "support"),
        )
        data["computers"]["mac-localhost"]["setup"]["work_dir"] = str(tmp_path / "jobs")
        return data

    monkeypatch.setattr(start, "load_config_bundle", test_bundle)
    monkeypatch.setattr(control, "load_config_bundle", test_bundle)
    assert SKEAF_PLUGINS.isdisjoint(ep.name for ep in control.entry_points(group="aiida.calculations"))
    widget = start.ConfigAiiDAlabApp()
    try:
        assert not checkout.exists() and widget.config_branch_widget.value == repo_utils.PAIRED_SOURCE
        widget.check_button.click()  # Load the catalog and discover installed apps.
        widget.app_checkboxes["mac-localhost"]["fixture"].value = True
        ids = []
        for attempt in range(2):
            widget.check_button.click()
            plan = widget.updates_needed
            assert set(plan["selection"]["codes"]) == set(keys)
            assert plan.get("install_skeaf", []) == (["local_skeaf", "local_wan2skeaf"] if attempt == 0 else [])
            if attempt == 0:
                assert not widget.start_button.disabled, widget.update_message.value
                widget.start_button.click()
                assert "Selected configuration applied" in widget.update_message.value, widget.update_message.value
            else:
                assert widget.start_button.disabled, widget.update_message.value
                assert "Everything is up to date" in widget.update_message.value
                assert not plan["tasks"] and not plan.get("codes")
            ids.append({})
            for key in keys:
                spec = widget.config["codes"][key]
                code = orm.load_code(spec["label"] + "@localhost")
                assert Path(code.filepath_executable).is_file()
                assert os.access(code.filepath_executable, os.X_OK)
                assert code.default_calc_job_plugin == spec["default_calc_job_plugin"]
                ids[-1][key] = str(code.uuid)
        assert ids[0] == ids[1]
        print("Native widget registrations after Apply and a second Inspect:", ids[1])
    finally:
        widget.close()
