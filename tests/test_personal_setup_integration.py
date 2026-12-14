"""Exercise the actual widget -> planner -> AiiDA CLI localhost setup route."""

import yaml
from aiida import orm
from aiida.cmdline.commands.cmd_verdi import verdi
from click.testing import CliRunner

import start
from empa_setup_utils import aiida_and_ssh_utils, control

pytest_plugins = ["aiida.tools.pytest_fixtures"]


def test_running_work_guard_checks_only_affected_computers(
    aiida_profile_clean, aiida_localhost
):
    from aiida.common.links import LinkType
    from plumpy import ProcessState

    code = orm.InstalledCode(
        label="active-test", computer=aiida_localhost, filepath_executable="/bin/true"
    ).store()
    node = orm.CalcJobNode(computer=aiida_localhost)
    node.base.links.add_incoming(code, link_type=LinkType.INPUT_CALC, link_label="code")
    node.set_process_state(ProcessState.WAITING)
    node.store()
    identifier = str(node.uuid)
    assert aiida_and_ssh_utils.unfinished_processes_for_computers(
        {aiida_localhost.label}
    ) == (True, identifier)
    assert aiida_and_ssh_utils.unfinished_processes_for_computers({"unrelated"}) == (
        False,
        "",
    )


def test_personal_configuration_creates_local_computer_and_code_without_ssh(
    aiida_profile, tmp_path, monkeypatch
):
    config = {
        "schema_version": 2,
        "variables": {"local_default_mpi": "1", "local_memory_kib": "1048576"},
        "runtime_settings": {
            key: {"format": "positive_integer", "user_input": True, "computers": ["mac-localhost"]}
            for key in ("local_default_mpi", "local_memory_kib")
        },
        "computers": {
            "mac-localhost": {
                "deployments": ["personal"],
                "setup": {
                    "label": "personal-test",
                    "hostname": "localhost",
                    "description": "Disposable personal computer",
                    "transport": "core.local",
                    "scheduler": "core.direct",
                    "shebang": "#!/bin/bash",
                    "work_dir": str(tmp_path / "work"),
                    "mpirun_command": "mpirun -np {tot_num_mpiprocs}",
                    "mpiprocs_per_machine": "{local_default_mpi}",
                    "default_memory_per_machine": "{local_memory_kib}",
                    "prepend_text": "",
                    "use_double_quotes": False,
                },
                "config": {},
            }
        },
        "codes": {
            "true": {
                "computer": "mac-localhost",
                "label": "true",
                "description": "Disposable executable",
                "filepath_executable": "/bin/true",
                "default_calc_job_plugin": "core.arithmetic.add",
                "with_mpi": False,
            }
        },
        "setup_tasks": {},
        "applications": {"fixture": {"title": "Fixture", "app_ids": ["fixture"], "codes": ["true"]}},
    }
    app_root = tmp_path / "apps"
    (app_root / "fixture").mkdir(parents=True)
    (app_root / "fixture/start.py").write_text("# Installed app fixture\n")
    monkeypatch.setattr("aiidalab.config.AIIDALAB_APPS", str(app_root))
    path = tmp_path / "config.yml"
    path.write_text(yaml.safe_dump(config))
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    monkeypatch.setattr(start, "available_config_branches", lambda **kwargs: ["main"])
    monkeypatch.setattr(start, "check_repository", lambda **kwargs: (True, ""))
    monkeypatch.setattr(control, "check_repository", lambda **kwargs: (True, ""))
    monkeypatch.setattr(control, "get_local_commit", lambda: "test-revision")
    monkeypatch.setattr(
        start.ConfigAiiDAlabApp, "check_paused_workchains", lambda self: (False, "")
    )
    original = start.ConfigAiiDAlabApp.widgets_from_yaml
    monkeypatch.setattr(
        start.ConfigAiiDAlabApp,
        "widgets_from_yaml",
        lambda self, **kwargs: original(self, **{**kwargs, "file_path": path}),
    )
    monkeypatch.setattr(
        start,
        "get_config",
        lambda **kwargs: control.get_config(**{**kwargs, "file_path": path}),
    )
    monkeypatch.setattr(control, "config_path", tmp_path / "ssh")
    monkeypatch.setattr(start, "config_path", tmp_path / "ssh")
    runner = CliRunner()
    commands = []

    def invoke(command):
        assert command[0] == "verdi", (
            "No SSH or installation command belongs in local registration"
        )
        commands.append(command)
        result = runner.invoke(
            verdi, ["--profile", aiida_profile.name, *command[1:]], input=""
        )
        return result.output, result.exit_code == 0

    monkeypatch.setattr(aiida_and_ssh_utils, "run_command", invoke)
    monkeypatch.setattr("empa_setup_utils.configuration.localhost_defaults", lambda: {
        "local_default_mpi": "8", "local_memory_kib": str(16 * 2**20),
    })
    widget = start.ConfigAiiDAlabApp()
    try:
        widget.app_checkboxes["mac-localhost"]["fixture"].value = True
        assert widget.runtime_settings["local_default_mpi"].value == "8"
        memory = widget.runtime_settings["local_memory_kib"]
        assert memory.description == "Local memory (GiB)" and memory.value == "16"
        memory.value = "-1"
        widget.check_button.click()
        assert widget.start_button.disabled and "in GiB" in widget.update_message.value
        memory.value = "6.5"
        widget.refresh_resource_choices(preserve=True, previous_defaults=widget.catalog["variables"])
        assert widget.runtime_settings["local_memory_kib"].value == "6.5"
        widget.check_button.click()
        assert not widget.start_button.disabled, widget.update_message.value
        widget.run_configuration(None)
        assert "applied" in widget.update_message.value, widget.update_message.value
        computer = orm.load_computer("personal-test")
        code = orm.load_code("true@personal-test")
        assert computer.get_default_mpiprocs_per_machine() == 8
        assert computer.get_default_memory_per_machine() == 6815744
        assert computer.transport_type == "core.local"
        assert computer.is_user_configured(orm.User.collection.get_default())
        assert code.with_mpi is False
        assert str(code.filepath_executable) == "/bin/true"
        assert not (tmp_path / "ssh").exists()
        widget.check_button.click()
        assert widget.start_button.disabled
        assert "Everything is up to date" in widget.update_message.value
        assert not widget.updates_needed.get("codes")
        assert not widget.updates_needed["tasks"]
        assert not widget.progress.children
        # Add one component to the same app. The existing registration must stay put.
        helper = tmp_path / "helper"
        config["codes"]["helper"] = {**config["codes"]["true"], "label": "helper", "filepath_executable": str(helper)}
        config["applications"]["fixture"]["codes"].append("helper")
        config["setup_tasks"]["local_helper_runtime"] = {
            "computer": "mac-localhost", "codes": ["helper"], "commands": [
                {"type": "local", "arguments": ["cp", "/bin/true", str(helper)], "stream": True}
            ],
        }
        path.write_text(yaml.safe_dump(config))
        widget.check_button.click()
        assert not widget.start_button.disabled, widget.update_message.value
        assert list(widget.updates_needed["codes"]) == ["helper@personal-test"]
        assert [task["name"] for task in widget.updates_needed["tasks"]] == ["local_helper_runtime"]
        widget.start_button.click()
        helper_uuid = orm.load_code("helper@personal-test").uuid
        assert helper.is_file()
        helper.unlink()
        widget.check_button.click()
        assert not widget.start_button.disabled
        assert not widget.updates_needed.get("codes")
        assert [task["name"] for task in widget.updates_needed["tasks"]] == ["local_helper_runtime"]
        widget.start_button.click()
        assert helper.is_file()
        assert orm.load_code("helper@personal-test").uuid == helper_uuid
        assert orm.load_code("true@personal-test").uuid == code.uuid
        widget.check_button.click()
        assert widget.start_button.disabled and not widget.progress.children
        # Hosted mode removes local resources and invalidates the personal plan.
        widget.deployment.value = "hosted"
        assert (
            not widget.computer_selection.options and not widget.code_selection.options
        )
        assert widget.start_button.disabled
        assert any(
            args[1:4] == ["computer", "configure", "core.local"] for args in commands
        )
    finally:
        widget.close()
