"""Register both managed helper executables using the real localhost Apply steps."""

import os
import sys
from pathlib import Path

import pytest
from aiida import orm
from aiida.cmdline.commands.cmd_verdi import verdi
from click.testing import CliRunner

from empa_setup_utils import aiida_and_ssh_utils, control
from empa_setup_utils.readiness import code_runtimes, manage_uenv_images

pytest_plugins = ["aiida.tools.pytest_fixtures"]


@pytest.mark.skipif(os.getenv("TEST_NATIVE_ORCA_HELPERS") != "1", reason="requires native helper downloads")
def test_clean_install_and_repeat_keep_both_localhost_codes(aiida_profile, tmp_path, monkeypatch):
    helpers = ["local_orca_tools", "local_orca_dyson"]
    prefix = tmp_path / "native-worker"
    ok, message, config = control.get_config(
        file_path=Path(os.environ["EMPA_SETUP_CATALOG"]),
        deployment="personal",
        selected_computers=["mac-localhost"],
        settings={"local_python": sys.executable, "local_orca_helpers_prefix": str(prefix)},
    )
    assert ok, message
    runner = CliRunner()
    run_command = aiida_and_ssh_utils.run_command

    def in_profile(command, **kwargs):
        if command[0] == "verdi":
            result = runner.invoke(verdi, ["--profile", aiida_profile.name, *command[1:]], input="")
            return result.output, result.exit_code == 0
        return run_command(command, **kwargs)

    monkeypatch.setattr(aiida_and_ssh_utils, "run_command", in_profile)
    assert not prefix.exists()
    ids = []
    for _ in range(2):
        ok, message, plan = control.process_aiida_configuration(
            config, tmp_path / "ssh", None, selected_computers=["mac-localhost"], selected_codes=helpers
        )
        assert ok and not plan["blocked"], message
        assert [task["name"] for task in plan["tasks"]] == ["local_orca_helpers"]
        assert aiida_and_ssh_utils.execute_setup_tasks(plan["tasks"], config)
        assert manage_uenv_images(code_runtimes(config, helpers))
        assert control.setup_computers(plan.get("computers", {}), config["computers"])
        assert control.setup_codes(plan["codes"], config)[0]
        current = {}
        for key in helpers:
            spec = config["codes"][key]
            code = orm.load_code(spec["label"] + "@localhost")
            assert code.default_calc_job_plugin == spec["default_calc_job_plugin"]
            assert Path(code.filepath_executable) == prefix / "bin" / spec["label"]
            current[key] = str(code.uuid)
        ids.append(current)
    assert ids[0] == ids[1]
