"""Inspect must never run installation commands to decide if Apply has work."""

from copy import deepcopy
from types import SimpleNamespace

from empa_setup_utils import readiness


def test_missing_uenv_is_planned_without_pulling_or_mounting(monkeypatch):
    calls = []

    def remote(host, args):
        calls.append(args)
        return "", True

    monkeypatch.setattr(readiness, "remote_command", remote)
    config = {
        "computers": {"daint": {"setup": {"hostname": "daint", "transport": "core.ssh"}}},
        "codes": {"pw": {"computer": "daint", "filepath_executable": "/opt/bin/pw.x",
                         "prepend_text": "#SBATCH --uenv=qe/test\n#SBATCH --view=default"}},
    }
    original = deepcopy(config)
    ready, missing, _ = readiness.inspect_runtimes(config, {"pw"}, {"daint"})
    assert not ready and missing == {"pw"}
    assert calls == [["uenv", "repo", "status"], ["uenv", "image", "ls"]]
    assert config == original


def test_native_task_checks_each_distinct_receipt_in_plan_mode(monkeypatch):
    commands = [
        ["python", "/catalog/scripts/install-orca-runtime.py", "--prefix", "/orca"],
        ["python", "/catalog/scripts/install-local-runtime.py", "--prefix", "/mpi", "--execute"],
        ["python", "/catalog/scripts/install-orca-runtime.py", "--prefix", "/orca", "--execute"],
    ]
    task = {"computer": "localhost", "codes": ["orca"], "commands": [
        {"type": "local", "arguments": args} for args in commands]}
    config = {"variables": {"config_files": "/catalog", "local_python": "python"}}
    calls = []
    mpi_status = "MATCHING_EXISTING_RUNTIME"

    def probe(args):
        assert "--execute" not in args
        calls.append(args)
        status = "INSTALLED_AND_CHECKED" if args[-1] == "/orca" else mpi_status
        return SimpleNamespace(stdout='{"status":"' + status + '"}', returncode=0)

    monkeypatch.setattr(readiness, "run_command_capture", probe)
    assert readiness.task_is_current(task, config, {"orca"}, {"orca"}, {"localhost"})
    assert len(calls) == 2
    # Both vendor and MPI must match even when all AiiDA registrations match.
    mpi_status = "PLAN_ONLY"
    assert not readiness.task_is_current(task, config, {"orca"}, {"orca"}, {"localhost"})


def test_remote_auxiliary_data_compares_contents_without_copying(monkeypatch, tmp_path):
    import hashlib

    (tmp_path / "basis").write_bytes(b"basis")
    task = {"computer": "daint", "codes": ["cp2k"],
            "installed_tree": {"source": str(tmp_path), "destination": "/remote/data"}}
    config = {"computers": {"daint": {"setup": {"hostname": "test-host"}}}}
    digest = hashlib.sha256(b"basis").hexdigest()
    def remote(host, args, *, capture):
        assert host == "test-host" and capture
        assert args == ["sha256sum", "--", "/remote/data/basis"]
        return SimpleNamespace(returncode=0, stdout=f"{digest}  /remote/data/basis\n")
    monkeypatch.setattr(readiness, "remote_command", remote)
    assert readiness.task_is_current(task, config, set(), {"cp2k"}, {"daint"})
    (tmp_path / "basis").write_bytes(b"updated")
    assert not readiness.task_is_current(task, config, {"cp2k"}, {"cp2k"}, {"daint"})
