"""Automatic app requirements and the normal setup UI; no scientific execution."""

import hashlib
import json
import os
from copy import deepcopy
from importlib import metadata
from pathlib import Path
from types import SimpleNamespace

import pytest
from packaging.utils import canonicalize_name

import start
from empa_setup_utils import applications, control
from empa_setup_utils.configuration import load_config_bundle
from empa_setup_utils.selection import installation_tasks, select_resources

CATALOG = os.environ.get("EMPA_SETUP_CATALOG")
pytestmark = pytest.mark.skipif(not CATALOG, reason="Supply the paired catalog")


@pytest.mark.parametrize("paused", [False, True])
def test_paused_banner_reflects_the_actual_boolean_without_process_control(
    monkeypatch, paused
):
    target = SimpleNamespace(paused_workchains=start.ipw.HTML(value="old message"))
    monkeypatch.setattr(
        start,
        "get_old_unfinished_workchains",
        lambda **kw: (
            paused,
            "Paused process" if paused else "No old unfinished WorkChainNodes found.",
        ),
    )
    found, _ = start.ConfigAiiDAlabApp.check_paused_workchains(target)
    assert found is paused
    if paused:
        assert "There are paused workchains" in target.paused_workchains.value
    else:
        assert target.paused_workchains.value == ""


@pytest.fixture
def discovery(tmp_path, monkeypatch):
    monkeypatch.setattr("platform.machine", lambda: "aarch64")
    config = load_config_bundle(CATALOG)
    root = tmp_path / "apps"
    root.mkdir()
    monkeypatch.setattr("aiidalab.config.AIIDALAB_APPS", str(root))
    packages = {}

    def version(name):
        if canonicalize_name(name) not in packages:
            raise metadata.PackageNotFoundError(name)
        return packages[canonicalize_name(name)]

    monkeypatch.setattr(applications.metadata, "version", version)

    def install(app, *, name=None, with_metadata=False):
        spec = config["applications"][app]
        path = root / (name or spec["app_ids"][0])
        path.mkdir()
        (path / "start.py").write_text(
            "raise AssertionError('Do not import app code')\n"
        )
        if with_metadata:
            (path / "setup.cfg").write_text(
                "[metadata]\nname=" + spec["distributions"][0] + "\n"
            )
        return path

    return config, root, packages, install


def test_no_apps_or_backend_only_never_selects_all_codes(discovery):
    config, root, packages, _ = discovery
    packages.update(
        {
            "aiida-empa-orca": "0.1",
            "aiida-cp2k": "2.2",
            "aiidalab-orca": "0.1",
            "aiidalab-qe": "26.11",
        }
    )
    assert applications.discover_applications(config, root) == {}
    applications.prepare_applications(config)
    config["_deployment"] = "personal"
    computers, codes = select_resources(config, None, ["mac-localhost"], None)
    assert codes == set() and installation_tasks(config, computers, codes) == []
    assert (
        installation_tasks(
            config, {"mac-localhost", "tigu-modules", "daint.alps"}, set()
        )
        == []
    )


@pytest.mark.parametrize(
    "app",
    [
        "orca",
        "surfaces",
        "nanoribbons",
        "qe",
        "qe_postprocess",
        "model",
        "pythtb",
        "gaussian",
    ],
)
def test_each_frontend_has_explicit_machine_scoped_requirements(discovery, app):
    config, root, _, install = discovery
    install(app)
    found = applications.discover_applications(config, root)
    assert set(found) == {app}
    for computer in ["mac-localhost", "tigu-modules", "daint.alps"]:
        keys = applications.codes_for_applications(config, found, [computer])
        assert all(config["codes"][key]["computer"] == computer for key in keys)
        assert keys == {
            key
            for key in config["applications"][app]["codes"]
            if config["codes"][key]["computer"] == computer
        }
    assert not applications.codes_for_applications(config, found, ["tigu"])


def test_custom_app_directory_uses_its_package_identity_not_its_name(discovery):
    config, root, _, install = discovery
    path = install("surfaces", name="my-surface-app", with_metadata=True)
    assert applications.discover_applications(config, root)["surfaces"]["paths"] == [
        str(path)
    ]
    (root / "orca").mkdir()  # An empty clone/path is not an installed app.
    assert set(applications.discover_applications(config, root)) == {"surfaces"}


def test_qe_property_packages_require_the_actual_qe_frontend(discovery):
    config, root, packages, install = discovery
    packages.update({"aiidalab-qe-pp": "2.5", "aiidalab-qe-vibroscopy": "1.3"})
    assert applications.discover_applications(config, root) == {}
    install("qe")
    found = applications.discover_applications(config, root)
    assert set(found) == {"qe", "qe_pp", "qe_vibroscopy"}
    for computer in ["mac-localhost", "tigu-modules", "daint.alps"]:
        keys = applications.codes_for_applications(config, found, [computer])
        assert any(
            config["codes"][key]["default_calc_job_plugin"] == "pythonjob.pythonjob"
            for key in keys
        )


def test_shared_requirements_are_deduplicated_and_scoped_to_apps(discovery):
    config, root, _, install = discovery
    install("surfaces")
    install("nanoribbons")
    found = applications.discover_applications(config, root)
    keys = applications.codes_for_applications(config, found, ["mac-localhost"])
    assert keys == set(config["applications"]["surfaces"]["codes"]) & {
        key
        for key, value in config["codes"].items()
        if value["computer"] == "mac-localhost"
    }
    tasks = installation_tasks(config, {"mac-localhost"}, keys)
    assert {task["name"] for task in tasks} == {
        "local_cp2k_spm_runtime",
        "local_bader_runtime", "local_ppafm_runtime",
        "local_cube_render_runtime",
    }
    assert not any(
        "orca" in key or "itensor" in key or "quantum" in key for key in keys
    )


def test_model_does_not_install_orca_and_pythtb_remains_tigu_capable(discovery):
    config, root, _, install = discovery
    install("model")
    keys = applications.codes_for_applications(
        config, applications.discover_applications(config, root), ["mac-localhost"]
    )
    assert keys == {"local_itensor_gs", "local_itensor_segment"}
    assert {
        task["name"] for task in installation_tasks(config, {"mac-localhost"}, keys)
    } == {"local_julia_runtime", "local_itensor_project"}
    install("pythtb")
    found = applications.discover_applications(config, root)
    assert "tigu_module_pythtb" in applications.codes_for_applications(
        config, found, ["tigu-modules"]
    )
    assert not any(
        "pythtb" in key
        for key in applications.codes_for_applications(config, found, ["daint.alps"])
    )


def test_automatic_selection_rejects_manual_widening_and_legacy_tigu(
    discovery, monkeypatch
):
    config, _, _, install = discovery
    install("model")
    applications.prepare_applications(config)
    config["_deployment"] = "personal"
    monkeypatch.setattr("platform.machine", lambda: "aarch64")
    with pytest.raises(ValueError, match="requirements changed"):
        select_resources(config, None, ["mac-localhost"], ["local_orca"])
    with pytest.raises(ValueError, match="available"):
        select_resources(config, None, ["tigu"], [])


def test_catalog_mapping_rejects_missing_code_keys(discovery):
    config, _, _, _ = discovery
    config["applications"]["model"]["codes"].append("missing-native-code")
    with pytest.raises(ValueError, match="unknown code"):
        applications.codes_for_applications(config, ["model"], ["mac-localhost"])


def test_license_archive_discovery_accepts_only_exact_user_supplied_bytes(
    discovery, tmp_path
):
    config, _, _, _ = discovery
    config["_installed_applications"] = {"orca": {}}
    config["variables"]["local_orca_archive"] = ""
    config["variables"]["local_orca_archive_sha256"] = hashlib.sha256(
        b"licensed-test-fixture"
    ).hexdigest()
    work = tmp_path / "work"
    work.mkdir()
    (work / "orca-wrong.tar.xz").write_bytes(b"wrong vendor artifact")
    original = deepcopy(config)
    applications.find_licensed_orca_archive(config, work)
    assert config == original
    archive = work / "orca-reviewed.tar.xz"
    archive.write_bytes(b"licensed-test-fixture")
    applications.find_licensed_orca_archive(config, work)
    assert config["variables"]["local_orca_archive"] == str(archive)
    assert archive.read_bytes() == b"licensed-test-fixture"


@pytest.fixture
def automatic_widget(discovery, monkeypatch):
    config, _, _, _ = discovery
    # Exercise the explicitly supported Linux ARM64 personal-Docker form on
    # hosted x86 CI too; no native executable is started by these widget tests.
    monkeypatch.setattr("platform.machine", lambda: "aarch64")
    monkeypatch.setattr(start, "available_config_branches", lambda **kw: ["main"])
    monkeypatch.setattr(
        start.ConfigAiiDAlabApp, "check_paused_workchains", lambda self: (False, "")
    )
    monkeypatch.setattr(
        start, "check_repository", lambda **kw: pytest.fail("Opening must not fetch")
    )
    original = start.ConfigAiiDAlabApp.widgets_from_yaml
    monkeypatch.setattr(
        start.ConfigAiiDAlabApp,
        "widgets_from_yaml",
        lambda self, **kw: original(self, **{**kw, "file_path": Path(CATALOG)}),
    )
    widget = start.ConfigAiiDAlabApp()
    yield widget
    widget.close()


def descendants(widget):
    yield widget
    for child in getattr(widget, "children", []):
        yield from descendants(child)


def test_normal_ui_has_one_tigu_and_no_deployment_code_or_path_controls(
    automatic_widget,
):
    widget = automatic_widget
    tree = list(descendants(widget))
    assert widget.deployment not in tree and widget.code_selection not in tree
    assert (
        widget.all_codes_button not in tree and widget.all_computers_button not in tree
    )
    assert widget.play_button not in tree
    assert [w.description for w in widget.computer_checkboxes.values()] == [
        "Daint",
        "Localhost",
        "Tigu",
    ]
    assert set(widget.account_widgets) == {"daint.alps", "tigu-modules"}
    assert widget.account_widgets["tigu-modules"].description == "Tigu account"
    assert not widget.code_selection.value
    assert set(widget.runtime_setting_box.children) == {
        widget.runtime_settings[k]
        for k in ["tigu_empa_username", "local_default_mpi", "local_memory_kib"]
    }
    assert widget.computer_selection.value == ("mac-localhost",)
    widget.computer_checkboxes["tigu-modules"].value = True
    assert widget.computer_selection.value == ("mac-localhost", "tigu-modules")
    assert len(widget.connection_help.children) == 1


def test_installing_app_updates_automatic_choices_and_invalidates_review(
    automatic_widget, discovery
):
    widget = automatic_widget
    _, _, _, install = discovery
    widget.updates_needed = {"codes": {"old": {"install": True}}}
    widget.start_button.disabled = False
    install("model")
    widget.refresh_applications()
    widget.on_computers_change(None)
    assert not widget.code_selection.value
    assert widget.start_button.disabled and not widget.updates_needed
    box = widget.app_checkboxes["mac-localhost"]["model"]
    assert box.description == "Model Hamiltonians" and not box.value
    box.value = True
    assert widget.code_selection.value == ("local_itensor_gs", "local_itensor_segment")


def test_independent_app_choices_scope_inspect_and_apply(automatic_widget, discovery, monkeypatch):
    widget = automatic_widget
    _, _, _, install = discovery
    for app in ("orca", "surfaces", "nanoribbons"):
        install(app)
    monkeypatch.setattr(start, "check_repository", lambda **kw: (True, ""))
    monkeypatch.setattr(start, "key_is_valid", lambda **kw: True)
    monkeypatch.setattr(start, "unfinished_processes_for_computers", lambda *_: (False, ""))
    monkeypatch.setattr(control, "aiida_computers", lambda: (True, "", set(), set()))
    monkeypatch.setattr(control, "aiida_codes", lambda: (True, "", {("orca-6.1.1", "localhost", 111)}, set()))
    monkeypatch.setattr(control, "check_ssh_config", lambda *a: (True, "", []))
    monkeypatch.setattr(control, "get_local_commit", lambda: "fixture")
    monkeypatch.setattr(control, "find_licensed_orca_archive", lambda *a: pytest.fail("Unexpected archive search"))
    monkeypatch.setattr(start, "download_archive", lambda *a, **kw: pytest.fail("Unexpected vendor download"))
    plugins = {spec["default_calc_job_plugin"] for spec in widget.catalog["codes"].values()}
    monkeypatch.setattr(control, "entry_points", lambda **kw: [SimpleNamespace(name=p) for p in plugins])
    widget.refresh_resource_choices(preserve=True)
    local, tigu = "mac-localhost", "tigu-modules"
    widget.app_checkboxes[local]["surfaces"].value = True
    widget.orca_account.value = "unused"
    widget.check_button.click()
    old = widget.updates_needed
    assert not widget.start_button.disabled
    assert len(old["selection"]["codes"]) == 8
    assert "orca-6.1.1@localhost" not in old["unmanaged"]["codes"]
    assert not old["deferred"] and "acquire_orca" not in old
    assert widget.orca_access.layout.display == "none"
    widget.app_checkboxes[local]["nanoribbons"].value = True
    assert widget.start_button.disabled and not widget.updates_needed
    widget.check_button.click()
    assert widget.updates_needed["selection"]["codes"] == old["selection"]["codes"]
    assert widget.updates_needed["selection"]["applications"][local] == ["nanoribbons", "surfaces"]
    widget.computer_checkboxes[tigu].value = True
    widget.config_widgets["cscsuser"].value = "cpi"
    widget.app_checkboxes[tigu]["orca"].value = True
    widget.check_button.click()
    plan = widget.updates_needed
    assert plan["selection"]["applications"] == {local: ["nanoribbons", "surfaces"], tigu: ["orca"]}
    expected = set(old["selection"]["codes"]) | applications.codes_for_applications(widget.catalog, ["orca"], [tigu])
    assert set(plan["selection"]["codes"]) == expected
    assert "acquire_orca" not in plan and not plan["deferred"]
    widget.computer_checkboxes[tigu].value = False
    widget.check_button.click()
    calls, registered = [], []
    monkeypatch.setattr(start, "execute_setup_tasks", lambda tasks, cfg: calls.extend(t["name"] for t in tasks) or True)
    monkeypatch.setattr(start, "manage_uenv_images", lambda items: True)
    monkeypatch.setattr(start, "setup_computers", lambda *a: True)
    monkeypatch.setattr(start, "setup_codes", lambda items, cfg: (registered.extend(v["code_key"] for v in items.values()) or True, []))
    widget.start_button.click()
    assert sorted(registered) == old["selection"]["codes"]
    assert calls == [task["name"] for task in old["tasks"]]
    assert widget.progress.children
    assert all(row.value.endswith("… Done") for row in widget.progress.children)
    assert widget.error_log.layout.display == "none" and not widget.output.outputs


def test_ppafm_write_failure_keeps_packages_behind_error_log(automatic_widget):
    widget = automatic_widget

    def failed_install():
        print("Artifact 1/111: ca-certificates")
        print("critical libmamba Write failed")
        return False

    assert not widget._run_step("Installing PPAFM on Localhost", failed_install, visible=True)
    row, = widget.progress.children
    assert "Mamba could not write its package cache" in row.value
    assert "Artifact" not in row.value
    assert widget.error_log.layout.display != "none" and widget.error_log.selected_index is None
    widget.error_log.selected_index = 0
    assert "Artifact 1/111" in widget.output.outputs[0]["text"]
    widget._clear_progress()
    assert widget.error_log.selected_index is None and not widget.output.outputs


def test_app_changes_before_apply_cannot_reach_installers(
    automatic_widget, discovery, monkeypatch
):
    widget = automatic_widget
    config, _, _, install = discovery
    applications.prepare_applications(config)
    widget.config = config
    install("model")
    monkeypatch.setattr(
        start, "execute_setup_tasks", lambda *a: pytest.fail("No installer may run")
    )
    monkeypatch.setattr(
        start,
        "check_for_updates",
        lambda *a, **kw: pytest.fail("No stale reinspection"),
    )
    widget._apply_configuration()
    assert "Installed apps changed" in widget.update_message.value


def test_cscs_identity_change_keeps_tigu_and_supports_an_optional_empa_override(
    automatic_widget,
):
    widget = automatic_widget
    widget.computer_checkboxes["tigu-modules"].value = True
    widget.config_widgets["cscsuser"].value = "cpi"
    assert set(widget.computer_selection.value) == {"mac-localhost", "tigu-modules"}
    assert widget.tigu_username() == "cpi"
    assert widget.runtime_settings["tigu_empa_username"].value == ""
    assert "tigu_empa_username" not in widget.config_arguments()["settings"]
    assert (
        widget.account_widgets["tigu-modules"] not in widget.account_selectors.children
    )
    widget.runtime_settings["tigu_empa_username"].value = "empa-user"
    widget.config_widgets["cscsuser"].value = "adroux"
    assert widget.tigu_username() == "empa-user"
    assert "tigu-modules" in widget.computer_selection.value


def test_hidden_empty_archive_setting_does_not_override_a_verified_work_upload(
    discovery, tmp_path, monkeypatch
):
    config, _, _, install = discovery
    install("orca")
    work = tmp_path / "work"
    work.mkdir()
    archive = work / "orca-6.1.1.tar.xz"
    archive.write_bytes(b"licensed-fixture")
    config["variables"]["local_orca_archive"] = ""
    config["variables"]["local_orca_archive_sha256"] = hashlib.sha256(
        archive.read_bytes()
    ).hexdigest()
    monkeypatch.setattr(control, "load_config_bundle", lambda *a: deepcopy(config))
    monkeypatch.setattr(
        control,
        "find_licensed_orca_archive",
        lambda data, **kw: applications.find_licensed_orca_archive(data, work, **kw),
    )
    ok, message, rendered = control.get_config(
        file_path=CATALOG,
        deployment="personal",
        selected_computers=["mac-localhost"],
        automatic_codes=True,
        settings={"local_orca_archive": "", "local_orca_root": str(tmp_path / "fresh")},
    )
    assert ok, message
    assert rendered["variables"]["local_orca_archive"] == str(archive)
    command = rendered["setup_tasks"]["local_orca_runtime"]["commands"][0]["arguments"]
    assert command[command.index("--archive") + 1] == str(archive)


@pytest.mark.parametrize("arch", ["x86_64", "aarch64"])
def test_faccts_download_and_apply_select_same_reviewed_package(
    automatic_widget, discovery, monkeypatch, tmp_path, arch
):
    _, _, _, install = discovery
    install("orca")
    monkeypatch.setattr("platform.machine", lambda: arch)
    monkeypatch.setattr(start, "check_repository", lambda **kw: (True, ""))
    monkeypatch.setattr(control, "find_licensed_orca_archive", lambda data, **kw: None)
    monkeypatch.setattr(control, "get_local_commit", lambda: "paired-catalog")
    widget = automatic_widget
    widget.synchronize_for_inspection()
    widget.refresh_applications()
    widget.app_checkboxes["mac-localhost"]["orca"].value = True
    variables = load_config_bundle(CATALOG)["variables"]
    intel = arch == "x86_64"
    prefix = "local_orca_faccts_archive_" if intel else "local_orca_archive_"
    name, digest = variables[prefix + "name"], variables[prefix + "sha256"]
    cached = tmp_path / digest / name

    def obtain(selected, *args, **kwargs):
        assert selected["local_orca_archive_name"] == name
        assert selected["local_orca_archive_sha256"] == digest
        assert kwargs["provider"] == "faccts"
        cached.parent.mkdir()
        cached.touch()
        return cached

    monkeypatch.setattr(start, "download_archive", obtain)
    monkeypatch.setattr(control, "cache_path", lambda selected: tmp_path / selected["local_orca_archive_sha256"] / selected["local_orca_archive_name"])
    widget.orca_account.value = "fixture"
    widget.orca_password.value = "fixture"
    widget.download_orca_only(None)
    assert name in widget.orca_status.value and not widget.orca_password.value

    root = tmp_path / "installed"
    def inspect():
        arguments = widget.config_arguments()
        arguments["settings"]["local_orca_root"] = str(root)
        ok, message, config = control.get_config(**arguments)
        assert ok, message
        return config

    config = inspect()
    assert config["_acquire_orca"] and config["variables"]["local_orca_archive"] == str(cached)
    for command in config["setup_tasks"]["local_orca_runtime"]["commands"][::2]:
        args = command["arguments"]
        assert args[args.index("--archive") + 1] == str(cached)
        assert args[args.index("--sha256") + 1] == digest
    if intel:
        root.mkdir()
        (root / "orca").touch()
        receipt = root / "empa-orca-runtime.json"
        full_digest = variables["local_orca_archive_sha256"]
        receipt.write_text(json.dumps({"archive_sha256": full_digest}))
        assert inspect()["variables"]["local_orca_archive_sha256"] == full_digest
        widget.orca_provider.value = "forum"
        receipt.write_text(json.dumps({"archive_sha256": digest}))
        assert inspect()["variables"]["local_orca_archive_sha256"] == digest


def test_earlier_intel_work_upload_is_reused_and_faccts_upload_has_priority(tmp_path):
    full = tmp_path / "orca-full.tar.xz"
    full.write_bytes(b"full")
    alternative = {"local_orca_archive_name": full.name, "local_orca_archive_sha256": hashlib.sha256(b"full").hexdigest()}
    faccts = tmp_path / "orca-nodmrg.tar.xz"
    selected = {"local_orca_archive_name": faccts.name, "local_orca_archive_sha256": hashlib.sha256(b"nodmrg").hexdigest()}
    for expected, archive in ((alternative, full), (selected, faccts)):
        config = {"variables": selected.copy()}
        if archive == faccts:
            faccts.write_bytes(b"nodmrg")
        applications.find_licensed_orca_archive(config, tmp_path, alternative=alternative)
        assert config["variables"] == dict(expected, local_orca_archive=str(archive))


@pytest.mark.parametrize("arch", ["x86_64", "aarch64"])
def test_complete_localhost_inspection_with_and_without_vendor_access(
    automatic_widget, discovery, monkeypatch, arch
):
    _, _, packages, install = discovery
    for app in (
        "orca",
        "surfaces",
        "nanoribbons",
        "qe",
        "qe_postprocess",
        "model",
        "pythtb",
    ):
        install(app)
    packages.update({"aiidalab-qe-pp": "2.5", "aiidalab-qe-vibroscopy": "1.3"})
    monkeypatch.setattr("platform.machine", lambda: arch)
    monkeypatch.setattr(start, "check_repository", lambda **kw: (True, ""))
    monkeypatch.setattr(
        start, "unfinished_processes_for_computers", lambda *_: (False, "")
    )
    monkeypatch.setattr(control, "aiida_computers", lambda: (True, "", set(), set()))
    monkeypatch.setattr(control, "aiida_codes", lambda: (True, "", set(), set()))
    monkeypatch.setattr(control, "check_ssh_config", lambda *_: (True, "", []))
    # The fixture installs frontend markers. Supply their matching entry points
    # as well, independently of scientific plugins installed on the CI runner.
    plugins = {
        code["default_calc_job_plugin"]
        for code in load_config_bundle(CATALOG)["codes"].values()
        if code["computer"] == "mac-localhost"
    }
    monkeypatch.setattr(
        control,
        "entry_points",
        lambda *, group: [SimpleNamespace(name=name) for name in plugins]
        if group == "aiida.calculations"
        else [],
    )
    # The fresh Docker reported in issue 12 has every expected backend except SKEAF.
    plugins.difference_update({"skeaf.skeaf", "skeaf.wan2skeaf"})
    monkeypatch.setattr(control, "get_local_commit", lambda: "paired-catalog")
    widget = automatic_widget
    widget.check_button.click()
    assert widget.start_button.disabled and "Select at least one app" in widget.update_message.value
    widget.select_all_buttons["mac-localhost"].click()
    widget.check_button.click()
    plan = widget.updates_needed
    assert plan["install_skeaf"] == ["local_skeaf", "local_wan2skeaf"]
    assert not plan["blocked"] and not widget.start_button.disabled
    assert "requirements changed" not in widget.update_message.value
    assert {"local_orca", "local_orca_plot", "local_orca_2json"} <= plan[
        "deferred"
    ].keys()
    required = applications.codes_for_applications(
        widget.catalog, widget.installed_applications, {"mac-localhost"}
    )
    licensed = {"local_orca", "local_orca_plot", "local_orca_2json"}
    assert len(widget.installed_applications) == 9 and len(required) == 27
    assert set(plan["selection"]["codes"]) == required - licensed
    assert {
        "local_cp2k",
        "local_stm",
        "local_block2",
        "local_orca_tools",
        "local_orca_dyson",
        "local_orca_character",
    } <= required
    assert widget.orca_provider.value == "faccts"
    widget.orca_account.value = "customer-fixture"
    widget.orca_password.value = "customer-fixture"
    widget.orca_provider.value = "forum"
    assert not widget.orca_account.value and not widget.orca_password.value
    assert widget.orca_account.description == "ORCA Forum user"
    widget.orca_account.value = "fixture"
    widget.check_button.click()
    assert widget.start_button.disabled
    assert "has not received the ORCA Forum password" in widget.orca_status.value
    widget.orca_password.value = "test-secret"
    assert "value" not in widget.orca_password.get_state()
    widget.check_for_all_updates(None)
    plan = widget.updates_needed
    assert plan["acquire_orca"] and not plan["blocked"]
    assert "test-secret" not in str(plan) + str(widget.config)
    assert set(plan["selection"]["codes"]) == required
    assert f"cp2k-2026.2-linux-{arch}.json" in str(plan["tasks"])
    archive_target = "x86-64" if arch == "x86_64" else "arm64"
    assert archive_target in widget.config["variables"]["local_orca_archive_name"]
    assert f"openmpi-4.1.8-linux-{arch}.json" in str(plan["tasks"])
    assert "tigu_module_orca" in applications.codes_for_applications(
        widget.config, ["orca"], ["tigu-modules"]
    )

    # Simulate independent failures during Apply, including a failed ORCA login.
    def denied(*args, **kwargs):
        raise start.DownloadError("Login refused")

    monkeypatch.setattr(start, "download_archive", denied)
    monkeypatch.setattr(start, "install_skeaf_plugins", lambda: False)
    ran = []
    def run_tasks(tasks, config):
        ran.append(tasks[0]["name"])
        print("Installer diagnostic for", tasks[0]["name"])
        return tasks[0]["name"] != "local_julia_runtime"
    monkeypatch.setattr(start, "execute_setup_tasks", run_tasks)
    monkeypatch.setattr(start, "manage_uenv_images", lambda items: True)
    monkeypatch.setattr(start, "setup_computers", lambda *args: True)
    registered = set()
    def register(updates, config):
        registered.update(item["code_key"] for item in updates.values())
        return True, []
    monkeypatch.setattr(start, "setup_codes", register)
    widget.start_button.click()
    assert "ORCA was not installed or registered" in widget.update_message.value
    assert "Login refused" in widget.orca_status.value
    assert widget.orca_password.value == ""
    assert "Login refused" in widget.update_message.value
    assert "SKEAF plugin installation failed" in widget.update_message.value
    assert "local_itensor_project" not in ran and "local_orca_runtime" not in ran
    assert registered == required - licensed - {
        "local_skeaf", "local_wan2skeaf", "local_itensor_gs", "local_itensor_segment"
    }
    assert widget.error_log.layout.display != "none"
    assert widget.error_log.selected_index is None
    widget.error_log.selected_index = 0
    diagnostics = "".join(entry["text"] for entry in widget.output.outputs)
    assert "Installer diagnostic for local_julia_runtime" in diagnostics
    assert "Installer diagnostic for local_cp2k_spm_runtime" not in diagnostics
    assert any(row.value.endswith("… Failed") for row in widget.progress.children)
    widget.clear_button.click()
    assert widget.error_log.layout.display == "none" and not widget.output.outputs
    assert "Login refused" in widget.update_message.value
    # The targeted retry downloads directly, outside the runtime installation loop.
    previous = list(ran)
    def obtain(variables, username, password, *, progress, provider):
        assert provider == "forum"
        assert username == "fixture" and password == "retry-secret"
        progress("Downloading the archive")
        return Path(variables["local_orca_archive_name"])
    monkeypatch.setattr(start, "download_archive", obtain)
    widget.orca_password.value = "retry-secret"
    widget.orca_download_button.click()
    assert "Verified orca_6_1_1" in widget.orca_status.value
    assert "Apply updates to install and register ORCA" in widget.update_message.value
    assert widget.orca_password.value == "" and ran == previous
    widget.orca_account.value = ""
    # A future plugin without an installer affects only its own registration.
    plugins.discard(widget.config["codes"]["local_pythtb"]["default_calc_job_plugin"])
    widget.check_button.click()
    assert "local_pythtb" in widget.updates_needed["deferred"]
    assert "local_pythtb" not in widget.updates_needed["selection"]["codes"]
    assert not widget.start_button.disabled
