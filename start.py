import asyncio
import os
import platform
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime
from decimal import Decimal, InvalidOperation
from html import escape
from pathlib import Path
from tempfile import SpooledTemporaryFile

import ipywidgets as ipw
import yaml

from empa_setup_utils.aiida_and_ssh_utils import (
    execute_custom_commands,
    execute_setup_tasks,
    get_old_unfinished_workchains,
    key_is_valid,
    play_paused_workchains,
    set_ssh,
    unfinished_processes_for_computers,
    update_ssh_config,
)
from empa_setup_utils.applications import (
    codes_for_computer_choices,
    discover_applications,
    requires_orca_archive,
)
from empa_setup_utils.calcjob_plugins import install_skeaf_plugins
from empa_setup_utils.configuration import load_config_bundle
from empa_setup_utils.connection_help import connection_guide, connection_help_html
from empa_setup_utils.control import (
    check_for_updates,
    check_repository,
    config_path,
    get_config,
    has_pending_updates,
    inspected_revision_is_current,
    manage_uenv_images,
    setup_codes,
    setup_computers,
    task_title,
)
from empa_setup_utils.orca_download import (
    FACCTS_DOWNLOADS,
    LOGIN,
    REGISTER,
    DownloadError,
    archive_selection,
    download_archive,
    site_source,
)
from empa_setup_utils.readiness import code_runtimes
from empa_setup_utils.repo_utils import (
    BRANCH,
    PAIRED_REVISION,
    PAIRED_SOURCE,
    available_config_branches,
    configuration_file,
    get_current_branch,
    get_local_commit,
    preferred_catalog_source,
)
from empa_setup_utils.retained_runtimes import use_retained_codes
from empa_setup_utils.selection import selected_ssh_config
from empa_setup_utils.session_password import SessionPassword
from empa_setup_utils.ssh_onboarding import TiguKeyPreparation

__version__ = "v2026.0216"

PAGE_FLOW = """<style>
.output_scroll:has(.empa-setup), .output_subarea:has(.empa-setup),
.jp-OutputArea:has(.empa-setup), .jp-OutputArea-output:has(.empa-setup),
.empa-setup .widget-output .output_scroll,
.empa-setup .widget-output .jp-OutputArea-output {
    height: auto !important;
    max-height: none !important;
    overflow: visible !important;
    box-shadow: none !important;
}
</style>"""


def _display_setting(key, value):
    if key == "local_memory_kib" and str(value).isdecimal():
        return format((Decimal(value) / 2**20).normalize(), "f")
    return str(value)


class ConfigAiiDAlabApp(ipw.VBox):
    def __init__(self):
        revision = get_local_commit(Path(__file__).resolve().parent)
        identity = f"Setup {revision[:8]}" if revision else f"Setup {__version__}"
        self.title = ipw.HTML(f"<h2>Config AiiDAlab Application</h2><small>{escape(identity)}</small>")

        self.update_message = ipw.HTML("Nothing to report")
        self.update_old_workchains = ipw.HTML("")
        self.running_workchains = ipw.HTML("")
        self.paused_workchains = ipw.HTML("")
        self.check = True  # Disabled while applying updates.
        self.catalog = {}
        self.config = {}
        self.updates_needed = {}
        self.installed_applications = {}
        self.applications_summary = ipw.HTML()
        self.app_checkboxes = {}
        self.app_groups = {}
        self.select_all_buttons = {}
        self.orca_provider = ipw.Dropdown(
            description="ORCA download account", style={"description_width": "initial"},
            options=[("FACCTs Customer Downloads", "faccts"), ("ORCA Forum", "forum")],
        )
        self.orca_account = ipw.Text(description="FACCTs email", style={"description_width": "initial"}, continuous_update=False)
        self.orca_password = SessionPassword()
        self.orca_help = ipw.HTML()
        self.orca_download_button = ipw.Button(description="Download ORCA archive", layout=ipw.Layout(width="auto"))
        self.orca_download_button.on_click(self.download_orca_only)
        self.orca_status = ipw.HTML()
        self.orca_access = ipw.VBox([
            self.orca_provider, self.orca_help, self.orca_account, self.orca_password, self.orca_download_button, self.orca_status
        ])
        self.orca_provider.observe(self.on_orca_provider_change, names="value")
        self.orca_account.observe(self.invalidate_plan, names="value")
        self.orca_password.observe(self.invalidate_plan, names="value")
        self.computer_choices = ipw.VBox()
        self.computer_checkboxes = {}
        self._updating_computer_choices = False
        self.requirements_error = ""
        self.deployment = ipw.Dropdown(
            description="Deployment",
            options=[("CSCS Kubernetes", "hosted"), ("Personal Docker", "personal")],
            value="hosted" if os.environ.get("KUBERNETES_SERVICE_HOST") else "personal",
            style={"description_width": "110px"},
            layout=ipw.Layout(width="430px"),
        )
        self.deployment.observe(self.on_context_change, names="value")
        self.update_computer_definitions = ipw.Checkbox(
            value=False,
            description="Update existing computer definitions",
            indent=False,
            layout=ipw.Layout(width="95%"),
        )
        self.update_computer_definitions.observe(self.invalidate_plan, names="value")
        self.install_local_runtimes = ipw.Checkbox(
            value=True,
            description="Install selected localhost runtimes",
            indent=False,
            layout=ipw.Layout(width="95%"),
        )
        self.install_local_runtimes.observe(self.invalidate_plan, names="value")
        self.account_widgets = {}
        self.account_selectors = ipw.VBox()
        self.connection_help = ipw.Accordion(selected_index=None)
        self.runtime_settings = {}
        self.runtime_setting_box = ipw.VBox()
        self.computer_selection = ipw.SelectMultiple(
            description="Computers", options=[], rows=4
        )
        self.code_selection = ipw.SelectMultiple(
            description="Codes", options=[], rows=8, layout=ipw.Layout(width="95%")
        )
        self.computer_selection.observe(self.on_computers_change, names="value")
        self.code_selection.observe(self.invalidate_plan, names="value")
        self.unmanaged_choices = ipw.VBox()
        self.deactivate_computers = {}
        self.deactivate_codes = {}
        self.all_computers_button = ipw.Button(description="All computers")
        self.all_computers_button.on_click(
            lambda _: setattr(
                self.computer_selection, "value", tuple(self.computer_selection.options)
            )
        )
        self.all_codes_button = ipw.Button(description="All codes")
        self.all_codes_button.on_click(
            lambda _: setattr(
                self.code_selection, "value", tuple(self.code_selection.options)
            )
        )
        branches = available_config_branches()
        cached_branch = get_current_branch()
        self.config_branch_widget = ipw.Dropdown(
            description="Config branch",
            options=branches,
            value=preferred_catalog_source(branches, cached_branch),
            style={"description_width": "110px"},
            layout=ipw.Layout(width="430px"),
        )
        self.config_branch_widget.observe(self.on_config_branch_change, names="value")
        self.source_options = ipw.Accordion(children=[self.config_branch_widget])
        self.source_options.set_title(0, "Configuration source")
        self.source_options.selected_index = None

        self.check_button = ipw.Button(
            description="Inspect updates", button_style="info"
        )
        self.check_button.on_click(self.check_for_all_updates)

        self.start_button = ipw.Button(
            description="Apply updates", button_style="primary", disabled=True
        )
        self.start_button.on_click(self.run_configuration)

        self.clear_button = ipw.Button(description="Clear logs", button_style="warning")
        self.clear_button.on_click(self.clear_output)

        self.play_button = ipw.Button(
            description="Play paused workchains", button_style="success", disabled=True
        )
        self.play_button.on_click(self.play_paused)

        self.subtitle = ipw.HTML("")
        self.progress = ipw.VBox()
        self.output = ipw.Output()
        self.error_log = ipw.Accordion(children=[ipw.VBox([self.output, self.clear_button])], selected_index=None)
        self.error_log.set_title(0, "Error log")
        self.error_log.layout.display = "none"

        self.config_widgets = (
            self.widgets_from_yaml(branch=self.config_branch_widget.value) or {}
        )
        self.refresh_resource_choices()
        some_paused_calculations, self.paused_calculations = (
            self.check_paused_workchains()
        )
        self.play_button.disabled = not some_paused_calculations

        controls = ipw.HBox(
            [self.check_button, self.start_button]
        )
        self.selectors = (
            ipw.HBox(list(self.config_widgets.values()))
            if self.config_widgets
            else ipw.HBox([])
        )

        super().__init__(
            [
                ipw.HTML(PAGE_FLOW),
                self.title,
                self.update_old_workchains,
                self.running_workchains,
                self.paused_workchains,
                self.update_message,
                self.source_options,
                self.selectors,
                ipw.HTML(
                    "<b>Where will you run your apps?</b><br>Choose a computer, then select the installed apps you want to configure there."
                ),
                self.computer_choices,
                self.applications_summary,
                self.orca_access,
                self.account_selectors,
                self.connection_help,
                self.update_computer_definitions,
                self.runtime_setting_box,
                self.unmanaged_choices,
                controls,
                self.subtitle,
                self.progress,
                self.error_log,
            ]
        )
        self.add_class("empa-setup")
        self.selectors.layout.display = "" if self._remote_selected() else "none"

    async def _start_periodic_check_old_workchains(self, interval):
        """Periodically check for pending too old workchains."""
        while True:
            if self.check:
                update_result = await asyncio.to_thread(get_old_unfinished_workchains)
                self.update_old_workchains.value = (
                    f"<b>Old WorkChains Check:</b> {update_result}"
                )
            await asyncio.sleep(interval)

    def invalidate_plan(self, _=None):
        """Require a fresh inspection after any setup selector changes."""
        self.start_button.disabled = True
        self.updates_needed = {}

    def on_config_branch_change(self, change):
        """Require manual inspection before loading the newly selected branch."""
        if change["old"] == change["new"]:
            return

        self.invalidate_plan()
        self.config = {}
        self.update_message.value = "Click Inspect updates to synchronize and inspect the selected configuration branch."

    def widgets_from_yaml(
        self,
        file_path=None,
        branch=BRANCH,
    ):
        """Read cached selectors; opening the app never contacts or updates Git."""
        file_path = file_path or configuration_file
        self.configuration_file = Path(file_path)
        if branch == PAIRED_SOURCE and get_local_commit() != PAIRED_REVISION:
            self.update_message.value = "Click Inspect updates to load the recommended catalog."
            return None
        try:
            data = load_config_bundle(file_path)
        except FileNotFoundError:
            self.update_message.value = "Click Inspect updates to download the configuration and choose what to set up."
            return None
        except (OSError, ValueError, yaml.YAMLError) as error:
            self.update_message.value = (
                f"❌ Cannot read cached configuration: {escape(str(error))}"
            )
            return None

        self.catalog = data
        yaml_widgets = data.get("widgets", {})
        widgets = {
            key: ipw.Dropdown(description=key, options=options)
            for key, options in yaml_widgets.items()
        }
        previous = getattr(self, "config_widgets", {}) or {}
        for key, widget in widgets.items():
            if key in previous and previous[key].value in widget.options:
                widget.value = previous[key].value
            widget.observe(self.on_context_change, names="value")
        return widgets

    def check_paused_workchains(self):
        """Check for paused workchains."""
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        some_paused, msg = get_old_unfinished_workchains(
            cutoffdays=4, reverse=True, paused=True
        )
        if some_paused and msg:
            self.paused_workchains.value = (
                f"<b>{timestamp}</b>: There are paused workchains: {msg}"
            )
        else:
            self.paused_workchains.value = ""
        return some_paused, msg

    def play_paused(self, _):
        self.play_button.disabled = True
        success = True
        output = "No paused workchains to play."
        if self.paused_calculations != "":
            output, success = play_paused_workchains(self.paused_calculations)
        if success:
            self.paused_workchains.value = f"<b>{output}</b>: Workchains are resumed"
        else:
            self.paused_workchains.value = (
                f"<b>{output}</b>: Workchains are not resumed, please check"
            )

    def on_context_change(self, _):
        self.invalidate_plan()
        self.refresh_resource_choices(preserve=True)
        self.deactivate_computers = {}
        self.deactivate_codes = {}
        self.unmanaged_choices.children = ()

    def refresh_resource_choices(self, preserve=False, previous_defaults=None):
        self.install_local_runtimes.layout.display = (
            "" if self.deployment.value == "personal" else "none"
        )
        previous_computers = self.computer_selection.value
        previous_codes = self.code_selection.value
        previous_accounts = {
            key: widget.value for key, widget in self.account_widgets.items()
        }
        previous_settings = {
            key: widget.value
            for key, widget in self.runtime_settings.items()
            if previous_defaults is None or widget.value != _display_setting(key, previous_defaults.get(key, ""))
        }
        grant_widget = self.config_widgets.get("grant") if self.config_widgets else None
        eligible = tuple(
            key
            for key, data in self.catalog.get("computers", {}).items()
            if self.deployment.value in data.get("deployments", ["hosted", "personal"])
            and data.get("user_visible", True)
            and (not grant_widget or grant_widget.value in data.get("grants", []))
        )
        self.account_widgets = {}
        if not grant_widget:
            for key in eligible:
                grants = self.catalog["computers"][key].get("grants", [])
                if grants:
                    widget = ipw.Dropdown(
                        description=f"{self.catalog['computers'][key].get('display_name', key)} account",
                        options=grants if len(grants) == 1 else ["select", *grants],
                        style={"description_width": "160px"},
                        layout=ipw.Layout(width="390px"),
                    )
                    if preserve and previous_accounts.get(key) in widget.options:
                        widget.value = previous_accounts[key]
                    widget.observe(self.invalidate_plan, names="value")
                    self.account_widgets[key] = widget
        self.computer_selection.unobserve(self.on_computers_change, names="value")
        self.computer_selection.options = eligible
        self.computer_selection.value = (
            tuple(key for key in previous_computers if key in eligible)
            if preserve
            else tuple(key for key in eligible if self.catalog['computers'][key]['setup'].get('transport') == 'core.local')
        )
        self.computer_selection.observe(self.on_computers_change, names="value")
        self.refresh_applications(rebuild=True)
        self.on_computers_change(None)
        if preserve and not self.catalog.get("applications"):
            self.code_selection.value = tuple(
                key for key in previous_codes if key in self.code_selection.options
            )
        self.runtime_settings = {}
        settings = []
        for key, spec in self.catalog.get("runtime_settings", {}).items():
            if self.deployment.value not in spec.get(
                "deployments", ["hosted", "personal"]
            ):
                continue
            widget = ipw.Text(
                description="Local memory (GiB)" if key == "local_memory_kib" else spec.get("description", key),
                value=previous_settings[key]
                if preserve and key in previous_settings
                else _display_setting(key, self.catalog.get("variables", {}).get(key, "")),
                style={"description_width": "210px"},
                layout=ipw.Layout(width="95%"),
            )
            if key == 'tigu_empa_username':
                if widget.value == '{cscsuser}':
                    widget.value = ''
                widget.placeholder = 'Same as CSCS username'
            widget.observe(self.invalidate_plan, names="value")
            self.runtime_settings[key] = widget
            if spec.get("user_input"):
                widget.layout.display = "" if not spec.get("computers") or set(spec["computers"]) & set(self.computer_selection.value) else "none"
                settings.append(widget)
        self.runtime_setting_box.children = tuple(settings)
        self.refresh_connection_help()

    def _remote_selected(self):
        return any(self.catalog["computers"][key]["setup"].get("transport", "core.ssh") != "core.local"
                   for key in self.computer_selection.value)

    def _build_computer_choices(self, eligible):
        previous = self.computer_choices.children
        previous_apps = self.app_checkboxes
        self.computer_checkboxes = {}
        self.app_checkboxes = {}
        self.app_groups = {}
        self.select_all_buttons = {}
        rows = []
        for key in eligible:
            widget = ipw.Checkbox(
                description=self.catalog["computers"][key].get("display_name", key),
                value=key in self.computer_selection.value, indent=False,
                layout=ipw.Layout(width="100%"),
            )
            widget.observe(self._computer_choice_changed, names="value")
            self.computer_checkboxes[key] = widget
            rows.append(widget)
            boxes = {}
            for app, info in self.installed_applications.items():
                old = previous_apps.get(key, {}).get(app)
                box = ipw.Checkbox(description=info["title"], value=bool(old and old.value), indent=False)
                box.observe(self._application_choice_changed, names="value")
                boxes[app] = box
            self.app_checkboxes[key] = boxes
            button = ipw.Button(description="Select all", disabled=not boxes)
            button.on_click(lambda _, computer=key: self._select_all_apps(computer))
            self.select_all_buttons[key] = button
            group = ipw.VBox([*boxes.values(), button], layout=ipw.Layout(margin="0 0 8px 24px"))
            self.app_groups[key] = group
            rows.append(group)
        self.computer_choices.children = tuple(rows)
        for widget in previous:
            for child in getattr(widget, "children", ()):
                child.close()
            widget.close()

    def selected_applications(self):
        return {
            key: sorted(app for app, box in self.app_checkboxes[key].items() if box.value)
            for key in self.computer_selection.value
        }

    def _select_all_apps(self, computer):
        for box in self.app_checkboxes[computer].values():
            box.value = True

    def _application_choice_changed(self, _):
        self.deactivate_computers.clear()
        self.deactivate_codes.clear()
        self.unmanaged_choices.children = ()
        self.refresh_code_choices()
        self.update_message.value = "App selection changed. Click Inspect updates to review it."

    def _computer_choice_changed(self, _):
        if not self._updating_computer_choices:
            self.computer_selection.value = tuple(key for key, widget in self.computer_checkboxes.items() if widget.value)

    def refresh_applications(self, rebuild=False):
        installed = discover_applications(self.catalog)
        if rebuild or self.installed_applications != installed:
            self.installed_applications = installed
            self._build_computer_choices(self.computer_selection.options)
            self.invalidate_plan()
        self.applications_summary.value = (
            "" if installed or not self.catalog else
            "<b>No supported scientific apps detected.</b> Install an app and inspect again."
        )

    def on_computers_change(self, _):
        self.refresh_connection_help()
        for key, group in self.app_groups.items():
            group.layout.display = "" if key in self.computer_selection.value and self.installed_applications else "none"
        self.refresh_code_choices()
        self._update_computer_fields()

    def refresh_code_choices(self):
        self.invalidate_plan()
        options = tuple(
            key
            for key, data in self.catalog.get("codes", {}).items()
            if data["computer"] in self.computer_selection.value
            and self.deployment.value in data.get("deployments", ["hosted", "personal"])
            and platform.machine() in data.get("architectures", [platform.machine()])
        )
        self.code_selection.options = options
        self.requirements_error = ""
        try:
            required = codes_for_computer_choices(self.catalog, self.selected_applications()) if self.catalog.get("applications") else set(options)
        except ValueError as error:
            self.requirements_error = str(error)
            required = set()
            self.update_message.value = "Cannot prepare app requirements: " + escape(str(error))
        self.code_selection.value = tuple(key for key in options if key in required)
        variables = self.catalog.get("variables", {})
        local_orca = requires_orca_archive(self.catalog, self.code_selection.value)
        show_access = local_orca and not (Path(variables.get("local_orca_root", "/")) / "orca").is_file()
        self.orca_access.layout.display = "" if show_access else "none"
        self.orca_download_button.layout.display = "" if variables.get("local_orca_archive_name") else "none"
        for field in (self.orca_provider, self.orca_account, self.orca_password):
            field.layout.display = "none" if site_source() or not variables.get("local_orca_archive_name") else ""
        if not show_access:
            self.orca_status.value = ""
            if self.orca_password.value:
                self.orca_password.clear()
        if show_access:
            if not variables.get("local_orca_archive_name"):
                self.orca_help.value = (
                    'This catalog uses licensed ORCA archives from <a href="/tree/work" target="_blank" rel="noopener">Files → Work</a>. '
                    "Select a catalog with native vendor downloads to let Setup acquire the program."
                )
            elif site_source():
                self.orca_help.value = "Setup will download ORCA from this site's authorized source when you apply."
            elif self.orca_provider.value == "faccts":
                self.orca_help.value = (
                    f"<b>ORCA for Linux {escape(platform.machine())}</b><br>"
                    f'Use the email and password you use for <a href="{FACCTS_DOWNLOADS}" target="_blank" rel="noopener">FACCTs Customer Downloads</a>. '
                    "Apply downloads and installs ORCA. To verify the download first, click Download ORCA archive."
                )
            else:
                self.orca_help.value = (
                    f"<b>ORCA for Linux {escape(platform.machine())}</b><br>"
                    f'<a href="{REGISTER}" target="_blank" rel="noopener">Register and accept the vendor licence</a> '
                    f'or use your existing <a href="{LOGIN}" target="_blank" rel="noopener">ORCA Forum account</a>. '
                    "Setup downloads the matching program on Apply and configures MPI and AiiDA. "
                    "You can also download the archive here first. Apply reuses the verified file."
                )

    def _update_computer_fields(self):
        self._updating_computer_choices = True
        try:
            for key, widget in self.computer_checkboxes.items():
                widget.value = key in self.computer_selection.value
        finally:
            self._updating_computer_choices = False
        if hasattr(self, "selectors"):
            self.selectors.layout.display = "" if self._remote_selected() else "none"
        for key, widget in self.runtime_settings.items():
            spec = self.catalog.get("runtime_settings", {}).get(key, {})
            widget.layout.display = "" if not spec.get("computers") or set(spec["computers"]) & set(self.computer_selection.value) else "none"
        self.account_selectors.children = tuple(
            widget
            for key, widget in self.account_widgets.items()
            if key in self.computer_selection.value and len(widget.options) > 1
        )

    def refresh_connection_help(self):
        guides = self.catalog.get("connection_guides", {})
        remote = [
            key
            for key in self.computer_selection.value
            if self.catalog["computers"][key]["setup"].get("transport", "core.ssh")
            != "core.local"
        ]
        previous = self.connection_help.children
        sections = []
        for key in remote:
            computer = self.catalog["computers"][key]
            section = ipw.HTML(connection_help_html(computer, guides))
            onboarding = connection_guide(computer, guides).get("onboarding", {})
            if (
                onboarding.get("type") == "tigu_ela_key"
                and onboarding.get("key_setting") in self.runtime_settings
            ):
                section = ipw.VBox(
                    [
                        section,
                        TiguKeyPreparation(
                            username=self.cscs_username,
                            empa_username=self.tigu_username,
                            certificate=lambda: self.catalog.get("variables", {}).get(
                                "ssh_public_key", ""
                            ),
                            prepared=self.use_tigu_ela_key,
                            host=onboarding["host"],
                            contact=onboarding["contact"],
                        ),
                    ]
                )
            sections.append(section)
        self.connection_help.children = tuple(sections)
        for index, key in enumerate(remote):
            guide = connection_guide(self.catalog["computers"][key], guides)
            self.connection_help.set_title(index, f"{key}: {guide['title']}")
        self.connection_help.selected_index = None
        self.connection_help.layout.display = "block" if remote else "none"
        for widget in previous:
            widget.close()

    def cscs_username(self):
        widget = self.config_widgets.get("cscsuser") if self.config_widgets else None
        return widget.value if widget else "select"

    def tigu_username(self):
        widget = self.runtime_settings.get("tigu_empa_username")
        return (widget.value if widget and widget.value else "{cscsuser}").replace(
            "{cscsuser}", self.cscs_username()
        )

    def use_tigu_ela_key(self, path):
        self.runtime_settings["tigu_ela_key"].value = path
        self.invalidate_plan()

    def on_orca_provider_change(self, _):
        self.invalidate_plan()
        self.orca_password.clear()
        self.orca_account.value = ""
        self.orca_account.description = "FACCTs email" if self.orca_provider.value == "faccts" else "ORCA Forum user"
        self.orca_status.value = ""
        self.on_computers_change(None)

    def _acquire_orca(self, variables):
        def show_progress(message):
            self.orca_status.value = escape(message)

        try:
            archive = download_archive(
                variables, self.orca_account.value.strip(), self.orca_password.value, progress=show_progress, provider=self.orca_provider.value
            )
        except (DownloadError, OSError) as error:
            reason = f"ORCA download failed: {error}"
            self.orca_status.value = "❌ " + escape(reason)
            return reason
        self.orca_status.value = f"✅ Verified {escape(archive.name)}. The archive is ready for installation."
        return None

    def download_orca_only(self, _):
        self.invalidate_plan()
        if not self.synchronize_for_inspection():
            return
        self.refresh_applications()
        self.on_computers_change(None)
        if not requires_orca_archive(self.catalog, self.code_selection.value):
            return
        self.orca_download_button.disabled = True
        try:
            variables = self.catalog["variables"]
            reason = self._acquire_orca({**variables, **archive_selection(variables, self.orca_provider.value)})
            self.update_message.value = self.orca_status.value if reason else (
                self.orca_status.value + " Click Inspect updates, then Apply updates to install and register ORCA."
            )
        finally:
            self.orca_password.clear()
            self.orca_download_button.disabled = False

    def config_arguments(self):
        settings = {
            key: widget.value for key, widget in self.runtime_settings.items()
            if key != "tigu_empa_username" or widget.value
        }
        if "local_memory_kib" in settings:
            if "mac-localhost" in self.computer_selection.value:
                try:
                    gib = Decimal(settings["local_memory_kib"])
                    if not gib.is_finite() or not Decimal(1) / 2**20 <= gib < 2**43:
                        raise ValueError
                    settings["local_memory_kib"] = str(int(gib * 2**20))
                except (ValueError, InvalidOperation):
                    raise ValueError("Enter a positive local memory size in GiB.") from None
            else:
                settings.pop("local_memory_kib")
        return {
            "file_path": self.configuration_file,
            "config_widgets": self.config_widgets,
            "branch": self.config_branch_widget.value,
            "deployment": self.deployment.value,
            "automatic_codes": True,
            "orca_provider": self.orca_provider.value,
            "selected_applications": self.selected_applications(),
            "orca_download_available": bool(site_source() or (self.orca_account.value.strip() and self.orca_password.value)),
            "install_local_runtimes": self.install_local_runtimes.value,
            "selected_computers": self.computer_selection.value,
            "computer_grants": {
                key: widget.value
                for key, widget in self.account_widgets.items()
                if key in self.computer_selection.value
            },
            "settings": settings,
        }

    def selected_grant(self):
        widget = self.config_widgets.get("grant") if self.config_widgets else None
        return widget.value if widget else None

    def selection_arguments(self):
        return {
            "update_computers": self.update_computer_definitions.value,
            "selected_computers": self.computer_selection.value,
            "selected_codes": self.code_selection.value,
            "deactivate_computers": tuple(
                key for key, widget in self.deactivate_computers.items() if widget.value
            ),
            "deactivate_codes": tuple(
                key for key, widget in self.deactivate_codes.items() if widget.value
            ),
        }

    def affected_computer_labels(self):
        labels = {
            self.config["computers"][key]["setup"]["label"]
            for key in self.computer_selection.value
        }
        labels.update(
            key for key, widget in self.deactivate_computers.items() if widget.value
        )
        labels.update(
            key.rsplit("@", 1)[-1]
            for key, widget in self.deactivate_codes.items()
            if widget.value
        )
        return labels

    def show_unmanaged_choices(self):
        unmanaged = self.updates_needed.get("unmanaged", {})
        rows = []
        for section, choices in (
            ("computers", self.deactivate_computers),
            ("codes", self.deactivate_codes),
        ):
            current = {}
            for label in unmanaged.get(section, []):
                widget = choices.get(label) or ipw.Checkbox(
                    value=False,
                    description=(f"Hide and rename {label} for replacement" if label in self.updates_needed.get('replacements', {}) else f"Hide {label}"),
                    indent=False,
                    layout=ipw.Layout(width="100%"),
                )
                if label not in choices:
                    widget.observe(self.invalidate_plan, names="value")
                widget.description = f"Hide and rename {label} for replacement" if label in self.updates_needed.get('replacements', {}) else f"Hide {label}"
                current[label] = widget
                rows.append(widget)
            choices.clear()
            choices.update(current)
        if rows:
            rows.insert(
                0,
                ipw.HTML(
                    "<b>Existing codes/computers outside this app configuration: keep or hide?</b><br>"
                    "Keep is the default. Check only those to hide, then inspect again. "
                    "Disabling a computer prevents new use of all codes on it. "
                    "Existing calculation data is retained."
                ),
            )
        self.unmanaged_choices.children = tuple(rows)

    def synchronize_for_inspection(self):
        """Fetch first, then reload selectors without widening the user's selection."""
        branch = self.config_branch_widget.value
        status, message = check_repository(branch=branch)
        if not status:
            self.update_message.value = message
            return False
        old_catalog = self.catalog
        old_widgets = self.config_widgets
        old_computers = set(self.computer_selection.value)
        old_codes = set(self.code_selection.value)
        old_values = {key: widget.value for key, widget in old_widgets.items()}
        old_accounts = {
            key: widget.value
            for key, widget in self.account_widgets.items()
            if key in old_computers
        }
        widgets = self.widgets_from_yaml(
            file_path=self.configuration_file, branch=branch
        )
        if widgets is None:
            return False
        self.config_widgets = widgets
        self.selectors.children = tuple(widgets.values())
        changed = old_catalog != self.catalog
        if changed:
            self.refresh_resource_choices(preserve=bool(old_catalog), previous_defaults=old_catalog.get("variables", {}))
        for widget in old_widgets.values():
            widget.close()
        options = list(
            dict.fromkeys([*available_config_branches(include_remote=True), branch])
        )
        self.config_branch_widget.unobserve(self.on_config_branch_change, names="value")
        self.config_branch_widget.options = options
        self.config_branch_widget.value = branch
        self.config_branch_widget.observe(self.on_config_branch_change, names="value")
        lost_choice = (
            not old_computers <= set(self.computer_selection.value)
            or not old_codes <= set(self.code_selection.value)
            or any(
                key not in widgets or widgets[key].value != value
                for key, value in old_values.items()
            )
            or any(
                key not in self.account_widgets
                or self.account_widgets[key].value != value
                for key, value in old_accounts.items()
            )
        )
        if changed and lost_choice:
            self.update_message.value = "Configuration refreshed. Some previous choices are no longer available; review your selections and inspect again."
            return False
        return True

    def check_for_all_updates(self, _):
        self._clear_progress()
        self.invalidate_plan()
        self.config = {}
        previous_apps = self.selected_applications()
        if not self.synchronize_for_inspection():
            return
        self.refresh_applications()
        self.on_computers_change(None)
        if self.requirements_error:
            return
        selected = self.selected_applications()
        if any(set(apps) - set(selected.get(key, ())) for key, apps in previous_apps.items()):
            self.update_message.value = "A selected app is no longer available. Review your choices and inspect again."
            return
        if self.catalog.get("applications") and any(not apps for apps in selected.values()):
            self.update_message.value = "Select at least one app for each chosen computer, then inspect again."
            return
        if any(
            widget.value == "select"
            for key, widget in self.account_widgets.items()
            if key in self.computer_selection.value
        ):
            self.update_message.value = (
                "Select an account for each chosen remote computer."
            )
            return
        try:
            arguments = self.config_arguments()
        except ValueError as error:
            self.update_message.value = escape(str(error))
            return
        status_ok, msg, self.config = get_config(**arguments)
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        if not status_ok:
            self.update_message.value = f"<b>{timestamp}</b>: {msg}"
            return
        if (
            requires_orca_archive(self.config, self.code_selection.value)
            and self.install_local_runtimes.value
            and self.config["variables"].get("local_orca_archive_name")
            and not self.config["variables"].get("local_orca_archive")
            and not (Path(self.config["variables"]["local_orca_root"]) / "orca").is_file()
            and bool(self.orca_account.value.strip()) != bool(self.orca_password.value)
        ):
            missing = "password" if self.orca_account.value.strip() else "username"
            provider = "FACCTs" if self.orca_provider.value == "faccts" else "ORCA Forum"
            message = f"Setup has not received the {provider} {missing}. Enter it and inspect again, or clear both fields to skip the ORCA download."
            self.orca_status.value = self.update_message.value = "⚠️ " + message
            return
        # A local-only deactivation plan needs no CSCS certificate.
        remote_selected = any(
            self.config["computers"][key]["setup"]["transport"] != "core.local"
            for key in self.computer_selection.value
        )
        if remote_selected and not key_is_valid(
            public_key_file=self.config.get("variables", {}).get("ssh_public_key", "")
        ):
            if self.connection_help.children:
                self.connection_help.selected_index = 0
            self.update_message.value = (
                "❌ Missing or expired CSCS SSH certificate. Install or open MFA CSCS, "
                "refresh or renew it, then inspect again. See the SSH connection help section."
            )
            return
        self.update_message.value = "Checking selected registrations and runtimes…"
        msg, self.updates_needed = check_for_updates(
            self.config, self.selected_grant(), **self.selection_arguments()
        )
        self.show_unmanaged_choices()
        if self.updates_needed.get("acquire_orca"):
            self.orca_status.value = "ORCA is included. Apply will obtain or verify the archive before installing the executable."
        elif "local_orca" in self.updates_needed.get("deferred", {}):
            self.orca_status.value = "⚠️ ORCA will be skipped. " + escape(self.updates_needed["deferred"]["local_orca"])
        self.update_message.value = msg
        # Check only affected resources, including long-lived or paused users.
        running, detail = unfinished_processes_for_computers(
            self.affected_computer_labels()
        )
        self.running_workchains.value = (
            f"<b>Selected resources have unfinished processes; finish or review them before applying:</b> {detail}"
            if running
            else ""
        )
        self.start_button.disabled = running or not has_pending_updates(self.updates_needed) or bool(self.updates_needed.get("blocked"))

    def _clear_progress(self):
        self.progress.children = ()
        self.subtitle.value = ""
        self.clear_output(None)

    def clear_output(self, _):
        self.output.outputs = ()
        self.error_log.selected_index = None
        self.error_log.layout.display = "none"

    def _run_step(self, title, operation, *args, visible=False, success=bool):
        row = ipw.HTML(f"{escape(title)} …") if visible else None
        if row is not None:
            self.progress.children += (row,)
        with SpooledTemporaryFile(mode="w+", max_size=256 * 1024, encoding="utf-8") as log:
            with redirect_stdout(log), redirect_stderr(log):
                try:
                    result = operation(*args)
                    ok = success(result)
                except Exception as error:
                    print(f"{type(error).__name__}: {error}")
                    self._show_step_error(title, log, row)
                    raise
            if not ok:
                self._show_step_error(title, log, row)
            elif row is not None:
                row.value = f"{escape(title)} … Done"
        return result

    def _show_step_error(self, title, log, row):
        if row is None:
            row = ipw.HTML()
            self.progress.children += (row,)
        row.value = f"❌ {escape(title)} … Failed"
        log.seek(0)
        diagnostic = log.read()
        lower = diagnostic.lower()
        if "no space left on device" in lower or "disk quota exceeded" in lower:
            row.value += ". Free space on the installation volume and retry."
        elif "libmamba write failed" in lower:
            row.value += ". Mamba could not write its package cache. Check free space and write access."
        self.output.append_stdout(f"{title}\n{diagnostic.rstrip()}\n")
        self.error_log.layout.display = ""

    def _install_task(self, task):
        computer = task["computer"]
        host = self.config["computers"][computer].get("display_name", computer)
        title = task_title(task)
        return self._run_step(f"Installing {title} on {host}", execute_setup_tasks,
                              [task], self.config, visible=True)

    def run_configuration(self, _):
        self.check = False
        self.start_button.disabled = True
        try:
            self._apply_configuration()
        except Exception as error:
            self.update_message.value = f"❌ Setup stopped. {escape(str(error))}. Inspect again before retrying."
        finally:
            self.orca_password.clear()
            self.check = True
            self.updates_needed = {}

    def _apply_configuration(self):
        self._clear_progress()
        if "_selected_applications" in self.config and self.selected_applications() != self.config["_selected_applications"]:
            self.update_message.value = "App choices changed. Inspect again before applying."
            return
        if self.config.get("_automatic_codes") and discover_applications(self.config) != self.config["_installed_applications"]:
            self.update_message.value = "Installed apps changed. Inspect again before applying."
            return
        if not inspected_revision_is_current(self.config):
            self.update_message.value = "The local configuration revision changed. Inspect again before applying."
            return
        # Reinspect immediately to reject stale resource choices and new running work.
        msg, fresh = check_for_updates(
            self.config, self.selected_grant(), **self.selection_arguments()
        )
        if fresh and not has_pending_updates(fresh):
            self.update_message.value = msg
            return
        running, _ = unfinished_processes_for_computers(self.affected_computer_labels())
        if (
            not fresh
            or "selection" not in fresh
            or running
            or fresh != self.updates_needed
            or fresh.get("blocked")
        ):
            self.update_message.value = "Configuration changed or work is unfinished. Inspect again before applying."
            return
        self.config = use_retained_codes(self.config, fresh.get("retained_codes", {}))
        chosen = fresh.get("selection", {})
        computers = chosen.get("computers", [])
        self.subtitle.value = "<h3>Check SSH and selected runtimes</h3>"
        if computers:
            remote_computers = [
                key
                for key in computers
                if self.config["computers"][key]["setup"]["transport"]
                != "core.local"
            ]
            ssh_settings = selected_ssh_config(self.config, remote_computers)
            if ssh_settings:
                self._run_step("Updating SSH settings", update_ssh_config, config_path, ssh_settings, success=lambda _: True)
            if not self._run_step("Checking computer access", set_ssh,
                self.config["computers"],
                computers,
                self.config.get("connection_guides", {}),
            ):
                self.update_message.value = "❌ SSH check failed. Open the error log and inspect again."
                return
        keys_to_check = set(chosen.get("codes", ()))
        if self.config.get("_automatic_codes"):
            pending = set(fresh.get("pull_images_for", ())) | set(fresh.get("install_skeaf", ()))
            pending.update(change["code_key"] for change in fresh.get("codes", {}).values() if "code_key" in change)
            for task in fresh.get("tasks", ()):
                pending.update(task.get("codes", ()))
            keys_to_check &= pending
        requirements = code_runtimes(self.config, keys_to_check)
        images = list(
            dict.fromkeys(
                (item["host"], item["image"], item["view"], None)
                for item in requirements
                if item["image"]
            )
        )
        if images and not self._run_step("Checking uenv mounts", manage_uenv_images, images):
            self.update_message.value = "❌ uenv mount check failed before installation. Open the error log and inspect again."
            return
        # A failed prerequisite can be deferred on an additive localhost install.
        # Changes to existing resources must still pass the entire reviewed plan.
        independent = bool(self.config.get("_automatic_codes") and computers) and all(
            self.config["computers"][key]["setup"]["transport"] == "core.local"
            for key in computers
        ) and not any(
            update.get("hide") or update.get("rename")
            for section in ("computers", "codes")
            for update in fresh.get(section, {}).values()
        )
        failed = {}
        if fresh.get("install_skeaf") and not self._run_step("Installing SKEAF plugins", install_skeaf_plugins, visible=True):
            failed.update(dict.fromkeys(fresh["install_skeaf"], "SKEAF plugin installation failed."))
        if fresh.get("acquire_orca"):
            self.subtitle.value = "<h3>Acquire the licensed ORCA runtime</h3>"
            reason = self._run_step("Obtaining the ORCA archive", self._acquire_orca, self.config["variables"], visible=True, success=lambda reason: reason is None)
            if reason:
                vendor = self.config["setup_tasks"]["local_orca_runtime"]["codes"]
                failed.update(dict.fromkeys(set(vendor) & set(chosen["codes"]), reason))
        if failed and not independent:
            self.update_message.value = "❌ " + escape(" ".join(dict.fromkeys(failed.values())))
            return
        self.subtitle.value = "<h3>Install and check selected runtimes</h3>"
        if independent:
            for task in fresh.get("tasks", []):
                keys = (set(task.get("codes") or chosen["codes"]) & set(chosen["codes"])) - failed.keys()
                if keys and not self._install_task(task):
                    failed.update(dict.fromkeys(keys, f"{task_title(task)} installation failed. See the error log."))
            for item in requirements:
                key = item["code_key"]
                if key not in failed and not self._run_step(f"Checking {key}", manage_uenv_images, [item]):
                    failed[key] = "Executable or runtime check failed. See the error log."
        else:
            if not all(self._install_task(task) for task in fresh.get("tasks", [])):
                self.update_message.value = "❌ Supporting-file installation failed. Inspect again after resolving it."
                return
            if not self._run_step("Checking selected runtimes", manage_uenv_images, requirements):
                self.update_message.value = "❌ Runtime check failed. AiiDA registrations have not been changed. Open the error log and inspect again."
                return
        if "setup_tasks" not in self.config and not self._run_step("Installing additional files", execute_custom_commands,
            self.config
        ):
            self.update_message.value = (
                "❌ Additional installation commands failed."
            )
            return
        running, detail = unfinished_processes_for_computers(
            self.affected_computer_labels()
        )
        if not inspected_revision_is_current(self.config) or running or (
            self.config.get("_automatic_codes") and discover_applications(self.config) != self.config["_installed_applications"]
        ):
            self.update_message.value = (
                "Installation finished, but the configuration changed or affected work started. "
                "Registrations have not changed; inspect again. " + escape(detail)
            )
            return
        self.subtitle.value = "<h3>Register selected computers and codes</h3>"
        if not self._run_step(
            "Registering computers", setup_computers, fresh.get("computers", {}), self.config["computers"]
        ):
            self.update_message.value = "❌ Computer setup failed. Inspect the current state before retrying."
            return
        updates = fresh.get("codes", {})
        if independent:
            for label, update in updates.items():
                key = update["code_key"]
                if key not in failed and not self._run_step(
                    f"Registering {label}", lambda changes: setup_codes(changes, self.config)[0], {label: update}
                ):
                    failed[key] = "AiiDA registration failed. See the error log."
        elif not self._run_step("Registering selected codes", lambda: setup_codes(updates, self.config)[0]):
            self.update_message.value = "❌ Code setup failed. Inspect the current state before retrying."
            return
        deferred = {**fresh.get("deferred", {}), **failed}
        if deferred:
            count = len(set(chosen["codes"]) - failed.keys())
            total = len(set(chosen["codes"]) | deferred.keys())
            message = f"⚠️ Verified {count} of {total} requested code registrations. Inspect again to retry."
            if "local_orca" in deferred:
                orca_message = "ORCA was not installed or registered by this run. " + escape(deferred["local_orca"])
                self.orca_status.value = "❌ " + orca_message
                message = f"<b>{orca_message}</b><br>{message}"
        else:
            message = "✅ Selected configuration applied and login-host runtime checks passed."
        for reason in dict.fromkeys(deferred.values()):
            keys = ", ".join(sorted(key for key in deferred if deferred[key] == reason))
            message += f"<br>⏸ {escape(reason)} Deferred: {escape(keys)}."
        self.update_message.value = message
        self.subtitle.value = ""


def get_start_widget(appbase, jupbase, notebase):
    return ConfigAiiDAlabApp()
