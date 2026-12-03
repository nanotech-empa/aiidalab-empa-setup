"""Plain-data selection and installation-task planning (no profile or SSH access)."""

import platform
from copy import deepcopy

from .applications import requested_codes


def select_resources(config, grant, computers=None, codes=None):
    """Validate explicit keys; None selects all eligible resources, [] selects none."""
    eligible = {
        key
        for key, data in config.get("computers", {}).items()
        if (
            not data.get("grants")
            or config.get("_computer_grants", {}).get(key, grant)
            in data.get("grants", [])
        )
        and config.get("_deployment", "hosted")
        in data.get("deployments", ["hosted", "personal"])
        and (not config.get("_automatic_codes") or data.get("user_visible", True))
    }
    computers = eligible if computers is None else set(computers)
    if not computers <= eligible:
        raise ValueError("Select computers available for the chosen grant.")
    available_codes = {
        key
        for key, data in config.get("codes", {}).items()
        if data["computer"] in computers
    }
    if config.get("_automatic_codes"):
        automatic = requested_codes(config, computers)
        eligible_codes = {
            key for key in automatic
            if config.get("_deployment", "hosted") in config["codes"][key].get("deployments", ["hosted", "personal"])
        }
        unsupported = {
            key for key in eligible_codes
            if platform.machine() not in config["codes"][key].get("architectures", [platform.machine()])
        }
        if unsupported and platform.machine() not in config.get("localhost_platforms", {}):
            raise ValueError(
                f"The catalog has no matching native runtime plan for {platform.machine()}: "
                + ", ".join(sorted(unsupported)) + ". Select a compatible catalog or computer."
            )
        automatic = eligible_codes - unsupported
        if codes is not None and set(codes) != automatic:
            raise ValueError("Installed apps or their code requirements changed. Inspect again.")
        codes = automatic
    else:
        codes = available_codes if codes is None else set(codes)
    for key in codes:
        data = config.get("codes", {}).get(key, {})
        if platform.machine() not in data.get("architectures", [platform.machine()]):
            raise ValueError(
                f"Code {key} is not available for container architecture {platform.machine()}."
            )
    if not codes <= available_codes:
        raise ValueError("Each selected code must belong to a selected computer.")
    return computers, codes


def selected_ssh_config(config, computers):
    """Include only selected targets and their explicitly declared SSH dependencies."""
    hosts = set()
    for key in computers:
        data = config["computers"][key]
        hosts.add(data.get("ssh_host", data["setup"]["hostname"]))
        hosts.update(data.get("ssh_dependencies", []))
        proxy = data.get("config", {}).get("proxy_jump")
        if proxy:
            hosts.add(proxy)
    return {
        host: data
        for host, data in config.get("ssh_config", {}).items()
        if host in hosts
    }


def installation_tasks(config, computers, codes):
    """Resolve scoped tasks; reject ambiguous legacy commands for partial installs."""
    if "setup_tasks" not in config:
        commands = config.get("custom_commands", {})
        if commands and (
            computers != set(config.get("computers", {}))
            or codes != set(config.get("codes", {}))
        ):
            raise ValueError(
                "This configuration has unscoped installation commands. Select a "
                "configuration with scoped setup_tasks before applying a partial setup."
            )
        return []
    tasks = []
    for name, task in config["setup_tasks"].items():
        if config.get("_automatic_codes") and task.get("legacy_only"):
            continue
        if task.get("local_runtime_installer") and not config.get("_install_local_runtimes", True):
            continue
        computer = task["computer"]
        if computer not in config.get("computers", {}):
            raise ValueError(f"Installation task {name} refers to an unknown computer.")
        task_codes = set(task.get("codes", []))
        if config.get("_automatic_codes") and not task_codes:
            if not task.get("computer_preparation"):
                raise ValueError(f"Unscoped installation task {name}; update the application catalog.")
            if not any(config["codes"][key]["computer"] == computer for key in codes):
                continue
        if any(
            key not in config.get("codes", {})
            or config["codes"][key]["computer"] != computer
            for key in task_codes
        ):
            raise ValueError(f"Installation task {name} refers to invalid codes.")
        if computer in computers and (not task_codes or task_codes & codes):
            if "_selected_applications" in config and name in {"local_native_support", "tigu_modules_support"}:
                raise ValueError("This catalog installs an entire support bundle. Choose Recommended for this Setup and inspect again.")
            tasks.append({"name": name, **deepcopy(task)})
    return tasks
