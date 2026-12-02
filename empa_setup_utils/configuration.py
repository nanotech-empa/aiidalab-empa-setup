"""Load a versioned configuration bundle without executing its contents."""

import platform
import re
from pathlib import Path

import yaml

from .localhost_resources import localhost_defaults


def resolve_variables(values):
    """Resolve named catalog dependencies; preserve unknown AiiDA/shell fields."""
    resolved = {}

    def resolve(key, visiting):
        if key in resolved:
            return resolved[key]
        if key in visiting:
            raise ValueError(f"Configuration variable cycle at {key}.")
        value = values[key]
        if isinstance(value, str):

            def replace(match):
                other = match.group(1)
                if other in values and isinstance(values[other], str):
                    return resolve(other, visiting | {key})
                return match.group(0)

            value = re.sub(r"\{([A-Za-z_][A-Za-z0-9_]*)\}", replace, value)
        resolved[key] = value
        return value

    for key in values:
        resolve(key, set())
    return resolved


def load_config_bundle(file_path):
    path = Path(file_path).resolve()
    data = yaml.safe_load(path.read_text())
    if not isinstance(data, dict):
        raise ValueError("The configuration must be a YAML mapping.")
    for relative in data.pop("includes", []):
        included = (path.parent / relative).resolve()
        if not included.is_relative_to(path.parent):
            raise ValueError(
                "Configuration includes must stay inside the configuration repository."
            )
        extra = yaml.safe_load(included.read_text())
        if not isinstance(extra, dict) or "includes" in extra:
            raise ValueError(
                "Included configuration must be a mapping without nested includes."
            )
        for section, values in extra.items():
            if not isinstance(values, dict) or not isinstance(
                data.setdefault(section, {}), dict
            ):
                raise ValueError(f"Included section {section} must be a mapping.")
            duplicate = data[section].keys() & values.keys()
            if duplicate:
                raise ValueError(
                    f"Duplicate configuration keys in {section}: {sorted(duplicate)}"
                )
            data[section].update(values)
    native = data.get("localhost_platforms", {}).get(platform.machine())
    if native:
        computer = native["computer"]
        if data["computers"][computer]["setup"]["transport"] != "core.local":
            raise ValueError("Localhost runtime recipes require a local computer.")
        supported = set(native["codes"])
        local = {
            key for key, code in data["codes"].items() if code["computer"] == computer
        }
        if not supported <= local:
            raise ValueError(
                "The native localhost plan refers to unknown or remote codes."
            )
        for key in local:
            data["codes"][key]["architectures"] = (
                [platform.machine()] if key in supported else []
            )
        data["variables"].update(native["variables"])
        for name, task in native.get("setup_tasks", {}).items():
            if (
                name in data["setup_tasks"]
                or task["computer"] != computer
                or not set(task["codes"]) <= supported
            ):
                raise ValueError(f"Invalid native localhost installation task: {name}")
            data["setup_tasks"][name] = task
    variables = data.get("variables", {})
    # Released catalogs used one rank and one GiB as universal fallbacks.
    # Keep explicit site defaults and allow the form or caller to override both.
    fallbacks = {"local_default_mpi": "1", "local_memory_kib": "1048576"}
    automatic = {key for key, value in fallbacks.items() if str(variables.get(key)) == value}
    if automatic:
        detected = localhost_defaults()
        variables.update({key: detected[key] for key in automatic if key in detected})
    return data
