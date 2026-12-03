"""Select existing support installations without installing a legacy bundle."""

import json
import shlex
from pathlib import Path

from aiida.orm import load_node


def retained_support_codes(config, selected, active_computers, registrations, runner):
    retained = {}
    for group in config.get("retained_support", {}).values():
        candidates = selected.intersection(group["codes"])
        if not candidates:
            continue
        computer = config["computers"][group["computer"]]["setup"]["label"]
        labels = {config["codes"][key]["label"] for key in candidates}
        paths = {
            label: str(getattr(load_node(pk), "filepath_executable", ""))
            for label, target, pk in registrations
            if target == computer and label in labels
        }
        if "receipt" in group:
            path = Path(group["receipt"])
            available = False
            if path.is_file() and not path.is_symlink():
                marker = json.loads(path.read_text())
                available = (
                    marker.get("status") == "INSTALLED_AND_CHECKED"
                    and marker.get("recipe_sha256") == group["recipe_sha256"]
                    and marker.get("prefix") == str(path.parent)
                )
        else:
            available = False
            if computer in active_computers:
                provider = next(iter(group["codes"].values()))["runtime_provider"]
                marker = Path(provider["root"]) / "receipts" / (provider["family"] + ".json")
                output, ok = runner([
                    "ssh", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes", provider["host"],
                    "if test -f " + shlex.quote(str(marker)) + "; then echo present; else echo absent; fi",
                ])
                if not ok:
                    raise ValueError("Could not inspect the existing support module on " + computer)
                status = output.splitlines()[:1]
                if status not in (["present"], ["absent"]):
                    raise ValueError("Unexpected response while inspecting the support module on " + computer)
                available = status == ["present"]
        for key in sorted(candidates):
            previous = group["codes"][key]
            current_path = paths.get(config["codes"][key]["label"])
            if current_path == previous["filepath_executable"] or (current_path is None and available):
                overrides = dict(previous)
                if "receipt" in group:
                    overrides["runtime_receipt"] = {
                        "path": group["receipt"], "recipe_sha256": group["recipe_sha256"], "extras": {},
                    }
                retained[key] = overrides
    return retained


def use_retained_codes(config, overrides):
    if not overrides:
        return config
    codes = dict(config["codes"])
    for key, fields in overrides.items():
        codes[key] = {**codes[key], **fields}
    return {**config, "codes": codes}
