#!/usr/bin/env python3
"""Load and select the catalog of deployed-product checks."""

import hashlib
import json
from pathlib import Path
import re

CATALOG_PATH = Path(__file__).with_name("catalog.json")
PROFILES = ("op", "cloud")
SHA = r"[0-9a-f]{40}"
DIGEST = r"[0-9a-f]{64}"
ENVIRONMENT = r"[a-z][a-z0-9-]{0,47}"


class ContractError(ValueError):
    pass


def require(condition, code):
    if not condition:
        raise ContractError(code)


def matches(pattern, value):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def read_json(path):
    def unique_object(items):
        result = dict(items)
        require(len(result) == len(items), "duplicate_json_key")
        return result

    try:
        return json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ContractError("invalid_input_file") from exc


def write_json(path, data):
    try:
        with Path(path).open("x", encoding="utf-8") as output:
            json.dump(data, output, indent=2, sort_keys=True, ensure_ascii=True)
            output.write("\n")
    except OSError as exc:
        raise ContractError("output_not_created") from exc


def fingerprint(value):
    canonical = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("ascii")).hexdigest()


def select(catalog, profiles, scenarios):
    catalog_by_id = {entry["id"]: entry for entry in catalog["scenarios"]}
    require(len(catalog_by_id) == len(catalog["scenarios"]), "duplicate_scenario_id")
    require(len(scenarios) == len(set(scenarios)), "duplicate_scenario_selector")
    require(set(scenarios) <= catalog_by_id.keys(), "unknown_scenario_selector")
    selected = []
    for scenario, entry in sorted(catalog_by_id.items()):
        if scenarios and scenario not in scenarios:
            continue
        require(matches(r"[a-z][a-z0-9-]*\.[a-z][a-z0-9-]*", scenario), "invalid_scenario_id")
        compatible = [profile for profile in profiles if profile in entry["profiles"]]
        if scenarios:
            require(bool(compatible), "scenario_profile_mismatch")
        for profile in compatible:
            selected.append({
                "instance_id": f"{scenario}/{profile}",
                "scenario": scenario,
                "profile": profile,
                "entry": entry["entry"],
                "fixture": entry["fixture"],
                "prerequisites": entry["prerequisites"],
                "isolation": entry["isolation"],
            })
    require(bool(selected), "empty_selection")
    return selected
