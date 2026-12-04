"""Assess a fixed CDC tier against lag limits measured on a matching reference."""

import json
from math import ceil
from pathlib import Path

import catalog

LIMITS = Path(__file__).with_name("cases") / "cdc-pressure-limits.json"
MIN_RATE_RATIO = 0.98


def key(row, arm, name):
    return f"{row['case_id']}@{row['case_version']}/{name}/{arm['effective_load']['workload_sha256']}"


def conditions(row, arm, environment):
    return {"environment": environment, "connector_sha256": arm["connector_sha256"],
            "connectors": arm.get("connector_sha256_by_id", {}), "effective_input_rows": arm["effective_input_rows"],
            "definition_sha256": arm["definition_sha256"], "case_version": row["case_version"],
            "database_conditions": arm.get("database_conditions", {})}


def excursions(samples, threshold):
    starts = {}
    longest = 0
    for sample in samples:
        elapsed = sample["elapsed_ms"]
        for table, lag in sample["lag"].items():
            if lag > threshold:
                starts.setdefault(table, elapsed)
            if table in starts:
                longest = max(longest, elapsed - starts[table])
                if lag <= threshold:
                    del starts[table]
    return longest, bool(starts)


def assess(window, load, limit):
    samples = window.get("samples", [])
    rate, seconds = load["rate"], load["measurement_seconds"]
    result = {"offered_per_second": rate, "seconds": seconds}
    if not samples or window.get("rate") != rate or window.get("seconds") != seconds:
        return dict(result, status="incomplete-window")
    elapsed = [s["elapsed_ms"] for s in samples]
    committed = [s["business_committed"] for s in samples]
    if (committed != sorted(committed) or elapsed[0] > 5500 or elapsed[-1] < seconds * 1000 - 50 or elapsed != sorted(elapsed)
            or any(b - a > 10000 for a, b in zip(elapsed, elapsed[1:]))):
        return dict(result, status="incomplete-window")
    last = samples[-1]
    achieved = last["business_committed"] / seconds
    result["achieved_per_second"] = achieved
    if achieved < rate * MIN_RATE_RATIO:
        return dict(result, status="insufficient-source-load")
    scored = [s for s in samples if s["scored"]]
    if (len(scored) < 2 or any(not s["lag"] or min(s["lag"].values()) < 0 for s in scored)
            or set(last["lag"]) - set(last["confirmed"])):
        return dict(result, status="incomplete-frontier")
    result["peak_lag"] = max(max(s["lag"].values()) for s in scored)
    if limit is None:
        return dict(result, status="awaiting-reference")
    threshold, recovery = limit["lag_events_per_input"], limit["recovery_ms"]
    result.update(lag_limit=threshold, recovery_limit_ms=recovery, reference=limit["reference"])
    longest, outstanding = excursions(scored, threshold)
    status = "passed"
    if longest >= recovery:
        status = "regression"
    elif outstanding:
        status = "unresolved-at-end"
    return dict(result, status=status, longest_breach_ms=longest)


def checks(row, entry, limits, environment):
    cycles = entry["case"]["workload_spec"]["scenario"]["parameters"].get("same_jvm_cycles_per_repeat", 1)
    expected = [(1, "measurement")]
    for cycle in range(2, cycles + 1):
        expected.extend([(cycle, "restart"), (cycle, "measurement")])
    result = []
    for name, arm in row.get("paired_arms", {"single": row}).items():
        windows = arm.get("pressure_windows", [])
        if [w.get("phase") for w in windows] != [phase for _, phase in expected]:
            result.append({"arm": name, "status": "incomplete-window"})
            continue
        limit = limits.get(key(row, arm, name))
        if limit and limit["conditions"] != conditions(row, arm, environment):
            limit = None
        for (cycle, phase), window in zip(expected, windows):
            load = dict(entry, measurement_seconds=entry["warmup_seconds"]) if phase == "restart" else entry
            result.append({"arm": name, "cycle": cycle, "phase": phase, **assess(window, load, limit)})
    return result


def evaluate(row, entry, limits, environment):
    if (row.get("status") != "completed" or entry.get("scale") != "formal"
            or "fixed_pressure" not in entry["case"].get("workload_spec", {})):
        return
    assessments = checks(row, entry, limits, environment)
    row["pressure_checks"] = assessments
    failed = next((check for check in assessments if check["status"] == "regression"), None)
    incomplete = next((check for check in assessments
                       if check["status"] not in {"passed", "awaiting-reference"}), None)
    if failed or incomplete:
        row.update(status="failed" if failed else "measurement-incomplete", last_stage="cdc-pressure",
                   reason=(failed or incomplete)["status"])


def propose(report):
    """Produce reviewable limits only from complete, repeatable same-tier reference measurements."""
    groups = {}
    for row in report["results"]:
        for name, arm in row.get("paired_arms", {"single": row}).items():
            if not arm.get("pressure_windows"):
                continue
            qualified = [c for c in row.get("pressure_checks", []) if c["arm"] == name]
            if (len(qualified) != len(arm["pressure_windows"])
                    or any(c["status"] not in {"passed", "awaiting-reference"} for c in qualified)):
                raise ValueError(f"Incomplete fixed-pressure reference: {row['case_id']}/{name}")
            if row["status"] != "completed" or row["code_sha"] != report["identity"]["code_sha"]:
                raise ValueError(f"Failed or unbound reference: {row['case_id']}")
            identity = key(row, arm, name)
            cond = conditions(row, arm, report["environment"])
            group = groups.setdefault(identity, {"conditions": cond, "repeats": set(), "windows": []})
            if cond != group["conditions"] or row["repeat"] in group["repeats"]:
                raise ValueError(f"Mixed conditions or duplicate repeat: {identity}")
            group["repeats"].add(row["repeat"])
            for w in arm["pressure_windows"]:
                load = arm["effective_load"]
                if w.get("phase") == "restart":
                    load = dict(load, measurement_seconds=load["warmup_seconds"])
                if assess(w, load, None)["status"] != "awaiting-reference":
                    raise ValueError(f"Unqualified source or frontier: {identity}")
                group["windows"].append([s for s in w["samples"] if s["scored"]])
    limits = {}
    for identity, group in groups.items():
        if group["repeats"] != {1, 2, 3}:
            raise ValueError(f"Three complete repeats required for {identity}")
        windows = group["windows"]
        # Use the largest per-window p95, then allow the longest observed excursion plus one sample.
        threshold = max(sorted(max(s["lag"].values()) for s in w)[ceil(0.95 * len(w)) - 1] for w in windows)
        # Each reference repeat must have recovered by the end of continued input.
        if any(excursions(w, threshold)[1] for w in windows):
            raise ValueError(f"Outstanding reference breach at end of scored input: {identity}")
        gap = max(b["elapsed_ms"] - a["elapsed_ms"] for w in windows for a, b in zip(w, w[1:]))
        recovery = max(excursions(w, threshold)[0] for w in windows) + max(1, gap)
        limits[identity] = {"conditions": group["conditions"], "lag_events_per_input": threshold,
                            "recovery_ms": recovery, "reference": {"code_sha": report["identity"]["code_sha"],
                            "manifest_sha256": report["manifest_sha256"], "github_attempt": report.get("github_attempt")}}
    if not limits:
        raise ValueError("No fixed-pressure references in this report")
    return {"version": 1, "limits": limits}


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference_report", type=Path)
    args = parser.parse_args()
    print(json.dumps(propose(catalog.read_json(args.reference_report)), indent=2, sort_keys=True))
