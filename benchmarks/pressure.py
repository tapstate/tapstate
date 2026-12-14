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
    """Track confirmed time above the limit separately from time to the first recovered sample."""
    starts = {}
    longest_above = 0
    longest_recovery = 0
    for sample in samples:
        elapsed = sample["elapsed_ms"]
        for table, lag in sample["lag"].items():
            if lag > threshold:
                start = starts.setdefault(table, elapsed)
                longest_above = max(longest_above, elapsed - start)
            elif table in starts:
                longest_recovery = max(longest_recovery, elapsed - starts.pop(table))
    return longest_above, longest_recovery, bool(starts)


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
    longest, recovered, outstanding = excursions(scored, threshold)
    status = "passed"
    if longest >= recovery:
        status = "regression"
    elif outstanding:
        status = "pending-observation"
    return dict(result, status=status, longest_breach_ms=longest,
                longest_recovery_ms=recovered or None, recovery_pending=outstanding)


def checks(row, entry, limits, environment):
    cycles = entry["case"]["workload_spec"]["scenario"]["parameters"].get("same_jvm_cycles_per_repeat", 1)
    expected = [(1, "measurement")]
    for cycle in range(2, cycles + 1):
        expected.extend([(cycle, "restart"), (cycle, "measurement")])
    result = []
    arms = row.get("paired_arms", {"single": row})
    for name, arm in arms.items():
        if name != "single" and arm.get("status") not in {None, "completed"}:
            result.append({"arm": name, "status": "incomplete-window", "reference_matched": False})
            continue
        windows = arm.get("pressure_windows", [])
        limit = None if "source_pacing_trace" in arm else limits.get(key(row, arm, name))
        if limit and limit["conditions"] != conditions(row, arm, environment):
            limit = None
        if [w.get("phase") for w in windows] != [phase for _, phase in expected]:
            result.append({"arm": name, "status": "incomplete-window", "reference_matched": limit is not None})
            continue
        for (cycle, phase), window in zip(expected, windows):
            load = dict(entry, measurement_seconds=entry["warmup_seconds"]) if phase == "restart" else entry
            result.append({"arm": name, "cycle": cycle, "phase": phase, "reference_matched": limit is not None,
                           **assess(window, load, limit)})
    return result


def is_formal(entry):
    return entry.get("scale") == "formal" and "fixed_pressure" in entry["case"].get("workload_spec", {})


def previously_assessed(row):
    return row.get("last_stage") == "cdc-pressure" and row.get("status") in {"failed", "measurement-incomplete"}


def restore_legacy_regression(row, entry):
    # Older batch summaries stored a pressure regression over a completed repeat.
    if (is_formal(entry) and row.get("last_stage") == "cdc-pressure"
            and row.get("status") == "failed" and row.get("reason") == "regression"):
        row["status"] = "completed"
        row.pop("reason")
        row.pop("last_stage")
        if "stage_before_cleanup" in row:
            row["last_stage"] = row["stage_before_cleanup"]


def has_completed_arm(row):
    arms = row.get("paired_arms")
    return isinstance(arms, dict) and any(isinstance(arm, dict) and arm.get("status") == "completed"
                                         for arm in arms.values())


def evaluate(row, entry, limits, environment):
    assess_execution = row.get("status") == "completed" or previously_assessed(row)
    if not is_formal(entry) or (not assess_execution and not has_completed_arm(row)):
        return
    assessments = checks(row, entry, limits, environment)
    row["pressure_checks"] = assessments
    incomplete = next((check for check in assessments
                       if check["status"] not in {"passed", "awaiting-reference", "pending-observation", "regression"}), None)
    if assess_execution and incomplete:
        row.update(status="measurement-incomplete", last_stage="cdc-pressure", reason=incomplete["status"])


def case_coverage(results, entries):
    rows = {}
    for row in results:
        rows.setdefault(row["case_id"], []).append(row)
    qualified = {"passed", "pending-observation", "regression"}
    coverage = {}
    for entry in entries:
        if not is_formal(entry):
            continue
        case = entry["case"]
        assessed = [row.get("pressure_checks", []) for row in rows[case["id"]]]
        arm_count = 2 if "paired-control" in case.get("tags", []) else 1
        checks = [check for repeat in assessed for check in repeat]
        matched = (len(assessed) == entry["repeats"]
                   and all(len({check["arm"] for check in repeat}) == arm_count for repeat in assessed)
                   and all(check["reference_matched"] for check in checks))
        statuses = {check["status"] for check in checks}
        complete = matched and statuses <= qualified
        if "regression" in statuses:
            status = "regression"
        elif not complete:
            status = "insufficient-evidence"
        elif "pending-observation" in statuses:
            status = "pending-observation"
        else:
            status = "passed"
        coverage[case["id"]] = {"reference_matched": matched, "complete": complete, "status": status,
                                "automatic_verdict": status in {"passed", "regression"}}
    return coverage


def reference_groups(report, *, followup=False):
    groups = {}
    for row in report["results"]:
        if followup and (row["status"] != "completed"
                         or any(check["status"] == "regression" for check in row.get("pressure_checks", []))):
            continue
        for name, arm in row.get("paired_arms", {"single": row}).items():
            if "source_pacing_trace" in arm:
                raise ValueError("A source pacing trace is diagnostic and cannot calibrate CDC pressure references")
            if not arm.get("pressure_windows"):
                continue
            qualified = [c for c in row.get("pressure_checks", []) if c["arm"] == name]
            if (len(qualified) != len(arm["pressure_windows"])
                    or any(c["status"] not in {"passed", "awaiting-reference", "pending-observation"} for c in qualified)):
                raise ValueError(f"Incomplete fixed-pressure reference: {row['case_id']}/{name}")
            if row["status"] != "completed" or row["code_sha"] != report["identity"]["code_sha"]:
                raise ValueError(f"Failed or unbound reference: {row['case_id']}")
            identity = key(row, arm, name)
            cond = conditions(row, arm, report["environment"])
            group = groups.setdefault(identity, {"conditions": cond, "repeats": set(), "windows": [],
                                                 "load": arm["effective_load"], "case": (row["case_id"], name)})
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
    if followup:
        return {k: g for k, g in groups.items() if g["repeats"] == {1, 2, 3}}
    for identity, group in groups.items():
        if group["repeats"] != {1, 2, 3}:
            raise ValueError(f"Three complete repeats required for {identity}")
    return groups


def provenance(report):
    return {"code_sha": report["identity"]["code_sha"], "manifest_sha256": report["manifest_sha256"],
            "github_attempt": report.get("github_attempt")}


def propose(report, followups=()):
    """Keep the formal tier's p95 and use matched extended observations to calibrate recovery."""
    groups = reference_groups(report)
    by_case = {g["case"]: g for g in groups.values()}
    for followup in followups:
        extended = reference_groups(followup, followup=True)
        if not extended:
            raise ValueError("No complete three-repeat follow-up profiles")
        for group in extended.values():
            base = by_case.get(group["case"])
            if base is None or base["conditions"] != group["conditions"]:
                raise ValueError(f"Unmatched follow-up conditions: {group['case']}")
            original, extra = base["load"], group["load"]
            timing_fields = {"measurement_seconds", "workload_version", "workload_sha256"}
            if (extra["measurement_seconds"] <= original["measurement_seconds"]
                    or {k: v for k, v in extra.items() if k not in timing_fields}
                    != {k: v for k, v in original.items() if k not in timing_fields}):
                raise ValueError(f"Follow-up must extend the same fixed tier: {group['case']}")
            base.setdefault("extended", []).extend(group["windows"])
            base.setdefault("followups", []).append(provenance(followup))

    limits = {}
    for identity, group in groups.items():
        windows = group["windows"]
        threshold = max(sorted(max(s["lag"].values()) for s in w)[ceil(0.95 * len(w)) - 1] for w in windows)
        observed = windows + group.get("extended", [])
        gap = max(b["elapsed_ms"] - a["elapsed_ms"] for w in observed for a, b in zip(w, w[1:]))
        spans = [excursions(w, threshold) for w in observed]
        # Only witnessed recoveries establish the allowance. A censored tail cannot increase it.
        recovery = max(recovered for _, recovered, _ in spans) + max(1, gap)
        if any(above >= recovery for above, _, _ in spans):
            raise ValueError(f"Sustained breach in reference: {identity}")
        reference = provenance(report)
        if group.get("followups"):
            reference["followups"] = group["followups"]
        limits[identity] = {"conditions": group["conditions"], "lag_events_per_input": threshold,
                            "recovery_ms": recovery, "reference": reference}
    if not limits:
        raise ValueError("No fixed-pressure references in this report")
    return {"version": 1, "limits": limits}


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference_report", type=Path)
    parser.add_argument("--followup", action="append", type=Path, default=[])
    args = parser.parse_args()
    print(json.dumps(propose(catalog.read_json(args.reference_report), map(catalog.read_json, args.followup)), indent=2, sort_keys=True))
