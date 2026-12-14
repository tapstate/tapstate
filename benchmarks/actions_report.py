"""Publish a same-attempt Actions report even when some batch evidence is absent."""

import argparse
from collections import Counter
from datetime import datetime, timezone
from html import escape
import json
import os
import re
from pathlib import Path
from statistics import fmean
import sys

import baseline
import catalog
import report
import runner
import verdict


CACHE_SETUP_STEPS = {"Restore the selected Maven cache", "Verify the selected Maven cache"}


def missing_batch_reason(folder, job):
    if (folder / "expired.txt").is_file():
        return "batch expired before measurement"
    failed_steps = job.get("failed_steps", [])
    if failed_steps and failed_steps[0] not in {"Build and measure the fixed batch", "Measure the fixed batch", "Upload batch evidence"}:
        return f"batch setup failed ({failed_steps[0]})"
    if "Upload batch evidence" in failed_steps:
        return "batch evidence upload failed"
    if job.get("conclusion") == "failure":
        return "batch failed before writing a summary"
    return "batch summary missing or unreadable"


def maven_seed_details(artifacts, attempt, manifest, job_results, jobs_by_name, artifact_index):
    """Read same-attempt evidence, independently of whether the cache was saved."""
    if not manifest or manifest["unallocated"] or "maven-seed" not in job_results:
        return None, None
    name = f"performance-maven-seed-{attempt['attempt']}"
    result = {"name": name, **artifact_index.get(name, {}), "outcome": job_results["maven-seed"]}
    receipt = object_or_empty(artifacts / name / "receipt.json")
    if (receipt.get("github_attempt") == attempt and receipt.get("manifest_sha256") == manifest["manifest_sha256"]
            and receipt.get("code_sha") == manifest["identity"]["code_sha"]):
        result["receipt"] = receipt
    else:
        receipt = {}
    if result["outcome"] != "success":
        steps = jobs_by_name.get("Prepare Maven dependencies", {}).get("failed_steps", [])
        reason = receipt.get("reason") or (steps[0] if steps else result["outcome"])
        return result, f"Maven preparation failed ({reason})"
    return result, None


def collect(inputs, artifacts, attempt, job_results, *, jobs=(), artifact_index=None):
    errors = []
    run = object_or_empty(inputs / "run.json")
    if run.get("github_attempt") != attempt:
        errors.append({"reason": "missing or mismatched run preparation evidence"})
        run = {}
    manifest_path = inputs / "manifest.json"
    manifest = object_or_empty(manifest_path) if run else {}
    if not manifest or manifest.get("github_attempt") != attempt:
        errors.append({"reason": "no manifest for this attempt"})
        manifest = None
    if manifest and manifest.get("unallocated"):
        errors.extend(manifest["unallocated"])
    measurements = []
    accepted_artifacts = {}
    batch_folders = {}
    batch_raw_paths = {}
    batch_evidence = {}
    blocked_cache_batches = set()
    jobs_by_name = {job["name"]: job for job in jobs}
    seed, seed_failure = maven_seed_details(artifacts, attempt, manifest, job_results, jobs_by_name,
                                            artifact_index or {})
    if seed_failure:
        errors.append({"reason": seed_failure})
    cache = (seed or {}).get("receipt", {})
    selected_cache = None
    if seed and not seed_failure:
        if cache.get("cache_key") and cache.get("sha256"):
            selected_cache = {"key": cache["cache_key"], "sha256": cache["sha256"]}
        else:
            errors.append({"reason": "Maven dependency cache receipt missing or mismatched"})
    if manifest and not manifest["unallocated"] and not seed_failure:
        for batch in manifest["batches"]:
            index = batch["index"]
            raw_name = f"performance-batch-{attempt['attempt']}-{index}"
            compact = artifacts / f"performance-report-batch-{attempt['attempt']}-{index}"
            folder = compact if compact.is_dir() else artifacts / raw_name
            artifact_name = raw_name if raw_name in (artifact_index or {}) else folder.name
            batch_folders[index] = folder
            batch_evidence[str(index)] = batch_details(folder, artifact_name, artifact_index or {})
            report_input = folder / "run" / "report-summary.json"
            payload = object_or_empty(report_input if report_input.is_file() else folder / "run" / "summary.json")
            if not payload:
                job = jobs_by_name.get(f"measure ({index})", {})
                failed_steps = job.get("failed_steps", [])
                if failed_steps and failed_steps[0] in CACHE_SETUP_STEPS:
                    blocked_cache_batches.add(index)
                reason = missing_batch_reason(folder, job)
                errors.append({"batch": index, "reason": reason})
                continue
            if selected_cache is not None and batch_evidence[str(index)].get("maven_cache") != selected_cache:
                errors.append({"batch": index, "reason": "batch Maven cache binding mismatch"})
                continue
            if (payload.get("batch") != index or payload.get("github_attempt") != attempt
                    or payload.get("manifest_sha256") != manifest["manifest_sha256"]
                    or payload.get("identity") != manifest["identity"]
                    or not isinstance(payload.get("results"), list)
                    or any(not isinstance(row, dict) for row in payload["results"])):
                errors.append({"batch": index, "reason": "batch summary binding mismatch"})
                continue
            measurements.append(payload)
            raw_paths = payload.get("raw_result_paths")
            batch_raw_paths[index] = raw_paths if isinstance(raw_paths, list) else []
            accepted_artifacts[str(index)] = artifact_name
    reference, baseline_status = read_baseline(inputs, run, manifest)
    if run.get("cdc_pacing_trace"):
        reference = None
        baseline_status = {**baseline_status, "status": "unavailable", "reason": "diagnostic-run"}
    if manifest and not manifest["unallocated"] and not seed_failure:
        batch_conditions = {
            int(index): {key: evidence[key] for key in ("cpu", "runner_image", "mongo_images", "cpu_count", "architecture", "memory_mib", "java") if key in evidence}
            for index, evidence in batch_evidence.items()
        }
        result = report.reconcile(manifest, measurements, reference, baseline_status=baseline_status,
                                  batch_conditions=batch_conditions)
        result["errors"].extend(errors)
    else:
        reasons = {item["id"]: item["reason"] for item in errors if "id" in item}
        unmeasured = [
            {"case_id": case["id"], "case_version": case["version"], "repeat": repeat, "status": "not-run",
             "last_stage": "maven-seed" if seed_failure else "prepare",
             "reason": seed_failure or reasons.get(case["id"], "allocation incomplete"),
             "comparisons": {"status": "result-unavailable"}}
            for case in (manifest or {}).get("selected_cases", [])
            for repeat in range(1, case["repeats"] + 1)
        ]
        result = {"identity": manifest["identity"] if manifest else {},
                  "manifest_sha256": manifest.get("manifest_sha256") if manifest else None,
                  "environment": manifest["environment"] if manifest else None,
                  "baseline": baseline_status, "baseline_id": baseline_status.get("id"),
                  "errors": errors, "results": unmeasured, "statistics": {},
                  "case_verdicts": verdict.case_verdicts(unmeasured, None)}
    result["github_attempt"] = attempt
    result["workflow"] = run
    if paused := run.get("paused_cases"):
        result["paused_cases"] = paused
    result["job_results"] = job_results
    result["artifact_names"] = accepted_artifacts
    result["batch_evidence"] = batch_evidence
    if seed:
        result["maven_seed"] = seed
    result["report_artifact_name"] = f"performance-report-{attempt['attempt']}"
    result["generated_at"] = datetime.now(timezone.utc).isoformat()
    result["selected_ids"] = manifest["selected_ids"] if manifest else []
    result["case_context"] = case_context(manifest) if manifest else {}
    result["case_verdicts"] = result.get("case_verdicts", {})
    missing_reasons = {error["batch"]: error["reason"] for error in errors if "batch" in error}
    for row in result["results"]:
        batch = result["case_context"].get(row["case_id"], {}).get("batch")
        if row["status"] == "missing" and batch in blocked_cache_batches:
            row.update(status="not-run", last_stage="maven-cache", reason=missing_reasons[batch],
                       comparisons={"status": "result-unavailable"})
        elif row["status"] == "missing":
            row.update(last_stage="batch" if batch in missing_reasons else "reconcile",
                       reason=missing_reasons.get(batch, "Expected repeat absent from batch summary"))
        artifact = batch_evidence.get(str(batch))
        if artifact and str(batch) in accepted_artifacts and row.get("run_id"):
            raw_path = f"run/{row['case_id']}/{row['repeat']}/result.json"
            folder = batch_folders[batch]
            points_to_raw = artifact["name"] != folder.name
            if (folder / raw_path).is_file() or (points_to_raw and raw_path in batch_raw_paths[batch]):
                path = raw_path
            elif not points_to_raw and (folder / "run" / "report-summary.json").is_file():
                path = "run/report-summary.json"
            else:
                path = "run/summary.json"
            row["evidence"] = {"artifact": artifact["name"], "artifact_id": artifact.get("id"),
                               "result_path": path}
        report.summarize_document_evidence(row)
    if blocked_cache_batches:
        result["case_verdicts"] = verdict.case_verdicts(result["results"], reference)
    result["repeat_counts"] = dict(Counter(row["status"] for row in result["results"]))
    cases = result["case_verdicts"].values()
    result["case_counts"] = dict(Counter(row["execution"] for row in cases))
    result["comparison_counts"] = dict(Counter(row["comparison"] for row in cases))
    result["comparison_coverage"] = dict(Counter(comparison_coverage(case) for case in cases))
    return result


def read_baseline(inputs, run, manifest):
    receipt = object_or_empty(inputs / "baseline-receipt.json") if run else {}
    pinned_digest = run.get("baseline_receipt_sha256")
    if pinned_digest and (not receipt or catalog.digest(receipt) != pinned_digest):
        return None, {"status": "unavailable", "reason": "baseline-receipt-binding-mismatch"}
    if receipt.get("status") == "available":
        environment = manifest["environment"] if manifest else receipt.get("environment")
        return baseline.load_pinned(inputs / "baseline.json", receipt, environment)
    if receipt.get("status") == "unavailable" and isinstance(receipt.get("reason"), str):
        return None, receipt
    if run:
        reason = "invalid-baseline-receipt" if receipt else "baseline-receipt-missing"
        return None, {"status": "unavailable", "reason": reason}
    return baseline.load(None)


def primary_comparison_gaps(result, *, include_legacy=False):
    gaps = {}
    formal_ids = {row["case_id"] for row in result.get("results", []) if row.get("scale") == "formal"}
    primary = {**result.get("snapshot_coverage", {}), **result.get("cdc_coverage", {})}
    for case_id, case in result.get("case_verdicts", {}).items():
        if case_id in primary:
            evidence = primary[case_id]
            if not evidence["complete"]:
                gaps[case_id] = evidence.get("reasons") or [
                    "insufficient-window-evidence" if evidence.get("reference_matched") else "reference-unavailable"
                ]
        elif (include_legacy and case_id in formal_ids and case.get("comparison") == "unavailable"
              and case.get("comparison_reasons")):
            reasons = [reason for reason in case["comparison_reasons"]
                       if reason not in {"insufficient-rule-or-repeat-evidence", "comparison-rules-unavailable"}]
            if reasons:
                gaps[case_id] = reasons
    return gaps


def completed_primary_comparisons(result):
    snapshots = result.get("snapshot_coverage", {})
    cdc = result.get("cdc_coverage", {})
    return sum(fact["complete"] for fact in (*snapshots.values(), *cdc.values()))


def automatic_verdict_count(result):
    primary = {**result.get("snapshot_coverage", {}), **result.get("cdc_coverage", {})}
    return sum(fact["automatic_verdict"] for fact in primary.values()) + sum(
        case["comparison"] in {"normal", "suspected-regression"}
        for case_id, case in result.get("case_verdicts", {}).items() if case_id not in primary
    )


def comparison_coverage(case):
    if case["comparison"] != "unavailable":
        return "comparable"
    if verdict.INCOMPARABLE.intersection(case["comparison_reasons"]):
        return "incomparable"
    return "unavailable"


def batch_details(folder, name, index):
    details = {"name": name, **index.get(name, {})}
    cache = object_or_empty(folder / "maven-cache.json")
    if cache:
        details["maven_cache"] = cache
    try:
        environment = (folder / "environment.txt").read_text(encoding="utf-8")
    except (OSError, ValueError):
        environment = ""
    patterns = {
        "runner_image": r"^Image (.+)$",
        "cpu": r"^Model name:\s*(.+)$",
        "architecture": r"^Architecture:\s*(.+)$",
        "cpu_count": r"^CPU\(s\):\s+(\d+)",
        "memory_mib": r"^Mem:\s+(\d+)",
        "available_disk": r"^Filesystem[^\n]*\n\S+\s+\S+\s+\S+\s+(\S+)",
        "java": r"^(openjdk version .+)$",
    }
    for key, pattern in patterns.items():
        match = re.search(pattern, environment, re.MULTILINE)
        details[key] = match.group(1).strip() if match else None
    try:
        details["mongo_images"] = catalog.read_json(folder / "mongo-image.json")
    except (OSError, ValueError):
        details["mongo_images"] = None
    return details


def artifact_details(path, run_id):
    artifacts = object_or_empty(path).get("artifacts", []) if path else []
    return {
        item["name"]: {"id": item["id"], "digest": item.get("digest")}
        for item in artifacts
        if item.get("workflow_run", {}).get("id") == run_id and type(item.get("id")) is int
        and isinstance(item.get("name"), str) and item.get("expired") is False
    }


def case_context(manifest):
    context = {case["id"]: case for case in manifest.get("selected_cases", [])}
    for batch in manifest["batches"]:
        for entry in batch["entries"]:
            case = entry["case"]
            case_id = case["id"]
            scope = [suite for suite in ("basic", "operators", "memory")
                     if runner.select([case], [], [], suite, allow_empty=True)]
            context[case_id] = {
                "id": case_id, "version": case["case_version"], "scenario": case.get("description"),
                "mode": case.get("mode"), "profile": case.get("profile"), "phase": case.get("phase"),
                "fields": case.get("workload_spec", {}).get("profile", {}).get("fields"),
                "definition_sha256": case.get("definition_sha256"),
                "suites": scope, "batch": batch["index"], "repeats": entry["repeats"],
                "effective_load": {key: value for key, value in entry.items() if key not in ("case", "repeats")},
            }
    return context


def object_or_empty(path):
    try:
        document = catalog.read_json(path)
        return document if isinstance(document, dict) else {}
    except (OSError, ValueError):
        return {}


def sync_rates(results):
    rates = {}
    for row in results:
        if row.get("status") != "completed":
            continue
        for name, arm in report.arms_for(row).items():
            probe = report.COMPLETION_PROBES.get(arm.get("mode"))
            if arm.get("status") != "completed" or not probe:
                continue
            completion = arm.get(probe[0], {})
            duration = completion.get("completion_ms")
            units = completion.get("confirmed_target_writes")
            suffix = ""
            if units is None and probe[0] == "snapshot_completion":
                units = completion.get("confirmed_target_roots")
                suffix = " roots/s"
            if (completion.get("status") == "eligible" and type(duration) is int and duration > 0
                    and type(units) is int and units >= 0):
                rates.setdefault(row["case_id"], {}).setdefault((name, suffix), []).append(units * 1000 / duration)
    return rates


def sync_rate_label(rates, repeats):
    labels = []
    for (name, suffix), values in sorted(rates.items()):
        label = f"{fmean(values):,.1f}{suffix}"
        if name != "single":
            label = f"{name} {label}"
        if isinstance(repeats, int) and len(values) != repeats:
            label += f" ({len(values)}/{repeats})"
        labels.append(label)
    return " · ".join(labels) or None


def summary(result, repository):
    attempt = result["github_attempt"]
    run_id = attempt["run_id"]
    run_url = f"https://github.com/{repository}/actions/runs/{run_id}/attempts/{attempt['attempt']}"
    receipt = result["baseline"]
    timeline = result["workflow"].get("timing", {})
    nightly = timeline.get("nightly")
    counts = result["case_counts"]
    coverage = result["comparison_coverage"]
    eligible = automatic_verdict_count(result)
    planned = len(result["selected_ids"])
    snapshots = result.get("snapshot_coverage", {})
    cdc = result.get("cdc_coverage", {})
    cdc_counts = Counter(fact["status"] for fact in cdc.values())
    failed = counts.get("failed", 0)
    suspected = result["comparison_counts"].get("suspected-regression", 0)
    missing = len({row["case_id"] for row in result["results"] if row["status"] == "missing"})
    elapsed = "Elapsed time unavailable"
    if timeline.get("started_at"):
        started = datetime.fromisoformat(timeline["started_at"])
        seconds = max(0, round((datetime.fromisoformat(result["generated_at"]) - started).total_seconds()))
        hours, minutes = divmod(seconds // 60, 60)
        elapsed = f"{hours}h {minutes:02d}m" if hours else f"{minutes}m" if minutes else f"{seconds}s"
    scope = result["workflow"].get("scope")
    scope = "Scheduled full suite" if nightly else {
        "all": "Full suite", "ids": "Selected cases", "group": "Case group", "filter": "Filtered cases",
    }.get(scope, scope)
    lines = [
        "# Synchronization performance report",
        "",
        f"{cell(timeline.get('business_date'))} · {cell(scope)} · "
        f"{cell(result['environment'])} · {elapsed}",
        "",
        f"Candidate `{result['identity'].get('code_sha', 'unavailable')}` · "
        f"Baseline {cell(receipt.get('id'))} · Run [`{run_id}/{attempt['attempt']}`]({run_url})",
        "",
        "## Run overview",
        "",
        "| | Cases |",
        "|---|---|",
        f"| Coverage | **{planned} planned** · {sum(counts.values()) - missing} accounted for · "
        f"{counts.get('timed-out', 0)} timed out · {counts.get('skipped', 0)} skipped · "
        f"{counts.get('not-run', 0)} not run · {missing} with missing repeat evidence |",
        f"| Execution | {counts.get('completed', 0)} completed · **{failed} failed** |",
        *([f"| Primary comparisons complete | {completed_primary_comparisons(result)}/{planned} |"]
          if snapshots or cdc else []),
        f"| Individual metric comparisons | {coverage.get('comparable', 0)} comparable · {coverage.get('incomparable', 0)} incomparable · "
        f"{coverage.get('unavailable', 0)} unavailable"
        + (f" · **{suspected} suspected regressions**" if eligible or suspected else "") + " |",
        f"| Automatic primary regression assessment | {eligible}/{planned}"
        + ("" if eligible else " · **Regression assessment unavailable**") + " |",
        *([f"| Snapshot primary comparisons | {sum(fact['complete'] for fact in snapshots.values())}/{len(snapshots)} |"]
          if snapshots else []),
        *([f"| CDC pressure | {sum(fact['reference_matched'] for fact in cdc.values())}/{len(cdc)} reference matches · "
           f"{sum(fact['complete'] for fact in cdc.values())}/{len(cdc)} complete comparisons · "
           f"{cdc_counts['passed']} passed · {cdc_counts['regression']} regressions · "
           f"{cdc_counts['pending-observation']} pending · {cdc_counts['insufficient-evidence']} insufficient |"] if cdc else []),
        "",
        f"[Execution failures ({failed})](#case-execution-failures) · "
        f"[Suspected regressions ({suspected})](#suspected-performance-regressions)",
        "",
        f"[Full report and raw artifacts]({run_url}#artifacts)"
        + (f" · [Source Nightly run]({nightly['url']})" if nightly else ""),
        "",
        "<details><summary>Machine-readable report · report.json</summary>",
        "",
        "```sh",
        f"gh run download {run_id} --repo {repository} --name {result['report_artifact_name']}",
        "```",
        "",
        "</details>",
        "",
        "<details><summary>Run timing and build evidence</summary>",
        "",
        f"- Manifest digest {cell(result.get('manifest_sha256'))}",
    ]
    for pause in result.get("paused_cases", []):
        lines.append(f"- Scheduled pause `{pause['id']}@{pause['version']}` · "
                     f"[Issue]({pause['issue']}) · {cell(pause['reason'])}")
    for key, label in (("version", "Baseline version"), ("sha256", "Baseline SHA-256"),
                       ("baseline_commit", "Baseline commit"), ("release_record_commit", "Release record commit"),
                       ("code_sha", "Baseline candidate"), ("environment", "Baseline environment")):
        if receipt.get(key) is not None:
            lines.append(f"- {label} {cell(receipt[key])}")
    if receipt["status"] != "available":
        lines.append(f"- Comparison unavailable ({cell(receipt.get('reason'))})")
    if nightly:
        lines.append(f"- Upstream [Nightly Test #{nightly['run_id']}]({nightly['url']}) completed at {nightly['completed_at']}")
    if timeline:
        lines.append(f"- Initial queue {timeline['queue_seconds']:.0f}s")
    for job in result.get("jobs", []):
        if job["elapsed_seconds"] is not None:
            lines.append(f"- {escape(job['name'])} elapsed {job['elapsed_seconds']:.0f}s ({job['conclusion']})")
    if seed := result.get("maven_seed"):
        lines.append(f"- Maven preparation {cell(seed['outcome'])} · {artifact_link(seed, repository, run_id)}")
        if seed_receipt := seed.get("receipt"):
            lines.append(f"- Maven seed source {cell(seed_receipt.get('source'))}, Central downloads "
                         f"{cell(seed_receipt.get('central_download_requests'))}, attempts with HTTP 429 "
                         f"{cell(seed_receipt.get('central_429_attempts'))}")
            if seed_receipt.get("cache_key"):
                lines.append(f"- Maven cache key {cell(seed_receipt['cache_key'])}")
    if result["repeat_counts"]:
        lines.append("- Repeat outcomes " + ", ".join(
            f"{status} {count}" for status, count in sorted(result["repeat_counts"].items())))
    lines.extend(["", "</details>"])
    if result["batch_evidence"]:
        lines.extend(["", "<details><summary>Batch environments and raw evidence</summary>", "",
                      "| Batch | Evidence | Image | CPU | vCPUs | RAM MiB | Disk available | Java | MongoDB image |",
                      "|---|---|---|---|---:|---:|---|---|---|"])
        for batch, detail in result["batch_evidence"].items():
            lines.append(table(batch, artifact_link(detail, repository, run_id), detail["runner_image"],
                               detail["cpu"], detail["cpu_count"], detail["memory_mib"], detail["available_disk"], detail["java"],
                               detail["mongo_images"]))
        lines.extend(["", "</details>"])
    lines.extend(workflow_anomalies(result, repository, run_id))
    rates = sync_rates(result["results"])
    lines.extend(["", "<details><summary>Coverage by case</summary>", "",
                  "For each eligible snapshot or backlog repeat, divide confirmed target writes by measured "
                  "completion time in seconds. The table averages those rates per arm in writes/s. "
                  "Snapshot evidence that confirms root documents reports roots/s. "
                  "Backlog completion includes writes for the initial backlog and incoming changes covered "
                  "by the completion interval.", "",
                  "| Case | Profile | Repeats | Execution | Metric verdict | Evidence qualification | "
                  "Configured OP heap (MiB) | Covered measurements | Avg confirmed target rate |",
                  "|---|---|---:|---|---|---|---:|---|---:|"])
    for case_id in result["selected_ids"]:
        context = result["case_context"].get(case_id, {})
        case = result["case_verdicts"].get(case_id, {})
        measurements = {
            f"{arm} {metric}": sum(group["count"] for group in cohorts)
            for arm, metrics in result["statistics"].get(case_id, {}).items()
            for metric, cohorts in metrics.items()
        }
        lines.append(table(f"{case_id}@{context.get('version', '-')}", context.get("profile"), context.get("repeats"),
                           case.get("execution"), case.get("comparison"), case.get("comparison_reasons") or "-",
                           context.get("effective_load", {}).get("op_heap_limit_mib"),
                           measurements or None, sync_rate_label(rates.get(case_id, {}), context.get("repeats"))))
    lines.extend(["", "</details>"])
    pressure_rows = [(row, check) for row in result["results"] for check in row.get("pressure_checks", [])]
    if pressure_rows:
        lines.extend(["", "<details><summary>Fixed CDC pressure</summary>", "",
                      "The offered rate is the configured source change rate. The actual rate divides "
                      "committed source business changes by the listed CDC window in seconds. "
                      "Recovery measures time from a sampled breach to the first sample back within the lag reference. "
                      "An open breach remains an incomplete recovery observation at the end of the window.", "",
                      "| Case | Repeat | Arm / cycle | Offered source changes/s | "
                      "Actual committed source changes/s | CDC window (s) | Peak lag | "
                      "Longest observed recovery (ms) | Recovery reference (ms) | "
                      "Longest sustained breach (ms) | Breach open at window end | Performance verdict |",
                      "|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---|---|"])
        for row, check in pressure_rows:
            actual = check.get("achieved_per_second")
            pending = check.get("recovery_pending")
            lines.append(table(row["case_id"], row["repeat"], f"{check['arm']} / {check.get('cycle', '-')} {check.get('phase', '')}",
                               check.get("offered_per_second", "-"), round(actual, 2) if actual is not None else None,
                               check.get("seconds", "-"), check.get("peak_lag", "-"),
                               check.get("longest_recovery_ms"), check.get("recovery_limit_ms"),
                               check.get("longest_breach_ms"), {True: "yes", False: "no"}.get(pending), check["status"]))
        lines.extend(["", "</details>"])
    lines.extend(execution_failures(result, repository, run_id))
    lines.extend(other_execution_outcomes(result, repository, run_id))
    lines.extend(regressions(result, repository, run_id))
    affected = {case_id for case_id, case in result["case_verdicts"].items()
                if case["execution"] == "failed" or case["comparison"] == "suspected-regression"}
    if affected:
        lines.extend(["", "<details><summary>Measurement conditions for affected cases</summary>"])
        for row in result["results"]:
            if row["case_id"] in affected:
                lines.extend(["", f'<a name="{conditions_anchor(row["case_id"], row["repeat"])}"></a>'])
                lines.extend(repeat_details(result, row))
        lines.extend(["", "</details>"])
    lines.append("")
    return "\n".join(lines)


def cell(value):
    if value is None:
        return "unavailable"
    if isinstance(value, (dict, list)):
        value = json.dumps(value, sort_keys=True, ensure_ascii=True)
    return escape(" ".join(str(value).split())).replace("|", "&#124;").replace("`", "&#96;")


def table(*values):
    return "| " + " | ".join(map(cell, values)) + " |"


def artifact_link(artifact, repository, run_id):
    if artifact.get("id"):
        return f"[{artifact['name']}](https://github.com/{repository}/actions/runs/{run_id}/artifacts/{artifact['id']})"
    return artifact["name"]


def case_label(context):
    return f"{context['id']}@{context['version']}"


def evidence_location(result, row, repository, run_id):
    if row.get("last_stage") == "maven-seed" and result.get("maven_seed"):
        return artifact_link(result["maven_seed"], repository, run_id)
    context = result["case_context"][row["case_id"]]
    artifact = result["batch_evidence"].get(str(context.get("batch")))
    if not artifact:
        return None
    return artifact_link(artifact, repository, run_id)


def conditions_anchor(case_id, repeat):
    return f"conditions-{case_id.replace('.', '-')}-{repeat}"


def workflow_anomalies(result, repository, run_id):
    lines = ["", "## Workflow anomalies", ""]
    if not result["errors"]:
        return lines + ["No workflow anomalies recorded."]
    contexts = result["case_context"]
    batch_by_run = {row["run_id"]: contexts[row["case_id"]].get("batch")
                    for row in result["results"] if row.get("run_id")}
    groups = {}
    for item in result["errors"]:
        reason = item.get("reason", "Unknown outcome")
        batch = item.get("batch", batch_by_run.get(item.get("run_id")))
        group = groups.setdefault(reason, {"batches": set(), "cases": set(), "count": 0})
        group["count"] += 1
        if batch is not None:
            group["batches"].add(batch)
        if case_id := item.get("id", item.get("case_id")):
            group["cases"].add(case_id)
    lines.extend(["| Issue | Occurrences | Affected scope |", "|---|---:|---|"])
    for reason, group in groups.items():
        batches = sorted(group["batches"])
        cases = group["cases"] | {case_id for case_id, context in contexts.items()
                                 if context.get("batch") in group["batches"]}
        scope = "" if not batches else "Batches " + ", ".join(map(str, batches))
        if cases:
            scope += (" · " if scope else "") + f"{len(cases)} cases"
        lines.append(table(reason, group["count"], scope or "Workflow"))
    lines.extend(["", "<details><summary>Workflow anomaly evidence</summary>", ""])
    for item in result["errors"]:
        batch = item.get("batch", batch_by_run.get(item.get("run_id")))
        artifact = result["batch_evidence"].get(str(batch))
        scope = artifact_link(artifact, repository, run_id) if artifact else item.get("id")
        lines.append(f"- {cell(item.get('reason'))}" + (f" · {scope}" if scope else ""))
    return lines + ["", "</details>"]


def failure_summary(reason):
    lines = str(reason).strip().splitlines()
    first = lines[0] if lines else "unavailable"
    return first[:240] + "..." if len(first) > 240 else first


def execution_failure_groups(result):
    groups = {}
    for row in result["results"]:
        if row["status"] not in verdict.FAILED_STATUSES:
            continue
        failures = [(item["arm"], {"last_stage": "memory", "reason": item["reason"], "status": "failed"})
                    for item in row.get("memory_failures", [])]
        if not failures:
            failures = [(name, arm) for name, arm in report.arms_for(row).items()
                        if arm["status"] in verdict.FAILED_STATUSES | {"timed-out"}]
        for name, arm in failures or [("repeat", row)]:
            groups.setdefault((arm.get("last_stage") or "unavailable",
                               failure_summary(arm.get("reason") or arm["status"])), []).append((row, name, arm["status"]))
    return sorted(groups.items())


def execution_failures(result, repository, run_id):
    lines = ["", "## Case execution failures", ""]
    groups = execution_failure_groups(result)
    if not groups:
        return lines + ["No execution failures recorded."]
    lines.extend(["| Stage and reason | Cases |", "|---|---:|"])
    for (stage, reason), observations in groups:
        count = len({row["case_id"] for row, _, _ in observations})
        lines.append(table(f"{stage} · {reason}", count))
    for (stage, reason), observations in groups:
        count = len({row["case_id"] for row, _, _ in observations})
        lines.extend(["", f"<details><summary>{cell(stage)} · {cell(reason)} — {count} cases</summary>", "",
                      "| Case | Repeat | Arm | Status | Stage | Reason | Conditions | Evidence |",
                      "|---|---:|---|---|---|---|---|---|"])
        for row, name, status in observations:
            context = result["case_context"][row["case_id"]]
            lines.append(table(case_label(context), row["repeat"], name, status, stage, reason,
                               f"[Conditions](#{conditions_anchor(row['case_id'], row['repeat'])})",
                               evidence_location(result, row, repository, run_id)))
        lines.extend(["", "</details>"])
    return lines


def other_execution_outcomes(result, repository, run_id):
    rows = [row for row in result["results"] if row["status"] not in verdict.FAILED_STATUSES | {"completed"}]
    if not rows:
        return []
    lines = ["", "<details><summary>Timeouts, skipped work and missing repeats</summary>", "",
             "| Case | Repeat | Status | Stage | Reason | Evidence |",
             "|---|---:|---|---|---|---|"]
    for row in rows:
        lines.append(table(case_label(result["case_context"][row["case_id"]]), row["repeat"], row["status"],
                           row.get("last_stage"), failure_summary(row.get("reason") or "unavailable"), evidence_location(result, row, repository, run_id)))
    lines.extend(["", "</details>"])
    return lines


def regression_groups(result):
    groups = {}
    for case_id in result["selected_ids"]:
        for item in result["case_verdicts"].get(case_id, {}).get("metrics", []):
            if item["status"] == "suspected-regression":
                groups.setdefault(item["metric"], []).append((case_id, item))
    return sorted(groups.items())


def regressions(result, repository, run_id):
    lines = ["", "## Suspected performance regressions", ""]
    groups = regression_groups(result)
    if not groups:
        return lines + ["No suspected regressions in automatically assessed metrics."
                        if result["comparison_coverage"].get("comparable")
                        else "No cases eligible for automatic metric regression assessment."]
    lines.extend(["A case may appear in more than one metric group.", "",
                  "| Metric | Cases | Example change |", "|---|---:|---|"])
    for metric, items in groups:
        sample = items[0][1]
        unit = baseline.metric_unit(metric)
        scaled = f"{sample['baseline']:g} → {sample['observed_median']:g}" + (f" {unit}" if unit else "")
        lines.append(table(metric, len({case_id for case_id, _ in items}),
                           f"{scaled} ({verdict.format_change(sample)})"))
    for metric, items in groups:
        lines.extend(["", f"<details><summary>{cell(metric)} — {len({case_id for case_id, _ in items})} cases</summary>", "",
                      "| Case | Arm | Baseline | Median | Change | Source | Samples | Supporting repeats | Rules version | Conditions | Evidence |",
                      "|---|---|---:|---:|---:|---|---|---:|---:|---|---|"])
        for case_id, item in items:
            lines.append(table(case_label(result["case_context"][case_id]), item["arm"], item["baseline"],
                               item["observed_median"], verdict.format_change(item), item["source"], item["samples"],
                               item["supporting_repeats"], result["case_verdicts"][case_id]["rules_version"],
                               f"[Conditions](#{conditions_anchor(case_id, 1)})",
                               evidence_location(result, {"case_id": case_id}, repository, run_id)))
        lines.extend(["", "</details>"])
    return lines


def repeat_details(result, row):
    context = result["case_context"][row["case_id"]]
    lines = ["", f"**{case_label(context)}, repeat {row['repeat']}** "
              f"— {cell(context.get('scenario'))} (suites {cell(context.get('suites') or None)})", "",
              f"Planned load {cell(context.get('effective_load'))}. Profile fields {cell(context.get('fields'))}.", "",
              "| Arm | Input | Effective rows | Measured rows | Measured fields |",
              "|---|---|---:|---:|---:|"]
    for name, arm in report.arms_for(row).items():
        sizes = arm.get("effective_input_rows", {})
        measured = arm.get("source_data", {}).get("tables", {})
        for table_name in sorted(sizes.keys() | measured.keys()) or [None]:
            actual = measured.get(table_name, {})
            lines.append(table(name, table_name, sizes.get(table_name), actual.get("rows"), actual.get("fields")))
    lines.extend(["", "| Arm | Confirmed output units | Target readback rows | Window source events | Endpoint latency |",
                  "|---|---:|---:|---|---|"])
    for name, arm in report.arms_for(row).items():
        live = arm.get("live_latency", {})
        source = {stream: reading["acknowledged"] for stream, reading in arm.get("source_window", {}).items()
                  if isinstance(reading, dict) and "acknowledged" in reading}
        source = source or arm.get("window_source_events", arm.get("source_captured_changes"))
        latency = live.get("status") or arm.get("measurement_status")
        if live.get("status") == "eligible":
            latency = {key: live.get(key) for key in ("p50Nanos", "p95Nanos", "p99Nanos", "valid", "coverage", "source")}
        lines.append(table(name, arm.get("confirmed_output_units"), arm.get("target_readback_rows"), source, latency))
    lines.extend(["", "| Arm | OP heap limit MiB | OP process peak RSS KiB | Covered OP windows (RSS peak KiB) | Shared MongoDB resident MiB |",
                  "|---|---:|---:|---|---:|"])
    for name, arm in report.arms_for(row).items():
        resources = arm.get("resources", {})
        windows = {window: usage.get("rss_peak_kib") for window, usage in resources.get("windows", {}).items()
                   if usage.get("covered") is True}
        lines.append(table(name, resources.get("op_heap_limit_mib"), arm.get("op_rss_peak_kib"), windows or None,
                           arm.get("mongo_shared_instance_resident_mib")))
    if result["case_verdicts"][row["case_id"]]["comparison"] == "suspected-regression":
        lines.extend(["", f"Repeat comparison {cell(row['comparisons']['status'])}."])
    if row.get("memory_failures"):
        lines.extend(["", f"Memory failure evidence {cell(row['memory_failures'])}."])
    if row.get("evidence"):
        lines.extend(["", f"Repeat evidence path {cell(row['evidence']['result_path'])}."])
    return lines



def jobs_for_report(path):
    if not path:
        return []
    document = object_or_empty(path)
    jobs = []
    for job in document.get("jobs", []):
        started, completed = job.get("started_at"), job.get("completed_at")
        elapsed = None
        if started and completed:
            elapsed = (datetime.fromisoformat(completed) - datetime.fromisoformat(started)).total_seconds()
        jobs.append({"name": job["name"], "started_at": started, "completed_at": completed,
                     "elapsed_seconds": elapsed, "conclusion": job.get("conclusion"),
                     "failed_steps": [step["name"] for step in job.get("steps", [])
                                      if step.get("conclusion") == "failure"]})
    return jobs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--jobs", type=Path)
    parser.add_argument("--artifact-index", type=Path)
    parser.add_argument("--defer-summary", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(parents=True)
    attempt = runner.github_attempt()
    jobs = json.loads(os.environ.get("PERFORMANCE_JOB_RESULTS", "{}"))
    job_details = jobs_for_report(args.jobs)
    index = artifact_details(args.artifact_index, attempt["run_id"])
    result = collect(args.inputs, args.artifacts, attempt, jobs, jobs=job_details, artifact_index=index)
    result["jobs"] = job_details
    runner.write_json(args.output / "report.json", result)
    markdown = summary(result, os.environ["GITHUB_REPOSITORY"])
    (args.output / "report.md").write_text(markdown, encoding="utf-8")
    if not args.defer_summary:
        with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as step_summary:
            step_summary.write(markdown)
    scheduled = result["workflow"].get("timing", {}).get("nightly")
    comparison_gap = bool(scheduled and primary_comparison_gaps(result))
    return int(bool(result["errors"]) or comparison_gap
               or any(row["status"] != "completed" for row in result["results"])
               or any(status != "success" for status in jobs.values()))


if __name__ == "__main__":
    sys.exit(main())
