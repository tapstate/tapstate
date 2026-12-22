"""Derive performance notifications from a reconciled report and delivery receipts."""

from collections import Counter
from datetime import datetime, timedelta, timezone
import re

import actions_report
import catalog


WORKFLOW_ANOMALIES = {
    "missing-nightly": "\u6bcf\u65e5\u5b9a\u65f6\u6d4b\u8bd5\u672a\u542f\u52a8",
    "missing-handoff": "\u6027\u80fd\u6d4b\u8bd5\u672a\u542f\u52a8",
    "missing-basic": "\u672a\u627e\u5230\u5339\u914d\u7684\u57fa\u7840\u6d4b\u8bd5",
    "performance-expired": "\u6027\u80fd\u6d4b\u8bd5\u8d85\u65f6",
    "performance-budget-cancelled": "\u6027\u80fd\u6d4b\u8bd5\u8fbe\u5230\u65f6\u9650\uff0c\u5df2\u53d6\u6d88",
    "performance-start-unavailable": "\u7f3a\u5c11\u6027\u80fd\u6d4b\u8bd5\u5f00\u59cb\u65f6\u95f4",
    "report-missing": "\u672c\u6b21\u8fd0\u884c\u7f3a\u5c11\u62a5\u544a",
}
CASE_LABELS = {
    "copy": "\u590d\u5236", "join": "\u5173\u8054", "nest": "\u5d4c\u5957", "map": "\u6620\u5c04", "js": "\u811a\u672c",
    "aggregate": "\u805a\u5408", "filter": "\u8fc7\u6ee4", "mixed": "\u7ec4\u5408", "union": "\u5408\u5e76", "unwind": "\u6570\u7ec4\u5c55\u5f00",
    "live": "\u5b9e\u65f6\u589e\u91cf", "snapshot": "\u5168\u91cf", "backlog": "\u79ef\u538b\u8ffd\u8d76", "lifecycle": "\u751f\u547d\u5468\u671f",
    "basic": "\u57fa\u7840", "dummy-baseline": "\u6a21\u62df\u6e90\u57fa\u7ebf", "fixed-iud": "\u56fa\u5b9a\u589e\u5220\u6539", "handoff": "\u5168\u589e\u91cf\u5207\u6362",
    "slow-target": "\u6162\u76ee\u6807", "composite-key": "\u7ec4\u5408\u952e", "rekey": "\u53d8\u66f4\u5173\u8054\u952e", "release": "\u8d44\u6e90\u91ca\u653e",
    "hot-update": "\u70ed\u70b9\u66f4\u65b0", "late-dimension": "\u7ef4\u8868\u8fdf\u5230", "steady-state": "\u7a33\u6001",
    "double-map": "\u53cc\u91cd\u6620\u5c04", "customer360": "\u5ba2\u6237\u5168\u666f", "child-update": "\u5b50\u8868\u66f4\u65b0",
    "fanout": "\u6247\u51fa", "banking": "\u94f6\u884c\u4e1a\u52a1", "small": "\u5c0f\u89c4\u6a21", "standard": "\u6807\u51c6\u89c4\u6a21",
    "large": "\u5927\u89c4\u6a21", "wide": "\u5bbd\u8868", "deep": "\u6df1\u5c42\u5d4c\u5957", "sustained": "\u6301\u7eed\u5199\u5165",
}
REASONS = {
    "Cases timed out": "\u7528\u4f8b\u8d85\u65f6",
    "Incomplete case coverage": "\u90e8\u5206\u7528\u4f8b\u672a\u6267\u884c",
    "runner exited unsuccessfully": "\u6d4b\u8bd5\u8fdb\u7a0b\u5f02\u5e38\u9000\u51fa",
    "batch summary missing or unreadable": "\u6279\u6b21\u6c47\u603b\u7f3a\u5931\u6216\u65e0\u6cd5\u8bfb\u53d6",
    "batch expired before measurement": "\u6279\u6b21\u5728\u6d4b\u91cf\u524d\u5df2\u8d85\u65f6",
    "batch summary binding mismatch": "\u6279\u6b21\u6c47\u603b\u4e0e\u672c\u6b21\u8fd0\u884c\u4e0d\u5339\u914d",
    "no manifest for this attempt": "\u672c\u6b21\u8fd0\u884c\u7f3a\u5c11\u6d4b\u8bd5\u6e05\u5355",
    "missing or mismatched run preparation evidence": "\u8fd0\u884c\u51c6\u5907\u8bb0\u5f55\u7f3a\u5931\u6216\u4e0d\u5339\u914d",
    "incompatible": "\u7528\u4f8b\u6216\u8d1f\u8f7d\u4e0e\u57fa\u7ebf\u4e0d\u5339\u914d",
    "Maven dependency cache receipt missing or mismatched": "\u4f9d\u8d56\u7f13\u5b58\u8bb0\u5f55\u7f3a\u5931\u6216\u4e0d\u5339\u914d",
    "batch Maven cache binding mismatch": "\u6279\u6b21\u4f9d\u8d56\u7f13\u5b58\u4e0d\u5339\u914d",
    "different target keys": "\u76ee\u6807\u952e\u4e0d\u4e00\u81f4",
    "reference-unavailable": "\u7f3a\u5c11\u5339\u914d\u7684\u53c2\u8003\u6570\u636e",
    "baseline-result-unavailable": "\u7f3a\u5c11\u57fa\u7ebf\u7ed3\u679c",
    "environment-mismatch": "\u6d4b\u8bd5\u73af\u5883\u4e0d\u5339\u914d",
    "insufficient-snapshot-evidence": "\u5168\u91cf\u6d4b\u91cf\u6570\u636e\u4e0d\u8db3",
    "insufficient-window-evidence": "\u589e\u91cf\u8ba1\u5206\u7a97\u53e3\u6570\u636e\u4e0d\u8db3",
    "insufficient-source-load": "\u6e90\u7aef\u4f9b\u6570\u4e0d\u8db3",
    "memory-budget-exceeded": "\u5185\u5b58\u8d85\u9650",
    "observed-java-out-of-memory": "\u865a\u62df\u673a\u5185\u5b58\u4e0d\u8db3",
    "observed-op-oom-kill": "\u8fdb\u7a0b\u56e0\u5185\u5b58\u4e0d\u8db3\u88ab\u7ec8\u6b62",
    "timed-out": "\u8fd0\u884c\u8d85\u65f6",
}
STAGES = {
    "initial-state": "\u521d\u59cb\u72b6\u6001\u6821\u9a8c", "load": "\u52a0\u8f7d", "startup": "\u542f\u52a8", "prepare": "\u51c6\u5907",
    "memory": "\u5185\u5b58\u68c0\u67e5", "measure": "\u6d4b\u91cf", "process": "\u8fdb\u7a0b\u8fd0\u884c", "readback": "\u76ee\u6807\u56de\u8bfb",
    "cdc-pressure": "\u589e\u91cf\u538b\u529b\u6d4b\u8bd5", "live": "\u5b9e\u65f6\u589e\u91cf", "paired-operator": "\u7b97\u5b50\u5bf9\u7167\u6d4b\u8bd5",
    "snapshot": "\u5168\u91cf\u540c\u6b65", "cleanup": "\u6e05\u7406",
}
CARD_LABEL = "\u540c\u6b65\u6027\u80fd"
BUSINESS_ZONE = timezone(timedelta(hours=8))


def workflow_problem(health):
    status = health["status"]
    if status in WORKFLOW_ANOMALIES:
        return status
    if status != "reported":
        return None
    report = health["report"]
    if report["errors"]:
        return report["errors"][0]["reason"]
    if report["case_counts"].get("timed-out"):
        return "Cases timed out"
    if any(report["case_counts"].get(key) for key in ("skipped", "not-run")):
        return "Incomplete case coverage"
    return None


def signals(health, *, include_legacy_gaps=False):
    active, healthy = {}, set()
    report = health.get("report")
    problem = workflow_problem(health)
    if problem:
        active["workflow"] = {"kind": "workflow", "reason": problem}
    elif health["status"] == "reported":
        healthy.add("workflow")
    if not report:
        return active, healthy

    conditions = {}
    for case_id, case in report["case_verdicts"].items():
        if case["execution"] not in {"completed", "failed"}:
            continue
        context = report["case_context"][case_id]
        conditions[case_id] = catalog.digest({
            "suites": sorted(context["suites"]), "version": context["version"], "profile": context["profile"],
            "load": context.get("effective_load"), "environment": report["environment"],
        })
        if case["execution"] == "completed":
            healthy.add(f"execution:{case_id}:{conditions[case_id]}")
        for metric in case["metrics"]:
            if metric["status"] == "normal":
                healthy.add(comparison_key(case_id, conditions[case_id], case, metric))

    # Use the same ordering and individual failure evidence as Actions Summary.
    for (stage, reason), observations in actions_report.execution_failure_groups(report):
        for row, _, _ in observations:
            case_id = row["case_id"]
            active.setdefault(f"execution:{case_id}:{conditions[case_id]}", {
                "kind": "execution", "case_id": case_id, "context": report["case_context"][case_id],
                "stage": stage, "reason": reason,
            })
    for _, metrics in actions_report.regression_groups(report):
        for case_id, metric in metrics:
            active[comparison_key(case_id, conditions[case_id], report["case_verdicts"][case_id], metric)] = {
                "kind": "comparison", "case_id": case_id, "context": report["case_context"][case_id],
                "metric": metric,
            }
    gaps = actions_report.primary_comparison_gaps(report, include_legacy=include_legacy_gaps)
    for case_id, reasons in gaps.items():
        active[f"comparison-gap:{case_id}"] = {
            "kind": "comparison-gap", "case_id": case_id, "context": report["case_context"][case_id],
            "reason": ", ".join(reasons),
        }
    for coverage in (report.get("snapshot_coverage", {}), report.get("cdc_coverage", {})):
        for case_id, assessment in coverage.items():
            if assessment["complete"]:
                healthy.add(f"comparison-gap:{case_id}")
    for case_id, assessment in report.get("cdc_coverage", {}).items():
        if assessment["complete"] and assessment["status"] == "passed":
            healthy.add(f"pressure-regression:{case_id}")
        if assessment["status"] == "regression":
            active[f"pressure-regression:{case_id}"] = {
                "kind": "pressure-regression", "case_id": case_id, "context": report["case_context"][case_id],
            }
    return active, healthy


def comparison_key(case_id, condition, case, metric):
    binding = {key: metric[key] for key in ("source", "conditions", "baseline", "thresholds")}
    cohort = catalog.digest({**binding, "rules_version": case["rules_version"]})
    return f"comparison:{case_id}:{condition}:{metric['arm']}:{metric['metric']}:{cohort}"


def changes(previous, active, healthy):
    """Return changes and the state to persist only after confirmed delivery."""
    updates = []
    next_state = dict(previous)
    for key, signal in active.items():
        older = previous.get(key)
        if older is None or escalated(older, signal):
            updates.append(signal)
            next_state[key] = signal
    for key in sorted((previous.keys() & healthy) - active.keys()):
        updates.append({**previous[key], "recovered": True})
        del next_state[key]
    return updates, next_state


def escalated(previous, current):
    if current["kind"] == "workflow":
        return previous["reason"] != current["reason"]
    if current["kind"] != "comparison":
        return False
    before, after = previous["metric"], current["metric"]
    rule = after["thresholds"]
    direction = 1 if rule["worse"] == "higher" else -1
    minimum = max(rule["minimum_absolute"], rule["baseline_noise"])

    def visibly_worse(observed):
        change = (observed - before["observed_median"]) * direction
        return change > minimum and (not before["observed_median"]
                                     or change / before["observed_median"] >= rule["suspect_ratio"])

    return (visibly_worse(after["observed_median"])
            and sum(visibly_worse(sample) for sample in after["samples"]) >= rule["minimum_repeats"])


def elapsed_label(health):
    performance = health.get("performance") or {}
    if not performance.get("run_started_at"):
        return "\u8017\u65f6\u4e0d\u53ef\u7528"
    start = datetime.fromisoformat(performance["run_started_at"])
    end = datetime.fromisoformat(performance["updated_at"] if performance["status"] == "completed"
                                 else health["observed_at"])
    hours, minutes = divmod(max(0, int((end - start).total_seconds()) // 60), 60)
    return f"{hours} \u5c0f\u65f6 {minutes:02d} \u5206" if hours else f"{minutes} \u5206\u949f"


def case_label(case_id, report):
    parts = case_id.split(".")
    if all(part in CASE_LABELS for part in parts):
        return " · ".join(CASE_LABELS[part] for part in parts)
    selected = report["selected_ids"]
    if case_id in selected:
        return f"\u6d4b\u8bd5\u6e05\u5355\u7b2c {selected.index(case_id) + 1} \u9879"
    return "\u672a\u8bc6\u522b\u7528\u4f8b"


def reason_label(reason):
    # Raw runner diagnostics and exception bodies belong in the linked report.
    if reason in WORKFLOW_ANOMALIES:
        return WORKFLOW_ANOMALIES[reason]
    if reason.startswith("Maven preparation failed"):
        if "HTTP 429" in reason:
            return "\u4f9d\u8d56\u4e0b\u8f7d\u88ab\u9650\u6d41\uff08\u72b6\u6001\u7801 429\uff09"
        return "\u6784\u5efa\u4f9d\u8d56\u51c6\u5907\u5931\u8d25"
    if reason.startswith("batch setup failed"):
        return "\u6279\u6b21\u51c6\u5907\u5931\u8d25"
    status = re.search(r"expected HTTP [0-9]{3}, got ([0-9]{3})\b", reason)
    if status:
        action = "\u8bfb\u53d6\u4efb\u52a1\u72b6\u6001\u5931\u8d25" if "could not read the status" in reason else "\u63a5\u53e3\u8bf7\u6c42\u5931\u8d25"
        return f"{action}\uff08\u72b6\u6001\u7801 {status[1]}\uff09"
    return REASONS.get(reason, "\u8bf7\u67e5\u770b\u8fd0\u884c\u8be6\u60c5")


def metric_label(metric):
    if metric.startswith("completion_"):
        return "\u5b8c\u6210\u8017\u65f6"
    if metric.startswith("endpoint_p95_"):
        return "\u7aef\u5230\u7aef\u5ef6\u8fdf\u7b2c 95 \u767e\u5206\u4f4d"
    if ".rss_peak_" in metric:
        return "\u5e38\u9a7b\u5185\u5b58\u5cf0\u503c"
    if ".rss_growth_" in metric:
        return "\u5e38\u9a7b\u5185\u5b58\u589e\u957f\u901f\u5ea6"
    if ".idle_rss_retained_" in metric:
        return "\u7a7a\u95f2\u65f6\u4fdd\u7559\u7684\u5e38\u9a7b\u5185\u5b58"
    return "\u6027\u80fd\u6307\u6807"


def card(health, updates, details_url):
    report = health.get("report") or {}
    timing = report.get("workflow", {}).get("timing", {})
    business_source = (health.get("nightly") or {}).get("created_at", health["due_at"])
    date = timing.get("business_date") or datetime.fromisoformat(business_source).astimezone(BUSINESS_ZONE).date().isoformat()
    case_counts = report.get("case_counts", {})
    comparison_counts = report.get("comparison_counts", {})
    coverage = report.get("comparison_coverage", {})
    manual_test = health.get("manual_test")
    scope = "\u624b\u52a8\u9a8c\u6536" if manual_test else "\u5b9a\u65f6\u5168\u5957"
    title = f"{CARD_LABEL}\uff08\u6d4b\u8bd5\uff09" if manual_test else CARD_LABEL
    lines = [f"**{date}** · {scope} · {elapsed_label(health)}"]
    if report:
        outcomes = [f"\u8ba1\u5212 {len(report['selected_ids'])} \u9879", f"\u6210\u529f {case_counts.get('completed', 0)} \u9879",
                    f"\u8fd0\u884c\u5931\u8d25 {case_counts.get('failed', 0)} \u9879"]
        for key, label in (("timed-out", "\u8d85\u65f6"), ("skipped", "\u8df3\u8fc7"), ("not-run", "\u672a\u8fd0\u884c")):
            if case_counts.get(key):
                outcomes.append(f"{label} {case_counts[key]} \u9879")
        lines.append("**\u6267\u884c** " + " · ".join(outcomes))
        snapshots = report.get("snapshot_coverage", {})
        cdc = report.get("cdc_coverage", {})
        if snapshots or cdc:
            complete = actions_report.completed_primary_comparisons(report)
            lines.append(f"**\u4e3b\u6bd4\u5bf9\u5b8c\u6210** {complete}/{len(report['selected_ids'])}")
        else:
            comparable = coverage.get("comparable", 0)
            if comparable:
                comparison = [f"\u53ef\u6bd4 {comparable} \u9879",
                              f"\u7591\u4f3c\u56de\u9000 {comparison_counts.get('suspected-regression', 0)} \u9879"]
            else:
                comparison = ["\u6bd4\u8f83\u4e0d\u53ef\u7528"]
            for key, label in (("incomparable", "\u4e0d\u53ef\u6bd4"), ("unavailable", "\u4e0d\u53ef\u7528")):
                if coverage.get(key):
                    comparison.append(f"{label} {coverage[key]} \u9879")
            lines.append("**\u6bd4\u8f83** " + " · ".join(comparison))

        if snapshots:
            lines.append(f"**\u5168\u91cf** {sum(fact['complete'] for fact in snapshots.values())}/{len(snapshots)}")
        if cdc:
            counts = Counter(fact["status"] for fact in cdc.values())
            lines.append(f"**\u589e\u91cf** \u53c2\u8003\u5339\u914d {sum(fact['reference_matched'] for fact in cdc.values())}/{len(cdc)} · "
                         f"\u5b8c\u6210\u6bd4\u5bf9 {sum(fact['complete'] for fact in cdc.values())}/{len(cdc)} · "
                         f"{counts['passed']} \u9879\u901a\u8fc7 · {counts['regression']} \u9879\u56de\u9000 · "
                         f"{counts['pending-observation']} \u9879\u5f85\u89c2\u5bdf · {counts['insufficient-evidence']} \u9879\u8bc1\u636e\u4e0d\u8db3")
        eligible = actions_report.automatic_verdict_count(report)
        lines.append(f"**\u53ef\u81ea\u52a8\u5224\u5b9a\u56de\u9000** {eligible}/{len(report['selected_ids'])}")
        if not eligible:
            lines.append("\u6682\u65e0\u53ef\u81ea\u52a8\u5224\u5b9a\u7684\u7528\u4f8b")
        if updates:
            kinds = ("comparison", "pressure-regression", "execution", "comparison-gap")
            affected = {key: {item["case_id"] for item in updates if item["kind"] == key
                              and not item.get("recovered")} for key in kinds}
            if any(affected.values()):
                labels = ("\u7591\u4f3c\u56de\u9000", "\u589e\u91cf\u538b\u529b\u56de\u9000", "\u8fd0\u884c\u5931\u8d25", "\u65e0\u6cd5\u6bd4\u5bf9")
                lines.append(" · ".join([f"{label} {len(affected[key])}" for key, label in zip(kinds, labels)]
                                        + [f"\u6d89\u53ca\u7528\u4f8b {len(set().union(*affected.values()))}"]))
        for kind, label in (("comparison-gap", "\u65e0\u6cd5\u6bd4\u5bf9\u793a\u4f8b"), ("pressure-regression", "\u589e\u91cf\u538b\u529b\u56de\u9000\u793a\u4f8b")):
            example = next((item for item in updates if item["kind"] == kind and not item.get("recovered")), None)
            if example:
                details = [case_label(example["case_id"], report)]
                if "reason" in example:
                    reasons = example["reason"].split(", ")
                    details.extend(dict.fromkeys(reason_label(reason) for reason in reasons))
                lines.append(f"**{label}** " + " · ".join(details))

    problem = workflow_problem(health)
    if problem:
        lines.append(f"**\u6d41\u7a0b\u5f02\u5e38** {reason_label(problem)}")

    for kind in ("execution", "comparison"):
        item = next((item for item in updates if item["kind"] == kind and not item.get("recovered")), None)
        if not item:
            continue
        name = case_label(item["case_id"], report)
        if kind == "execution":
            stage = STAGES.get(item["stage"], "\u6267\u884c")
            lines.append(f"**\u8fd0\u884c\u5931\u8d25\u793a\u4f8b** {name} · {stage} · {reason_label(item['reason'])}")
        else:
            metric = item["metric"]
            ratio = metric["change_ratio"]
            change = f"{ratio:+.1%}" if ratio is not None else f"\u7edd\u5bf9\u53d8\u5316 {metric['absolute_change']:+g}"
            lines.append(f"**\u7591\u4f3c\u56de\u9000\u793a\u4f8b** {name} · {metric_label(metric['metric'])} "
                         f"{metric['baseline']:g} → {metric['observed_median']:g}{metric_unit(metric['metric'])} ({change})")
    recovered = [item for item in updates if item.get("recovered")]
    if recovered:
        summary = ["\u6d41\u7a0b"] if any(item["kind"] == "workflow" for item in recovered) else []
        for kind, label in (("execution", "\u7528\u4f8b\u8fd0\u884c"), ("comparison", "\u7528\u4f8b\u6027\u80fd"),
                            ("comparison-gap", "\u65e0\u6cd5\u6bd4\u5bf9"), ("pressure-regression", "\u589e\u91cf\u538b\u529b\u56de\u9000")):
            cases = {item["case_id"] for item in recovered if item["kind"] == kind}
            if cases:
                summary.append(f"{label} {len(cases)} \u9879")
        lines.append("**\u6062\u590d** " + " · ".join(summary))
    return {
        "msg_type": "interactive",
        "card": {
            "header": {"title": {"tag": "plain_text", "content": title}},
            "elements": [
                {"tag": "markdown", "content": "\n".join(lines)},
                {"tag": "action", "actions": [{"tag": "button", "type": "primary", "url": details_url,
                 "text": {"tag": "plain_text", "content": "\u67e5\u770b\u8fd0\u884c\u8be6\u60c5"}}]},
            ],
        },
    }


def metric_unit(metric):
    for suffix, unit in (("_nanos", "\u7eb3\u79d2"), ("_ms", "\u6beb\u79d2"), ("_bytes", "\u5b57\u8282"),
                         ("_bytes_per_hour", "\u5b57\u8282\u6bcf\u5c0f\u65f6"), ("_kib_per_second", "\u4e8c\u8fdb\u5236\u5343\u5b57\u8282\u6bcf\u79d2"),
                         ("_kib", "\u4e8c\u8fdb\u5236\u5343\u5b57\u8282")):
        if metric.endswith(suffix):
            return f" {unit}"
    return ""
