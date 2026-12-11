"""Derive performance notifications from a reconciled report and delivery receipts."""

from collections import Counter
from datetime import datetime, timedelta, timezone
from html import escape
import re

import actions_report
import baseline
import catalog
import verdict


WORKFLOW_ANOMALIES = {
    "missing-nightly": "Scheduled Nightly missing",
    "missing-handoff": "Performance handoff missing",
    "missing-basic": "Nightly Basic handoff missing",
    "performance-expired": "Performance run exceeded its deadline",
    "performance-budget-cancelled": "Performance run cancelled at its budget boundary",
    "performance-start-unavailable": "Performance start time missing",
    "report-missing": "Report for this attempt missing",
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
            lines.append(f"**Primary comparisons complete** {complete}/{len(report['selected_ids'])}")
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
            lines.append(f"**Snapshot** {sum(fact['complete'] for fact in snapshots.values())}/{len(snapshots)}")
        if cdc:
            counts = Counter(fact["status"] for fact in cdc.values())
            lines.append(f"**CDC** {sum(fact['reference_matched'] for fact in cdc.values())}/{len(cdc)} references · "
                         f"{sum(fact['complete'] for fact in cdc.values())}/{len(cdc)} complete · "
                         f"{counts['passed']} passed · {counts['regression']} regressions · "
                         f"{counts['pending-observation']} pending · {counts['insufficient-evidence']} insufficient")
        eligible = actions_report.automatic_verdict_count(report)
        lines.append(f"**Automatic primary regression assessment** {eligible}/{len(report['selected_ids'])}")
        if not eligible:
            lines.append("Regression assessment unavailable")
        if updates:
            kinds = ("comparison", "pressure-regression", "execution", "comparison-gap")
            affected = {key: {item["case_id"] for item in updates if item["kind"] == key
                              and not item.get("recovered")} for key in kinds}
            if any(affected.values()):
                labels = ("Suspected regressions", "CDC pressure regressions", "Failed cases", "Comparison gaps")
                lines.append(" · ".join([f"{label} {len(affected[key])}" for key, label in zip(kinds, labels)]
                                        + [f"Affected cases {len(set().union(*affected.values()))}"]))
        for kind, label in (("comparison-gap", "Comparison gap"), ("pressure-regression", "CDC pressure regression")):
            example = next((item for item in updates if item["kind"] == kind and not item.get("recovered")), None)
            if example:
                reason = f" · {short(example['reason'])}" if "reason" in example else ""
                lines.append(f"**{label}** {example['case_id']}{reason}")

    problem = workflow_problem(health)
    if problem:
        lines.append(f"**\u6d41\u7a0b\u5f02\u5e38** {short(WORKFLOW_ANOMALIES.get(problem, problem))}")

    for kind in ("execution", "comparison"):
        item = next((item for item in updates if item["kind"] == kind and not item.get("recovered")), None)
        if not item:
            continue
        context = item["context"]
        suites = " ".join(f"`{short(suite)}`" for suite in context["suites"])
        name = f"{suites} {short(context['scenario'], 72)}".strip()
        if kind == "execution":
            lines.append(f"**\u8fd0\u884c\u5931\u8d25\u793a\u4f8b** {name} · {short(item['stage'])} · {short(item['reason'])}")
        else:
            metric = item["metric"]
            unit = metric_unit(metric["metric"])
            lines.append(f"**\u7591\u4f3c\u56de\u9000\u793a\u4f8b** {name} · {short(metric['metric'])} "
                         f"{metric['baseline']:g} → {metric['observed_median']:g}{unit} ({verdict.format_change(metric)})")
    recovered = [item for item in updates if item.get("recovered")]
    if recovered:
        summary = ["\u6d41\u7a0b"] if any(item["kind"] == "workflow" for item in recovered) else []
        for kind, label in (("execution", "\u7528\u4f8b\u8fd0\u884c"), ("comparison", "\u7528\u4f8b\u6027\u80fd"),
                            ("comparison-gap", "Comparison gaps"), ("pressure-regression", "CDC pressure regressions")):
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
                 "text": {"tag": "plain_text", "content": "\u67e5\u770b Actions \u8be6\u60c5"}}]},
            ],
        },
    }


def metric_unit(metric):
    unit = baseline.metric_unit(metric)
    if unit:
        return f" {unit}"
    for suffix, unit in (("_nanos", "ns"), ("_kib_per_second", "KiB/s"), ("_kib", "KiB")):
        if metric.endswith(suffix):
            return f" {unit}"
    return ""


def short(value, limit=120):
    normalized = " ".join(str(value or "unavailable").split())
    if len(normalized) > limit:
        normalized = normalized[:limit - 1] + "…"
    return re.sub(r'([\\`*_~!\[\]()])', r'\\\1', escape(normalized))
