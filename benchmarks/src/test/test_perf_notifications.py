import copy
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import sys
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZIP_DEFLATED, ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import actions_delivery
import actions_health
import actions_report
import actions_run
import actions_watch
import catalog
import notifications
import runner


REPOSITORY = "example/repo"
ENVIRONMENT = "fixture-env"
CASE_IDS = [
    "copy.snapshot.dummy-baseline.standard", "copy.snapshot.basic.standard", "map.live.basic.standard",
    "nest.snapshot.basic.standard", "copy.snapshot.basic.wide", "copy.snapshot.basic.small",
    "filter.live.basic.standard", "union.snapshot.basic.standard", "copy.live.basic.standard",
    "copy.backlog.fixed-iud.standard", "copy.live.handoff.standard",
]
METRIC = "completion_nanos"
RULE = {"worse": "higher", "observe_ratio": .1, "suspect_ratio": .2,
        "minimum_absolute": 12, "baseline_noise": 24, "minimum_repeats": 2}


def scheduled(day):
    created = datetime(2026, 11, day, 19, tzinfo=timezone.utc)
    nightly = {"id": day * 10, "event": "schedule", "status": "completed", "run_attempt": 1,
               "created_at": created.isoformat(), "updated_at": (created + timedelta(hours=1)).isoformat()}
    started = created + timedelta(hours=1, seconds=90)
    performance = {"id": day * 10 + 1, "event": "workflow_run", "status": "completed", "run_attempt": 1,
                   "display_title": f"Pipeline Performance | Nightly {nightly['id']}/1", "head_sha": "candidate",
                   "created_at": (started - timedelta(seconds=30)).isoformat(), "run_started_at": started.isoformat(),
                   "updated_at": (started + timedelta(minutes=42)).isoformat()}
    return nightly, performance, started + timedelta(minutes=45)


def raw_results(folder, nightly, performance, samples, cases, *, failures=False, missing=False,
                available=True, cpu_count=4, reference=100, baseline_memory=None, observed_memory=None):
    attempt = {"run_id": performance["id"], "attempt": 1}
    upstream = {**nightly, "html_url": f"https://github.com/{REPOSITORY}/actions/runs/{nightly['id']}"}
    run = {"github_attempt": attempt, "scope": "all", "timing": actions_run.run_timing(performance, upstream)}
    folder.mkdir(parents=True, exist_ok=True)
    runner.write_json(folder / "run.json", run)
    manifest = {"identity": {"code_sha": performance["head_sha"]}, "environment": ENVIRONMENT,
                "github_attempt": attempt, "selected_ids": list(samples), "unallocated": [], "batches": []}
    entries, rows, baselines = [], [], {}
    rules = {}
    limits = {}
    for index, (case_id, values) in enumerate(samples.items()):
        case = cases[case_id]
        entries.append({"case": case, "repeats": 2, "rows": 40})
        first = {"case_id": case_id, "case_version": case["case_version"], "definition_sha256": case["definition_sha256"],
                 "run_id": "fixture", "status": "completed", "code_sha": "candidate", "connector_sha256": "fixed",
                 "mode": case["mode"], "scale": "formal", "environment_profile": ENVIRONMENT,
                 "environment": {"cpu_count": cpu_count}, "effective_input_rows": {"records": 40},
                 "effective_load": {"rows": 40}, "measurement_status": "eligible",
                 "phase_nanos": {"completion_observed": reference},
                 "resources": {"status": "observed", "windows": {
                     "snapshot": {"covered": True, "source": "procfs", "rss_peak_kib": 80},
                 }}}
        baselines[case_id] = copy.deepcopy(first)
        rules[case_id] = {METRIC: RULE}
        if baseline_memory:
            baselines[case_id].update(baseline_memory)
            rules[case_id].update({metric: RULE for metric in (
                "steady.rss_growth_kib_per_second", "lifecycle.idle_rss_retained_kib",
            )})
        if values == "incompatible":
            baselines[case_id]["effective_load"]["rows"] = 60
        for repeat, value in enumerate(values if isinstance(values, tuple) else (100, 100), 1):
            row = {**copy.deepcopy(first), "repeat": repeat}
            row["phase_nanos"]["completion_observed"] = value
            if observed_memory:
                row.update(observed_memory)
            if values == "insufficient" and repeat == 2:
                row["measurement_status"] = "bounded-observation"
            if failures and index == 0:
                row.update(status="failed", last_stage="load", reason="different target keys\n" + "x" * 3000)
            if failures and index == 1:
                row.update(status="failed", last_stage="process", exit_attribution="observed-java-out-of-memory")
            if failures and index == 2:
                row.update(status="timed-out", last_stage="measure", exit_attribution="observed-op-oom-kill")
            if failures and index == 3:
                limits[case_id] = {"snapshot.rss_peak_kib": {"source": "procfs", "limit_kib": 100}}
                row["resources"]["windows"]["snapshot"]["rss_peak_kib"] = 131
            rows.append(row)
    if missing:
        case_id = "copy.snapshot.missing.standard"
        manifest["selected_ids"].append(case_id)
        manifest["batches"].append({"index": 1, "entries": [
            {"case": {**entries[0]["case"], "id": case_id}, "repeats": 2, "rows": 40},
        ]})
    manifest["batches"].insert(0, {"index": 0, "entries": entries})
    manifest["manifest_sha256"] = catalog.digest(manifest)
    runner.write_json(folder / "manifest.json", manifest)
    batch = folder / "performance-batch-1-0" / "run"
    batch.mkdir(parents=True)
    runner.write_json(batch / "summary.json", {
        "batch": 0, "run_id": "fixture", "process_exit": 0, "github_attempt": attempt,
        "manifest_sha256": manifest["manifest_sha256"], "identity": manifest["identity"], "results": rows,
    })
    baseline = {"id": "fixture-only", "kind": "fixture", "environment": ENVIRONMENT, "cases": baselines,
                "comparison_rules": {"version": 1, "cases": rules}, "memory_limits": limits}
    with patch.object(actions_report, "read_baseline", return_value=(
        baseline if available else None, {"status": "available" if available else "unavailable"},
    )):
        return actions_report.collect(folder, folder, attempt, {"prepare": "success"})


def memory_observation(increment, idle_seconds):
    windows = {}
    cycles = []
    for index in (1, 2, 3):
        window = {"covered": True, "source": "procfs", "rss_median_kib": 100 + increment * index}
        windows[f"steady-{index}"] = {**window, "started_epoch_ms": 1000 * index}
        windows[f"lifecycle-cycle-{index}/idle"] = window
        cycles.append({"cycle": index, "idle_seconds": idle_seconds, "state": "STOPPED", "target_readback": "verified"})
    return {"resources": {"status": "observed", "windows": windows}, "lifecycle_cycles": cycles}


class NotificationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cases = {case["id"]: case for case in catalog.build_catalog()["cases"]}

    def prepare(self, folder, report, nightly, performance, now, previous):
        def query(_, path):
            if path.startswith(("workflows/nightly-feature-test", "workflows/nightly-basic-test")):
                return {"workflow_runs": []}
            if path.startswith("workflows/nightly"):
                return {"workflow_runs": [nightly]}
            if path.startswith("workflows/pipeline-performance"):
                return {"workflow_runs": [performance]}
            if path == f"runs/{performance['id']}":
                return performance
            self.fail(f"Unexpected Actions request: {path}")

        with patch.object(actions_watch, "api", side_effect=query), \
                patch.object(actions_watch, "artifact", return_value=report) as fetch, \
                patch.object(actions_watch, "latest_state", return_value=previous):
            actions_watch.prepare(folder, REPOSITORY, "main", now=now)
        fetch.assert_called_once_with(REPOSITORY, performance, "performance-report-1", "report.json")

    def test_mixed_report_and_card_reconcile_to_the_same_attempt(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            nightly, performance, now = scheduled(21)
            samples = dict(zip(CASE_IDS, [(100, 100)] * 4 + [(130, 130)] * 4
                               + [(99, 100), (115, 118), "incompatible"]))
            report = raw_results(base / "report-inputs", nightly, performance, samples, self.cases, failures=True, missing=True)
            output = base / "health"
            artifact = base / "report.json"
            runner.write_json(artifact, report)
            self.prepare(output, catalog.read_json(artifact), nightly, performance, now,
                         {"active": {}, "updated_at": now.isoformat()})
            body = catalog.read_json(output / "card.json")
            self.assertEqual(notifications.CARD_LABEL, body["card"]["header"]["title"]["content"])
            markdown, action = body["card"]["elements"]
            text = markdown["content"]
            summary = actions_report.summary(report, REPOSITORY)
            self.assertEqual({"completed": 7, "failed": 4, "not-run": 1}, report["case_counts"])
            self.assertEqual({"suspected-regression": 4, "normal": 1, "observe": 1, "unavailable": 6},
                             report["comparison_counts"])
            self.assertEqual({"comparable": 6, "incomparable": 1, "unavailable": 5}, report["comparison_coverage"])
            for expected in ("2026-11-22", "42 \u5206\u949f",
                             "\u8ba1\u5212 12 \u9879 · \u6210\u529f 7 \u9879 · \u8fd0\u884c\u5931\u8d25 4 \u9879 · \u672a\u8fd0\u884c 1 \u9879",
                             "\u53ef\u6bd4 6 \u9879 · \u7591\u4f3c\u56de\u9000 4 \u9879 · \u4e0d\u53ef\u6bd4 1 \u9879 · \u4e0d\u53ef\u7528 5 \u9879",
                             "\u6279\u6b21\u6c47\u603b\u7f3a\u5931\u6216\u65e0\u6cd5\u8bfb\u53d6", "**\u8fd0\u884c\u5931\u8d25\u793a\u4f8b** \u590d\u5236 · \u5168\u91cf · \u6a21\u62df\u6e90\u57fa\u7ebf · \u6807\u51c6\u89c4\u6a21",
                             "\u52a0\u8f7d · \u76ee\u6807\u952e\u4e0d\u4e00\u81f4", "**\u7591\u4f3c\u56de\u9000\u793a\u4f8b** \u590d\u5236 · \u5168\u91cf · \u57fa\u7840 · \u5bbd\u8868",
                             "100 → 130 \u7eb3\u79d2 (+30.0%)"):
                self.assertIn(expected, text)
            self.assertEqual("https://github.com/example/repo/actions/runs/211/attempts/1",
                             action["actions"][0]["url"])
            self.assertEqual("\u67e5\u770b\u8fd0\u884c\u8be6\u60c5", action["actions"][0]["text"]["content"])
            self.assertEqual(1, text.count("**\u8fd0\u884c\u5931\u8d25\u793a\u4f8b**"))
            self.assertEqual(1, text.count("**\u7591\u4f3c\u56de\u9000\u793a\u4f8b**"))
            self.assertNotRegex(text, "[A-Za-z]")
            self.assertLess(len(text), 650)
            self.assertIn("observed-java-out-of-memory", summary)
            self.assertIn("observed-op-oom-kill", summary)
            self.assertIn("memory-budget-exceeded", summary)
            self.assertTrue(summary.startswith("# Synchronization performance report\n"))
            self.assertLess(summary.index("## Run overview"), summary.index("Run timing and build evidence"))
            self.assertIn("**12 planned**", summary)
            self.assertIn("6 comparable · 1 incomparable · 5 unavailable · **4 suspected regressions**", summary)
            self.assertIn("[Execution failures (4)](#case-execution-failures)", summary)
            self.assertIn("[Suspected regressions (4)](#suspected-performance-regressions)", summary)
            self.assertIn("batch summary missing or unreadable", summary)
            anchor = actions_report.conditions_anchor(CASE_IDS[0], 1)
            self.assertIn(f"[Conditions](#{anchor})", summary)
            self.assertIn(f'<a name="{anchor}"></a>', summary)
            failures = [key for key, item in report["case_verdicts"].items() if item["execution"] == "failed"]
            regressions = [key for key, item in report["case_verdicts"].items()
                           if item["comparison"] == "suspected-regression"]
            self.assertEqual(CASE_IDS[:4], failures)
            self.assertEqual(CASE_IDS[4:8], regressions)

            unavailable = raw_results(base / "unavailable", nightly, performance, samples, self.cases,
                                      failures=True, available=False)
            self.prepare(base / "no-comparison", unavailable, nightly, performance, now,
                         {"active": {}, "updated_at": now.isoformat()})
            content = catalog.read_json(base / "no-comparison" / "card.json")["card"]["elements"][0]["content"]
            self.assertIn("\u6bd4\u8f83\u4e0d\u53ef\u7528", content)
            self.assertNotIn("**\u7591\u4f3c\u56de\u9000\u793a\u4f8b**", content)
            self.assertIn("No cases eligible for automatic metric regression assessment.",
                          actions_report.summary(unavailable, REPOSITORY))

    def test_summary_averages_verified_repeat_rates_per_arm(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            nightly, performance, _ = scheduled(21)
            snapshot, backlog, live = CASE_IDS[1], CASE_IDS[9], CASE_IDS[8]
            report = raw_results(base, nightly, performance, {case: (100, 100) for case in (snapshot, backlog, live)},
                                 self.cases, available=False)
            report["case_context"][snapshot]["repeats"] = 3
            rows = {case: [row for row in report["results"] if row["case_id"] == case]
                    for case in (snapshot, backlog, live)}
            rows[snapshot].append({**rows[snapshot][-1], "repeat": 3})
            for row, duration in zip(rows[snapshot], (4672, 4920, 4843)):
                row["snapshot_completion"] = {"status": "eligible", "completion_ms": duration,
                                              "confirmed_target_writes": 10_000}
            for repeat, row in enumerate(rows[backlog], 1):
                row["paired_arms"] = {
                    "first": {"status": "completed", "mode": "backlog-throughput",
                              "backlog_completion": {"status": "eligible", "completion_ms": 300_060,
                                                     "confirmed_target_writes": 29_699}},
                    "second": {"status": "completed", "mode": "backlog-throughput",
                               "backlog_completion": {"status": "eligible" if repeat == 1 else "insufficient",
                                                      "completion_ms": 3000, "confirmed_target_writes": 600}},
                }
            rows[backlog][0]["pressure_checks"] = [
                {"arm": "first", "cycle": 1, "phase": "measurement", "offered_per_second": 90,
                 "achieved_per_second": 26_999 / 300, "seconds": 300, "status": "passed"},
            ]
            rows[live][0]["pressure_checks"] = [
                {"arm": "single", "cycle": 1, "phase": "measurement", "offered_per_second": 8,
                 "achieved_per_second": 47 / 6, "seconds": 6, "status": "passed"},
            ]
            rows[live][1]["pressure_checks"] = [
                {"arm": "single", "cycle": 1, "phase": "measurement", "offered_per_second": 8,
                 "seconds": 6, "status": "incomplete-window"},
            ]
            report["results"] = [row for case_rows in rows.values() for row in case_rows]
            summary = actions_report.summary(report, REPOSITORY)
            self.assertIn("Avg confirmed target rate", summary)
            self.assertIn("each eligible snapshot or backlog repeat", summary)
            self.assertIn("initial backlog and incoming changes", summary)
            self.assertIn("| Offered source changes/s | Actual committed source changes/s | CDC window (s) |", summary)
            self.assertIn(f"| {backlog} | 1 | first / 1 measurement | 90 | 90.0 | 300 |", summary)
            self.assertIn(f"| {live} | 1 | single / 1 measurement | 8 | 7.83 | 6 |", summary)
            self.assertIn(f"| {live} | 2 | single / 1 measurement | 8 | unavailable | 6 |", summary)
            for case, expected in ((snapshot, "2,079.3"), (backlog, "first 99.0 · second 200.0 (1/2)"),
                                   (live, "unavailable")):
                line = next(line for line in summary.splitlines() if line.startswith(f"| {case}@"))
                self.assertTrue(line.endswith(f"| {expected} |"), line)

    def test_manual_delivery_accepts_healthy_reports_and_summarizes_primary_coverage(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            nightly, performance, _ = scheduled(21)
            cases = {CASE_IDS[4]: (100, 100), CASE_IDS[2]: (100, 100)}
            report = raw_results(base / "inputs", nightly, performance, cases, self.cases)
            report["comparison_coverage"] = {"unavailable": 2}
            report["snapshot_coverage"] = {CASE_IDS[4]: {"comparable": True, "complete": True,
                                                        "automatic_verdict": False}}
            report["cdc_coverage"] = {CASE_IDS[2]: {"reference_matched": True, "complete": True,
                                                   "automatic_verdict": True, "status": "passed"}}
            performance.update(path=".github/workflows/pipeline-performance.yml")
            output = base / "test-delivery"
            with patch.object(actions_watch, "api", return_value=performance), \
                    patch.object(actions_watch, "artifact", return_value=report):
                actions_watch.prepare_test(output, REPOSITORY, performance["id"], None)

            body = catalog.read_json(output / "card.json")["card"]["elements"][0]["content"]
            self.assertIn("**\u4e3b\u6bd4\u5bf9\u5b8c\u6210** 2/2", body)
            self.assertIn("**\u5168\u91cf** 1/1", body)
            self.assertIn("**\u589e\u91cf** \u53c2\u8003\u5339\u914d 1/1 · \u5b8c\u6210\u6bd4\u5bf9 1/1", body)
            self.assertIn("**\u53ef\u81ea\u52a8\u5224\u5b9a\u56de\u9000** 1/2", body)
            self.assertNotRegex(body, "[A-Za-z]")
            self.assertNotIn("\u6bd4\u8f83\u4e0d\u53ef\u7528", body)
            self.assertIn("| Primary comparisons complete | 2/2 |", actions_report.summary(report, REPOSITORY))

    def test_manual_delivery_binds_the_selected_report_and_ignores_scheduled_state(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            nightly, performance, _ = scheduled(21)
            report = raw_results(base / "inputs", nightly, performance, {CASE_IDS[4]: (130, 132)}, self.cases)
            performance.update(path=".github/workflows/pipeline-performance.yml", head_sha=report["identity"]["code_sha"])
            output = base / "test-delivery"
            with patch.object(actions_watch, "api", return_value=performance) as lookup, \
                    patch.object(actions_watch, "artifact", return_value=report), \
                    patch.object(actions_watch, "latest_state", side_effect=AssertionError("Scheduled state read")):
                actions_watch.prepare_test(output, REPOSITORY, performance["id"], None)
            lookup.assert_called_once_with(REPOSITORY, f"runs/{performance['id']}/attempts/1")

            card = catalog.read_json(output / "card.json")["card"]
            self.assertEqual(f"{notifications.CARD_LABEL}\uff08\u6d4b\u8bd5\uff09", card["header"]["title"]["content"])
            body = card["elements"]
            self.assertIn("\u624b\u52a8\u9a8c\u6536", body[0]["content"])
            self.assertIn("\u7591\u4f3c\u56de\u9000\u793a\u4f8b", body[0]["content"])
            self.assertEqual(f"https://github.com/{REPOSITORY}/actions/runs/{performance['id']}/attempts/1",
                             body[1]["actions"][0]["url"])
            intent = catalog.read_json(output / "next-state.json")
            self.assertEqual(report["github_attempt"], intent["report"])
            self.assertEqual(catalog.digest(report), intent["report_sha256"])
            self.assertEqual(catalog.digest(catalog.read_json(output / "card.json")), intent["card_sha256"])
            with patch.object(actions_watch, "urlopen", return_value=BytesIO(b'{"code":0}')):
                actions_watch.send(output, "https://example.invalid/test")
            self.assertEqual({"status": "accepted", "intent_sha256": catalog.digest(intent)},
                             catalog.read_json(output / "delivery.json"))
            with patch.object(actions_watch, "api", return_value={**performance, "head_sha": "different"}), \
                    patch.object(actions_watch, "artifact", return_value=report):
                with self.assertRaisesRegex(ValueError, "no verified performance report"):
                    actions_watch.prepare_test(output, REPOSITORY, performance["id"], None)

    def test_sequence_uses_receipts_for_retry_dedup_escalation_and_one_recovery(self):
        sequence = [
            ("normal", (105, 106), None), ("observe", (117, 118), None), ("improved", (82, 86), None),
            ("within-minimum", (122, 122), None), ("insufficient", "insufficient", None),
            ("initial-rejected", (132, 134), 1), ("initial-accepted", (132, 134), 0),
            ("unchanged", (132, 134), None), ("one-spike", (132, 190), None),
            ("worse", (171, 172), 0), ("incompatible", "incompatible", None),
            ("observe-again", (115, 118), None), ("recovered", (99, 100), 0),
            ("still-healthy", (99, 100), None),
        ]
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            state = {"active": {}, "updated_at": "2026-11-09T00:00:00+00:00"}
            for index, (label, sample, code) in enumerate(sequence):
                with self.subTest(label=label):
                    nightly, performance, now = scheduled(10 + index)
                    report = raw_results(base / label / "inputs", nightly, performance, {CASE_IDS[4]: sample}, self.cases)
                    output = base / label / "output"
                    self.prepare(output, report, nightly, performance, now, state)
                    self.assertEqual(code is not None, (output / "card.json").exists())
                    if code is None:
                        continue
                    content = catalog.read_json(output / "card.json")["card"]["elements"][0]["content"]
                    if label == "recovered":
                        self.assertIn("**\u6062\u590d** \u7528\u4f8b\u6027\u80fd 1 \u9879", content)
                    self.assertNotIn("<at", content)
                    proposed = catalog.read_json(output / "next-state.json")
                    self.assertEqual({"pending": {}, **state}, proposed["previous"])
                    with patch.object(actions_watch, "urlopen", return_value=BytesIO(json.dumps({"code": code}).encode())):
                        if code == 1:
                            with self.assertRaisesRegex(ValueError, "did not accept"):
                                actions_watch.send(output, "https://example.invalid")
                            self.assertFalse((output / "state.json").exists())
                        else:
                            actions_watch.send(output, "https://example.invalid")
                            state = catalog.read_json(output / "state.json")
                            self.assertNotIn("previous", state)
                            self.assertEqual({k: v for k, v in proposed.items() if k != "previous"}, state)
                    receipt = catalog.read_json(output / "delivery.json")
                    self.assertEqual("accepted" if code == 0 else "rejected", receipt["status"])
                    self.assertEqual(catalog.digest(proposed), receipt["intent_sha256"])
            self.assertEqual({}, state["active"])

    def test_independent_observation_and_recovery_require_the_original_scheduled_attempt(self):
        nightly, run, now = scheduled(21)
        due = now.replace(hour=10, minute=0, second=0, microsecond=0)
        self.assertEqual("awaiting-nightly", actions_health.assess(due + timedelta(hours=14), [], [], {})["status"])
        self.assertEqual("missing-nightly", actions_health.assess(due + timedelta(hours=16), [], [], {})["status"])
        late = {**nightly, "created_at": (due + timedelta(hours=14, minutes=35)).isoformat(), "status": "in_progress"}
        self.assertEqual("nightly-running", actions_health.assess(due + timedelta(hours=15), [late], [], {})["status"])

        with tempfile.TemporaryDirectory() as directory:
            report = raw_results(Path(directory), nightly, run, {CASE_IDS[0]: (100, 100)}, self.cases)
        observations = [
            ([], {}, "missing-handoff"),
            ([{**run, "status": "queued"}], {}, "performance-queued"),
            ([{**run, "status": "in_progress"}], {}, "performance-running"),
            ([{**run, "status": "in_progress", "run_started_at": nightly["created_at"]}],
             {}, "performance-running"),
            ([run], {}, "report-missing"),
            ([run], {run["id"]: dict(report, github_attempt={"run_id": run["id"], "attempt": 2})}, "report-missing"),
            ([run], {run["id"]: dict(report, workflow=dict(report["workflow"], scope="ids"))}, "report-missing"),
            ([run], {run["id"]: report}, "reported"),
        ]
        state = {}
        outcomes = []
        for runs, reports, expected in observations:
            observed = actions_health.assess(now, [nightly], runs, reports)
            self.assertEqual(expected, observed["status"])
            notices, state = notifications.changes(state, *notifications.signals(observed))
            outcomes.extend((item["reason"], item.get("recovered", False)) for item in notices)
        self.assertEqual([("missing-handoff", False), ("report-missing", False), ("report-missing", True)], outcomes)
        repeated = actions_health.assess(now, [nightly], [run], {run["id"]: report})
        self.assertEqual(([], {}), notifications.changes(state, *notifications.signals(repeated)))
        expired = actions_health.assess(now + timedelta(hours=7), [nightly], [{**run, "status": "in_progress"}], {})
        self.assertEqual("performance-expired", expired["status"])

    def test_managed_poll_preserves_a_previous_schedule_during_cutover(self):
        nightly, performance, now = scheduled(21)
        observed = actions_health.observations(now, [nightly], [performance], {}, daily={})
        legacy = next(item for item in observed if item['nightly'] is not None)
        self.assertEqual(nightly['id'], legacy['nightly']['id'])
        self.assertEqual('report-missing', legacy['status'])

    def test_old_daily_handoff_keeps_budget_and_report_observation(self):
        nightly, performance, now = scheduled(21)
        repo = {'id': 42, 'default_branch': 'main'}
        control = actions_watch.nightly_batch_control
        old_slot = '2026-11-18'
        nightly.update(path=control.WORKFLOW, daily_slot=old_slot, tested_sha='a' * 40)
        performance.update(path=control.PERFORMANCE, event='workflow_dispatch',
                           actor={'login': 'github-actions[bot]'}, head_branch='main',
                           head_repository={'id': 42}, status='in_progress')
        claim = ({'run': performance['id'], 'basic': nightly['id']}, nightly['tested_sha'])
        with patch.object(control, 'basic_terminal', return_value=nightly), \
                patch.object(control, 'latest_performance_claim', side_effect=[
                    (2, ({'run': 9}, nightly['tested_sha'])), OSError('unavailable claim'), (2, claim)]):
            self.assertEqual({}, actions_watch.recovered_daily_roots('o/r', repo, now, [performance]))
            deferred = dict(performance, id=90001)
            daily = actions_watch.recovered_daily_roots('o/r', repo, now, [deferred, performance])
        self.assertEqual(performance['id'], daily[old_slot]['performance_run_id'])
        expired_at = actions_health.workflow_deadline(performance) + timedelta(seconds=1)
        expired = actions_health.observations(expired_at, [], [performance], {}, daily=daily)[-1]
        self.assertEqual('performance-expired', expired['status'])
        completed = dict(performance, status='completed')
        observations = actions_health.observations(now, [], [completed], {}, daily=daily)
        older = actions_health.select_observation(observations, {})
        self.assertEqual('report-missing', older['status'])
        self.assertEqual(completed['id'], older['performance']['id'])
        state = {older['due_at']: actions_health.observation_marker(older)}
        self.assertNotEqual(older['due_at'], actions_health.select_observation(observations, state)['due_at'])

    def test_recovery_and_dedup_are_scoped_to_conditions_and_comparison_reference(self):
        nightly, run, _ = scheduled(21)
        case = CASE_IDS[4]
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            state = {}
            for index, (cpu_count, reference, values, expected) in enumerate((
                    (4, 100, (133, 134), [False]),
                    (8, 100, (99, 100), []),
                    (4, 150, (181, 184), [False]),
                    (4, 150, (149, 150), [True]),
                    (4, 100, (99, 100), [True]),
            )):
                report = raw_results(base / str(index), nightly, run, {case: values}, self.cases,
                                     cpu_count=cpu_count, reference=reference)
                notices, state = notifications.changes(state, *notifications.signals({
                    "status": "reported", "report": report,
                }))
                self.assertEqual(expected, [item.get("recovered", False) for item in notices])
            self.assertEqual({}, state)

    def test_memory_growth_and_retention_use_comparable_samples_and_are_regressions(self):
        nightly, run, _ = scheduled(21)
        with tempfile.TemporaryDirectory() as directory:
            for seconds, expected in (
                    (5, {"steady.rss_growth_kib_per_second", "lifecycle.idle_rss_retained_kib"}),
                    (10, {"steady.rss_growth_kib_per_second"}),
            ):
                with self.subTest(idle_seconds=seconds):
                    report = raw_results(Path(directory) / str(seconds), nightly, run,
                                         {CASE_IDS[4]: (100, 100)}, self.cases,
                                         baseline_memory=memory_observation(40, 5),
                                         observed_memory=memory_observation(70, seconds))
                    active, _ = notifications.signals({"status": "reported", "report": report})
                    self.assertEqual({"comparison"}, {item["kind"] for item in active.values()})
                    self.assertEqual(expected, {item["metric"]["metric"] for item in active.values()})
                    self.assertEqual({"completed": 1}, report["case_counts"])

    def test_original_attempt_is_monitored_after_the_next_schedule_slot(self):
        nightly, run, _ = scheduled(21)
        started = datetime.fromisoformat("2026-11-22T04:00:00+00:00")
        late = {**run, "status": "in_progress", "run_started_at": started.isoformat()}
        next_nightly, _, _ = scheduled(22)
        for hour, minute, expected in ((9, 59, "performance-running"), (10, 1, "performance-running"),
                                       (11, 1, "performance-expired")):
            now = started.replace(hour=hour, minute=minute)
            outcome = actions_health.assess(now, [nightly, next_nightly], [late], {})
            self.assertEqual(expected, outcome["status"])
            self.assertEqual(run["id"], outcome["performance"]["id"])
        late.update(status="completed", updated_at=now.isoformat())
        outcome = actions_health.assess(now, [nightly, next_nightly], [late], {})
        self.assertEqual("performance-expired", outcome["status"])
        self.assertEqual("performance-expired", notifications.signals(outcome)[0]["workflow"]["reason"])
        with tempfile.TemporaryDirectory() as directory:
            report = raw_results(Path(directory), nightly, late, {CASE_IDS[0]: (100, 100)}, self.cases)
        outcome = actions_health.assess(now, [nightly, next_nightly], [late], {late["id"]: report})
        self.assertEqual("performance-expired", outcome["status"])
        self.assertIs(report, outcome["report"])

    def test_overlapping_terminal_runs_reconcile_in_slot_order_through_prepare(self):
        old_nightly, old_run, _ = scheduled(21)
        old_run.update(created_at="2026-11-22T03:59:30Z", run_started_at="2026-11-22T04:00:00Z",
                       updated_at="2026-11-22T11:01:00Z")
        new_nightly, new_run, _ = scheduled(22)
        new_nightly.update(created_at="2026-11-22T10:03:00Z", updated_at="2026-11-22T10:10:00Z")
        new_run.update(created_at="2026-11-22T10:11:00Z", run_started_at="2026-11-22T10:11:00Z",
                       updated_at="2026-11-22T10:50:00Z")
        now = datetime.fromisoformat("2026-11-22T11:05:00+00:00")
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            reports = {
                old_run["id"]: raw_results(base / "old-report", old_nightly, old_run, {CASE_IDS[0]: (100, 100)},
                                           self.cases, missing=True),
                new_run["id"]: raw_results(base / "new-report", new_nightly, new_run, {CASE_IDS[0]: (100, 100)},
                                           self.cases),
            }
            state = {"active": {}, "updated_at": now.isoformat()}
            for index, (expected_run, send) in enumerate(((old_run, True), (new_run, True), (new_run, False))):
                output = base / f"observation-{index}"
                with patch.object(actions_watch, "api", side_effect=[
                    {"workflow_runs": [new_nightly, old_nightly]}, {"workflow_runs": []}, {"workflow_runs": []}, {"workflow_runs": [new_run, old_run]},
                ]), patch.object(actions_watch, "artifact", side_effect=lambda _, run, *args: reports[run["id"]]), \
                        patch.object(actions_watch, "latest_state", return_value=state):
                    actions_watch.prepare(output, REPOSITORY, "main", now=now)
                outcome = catalog.read_json(output / "health.json")
                self.assertEqual(expected_run["id"], outcome["performance_run_id"])
                self.assertEqual(["reported", "performance-expired"],
                                 [item["status"] for item in outcome["observations"]])
                self.assertEqual(send, (output / "card.json").exists())
                if send:
                    content = catalog.read_json(output / "card.json")["card"]["elements"][0]["content"]
                    self.assertIn("\u6027\u80fd\u6d4b\u8bd5\u8d85\u65f6" if index == 0 else "**\u6062\u590d** \u6d41\u7a0b", content)
                    with patch.object(actions_watch, "urlopen", return_value=BytesIO(b'{"code":0}')):
                        actions_watch.send(output, "https://example.invalid")
                    state = catalog.read_json(output / "state.json")
            self.assertEqual({}, state["active"])

    def test_unsettled_prior_slot_is_reconciled_after_the_schedule_boundary(self):
        nightly, run, _ = scheduled(21)
        run.update(created_at="2026-11-22T03:59:30Z", run_started_at="2026-11-22T04:00:00Z",
                   updated_at="2026-11-22T09:59:00Z")
        now = datetime.fromisoformat("2026-11-22T10:07:00+00:00")
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            report = raw_results(base / "report", nightly, run, {CASE_IDS[4]: (130, 131)}, self.cases)
            with patch.object(actions_watch, "api", side_effect=[
                {"workflow_runs": [nightly]}, {"workflow_runs": []}, {"workflow_runs": []}, {"workflow_runs": [run]},
            ]), patch.object(actions_watch, "artifact", return_value=report) as fetch, \
                    patch.object(actions_watch, "latest_state",
                                 return_value={"active": {}, "updated_at": now.isoformat()}):
                actions_watch.prepare(base / "health", REPOSITORY, "main", now=now)
            fetch.assert_called_once_with(REPOSITORY, run, "performance-report-1", "report.json")
            state = catalog.read_json(base / "health/next-state.json")
            self.assertEqual(["reported"], [slot["status"] for slot in state["settled_slots"].values()])
            observed = actions_health.observations(now, [nightly], [run], {run["id"]: report})
            self.assertEqual("awaiting-nightly",
                             actions_health.select_observation(observed, state["settled_slots"])["status"])

        nightly["updated_at"] = "2026-11-22T09:50:00Z"
        self.assertEqual("awaiting-handoff",
                         actions_health.assess(now - timedelta(minutes=10), [nightly], [], {})["status"])
        self.assertEqual("missing-handoff", actions_health.assess(now, [nightly], [], {})["status"])

    def test_later_attempt_with_removed_report_requires_evidence_of_first_upload(self):
        nightly, original, now = scheduled(21)
        later = {**original, "run_attempt": 3}
        upload = {"name": "Upload the report", "conclusion": "success"}
        jobs = [{"name": "report", "conclusion": "failure", "steps": [upload]}]
        active = {"workflow": {"kind": "workflow", "reason": "missing-handoff"}}
        report_endpoint = f"runs/{original['id']}/artifacts?name=performance-report-1&per_page=20"
        cases = [
            ([], jobs, "report-removed-after-rerun"),
            ([], [{**jobs[0], "steps": [{**upload, "conclusion": "failure"}]}], "report-missing"),
            ([{"name": "performance-report-1", "expired": True}], jobs, "report-missing"),
        ]
        with tempfile.TemporaryDirectory() as directory:
            for index, (artifacts, first_jobs, status) in enumerate(cases):
                with self.subTest(status=status, inventory=artifacts):
                    responses = {
                        f"runs/{original['id']}/attempts/1": original,
                        report_endpoint: {"artifacts": artifacts},
                        f"runs/{original['id']}/attempts/1/jobs?per_page=100": {"jobs": first_jobs},
                    }

                    def query(_, path):
                        if path.startswith(("workflows/nightly-feature-test", "workflows/nightly-basic-test")):
                            return {"workflow_runs": []}
                        if path.startswith("workflows/nightly"):
                            return {"workflow_runs": [nightly]}
                        if path.startswith("workflows/pipeline-performance"):
                            return {"workflow_runs": [later]}
                        return responses[path]

                    output = Path(directory) / str(index)
                    with patch.object(actions_watch, "api", side_effect=query), \
                            patch.object(actions_watch, "latest_state",
                                         return_value={"active": active, "updated_at": now.isoformat()}):
                        actions_watch.prepare(output, REPOSITORY, "main", now=now)
                    health = catalog.read_json(output / "health.json")
                    self.assertEqual(status, health["status"])
                    self.assertEqual(original["id"], health["performance_run_id"])
                    if status == "report-removed-after-rerun":
                        self.assertFalse((output / "card.json").exists())
                        state = catalog.read_json(output / "state.json")
                        self.assertEqual(active, state["active"])
                        self.assertEqual([status], [slot["status"] for slot in state["settled_slots"].values()])
                    else:
                        card = catalog.read_json(output / "card.json")
                        self.assertIn("\u672c\u6b21\u8fd0\u884c\u7f3a\u5c11\u62a5\u544a", card["card"]["elements"][0]["content"])

    def test_archive_disappearance_rechecks_inventory_and_first_upload(self):
        nightly, original, now = scheduled(21)
        later = {**original, "run_attempt": 2}
        archive = {"id": 10, "name": "performance-report-1", "expired": False, "size_in_bytes": 10,
                   "workflow_run": {"id": original["id"], "head_sha": original["head_sha"]},
                   "created_at": original["run_started_at"]}
        first_jobs = [{"name": "report", "steps": [{"name": "Upload the report", "conclusion": "success"}]}]
        for status, rerun_listed, after_download, removed in (
            (410, True, [], True),
            (404, True, [], True),
            (404, False, [later], True),
            (404, False, [original], False),
            (404, True, [{"artifacts": [archive]}], False),
            (403, True, [], False),
        ):
            with self.subTest(status=status, rerun_listed=rerun_listed, removed=removed, latest=after_download), \
                    tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "health"
                responses = [{"workflow_runs": [nightly]}, {"workflow_runs": []}, {"workflow_runs": []}, {"workflow_runs": [later if rerun_listed else original]}]
                if rerun_listed:
                    responses.append(original)
                responses.extend([{"artifacts": [archive]}, *after_download])
                if removed:
                    responses.extend([{"artifacts": []}, {"jobs": first_jobs}])
                failure = subprocess.CalledProcessError(1, "gh", stderr=f"gh: failed (HTTP {status})\n".encode())
                with patch.object(actions_watch, "api", side_effect=responses) as query, \
                        patch.object(actions_watch.subprocess, "check_output", side_effect=failure), \
                        patch.object(actions_watch, "latest_state",
                                     return_value={"active": {}, "updated_at": now.isoformat()}):
                    if removed:
                        actions_watch.prepare(output, REPOSITORY, "main", now=now)
                        health = catalog.read_json(output / "health.json")
                        self.assertEqual("report-removed-after-rerun", health["status"])
                        self.assertFalse((output / "card.json").exists())
                    else:
                        actions_watch.prepare(output, REPOSITORY, "main", now=now)
                        health = catalog.read_json(output / "health.json")
                        self.assertEqual("report-unreadable", health["status"])
                        self.assertEqual([original["id"]], [item["run_id"] for item in health["report_errors"]])
                        self.assertFalse((output / "card.json").exists())
                        if (output / "state.json").exists():
                            state = catalog.read_json(output / "state.json")
                            self.assertEqual({}, state["settled_slots"])
                    self.assertEqual(len(responses), query.call_count)

    def test_failed_recent_root_is_unknown_while_the_other_root_is_observed(self):
        now = datetime.fromisoformat("2026-11-22T11:05:00+00:00")
        due = actions_health.nightly_chain.daily_due(now)
        current_slot = actions_health.nightly_chain.business_date(due)
        previous_slot = actions_health.nightly_chain.business_date(due - timedelta(days=1))
        healthy_root = {"id": 210, "status": "completed"}
        with tempfile.TemporaryDirectory() as directory:
            event = Path(directory) / "event.json"
            runner.write_json(event, {"repository": {"id": 42, "default_branch": "main"}})
            failure = subprocess.CalledProcessError(1, "gh", stderr=b"Not Found (HTTP 404)")
            with patch.dict(actions_watch.os.environ, {"GITHUB_EVENT_PATH": str(event)}), \
                    patch.object(actions_watch.nightly_batch_control, "track_batch",
                                 side_effect=[failure, healthy_root]) as lookup:
                daily = actions_watch.daily_roots(REPOSITORY, "main", now)
        self.assertEqual(2, lookup.call_count)
        self.assertEqual("unknown", daily[current_slot]["status"])
        self.assertIn("CalledProcessError", daily[current_slot]["lookup_error"])
        self.assertEqual(healthy_root, daily[previous_slot])
        observed = actions_health.assess_slot(now, due, [], [], {}, daily=daily)
        self.assertEqual("nightly-unreadable", observed["status"])
        self.assertEqual(({}, set()), notifications.signals(observed))

    def test_malformed_nested_report_identity_is_rejected_without_raising(self):
        nightly, performance, _ = scheduled(22)
        with tempfile.TemporaryDirectory() as directory:
            report = raw_results(Path(directory), nightly, performance, {CASE_IDS[4]: (130, 132)}, self.cases)
        self.assertTrue(actions_health.matching_report(report, performance, nightly))
        for timing in (None, [], {"nightly": ["invalid"]}):
            with self.subTest(timing=timing):
                malformed = dict(report, workflow=dict(report["workflow"], timing=timing))
                self.assertFalse(actions_health.matching_report(malformed, performance, nightly))

    def test_unreadable_recovered_report_does_not_hide_the_current_report(self):
        nightly, performance, now = scheduled(22)
        old_nightly = dict(nightly, id=180)
        old_run = dict(performance, id=181, display_title="Pipeline Performance | Nightly 180/1")
        old_due = actions_health.nightly_chain.daily_due(now) - timedelta(days=3)
        current_due = actions_health.nightly_chain.daily_due(now)
        initial = [
            actions_health.outcome(current_due, "report-missing", nightly=nightly, performance=performance),
            actions_health.outcome(current_due - timedelta(days=1), "awaiting-nightly"),
            actions_health.outcome(old_due, "performance-expired", nightly=old_nightly, performance=old_run),
        ]
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            report = raw_results(base / "report", nightly, performance, {CASE_IDS[4]: (130, 132)}, self.cases)
            def observations(*args, **kwargs):
                values = copy.deepcopy(initial)
                for item in values:
                    if item["performance"] is not None and item["performance"]["id"] in args[3]:
                        item.update(status="reported", report=args[3][item["performance"]["id"]])
                return values
            def artifact(_, run, *args):
                if run["id"] == old_run["id"]:
                    raise subprocess.CalledProcessError(1, "gh", stderr=b"Not Found (HTTP 404)")
                return report
            with patch.object(actions_watch, "workflow_runs", side_effect=[[], [], [], [performance, old_run]]), \
                    patch.object(actions_watch.actions_health, "observations", side_effect=observations), \
                    patch.object(actions_watch, "previous_budget_cancellations", return_value={}), \
                    patch.object(actions_watch, "api", return_value=old_run), \
                    patch.object(actions_watch, "artifact", side_effect=artifact), \
                    patch.object(actions_watch, "latest_state", return_value={"active": {}, "updated_at": now.isoformat()}):
                actions_watch.prepare(base / "health", REPOSITORY, "main", now=now)
            health = catalog.read_json(base / "health/health.json")
            self.assertEqual(performance["id"], health["performance_run_id"])
            self.assertEqual("reported", health["status"])
            self.assertEqual("report-unreadable", health["observations"][-1]["status"])
            self.assertEqual(old_run["id"], health["report_errors"][0]["run_id"])
            self.assertTrue((base / "health/card.json").exists())
            state = catalog.read_json(base / "health/next-state.json")
            self.assertNotIn(old_due.isoformat(), state["settled_slots"])
            self.assertIn(current_due.isoformat(), state["settled_slots"])

    def test_scheduled_card_requires_a_persisted_notification_intent(self):
        workflow = (Path(__file__).resolve().parents[3] / ".github/workflows/pipeline-performance-health.yml").read_text()
        intent = workflow.split("name: performance-notification-intent", 1)[0].rsplit("- uses:", 1)[1]
        send = workflow.split("- name: Deliver scheduled notifications", 1)[1].split("env:", 1)[0]
        self.assertIn("id: notification-intent", intent)
        self.assertIn("steps.notification-intent.outcome == 'success'", send)
        self.assertIn("steps.health.outcome == 'success'", send)

    def test_card_translates_failures_and_keeps_unrecognized_diagnostics_in_the_report(self):
        case = "js.snapshot.basic.large"
        report = {"selected_ids": [case], "case_counts": {"failed": 1}, "errors": [
            {"reason": "Maven preparation failed (Maven Central returned HTTP 429 during dependency resolution)"}]}
        health = {"status": "reported", "report": report, "due_at": "2026-12-21T01:06:00+08:00"}
        failure = {"kind": "execution", "case_id": case, "stage": "initial-state",
                   "context": {"suites": ["operators"], "scenario": "Run a script"},
                   "reason": "could not read the status of perf_copy: expected HTTP 200, got 500 - raw detail"}
        for reason, expected in ((failure["reason"], "\u8bfb\u53d6\u4efb\u52a1\u72b6\u6001\u5931\u8d25\uff08\u72b6\u6001\u7801 500\uff09"),
                                 ("unexpected driver detail", "\u8bf7\u67e5\u770b\u8fd0\u884c\u8be6\u60c5")):
            with self.subTest(reason=reason):
                card = notifications.card(health, [dict(failure, reason=reason)], "https://example.com")
                text = card["card"]["elements"][0]["content"]
                self.assertIn("\u4f9d\u8d56\u4e0b\u8f7d\u88ab\u9650\u6d41\uff08\u72b6\u6001\u7801 429\uff09", text)
                self.assertIn("\u811a\u672c · \u5168\u91cf · \u57fa\u7840 · \u5927\u89c4\u6a21", text)
                self.assertIn(expected, text)
                self.assertNotRegex(text, "[A-Za-z]")

    def test_case_names_distinguish_join_profiles_and_unknown_cases_without_raw_text(self):
        cases = ["join.live.basic.standard", "join.live.late-dimension.standard", "future.live.basic.standard"]
        report = {"selected_ids": cases}
        names = [notifications.case_label(case, report) for case in cases]
        self.assertEqual(["\u5173\u8054 · \u5b9e\u65f6\u589e\u91cf · \u57fa\u7840 · \u6807\u51c6\u89c4\u6a21", "\u5173\u8054 · \u5b9e\u65f6\u589e\u91cf · \u7ef4\u8868\u8fdf\u5230 · \u6807\u51c6\u89c4\u6a21",
                          "\u6d4b\u8bd5\u6e05\u5355\u7b2c 3 \u9879"], names)

    def test_missing_basic_and_missing_performance_identify_the_missing_run(self):
        for status, message in (("missing-basic", "\u672a\u627e\u5230\u5339\u914d\u7684\u57fa\u7840\u6d4b\u8bd5"),
                                ("missing-handoff", "\u6027\u80fd\u6d4b\u8bd5\u672a\u542f\u52a8")):
            health = {"status": status, "due_at": "2026-12-21T01:06:00+08:00"}
            card = notifications.card(health, [], "https://example.com")
            self.assertIn(message, card["card"]["elements"][0]["content"])

    def test_one_formal_comparison_gap_creates_a_delivery_without_a_regression(self):
        case_id = "filter.snapshot.basic.large"
        report = {"errors": [], "case_counts": {"completed": 1}, "selected_ids": [case_id],
                  "case_context": {case_id: {"suites": ["operators"], "version": 2, "profile": "large"}},
                  "case_verdicts": {case_id: {"execution": "completed", "comparison": "unavailable", "metrics": []}},
                  "snapshot_coverage": {case_id: {"comparable": False, "complete": False,
                                                 "automatic_verdict": False, "reasons": ["reference-unavailable"]}},
                  "environment": "fixture", "results": []}
        health = {"status": "reported", "report": report, "due_at": "2026-12-07T01:06:00+08:00"}
        active, _ = notifications.signals(health)
        self.assertEqual({f"comparison-gap:{case_id}"}, set(active))
        card = notifications.card(health, list(active.values()), "https://example.com")["card"]["elements"][0]["content"]
        self.assertIn("\u65e0\u6cd5\u6bd4\u5bf9 1", card)
        self.assertIn("\u6682\u65e0\u53ef\u81ea\u52a8\u5224\u5b9a\u7684\u7528\u4f8b", card)
        report["snapshot_coverage"][case_id]["reasons"].extend(["environment-mismatch", "unknown-cause"])
        active, _ = notifications.signals(health)
        text = notifications.card(health, list(active.values()), "https://example.com")["card"]["elements"][0]["content"]
        self.assertIn("\u7f3a\u5c11\u5339\u914d\u7684\u53c2\u8003\u6570\u636e · \u6d4b\u8bd5\u73af\u5883\u4e0d\u5339\u914d · \u8bf7\u67e5\u770b\u8fd0\u884c\u8be6\u60c5", text)
        self.assertNotIn("unknown-cause", text)
        report["snapshot_coverage"][case_id].update(comparable=True, complete=True, reasons=[])
        self.assertEqual({}, notifications.signals(health)[0])

    def test_registered_run_still_appears_in_health_without_a_second_sender(self):
        nightly, run, now = scheduled(21)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            event = root / "event.json"
            runner.write_json(event, {"repository": {}})
            report = raw_results(root / "inputs", nightly, run, {CASE_IDS[4]: (175, 180)}, self.cases)
            self.assertTrue(notifications.signals({"status": "reported", "report": report})[0])
            with patch.dict(actions_watch.os.environ, {"GITHUB_EVENT_PATH": str(event)}), \
                    patch.object(actions_watch, "workflow_runs", side_effect=[[nightly], [], [], [run], []]), \
                    patch.object(actions_watch, "daily_roots", return_value={}), \
                    patch.object(actions_watch, "previous_budget_cancellations", return_value={}), \
                    patch.object(actions_watch, "read_scheduled_report", return_value=(report, False)), \
                    patch.object(actions_watch, "latest_state", return_value={"active": {}, "updated_at": now.isoformat()}), \
                    patch.object(actions_delivery.control, "record", return_value=({}, run["head_sha"])):
                output = root / "health"
                actions_watch.prepare(output, REPOSITORY, "main", now=now, managed=True)
            self.assertEqual("reported", catalog.read_json(output / "health.json")["status"])
            self.assertFalse((output / "card.json").exists())

    def test_saved_results_deliver_each_daily_run_after_the_old_window_and_retry(self):
        control = actions_delivery.control
        repository = {"id": 42, "default_branch": "main"}
        tags, runs = {}, {}

        def refs(_, path):
            prefix = "refs/" + path.removeprefix("git/matching-refs/")
            return [{"ref": "refs/tags/" + tag} for tag in tags if ("refs/tags/" + tag).startswith(prefix)]

        def publish(_, tag, value, sha):
            return tags.setdefault(tag, (value, sha))

        cases = (
            (20, (175, 180), {}, "\u5b8c\u6210\u8017\u65f6"),
            (21, (175, 180), {}, "\u5b8c\u6210\u8017\u65f6"),
            (22, (100, 100), {"failures": True}, "\u76ee\u6807\u952e\u4e0d\u4e00\u81f4"),
            (23, (100, 100), {"baseline_memory": memory_observation(40, 5),
                             "observed_memory": memory_observation(70, 15)}, "\u5185\u5b58"),
            (24, (100, 100), {}, "\u6267\u884c"),
        )
        webhook = "https://example.invalid/webhook"
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(control, "record", side_effect=lambda _, tag: tags.get(tag)), \
                patch.object(control, "publish", side_effect=publish), \
                patch.object(actions_delivery.chain, "api", side_effect=refs), \
                patch.object(actions_watch, "api", side_effect=lambda _, path: runs[int(path.split("/")[1])]), \
                patch.object(actions_watch, "urlopen") as send, \
                patch.object(actions_watch, "read_scheduled_report") as read_artifact:
            expected = []
            for day, samples, options, text in cases:
                nightly, completed, now = scheduled(day)
                run_id = completed["id"]
                completed.update(path=control.PERFORMANCE, head_branch="main", head_repository={"id": 42})
                runs[run_id] = dict(completed, status="in_progress")
                actions_delivery.register(REPOSITORY, run_id, nightly["id"], f"2026-11-{day}", completed["head_sha"])
                folder = Path(directory) / str(run_id)
                report = raw_results(folder, nightly, completed, {CASE_IDS[4]: samples}, self.cases, **options)
                report_path = folder / "report.json"
                runner.write_json(report_path, report)
                actions_delivery.snapshot(REPOSITORY, repository, run_id, report_path, now)
                report_path.unlink()
                card = tags[actions_delivery.key("result", run_id)][0]["card"]
                self.assertIsNotNone(card, f"Daily run {run_id} must publish a report card")
                content = card["card"]["elements"][0]["content"].replace(r"\_", "_")
                self.assertIn(text, content)
                self.assertEqual(f"https://github.com/{REPOSITORY}/actions/runs/{run_id}/attempts/1",
                                 card["card"]["elements"][1]["actions"][0]["url"])
                expected.append(run_id)
                self.assertEqual("running", actions_delivery.deliver_one(REPOSITORY, repository, run_id, webhook, now))
                runs[run_id] = completed

            self.assertEqual("unregistered", actions_delivery.deliver_one(REPOSITORY, repository, 9000, webhook, now))
            send.side_effect = [TimeoutError(), *(BytesIO(b'{"code":0}') for _ in expected)]
            self.assertIsNone(tags.get(actions_delivery.key("done", expected[0])))
            with self.assertRaisesRegex(ValueError, "Feishu receipt unavailable"):
                actions_delivery.deliver_one(REPOSITORY, repository, expected[0], webhook, now)
            self.assertIsNone(tags.get(actions_delivery.key("done", expected[0])))

            later = now + timedelta(days=100)
            actions_delivery.reconcile(REPOSITORY, repository, webhook, later)
            self.assertEqual(len(expected) + 1, send.call_count)
            for run_id in expected:
                receipt, _ = tags[actions_delivery.key("done", run_id)]
                self.assertEqual("accepted", receipt["status"])
                self.assertEqual("settled", actions_delivery.deliver_one(REPOSITORY, repository, run_id, webhook, later))
            actions_delivery.reconcile(REPOSITORY, repository, webhook, later)
            self.assertEqual(len(expected) + 1, send.call_count)
            read_artifact.assert_not_called()

    def test_published_recovery_delivers_before_the_workflow_completes(self):
        control = actions_delivery.control
        nightly, run, now = scheduled(21)
        run_id = run["id"]
        repository = {"id": 42, "default_branch": "main"}
        run.update(path=control.PERFORMANCE, head_branch="main", head_repository={"id": 42},
                   event="workflow_dispatch", status="in_progress")
        tags = {}
        webhook = "https://example.invalid/webhook"
        args = (REPOSITORY, repository, run_id, webhook, now)

        def publish(_, key, value, sha):
            return tags.setdefault(key, (value, sha))

        with tempfile.TemporaryDirectory() as directory, \
                patch.object(control, "record", side_effect=lambda _, key: tags.get(key)), \
                patch.object(control, "publish", side_effect=publish), \
                patch.object(actions_watch, "api", return_value=run), \
                patch.object(actions_watch, "read_scheduled_report") as read_artifact, \
                patch.object(actions_watch, "urlopen", return_value=BytesIO(b'{"code":0}')) as send:
            with self.assertRaisesRegex(ValueError, "no Nightly registration"):
                actions_delivery.deliver_one(*args, published_report=True)
            actions_delivery.register(REPOSITORY, run_id, nightly["id"], "2026-11-21", run["head_sha"])
            with self.assertRaisesRegex(ValueError, "no saved notification result"):
                actions_delivery.deliver_one(*args, published_report=True)
            send.assert_not_called()

            folder = Path(directory)
            report = raw_results(folder / "inputs", nightly, run, {CASE_IDS[4]: (175, 180)}, self.cases)
            report_path = folder / "report.json"
            runner.write_json(report_path, report)
            actions_delivery.snapshot(REPOSITORY, repository, run_id, report_path, now)
            self.assertEqual("running", actions_delivery.deliver_one(*args))
            send.assert_not_called()

            event = folder / "event.json"
            runner.write_json(event, {"repository": repository})
            with patch.dict(actions_delivery.os.environ, {
                "GITHUB_REPOSITORY": REPOSITORY, "GITHUB_EVENT_PATH": str(event), "GITHUB_RUN_ID": str(run_id),
                "PERFORMANCE_FEISHU_WEBHOOK": webhook,
            }), patch.object(actions_delivery.sys, "argv", ["actions_delivery.py", "--published-report"]):
                self.assertEqual(0, actions_delivery.main())
            result, sha = tags[actions_delivery.key("result", run_id)]
            self.assertEqual(result["card"], json.loads(send.call_args.args[0].data))
            self.assertEqual(({"status": "accepted", "result_sha256": catalog.digest(result)}, sha),
                             tags[actions_delivery.key("done", run_id)])

            run["status"] = "completed"
            self.assertEqual("settled", actions_delivery.deliver_one(*args))
            send.assert_called_once()
            read_artifact.assert_not_called()

    def test_missing_report_waits_for_indexing_and_writes_an_alert_on_generation_failure(self):
        control = actions_delivery.control
        nightly, run, now = scheduled(21)
        run_id = run["id"]
        repository = {"id": 42, "default_branch": "main"}
        run.update(path=control.PERFORMANCE, head_branch="main", head_repository={"id": 42})
        registration = {"nightly": nightly["id"], "date": "2026-11-21"}, run["head_sha"]
        published = {}

        def record(_, key):
            return registration if key == actions_delivery.key("registered", run_id) else published.get(key)

        def publish(_, key, value, sha):
            return published.setdefault(key, (value, sha))

        with patch.object(control, "record", side_effect=record), \
                patch.object(control, "publish", side_effect=publish), \
                patch.object(actions_watch, "api", return_value=run), \
                patch.object(actions_watch, "read_scheduled_report", return_value=({}, False)), \
                patch.object(control, "jobs", return_value=[{"name": "report", "status": "completed", "steps": [
                    {"name": "Upload the report", "conclusion": "failure"}]}]) as jobs, \
                patch.object(actions_watch, "urlopen", return_value=BytesIO(b'{"code":0}')) as send:
            self.assertEqual("awaiting-report", actions_delivery.deliver_one(REPOSITORY, repository, run_id,
                                                                            "https://example.invalid", now))
            jobs.assert_not_called()
            send.assert_not_called()
            self.assertEqual("accepted", actions_delivery.deliver_one(REPOSITORY, repository, run_id,
                                                                      "https://example.invalid",
                                                                      now + timedelta(minutes=20)))
            self.assertIn("\u672c\u6b21\u8fd0\u884c\u7f3a\u5c11\u62a5\u544a", json.loads(send.call_args.args[0].data)["card"]["elements"][0]["content"])

    def test_uncertain_alert_allows_an_independent_alert_and_clears_on_healthy_evidence(self):
        nightly, run, now = scheduled(21)
        initial = {"active": {}, "updated_at": now.isoformat()}
        attempted = {"active": {"workflow": {"kind": "workflow", "reason": "batch summary missing or unreadable"}},
                     "updated_at": now.isoformat()}
        unknown = {"status": "unknown", "intent_sha256": catalog.digest(attempted)}
        with patch.object(actions_watch, "latest_artifact", side_effect=[None, ({"id": 8}, {"id": 7})]), \
                patch.object(actions_watch, "artifact", side_effect=[attempted, unknown]):
            pending = actions_watch.latest_state(REPOSITORY, "main", now)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for index, missing in enumerate((True, False)):
                result = raw_results(root / f"report-{index}", nightly, run,
                                     {CASE_IDS[4]: (130, 132)}, self.cases, missing=missing)
                output = root / f"health-{index}"
                with patch.object(actions_watch, "api", side_effect=[
                    {"workflow_runs": [nightly]}, {"workflow_runs": []}, {"workflow_runs": []}, {"workflow_runs": [run]},
                ]), patch.object(actions_watch, "artifact", return_value=result), \
                        patch.object(actions_watch, "latest_state", return_value=pending):
                    actions_watch.prepare(output, REPOSITORY, "main", now=now)
                proposed = catalog.read_json(output / "next-state.json")
                keys = proposed["active"]
                self.assertEqual(1, len(keys))
                self.assertTrue(next(iter(keys)).startswith("comparison:"))
                self.assertEqual(attempted["active"] if missing else {}, proposed["pending"])

                if missing:
                    receipt = {"status": "rejected", "intent_sha256": catalog.digest(proposed)}
                    with patch.object(actions_watch, "latest_artifact", side_effect=[
                        ({"id": 5, "created_at": "2026-11-21T11:00:00Z"}, {"id": 4}),
                        ({"id": 10, "created_at": "2026-11-21T12:00:00Z"}, {"id": 9}),
                    ]), patch.object(actions_watch, "artifact", side_effect=[initial, proposed, receipt]):
                        pending = actions_watch.latest_state(REPOSITORY, "main", now)
                    self.assertEqual(attempted["active"], pending["pending"])
                    self.assertEqual({}, pending["active"])

    def test_known_rss_regression_remains_visible_without_primary_assessment(self):
        nightly, performance, _ = scheduled(21)
        case = CASE_IDS[4]
        with tempfile.TemporaryDirectory() as directory:
            result = raw_results(Path(directory), nightly, performance, {case: (100, 100)}, self.cases,
                                 baseline_memory=memory_observation(1, 15),
                                 observed_memory=memory_observation(70, 15))
            self.assertTrue(any("rss" in metric["metric"] and metric["status"] == "suspected-regression"
                                for metric in result["case_verdicts"][case]["metrics"]))
            result["snapshot_coverage"] = {
                case: {"complete": False, "comparable": False, "automatic_verdict": False,
                       "reasons": ["insufficient-snapshot-evidence"]}
            }
            summary = actions_report.summary(result, REPOSITORY)
            self.assertIn("**1 suspected regressions**", summary)
            self.assertIn("Regression assessment unavailable", summary)

    def test_legacy_ambiguous_case_delivery_binds_to_the_run_in_its_intent(self):
        nightly, run, now = scheduled(21)
        case = CASE_IDS[1]
        key = f"comparison-gap:{case}"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = raw_results(root / "input", nightly, run, {case: "incompatible"}, self.cases)
            result["snapshot_coverage"] = {
                case: {"complete": False, "comparable": False, "automatic_verdict": False,
                       "reasons": ["incompatible-conditions"]}
            }
            active, _ = notifications.signals({"status": "reported", "report": result})
            slot = now.replace(hour=10, minute=0, second=0, microsecond=0).isoformat()
            prior = {"active": {}, "updated_at": now.isoformat(), "settled_slots": {}}
            proposed = {**prior, "active": {key: active[key]}, "previous": prior, "settled_slots": {
                slot: actions_health.observation_marker(
                    {"performance": run, "report": result, "status": "reported", "due_at": slot})
            }}
            receipt = {"status": "unknown", "intent_sha256": catalog.digest(proposed)}
            with patch.object(actions_watch, "latest_artifact", side_effect=[None, ({"id": 8}, {"id": 7})]), \
                    patch.object(actions_watch, "artifact", side_effect=[proposed, receipt]):
                previous = actions_watch.latest_state(REPOSITORY, "main", now)
            self.prepare(root / "poll", result, nightly, run, now, previous)
            self.assertFalse((root / "poll/card.json").exists())
            next_nightly, next_run, next_now = scheduled(22)
            next_report = raw_results(root / "next-input", next_nightly, next_run, {case: "incompatible"}, self.cases)
            next_report["snapshot_coverage"] = result["snapshot_coverage"]
            self.prepare(root / "next", next_report, next_nightly, next_run, next_now, previous)
            intent = catalog.read_json(root / "next/next-state.json")
            self.assertEqual(next_run["id"], intent["active"][key]["run_id"])

    def test_pending_comparison_gap_is_not_sent_twice_for_one_run(self):
        nightly, run, now = scheduled(21)
        case = CASE_IDS[1]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = raw_results(root / "input", nightly, run, {case: "incompatible"}, self.cases)
            result["snapshot_coverage"] = {case: {"complete": False, "comparable": False, "automatic_verdict": False,
                                                  "reasons": ["incompatible-conditions"]}}
            signals, _ = notifications.signals({"status": "reported", "report": result})
            key = f"comparison-gap:{case}"
            self.assertIn(key, signals)
            previous = {"active": {}, "pending": {key: {**signals[key], "run_id": run["id"]}},
                        "updated_at": now.isoformat()}
            self.prepare(root / "poll", result, nightly, run, now, previous)
            self.assertFalse((root / "poll/card.json").exists())
            next_nightly, next_run, next_now = scheduled(22)
            next_report = raw_results(root / "next-input", next_nightly, next_run, {case: "incompatible"}, self.cases)
            next_report["snapshot_coverage"] = result["snapshot_coverage"]
            self.prepare(root / "next", next_report, next_nightly, next_run, next_now, previous)
            proposed = catalog.read_json(root / "next/next-state.json")
            self.assertEqual(next_run["id"], proposed["active"][key]["run_id"])

    def test_complete_evidence_recovers_primary_gaps_and_pressure_regressions(self):
        nightly, run, now = scheduled(21)
        snapshot, cdc = CASE_IDS[1], CASE_IDS[4]
        with tempfile.TemporaryDirectory() as directory:
            result = raw_results(Path(directory), nightly, run, {snapshot: (100, 100), cdc: (100, 100)}, self.cases)
            result["snapshot_coverage"] = {snapshot: {"complete": False, "comparable": False, "automatic_verdict": False,
                                                      "reasons": ["reference-unavailable"]}}
            result["cdc_coverage"] = {cdc: {"complete": True, "reference_matched": True, "status": "regression", "automatic_verdict": True}}
            health = {"status": "reported", "report": result, "due_at": now.isoformat()}
            previous, _ = notifications.signals(health)
            result["snapshot_coverage"][snapshot]["complete"] = True
            result["cdc_coverage"][cdc]["status"] = "pending-observation"
            active, healthy = notifications.signals(health)
            updates, state = notifications.changes(previous, active, healthy)
            self.assertEqual(["comparison-gap"], [item["kind"] for item in updates])
            self.assertIn(f"pressure-regression:{cdc}", state)
            result["cdc_coverage"][cdc]["status"] = "passed"
            active, healthy = notifications.signals(health)
            updates, state = notifications.changes(state, active, healthy)
            self.assertEqual({"pressure-regression"}, {item["kind"] for item in updates})
            self.assertNotIn(f"pressure-regression:{cdc}", state)
            text = notifications.card(health, updates, "https://example.invalid")["card"]["elements"][0]["content"]
            self.assertIn("\u589e\u91cf\u538b\u529b\u56de\u9000 1", text)

    def test_banking_snapshot_rate_shows_confirmed_roots_per_second(self):
        row = {"case_id": "nest.snapshot.banking.deep", "mode": "snapshot", "status": "completed",
               "snapshot_completion": {"status": "eligible", "completion_ms": 4000, "confirmed_target_roots": 32}}
        rates = actions_report.sync_rates([row])
        self.assertEqual("8.0 roots/s", actions_report.sync_rate_label(rates[row["case_id"]], 1))

    def test_uncertain_recovery_ends_the_episode_and_same_reason_can_recur(self):
        nightly, run, now = scheduled(21)
        signal = {"kind": "workflow", "reason": "report-missing"}
        prior = {"active": {"workflow": signal}, "updated_at": now.isoformat()}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report = raw_results(root / "valid", nightly, run, {CASE_IDS[0]: (100, 100)}, self.cases)
            self.prepare(root / "recovery", report, nightly, run, now, prior)
            recovery = catalog.read_json(root / "recovery/next-state.json")
            self.assertNotIn("workflow", recovery["active"])
            unknown = {"status": "unknown", "intent_sha256": catalog.digest(recovery)}
            with patch.object(actions_watch, "latest_artifact", side_effect=[None, ({"id": 8}, {"id": 7})]), \
                    patch.object(actions_watch, "artifact", side_effect=[recovery, unknown]):
                pending = actions_watch.latest_state(REPOSITORY, "main", now)
            self.prepare(root / "healthy", report, nightly, run, now, pending)
            self.assertFalse((root / "healthy/card.json").exists())
            cleared = catalog.read_json(root / "healthy/state.json")
            self.assertEqual({}, cleared["active"])
            next_nightly, next_run, next_now = scheduled(22)
            self.prepare(root / "recurrence", {}, next_nightly, next_run, next_now, cleared)
            next_intent = catalog.read_json(root / "recurrence/next-state.json")
            self.assertEqual(signal, next_intent["active"]["workflow"])

    def test_uncertain_escalation_only_suppresses_the_signal_already_attempted(self):
        nightly, run, now = scheduled(21)
        prior = {"active": {"workflow": {"kind": "workflow", "reason": "missing-handoff"}},
                 "updated_at": now.isoformat()}
        attempted = {"active": {"workflow": {"kind": "workflow", "reason": "report-missing"}},
                     "previous": prior, "updated_at": now.isoformat()}
        unknown = {"status": "unknown", "intent_sha256": catalog.digest(attempted)}
        with patch.object(actions_watch, "latest_artifact", side_effect=[None, ({"id": 8}, {"id": 7})]), \
                patch.object(actions_watch, "artifact", side_effect=[attempted, unknown]):
            pending = actions_watch.latest_state(REPOSITORY, "main", now)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.prepare(root / "same", {}, nightly, run, now, pending)
            self.assertFalse((root / "same/card.json").exists())
            expired = {**run, "updated_at": (actions_health.workflow_deadline(run) + timedelta(minutes=5)).isoformat()}
            self.prepare(root / "worse", {}, nightly, expired, now + timedelta(hours=7), pending)
            proposed = catalog.read_json(root / "worse/next-state.json")
            self.assertEqual("performance-expired", proposed["active"]["workflow"]["reason"])

            rejected = {"status": "rejected", "intent_sha256": catalog.digest(proposed)}
            with patch.object(actions_watch, "latest_artifact", side_effect=[None, ({"id": 10}, {"id": 9})]), \
                    patch.object(actions_watch, "artifact", side_effect=[proposed, rejected]):
                after_rejection = actions_watch.latest_state(REPOSITORY, "main", now)
            self.prepare(root / "same-after-rejection", {}, nightly, run, now, after_rejection)
            self.assertFalse((root / "same-after-rejection/card.json").exists())

    def test_queued_prior_slot_can_settle_after_a_newer_alert_without_replay(self):
        older_nightly, older_run, _ = scheduled(21)
        newer_nightly, _, _ = scheduled(22)
        newer_nightly.update(created_at="2026-11-22T10:01:00Z", updated_at="2026-11-22T11:00:00Z")
        now = datetime.fromisoformat("2026-11-22T12:00:00+00:00")
        queued = {**older_run, "status": "queued", "run_started_at": None}
        complete = {**older_run, "run_started_at": "2026-11-22T12:01:00Z", "updated_at": "2026-11-22T12:05:00Z"}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            late_report = raw_results(root / "prior-report", older_nightly, complete, {CASE_IDS[4]: (130, 132)}, self.cases)
            state = {"active": {}, "updated_at": now.isoformat()}
            for index, (run, expected) in enumerate((
                (queued, "\u6027\u80fd\u6d4b\u8bd5\u672a\u542f\u52a8"), (complete, "\u7591\u4f3c\u56de\u9000\u793a\u4f8b"), (complete, None),
            )):
                output = root / f"poll-{index}"
                with patch.object(actions_watch, "api", side_effect=[
                    {"workflow_runs": [newer_nightly, older_nightly]}, {"workflow_runs": []}, {"workflow_runs": []}, {"workflow_runs": [run]},
                ]), patch.object(actions_watch, "artifact", return_value=late_report), \
                        patch.object(actions_watch, "latest_state", return_value=state):
                    actions_watch.prepare(output, REPOSITORY, "main", now=now + timedelta(minutes=10 * index))
                self.assertEqual(expected is not None, (output / "card.json").is_file())
                if expected:
                    card = catalog.read_json(output / "card.json")["card"]["elements"][0]["content"]
                    self.assertIn(expected, card)
                    self.assertNotIn("**\u6062\u590d** \u6d41\u7a0b", card)
                    with patch.object(actions_watch, "urlopen", return_value=BytesIO(b'{"code":0}')):
                        actions_watch.send(output, "https://example.invalid")
                    state = catalog.read_json(output / "state.json")
            self.assertEqual("missing-handoff", state["active"]["workflow"]["reason"])

    def test_expanded_performance_report_can_exceed_the_general_artifact_limit(self):
        _, run, _ = scheduled(21)
        fixture = {"payload": "x" * actions_watch.ARTIFACT_LIMIT}
        buffer = BytesIO()
        with ZipFile(buffer, "w", compression=ZIP_DEFLATED) as zipped:
            zipped.writestr("report.json", json.dumps(fixture))
        archive = buffer.getvalue()
        report = {"id": 10, "name": actions_watch.REPORT_NAME, "expired": False,
                  "workflow_run": {"id": run["id"], "head_sha": run["head_sha"]},
                  "size_in_bytes": len(archive), "digest": f"sha256:{sha256(archive).hexdigest()}",
                  "created_at": run["run_started_at"]}
        other = {**report, "id": 11, "name": "performance-notification-state"}
        with patch.object(actions_watch, "api", return_value={"artifacts": [report, other]}), \
                patch.object(actions_watch.subprocess, "check_output", return_value=archive):
            self.assertEqual(fixture, actions_watch.artifact(REPOSITORY, run, report["name"], "report.json"))
            self.assertEqual({}, actions_watch.artifact(REPOSITORY, run, other["name"], "report.json"))
            with patch.object(actions_watch, "REPORT_MEMBER_LIMIT", actions_watch.ARTIFACT_LIMIT):
                self.assertEqual({}, actions_watch.artifact(REPOSITORY, run, report["name"], "report.json"))

    def test_artifact_bytes_are_bound_to_original_attempt_and_verified_digest(self):
        _, run, _ = scheduled(21)
        buffer = BytesIO()
        with ZipFile(buffer, "w") as zipped:
            zipped.writestr("report.json", '{"fixture":true}')
            zipped.writestr("unused.txt", "ignored")
        body = buffer.getvalue()
        name = "performance-report-1"
        item = {"id": 10, "name": name, "expired": False, "workflow_run": {"id": run["id"], "head_sha": run["head_sha"]},
                "size_in_bytes": len(body), "digest": f"sha256:{sha256(body).hexdigest()}",
                "created_at": run["run_started_at"]}
        later = {**item, "id": 12, "created_at": "2026-11-22T20:00:00Z"}
        with patch.object(actions_watch, "api", return_value={"artifacts": [item, later]}), \
                patch.object(actions_watch.subprocess, "check_output", return_value=body) as download:
            self.assertEqual({"fixture": True}, actions_watch.artifact(REPOSITORY, run, name, "report.json"))
            download.assert_called_once_with(["gh", "api", "repos/example/repo/actions/artifacts/10/zip"],
                                             stderr=subprocess.PIPE, timeout=60)
        with patch.object(actions_watch, "api", return_value={"artifacts": [item]}), \
                patch.object(actions_watch.subprocess, "check_output", return_value=body + b"changed"):
            self.assertEqual({}, actions_watch.artifact(REPOSITORY, run, name, "report.json"))
