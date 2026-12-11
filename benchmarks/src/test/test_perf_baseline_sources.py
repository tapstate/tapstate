from copy import deepcopy
import hashlib
from io import BytesIO
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from urllib.error import HTTPError
from unittest.mock import call, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import baseline
import baseline_candidate
import catalog
import report
import verdict


class BaselineFetchTest(unittest.TestCase):
    def test_transient_failure_retries_without_changing_the_resource(self):
        url = "https://api.github.com/repos/tapstate/tapstate-performance/commits/main"
        with patch.dict("os.environ", {"GH_TOKEN": "fixture-token"}), \
                patch.object(baseline, "sleep"), \
                patch.object(baseline, "urlopen", side_effect=[TimeoutError(), BytesIO(b"release")]) as open_url:
            self.assertEqual(b"release", baseline.get_bytes(url))
        self.assertEqual([url, url], [call.args[0].full_url for call in open_url.call_args_list])
        self.assertEqual("Bearer fixture-token", open_url.call_args.args[0].get_header("Authorization"))

    def test_quota_reset_delays_the_same_authenticated_request(self):
        url = "https://api.github.com/repos/tapstate/tapstate/actions/runs/111/attempts/1"
        limited = HTTPError(url, 403, "API rate limit exceeded for installation",
                            {"x-ratelimit-remaining": "0", "x-ratelimit-reset": "4600"}, BytesIO())
        with patch.dict("os.environ", {"GH_TOKEN": "fixture-token"}), \
                patch.object(baseline, "time", return_value=1000, create=True), \
                patch.object(baseline, "sleep") as delay, \
                patch.object(baseline, "urlopen", side_effect=[limited, BytesIO(b"attempt")]) as open_url:
            self.assertEqual(b"attempt", baseline.get_bytes(url))
        self.assertEqual([call(60)] * 60 + [call(1)], delay.call_args_list)
        self.assertEqual("Bearer fixture-token", open_url.call_args.args[0].get_header("Authorization"))

    def test_raw_payload_does_not_receive_the_actions_token(self):
        with patch.dict("os.environ", {"GH_TOKEN": "fixture-token"}), \
                patch.object(baseline, "urlopen", return_value=BytesIO(b"payload")) as open_url:
            self.assertEqual(b"payload", baseline.get_bytes("https://raw.githubusercontent.com/a/b/sha/baseline.json"))
        self.assertIsNone(open_url.call_args.args[0].get_header("Authorization"))


class LocalPublication:
    """Use real Git objects and refs behind the fixture's GitHub responses."""

    issue = "https://github.com/tapstate/tapstate/issues/71"

    def __init__(self, root):
        self.remote = root / "remote.git"
        self.work = root / "work"
        subprocess.run(["git", "init", "--bare", "-q", str(self.remote)], check=True)
        self.work.mkdir()
        self.git("init", "-q")
        self.git("config", "user.email", "fixture@example.invalid")
        self.git("config", "user.name", "Fixture")
        self.pr = {"number": 1, "state": "open", "body": f"Performance issue: {self.issue}"}

    def git(self, *args, remote=False):
        directory = self.remote if remote else self.work
        return subprocess.check_output(["git", "-C", directory, *args])

    def push(self, branch):
        self.git("push", "-q", str(self.remote), f"HEAD:refs/heads/{branch}")
        if branch != "main":
            self.pr["head"] = {"sha": self.resolve(f"refs/heads/{branch}", remote=True)}

    def resolve(self, ref, *, remote=False):
        return self.git("rev-parse", ref, remote=remote).decode().strip()

    def stage(self, data, previous, *, push_data=None):
        version, environment = data["version"], data["environment"]
        path = f"baselines/{environment}/{version}/baseline.json"
        payload = json.dumps(data).encode()
        self.write(path, payload)
        for case in data["cases"].values():
            for arm in case.get("current", {}).get("arms", {}).values():
                for groups in arm["metrics"].values():
                    for group in groups:
                        for sample in group.get("samples", []):
                            evidence = sample["evidence"]
                            if evidence.startswith(f"baselines/{environment}/{version}/evidence/"):
                                self.write(evidence, json.dumps(sample).encode())
        self.git("add", "baselines")
        self.git("commit", "-qm", f"Stage {version} data")
        commit = self.resolve("HEAD")
        if push_data:
            self.push(push_data)
        entry = dict(id=data["id"], environment=environment, code_sha=data["code_sha"], commit=commit,
                     path=path, sha256=hashlib.sha256(payload).hexdigest())
        index = deepcopy(previous)
        index["active"][environment] = version
        index["versions"][version] = entry
        self.write(baseline.RELEASE_RECORD, json.dumps(index).encode())
        self.git("add", baseline.RELEASE_RECORD)
        self.git("commit", "-qm", f"Point the index at {version}")
        return index, entry

    def write(self, name, body):
        path = self.work / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)

    def fetch_data(self, entry):
        return self.git("show", f"{entry['commit']}:{entry['path']}", remote=True)

    def fetch(self, url):
        if url.endswith("/commits/main"):
            return json.dumps({"sha": self.resolve("refs/heads/main", remote=True)}).encode()
        revision, name = url.split(f"/{baseline.REPOSITORY}/", 1)[1].split("/", 1)
        return self.git("show", f"{revision}:{name}", remote=True)

    def api(self, repo, endpoint, *, raw=False):
        path, _, argument = endpoint.partition("?ref=")
        if raw:
            return self.git("show", f"{argument}:{path.removeprefix('contents/')}", remote=True)
        if path.startswith("compare/"):
            data, head = path.removeprefix("compare/").split("...")
            common = self.git("merge-base", data, head, remote=True).decode().strip()
            return {"status": "identical" if data == head else "ahead" if common == data else "diverged"}
        if path == "git/ref/heads/main":
            return {"object": json.loads(self.fetch("/commits/main"))}
        if path == "pulls/1":
            return self.pr
        raise AssertionError((repo, endpoint))

    def readback(self, data, payload, entry, previous, cases):
        return baseline_candidate.readback(data, payload, self.pr, entry["commit"], previous, cases)


class BaselineSourcesTest(unittest.TestCase):
    fixture = json.loads((Path(__file__).parent / "fixtures" / "baseline-v2-contract.json").read_bytes())
    nest = "nest.snapshot.basic.standard"
    missing = "copy.live.basic.standard"
    metric = "startup.rss_peak_bytes"
    profile = "ubuntu-24.04-x64-op"

    def updated_release(self):
        release = deepcopy(self.fixture["initial"])
        update = self.fixture["update"]
        release.update(version=update["version"], code_sha=update["code_sha"])
        for case_id, current in update["measurements"].items():
            case = release["cases"][case_id]
            case["first"] = case["current"]
            case["current"] = deepcopy(current)
        return release

    def observation(self, reference, *, case_id=None):
        conditions = deepcopy(reference["conditions"])
        group = reference["arms"]["single"]["metrics"][self.metric][0]
        resource = {
            "status": "observed",
            "scope": group["scope"],
            "op_heap_limit_mib": group["conditions"]["op_heap_limit_mib"],
            "sampling_interval_ms": group["conditions"]["sampling_interval_ms"],
            "windows": {"startup": {"covered": True, "rss_peak_kib": 425000, "source": group["source"]}},
        }
        return {"case_id": case_id or self.nest, "status": "completed", **conditions,
                "effective_input_rows": group["conditions"]["effective_input_rows"], "resources": resource}

    def test_public_pin_accepts_retained_per_case_provenance(self):
        release = self.updated_release()
        release["kind"] = "accepted"
        version = release["version"]
        publication = "a" * 40
        data_commit = "b" * 40
        data_path = "baselines/example/baseline.json"
        content = json.dumps(release).encode()
        record = {
            "schema_version": 1, "active": {self.profile: version},
            "versions": {version: {"id": release["id"], "environment": self.profile, "code_sha": release["code_sha"],
                                   "commit": data_commit, "path": data_path,
                                   "sha256": hashlib.sha256(content).hexdigest()}},
        }
        api = f"https://api.github.com/repos/{baseline.REPOSITORY}"
        raw = f"https://raw.githubusercontent.com/{baseline.REPOSITORY}"
        remote = {
            f"{api}/commits/main": json.dumps({"sha": publication}).encode(),
            f"{raw}/{publication}/{baseline.RELEASE_RECORD}": json.dumps(record).encode(),
            f"{raw}/{data_commit}/{data_path}": content,
        }
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            receipt = baseline.pin(root, self.profile, fetch=remote.__getitem__)
            accepted, verified = baseline.load_pinned(root / "baseline.json", receipt, self.profile)
        self.assertEqual(receipt, verified)
        self.assertEqual("available", receipt["status"], receipt)
        self.assertEqual(data_commit, receipt["baseline_commit"])
        for case_id in self.fixture["expected"]["unchanged"]:
            self.assertEqual(self.fixture["initial"]["cases"][case_id], accepted["cases"][case_id])

    def test_remote_publication_recovery_preserves_history_and_pinned_readers(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            remote = LocalPublication(root)
            initial = deepcopy(self.fixture["initial"])
            initial.update(kind="accepted", memory_limits={})
            previous_index = {"schema_version": 1, "active": {}, "versions": {}}
            previous_index, _ = remote.stage(initial, previous_index)
            remote.push("main")
            pinned_dir = root / "pinned"
            pinned_dir.mkdir()
            pinned = baseline.pin(pinned_dir, self.profile, fetch=remote.fetch)
            self.assertEqual(initial["version"], pinned["version"])

            candidate = self.updated_release()
            candidate.update(kind="accepted", memory_limits={})
            current = candidate["cases"][self.nest]["current"]
            attempt = {key: current["measurement"][key] for key in ("run_id", "attempt")}
            source = {**attempt, "sha": candidate["code_sha"], "cases": [self.nest], "issue": LocalPublication.issue}
            rows = []
            for sample in current["arms"]["single"]["metrics"][self.metric][0]["samples"]:
                row = self.observation(current)
                row["resources"]["windows"]["startup"]["rss_peak_kib"] = sample["value"] // 1024
                rows.append(dict(row, repeat=sample["repeat"], code_sha=source["sha"]))
            measurement = {
                "environment": self.profile, "identity": {"code_sha": source["sha"], "source_dirty": False},
                "github_attempt": attempt, "errors": [], "selected_ids": [self.nest], "results": rows,
                "manifest_sha256": current["measurement"]["manifest_sha256"],
                "case_context": {self.nest: {"batch": 0}}, "batch_evidence": {"0": current["conditions"]["runner"]},
            }
            baseline_candidate.candidate_version(initial, candidate, measurement, source)
            remote.pr["body"] += f"\nPerformance main SHA: {source['sha']}"
            with patch.object(baseline_candidate, "github", remote.api):
                self.assertIs(remote.pr, baseline_candidate.duplicate_request([remote.pr], source["issue"], source["sha"]))
                _, entry = remote.stage(candidate, previous_index, push_data="proposal")
                payload = remote.fetch_data(entry)
                with self.assertRaisesRegex(ValueError, "First push the data commit"):
                    remote.readback(candidate, payload, entry, pinned, source["cases"])
                remote.push("proposal")
                self.assertEqual(entry, remote.readback(candidate, payload, entry, pinned, source["cases"]))
                next_dir = root / "next"
                next_dir.mkdir()
                self.assertEqual(pinned, baseline.pin(next_dir, self.profile, fetch=remote.fetch))

                remote.git("switch", "-q", "--detach", pinned["release_record_commit"])
                concurrent = deepcopy(initial)
                concurrent["version"] = "fixture-concurrent"
                join = "join.snapshot.basic.standard"
                concurrent["cases"][join]["current"]["measurement"]["run_id"] = 3
                concurrent_index, _ = remote.stage(concurrent, previous_index)
                remote.push("main")
                with self.assertRaisesRegex(ValueError, "moved during verification"):
                    remote.readback(candidate, payload, entry, pinned, source["cases"])
                newer = baseline.pin(next_dir, self.profile, fetch=remote.fetch)
                self.assertEqual(concurrent["version"], newer["version"])
                with self.assertRaisesRegex(ValueError, "only the cases covered"):
                    baseline_candidate.candidate_version(concurrent, candidate, measurement, source)

                # Rebuild the index and Nest data on the publication that won the race.
                candidate["cases"][join] = concurrent["cases"][join]
                baseline_candidate.candidate_version(concurrent, candidate, measurement, source)
                _, refreshed = remote.stage(candidate, concurrent_index)
                remote.push("proposal-rebuilt")
                self.assertEqual(refreshed, remote.readback(candidate, remote.fetch_data(refreshed), refreshed,
                                                             newer, source["cases"]))
                self.assertEqual(newer, baseline.pin(next_dir, self.profile, fetch=remote.fetch))
                remote.push("main")

            published = baseline.pin(next_dir, self.profile, fetch=remote.fetch)
            self.assertEqual(refreshed["commit"], published["baseline_commit"])
            self.assertEqual(refreshed["sha256"], published["sha256"])
            actual, receipt = baseline.load_pinned(next_dir / "baseline.json", published, self.profile)
            self.assertEqual(published, receipt)
            self.assertEqual(candidate, actual)
            self.assertEqual(initial["cases"][self.nest]["current"], actual["cases"][self.nest]["first"])
            for case_id in self.fixture["expected"]["unchanged"]:
                self.assertEqual(concurrent["cases"][case_id], actual["cases"][case_id])
            self.assertEqual(initial, baseline.load_pinned(pinned_dir / "baseline.json", pinned, self.profile)[0])
            historical = baseline.pin(next_dir, self.profile, initial["version"], fetch=remote.fetch)
            self.assertEqual(pinned["sha256"], historical["sha256"])

    def test_v2_current_and_first_compare_separately(self):
        release = self.updated_release()
        case = release["cases"][self.nest]
        row = self.observation(case["current"])
        comparison = report.compare(row, release, self.profile)
        self.assertEqual(self.fixture["expected"]["current_nest_median"], comparison["arms"]["single"][self.metric]["baseline"])
        self.assertEqual(self.fixture["expected"]["first_nest_median"], comparison["first"]["arms"]["single"][self.metric]["baseline"])
        case["first"]["conditions"]["runner"]["cpu"] = "Different CPU"
        comparison = report.compare(row, release, self.profile)
        self.assertEqual("fixture-comparison", comparison["status"])
        self.assertEqual("incompatible", comparison["first"]["status"])
        row["runner"]["runner_image"] = "Different revision"
        self.assertEqual("incompatible", report.compare(row, release, self.profile)["status"])

    def test_first_reference_alias_and_missing_case(self):
        release = self.fixture["initial"]
        row = self.observation(release["cases"][self.nest]["current"])
        comparison = report.compare(row, release, self.profile)
        self.assertEqual("fixture-comparison", comparison["status"])
        self.assertNotIn("first", comparison)
        self.assertNotIn("completion_ms", comparison["arms"]["single"])
        self.assertEqual("baseline-result-unavailable",
                         report.compare({**row, "case_id": self.missing}, release, self.profile)["status"])

    def test_reconcile_records_a_versioned_budget_failure_before_comparison(self):
        release = self.updated_release()
        reference = release["cases"][self.nest]["current"]
        group = reference["arms"]["single"]["metrics"][self.metric][0]
        budget = {key: group[key] for key in baseline.SOURCE_METRIC_BINDING}
        budget.update(limit=430000000, budget_version=2)
        release["memory_limits"] = {self.nest: {"single": {self.metric: [budget]}}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "baseline.json"
            path.write_text(json.dumps(release))
            accepted, receipt = baseline.load(path)
        self.assertEqual("available", receipt["status"])
        row = self.observation(reference)
        runner = row.pop("runner")
        row.update(code_sha="a" * 40, repeat=1, run_id="batch-run")
        case = {"id": self.nest, "case_version": row["case_version"], "definition_sha256": row["definition_sha256"]}
        manifest = {
            "identity": {"code_sha": row["code_sha"]}, "environment": self.profile, "unallocated": [],
            "selected_ids": [self.nest], "batches": [{"index": 0, "entries": [
                {"case": case, "repeats": 1, **row["effective_load"]},
            ]}],
        }
        manifest["manifest_sha256"] = catalog.digest(manifest)
        summary = {"batch": 0, "identity": manifest["identity"], "manifest_sha256": manifest["manifest_sha256"],
                   "run_id": row["run_id"], "process_exit": 0, "results": [row]}
        over = report.reconcile(manifest, [summary], accepted, batch_conditions={0: runner})["results"][0]
        self.assertEqual("failed", over["status"])
        self.assertEqual("result-unavailable", over["comparisons"]["status"])
        self.assertEqual("memory-budget-exceeded", over["memory_failures"][0]["reason"])
        self.assertEqual(2, over["memory_failures"][0]["budget_version"])
        self.assertEqual(425000 * 1024, over["memory_failures"][0]["observed"])
        self.assertEqual("exceeded", over["memory_budget_checks"][0]["status"])
        passing = deepcopy(summary)
        window = passing["results"][0]["resources"]["windows"]["startup"]
        window["rss_peak_kib"] = 410000
        under = report.reconcile(manifest, [passing], accepted, batch_conditions={0: runner})["results"][0]
        self.assertEqual("completed", under["status"])
        self.assertEqual("within-budget", under["memory_budget_checks"][0]["status"])
        self.assertEqual(410000 * 1024, under["memory_budget_checks"][0]["observed"])
        self.assertNotIn("memory_failures", under)

        traced = {**row, "source_pacing_trace": []}
        diagnostic = report.reconcile(manifest, [{**summary, "results": [traced]}], accepted,
                                      batch_conditions={0: runner})["results"][0]
        self.assertEqual("completed", diagnostic["status"])
        self.assertEqual({"status": "baseline-unavailable", "reason": "diagnostic-run"}, diagnostic["comparisons"])
        self.assertNotIn("memory_budget_checks", diagnostic)
        excluded_row = {**row, "paired_source_comparable": False}
        excluded = report.reconcile(manifest, [{**summary, "results": [excluded_row]}], accepted,
                                    batch_conditions={0: runner})["results"][0]
        self.assertEqual("failed", excluded["status"])
        self.assertEqual("exceeded", excluded["memory_budget_checks"][0]["status"])
        window["covered"] = False
        unavailable = report.reconcile(manifest, [passing], accepted, batch_conditions={0: runner})["results"][0]
        self.assertEqual("completed", unavailable["status"])
        self.assertEqual("evidence-insufficient", unavailable["memory_budget_checks"][0]["status"])
        self.assertNotIn("observed", unavailable["memory_budget_checks"][0])
        self.assertNotIn("memory_failures", unavailable)
        incompatible = report.reconcile(manifest, [summary], accepted,
                                        batch_conditions={0: {**runner, "cpu": "Different CPU"}})["results"][0]
        self.assertEqual("incompatible", incompatible["comparisons"]["status"])
        self.assertEqual("incompatible-conditions", incompatible["memory_budget_checks"][0]["status"])
        self.assertNotIn("memory_failures", incompatible)
        missing = report.reconcile(manifest, [], accepted, batch_conditions={0: runner})["results"][0]
        self.assertEqual("missing", missing["status"])
        self.assertEqual("result-unavailable", missing["memory_budget_checks"][0]["status"])
        self.assertNotIn("memory_failures", missing)

    def test_snapshot_tier_allows_numeric_cross_cpu_comparison_without_loosening_provenance(self):
        row = {"case_id": "filter.snapshot.basic.large", "case_version": 2, "status": "completed",
               "mode": "snapshot", "scale": "formal", "environment_profile": "ubuntu-24.04-x64-op",
               "environment": {"arch": "amd64", "cpu_count": 4, "jdk": "21.0.13+9-LTS"},
               "snapshot_completion": {"status": "eligible", "completion_ms": 2400, "clock_resolution_ms": 1},
               "snapshot_probe": {"protocol": "snapshot-pdk-ack"},
               "target_readback_rows": 40000}
        observed = {"cpu": "AMD", "runner_image": "ubuntu24 build2", "mongo_images": ["mongo@digest"],
                    "architecture": "x86_64", "cpu_count": "4", "memory_mib": "15983",
                    "java": 'openjdk version "21.0.13"'}
        initial = {**observed, "cpu": "Intel", "runner_image": "ubuntu24 build1", "memory_mib": "15701"}
        runner = report.runner_identity(row, observed, snapshot=True)
        row["runner"] = report.runner_identity(row, {**observed, "memory_mib": "15982"}, snapshot=True)
        self.assertEqual(runner["snapshot_tier"], row["runner"]["snapshot_tier"])
        self.assertEqual(15982, row["runner"]["memory_mib"])
        newer_runner = report.runner_identity(row, {**observed, "memory_mib": "15988"}, snapshot=True)
        self.assertEqual(row["runner"]["snapshot_tier"], newer_runner["snapshot_tier"])
        self.assertEqual(15988, newer_runner["memory_mib"])
        _, _, binding = next(report.source_metrics(row))
        conditions = {key: row.get(key) for key in (*report.CASE_CONDITIONS, "environment_profile")}
        conditions["runner"] = report.runner_identity(row, initial, snapshot=True)
        reference = {"conditions": conditions, "measurement": {},
                     "arms": {"single": {"metrics": {"completion_ms": [
                         {**binding, "availability": "measured", "summary": {"median": 2000}}]}}}}
        comparison = report.compare_reference(row, reference, "accepted", {})
        self.assertEqual(2400, comparison["arms"]["single"]["completion_ms"]["observed"])
        self.assertFalse(comparison["arms"]["single"]["completion_ms"]["automatic_eligible"])
        self.assertFalse(report.matches_reference(row, reference, source=True))
        row["runner"] = report.runner_identity(row, {**observed, "memory_mib": "32768"}, snapshot=True)
        self.assertEqual("incompatible", report.compare_reference(row, reference, "accepted", {})["status"])

    def test_zero_reference_requires_explicit_thresholds(self):
        release = deepcopy(self.fixture["initial"])
        reference = release["cases"][self.nest]["current"]
        group = reference["arms"]["single"]["metrics"][self.metric][0]
        group["summary"]["median"] = 0
        row = self.observation(reference)
        comparison = report.compare(row, release, self.profile)
        self.assertEqual("zero-reference-no-absolute-rule", comparison["reason"])
        rule = release["comparison_rules"]["cases"][self.nest][self.metric]
        rule["zero_reference"] = {"observe_absolute": 100000000, "suspect_absolute": 200000000}
        comparison = report.compare(row, release, self.profile)
        sample = comparison["arms"]["single"][self.metric]
        result = verdict.classify([sample, sample], rule)
        self.assertEqual("suspected-regression", result["status"])
        self.assertIsNone(result["change_ratio"])
        self.assertEqual(425000 * 1024, result["absolute_change"])

    def test_bad_version_sample_or_case_identity_is_unavailable(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "baseline.json"
            for fault in ("schema", "median", "case-id", "evidence", "unit", "domain"):
                release = self.updated_release()
                case = release["cases"][self.nest]
                group = case["current"]["arms"]["single"]["metrics"][self.metric][0]
                if fault == "schema":
                    release["schema_version"] = 3
                elif fault == "median":
                    group["summary"]["median"] += 1
                elif fault == "case-id":
                    case["case_id"] = self.missing
                elif fault == "evidence":
                    group["samples"][0]["evidence"] = "evidence/../../secret.json"
                elif fault == "unit":
                    group["unit"] = "ms"
                else:
                    for sample in group["samples"]:
                        sample["value"] = -10
                    group["summary"].update(median=-10, min=-10, max=-10, range=0)
                with self.subTest(fault=fault):
                    path.write_text(json.dumps(release))
                    loaded, receipt = baseline.load(path)
                    self.assertIsNone(loaded)
                    self.assertEqual("unsupported-baseline-schema" if fault == "schema" else "invalid-baseline-case",
                                     receipt["reason"])
