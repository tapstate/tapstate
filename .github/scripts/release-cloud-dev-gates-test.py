"""Verify release prerequisites and the behavior of optional jobs."""

import ast
import json
from graphlib import TopologicalSorter
from itertools import product
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import textwrap
import unittest


WORKFLOW = Path(__file__).resolve().parents[1] / "workflows" / "release.yml"
CLI_WORKFLOW = WORKFLOW.with_name("cli-native.yml")
IMAGE_WORKFLOW = WORKFLOW.with_name("release-images.yml")
DISTRIBUTION = WORKFLOW.parents[1] / "scripts" / "prepare-release-distribution.sh"


def jobs_of(workflow):
    jobs = workflow.split("\njobs:\n", 1)[1]
    return {
        name: "\n".join(line for line in body.splitlines() if not line.lstrip().startswith("#"))
        for name, body in re.findall(
            r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:\n|\Z)", jobs, re.MULTILINE | re.DOTALL
        )
    }


def prerequisites(body):
    match = re.search(r"^    needs: ([^\n]+)$", body, re.MULTILINE)
    return [name.strip() for name in match[1].strip("[] ").split(",")] if match else []


def job_condition(body):
    found = re.search(r"^    if: (.*(?:\n {6}[^\n]+)*)", body, re.MULTILINE)
    return " ".join(found[1].removeprefix(">-").split()) if found else ""


def ancestors(jobs, name, visiting=()):
    assert name not in visiting, f"cyclic release dependencies: {visiting + (name,)}"
    result = set()
    for parent in prerequisites(jobs[name]):
        assert parent in jobs, f"unknown prerequisite: {parent}"
        result.add(parent)
        result.update(ancestors(jobs, parent, visiting + (name,)))
    return result


def simulate_release(workflow, inputs, forced_results=None, *, attempt="1"):
    """Evaluate the release jobs without running their steps or accessing GitHub."""
    jobs = jobs_of(workflow)
    results = {}
    outputs = {"attempt": "1", "version": "test-version", "is_latest": "true", "sonar_analysis": "test-analysis"}
    for name in TopologicalSorter({name: prerequisites(body) for name, body in jobs.items()}).static_order():
        condition = job_condition(jobs[name])
        cancelled = "cancelled" in results.values()
        # GitHub's implicit success() observes skipped indirect prerequisites too.
        if not re.search(r"\b(?:always|cancelled)\(\)", condition):
            if cancelled or any(results[parent] != "success" for parent in ancestors(jobs, name)):
                results[name] = "skipped"
                continue
        expression = condition.replace("always()", "True").replace("cancelled()", str(cancelled))
        expression = expression.replace("github.run_attempt", repr(attempt))
        expression = re.sub(r"needs\.([\w-]+)\.result", lambda match: repr(results[match[1]]), expression)
        expression = re.sub(r"needs\.version\.outputs\.([\w-]+)", lambda match: repr(outputs[match[1]]), expression)
        expression = re.sub(r"inputs\.([\w-]+)", lambda match: repr(inputs.get(match[1], "")), expression)
        expression = re.sub(r"!(?!=)", " not ", expression.replace("&&", " and ").replace("||", " or "))
        parsed = ast.parse(expression.strip() or "True", mode="eval")
        allowed = (ast.Expression, ast.BoolOp, ast.UnaryOp, ast.Compare, ast.Eq, ast.NotEq,
                   ast.And, ast.Or, ast.Not, ast.Constant)
        assert all(isinstance(node, allowed) for node in ast.walk(parsed)), f"unsupported release guard: {condition}"
        admitted = eval(compile(parsed, "<release guard>", "eval"), {"__builtins__": {}})
        results[name] = (forced_results or {}).get(name, "success") if admitted else "skipped"
    return results


def completeness_check(jobs):
    checks = [
        (name, step) for name, body in jobs.items()
        for step in re.split(r"(?m)(?=^      - )", body)
        if re.search(r"^        run: bash .*prepare-release-distribution\.sh\s", step, re.MULTILINE)
    ]
    assert len(checks) == 1, "expected one executable distribution-completeness check"
    return checks[0]


def require_completeness_before_dev(workflow, distribution):
    assert re.search(r"^\.github/scripts/release-manifest\.sh\s", distribution, re.MULTILINE), (
        "the distribution script must run the release manifest check"
    )
    jobs = jobs_of(workflow)
    holder, step = completeness_check(jobs)
    assert not re.search(r"^(?:      - |        )(?:if|continue-on-error):", step, re.MULTILINE), (
        "distribution-completeness step must not skip or tolerate failure"
    )
    assert holder in ancestors(jobs, "cloud-dev"), (
        f"distribution-completeness gate ({holder}) must succeed before Cloud dev publication"
    )
    night = "needs.nightly.result == 'success' || (!inputs.check-nightly && inputs.maintenance-tag == '' && needs.nightly.result == 'skipped')"
    pinned = "!cancelled() && needs.version.result == 'success'"
    published = f"{pinned} && needs.publish.result == 'success'"
    allowed = {
        "nightly": "inputs.check-nightly || inputs.maintenance-tag != ''",
        "cloud-dev": "!cancelled() && inputs.build-cloud-dev && needs.version.result == 'success' && needs.draft.result == 'success'",
        "cli-native": f"{pinned} && ({night})",
        "release-images": f"{pinned} && ({night})",
        "gates": f"{pinned} && ({night}) && needs.cli-native.result == 'success' && needs.release-images.result == 'success'",
        "draft": f"{pinned} && needs.cli-native.result == 'success' && needs.release-images.result == 'success' && needs.gates.result == 'success'",
        "approve": (f"{pinned} && needs.draft.result == 'success' && "
                    "(needs.cloud-dev.result == 'success' || (!inputs.build-cloud-dev && needs.cloud-dev.result == 'skipped'))"),
        "publish": f"{pinned} && needs.draft.result == 'success' && needs.approve.result == 'success'",
        "satellites": published,
        "cloud-ghcr": f"{pinned} && needs.release-images.result == 'success' && needs.satellites.result == 'success'",
    }
    for name in ancestors(jobs, "cloud-ghcr") | {"cloud-ghcr"}:
        assert job_condition(jobs[name]) == allowed.get(name, "") and not re.search(r"^    continue-on-error:", jobs[name], re.M), (
            f"{name} must block all failed prerequisites and only allow its disabled optional job to skip"
        )
    assert {"release-images", "gates"} <= ancestors(jobs, "draft")
    assert "cloud-dev" in ancestors(jobs, "approve")
    assert {"approve", "publish"} <= ancestors(jobs, "cloud-ghcr")


class CloudDevReleaseGatesTest(unittest.TestCase):
    def setUp(self):
        self.workflow = WORKFLOW.read_text()
        self.distribution = DISTRIBUTION.read_text()

    def test_a_failed_distribution_check_blocks_dev_and_approval(self):
        require_completeness_before_dev(self.workflow, self.distribution)

    def test_disabling_options_only_skips_the_selected_jobs(self):
        for main_ci, nightly, cloud_dev in product((False, True), repeat=3):
            inputs = {"check-main-ci": main_ci, "check-nightly": nightly, "build-cloud-dev": cloud_dev}
            with self.subTest(inputs=inputs):
                results = simulate_release(self.workflow, inputs)
                expected_skips = {
                    name for name, enabled in (("nightly", nightly), ("cloud-dev", cloud_dev)) if not enabled
                }
                self.assertEqual(expected_skips, {name for name, result in results.items() if result == "skipped"})

    def test_rejection_and_cancellation_block_publication_even_if_optional_jobs_were_skipped(self):
        for nightly, cloud_dev in product((False, True), repeat=2):
            inputs = {"check-main-ci": False, "check-nightly": nightly, "build-cloud-dev": cloud_dev}
            for verdict in ("failure", "cancelled"):
                with self.subTest(inputs=inputs, verdict=verdict):
                    results = simulate_release(self.workflow, inputs, {"approve": verdict})
                    self.assertEqual(verdict, results["approve"])
                    for name in ("publish", "satellites", "cloud-ghcr", "write-back", "release-sonar"):
                        self.assertEqual("skipped", results[name], name)
                    self.assertEqual("success", results["cleanup"])

    def test_a_refused_publish_rerun_cannot_retire_the_original_pins(self):
        inputs = {"check-nightly": True, "build-cloud-dev": True}
        partial = simulate_release(self.workflow, inputs, {"satellites": "failure"})
        self.assertEqual("success", partial["publish"])
        self.assertEqual("skipped", partial["cleanup"])
        # A rejected rerun reuses successful version outputs from attempt 1.
        retry = simulate_release(self.workflow, inputs, {"publish": "failure"}, attempt="2")
        self.assertEqual("skipped", retry["cleanup"])
        self.assertEqual("success", retry["unfreeze"])
        completed = simulate_release(self.workflow, inputs, attempt="2")
        self.assertEqual("success", completed["cleanup"])
        failed = simulate_release(self.workflow, inputs, {"publish": "failure"})
        self.assertEqual("success", failed["cleanup"])

    def test_cleanup_preserves_images_on_rejected_reruns_and_after_publication(self):
        cleanup = jobs_of(self.workflow)["cleanup"]
        step = cleanup.split("- name: retire the image this attempt pushed\n", 1)[1].split("\n      - ", 1)[0]
        script = textwrap.dedent(step.split("run: |\n", 1)[1])
        script = re.sub(r"\$\{\{ needs.version.outputs.version \}\}", "1.2.3", script)
        script = re.sub(r"\$\{\{ github.repository_owner \}\}", "fixture", script)
        script = re.sub(r"\$\{\{ github.repository \}\}", "fixture/project", script)
        # No network client or credentials are in this fixture's PATH.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for tool in ("head", "jq"):
                (root / tool).symlink_to(shutil.which(tool))
            stub = root / "gh"
            stub.write_text("""#!/bin/bash
case "$*" in
  *DELETE*) echo "$*" >> deleted ;;
  *versions*)
    if [[ "$*" == *--jq* ]]; then echo 42; else echo "$PACKAGES"; fi ;;
  *) exit 1 ;;
esac
""")
            stub.chmod(0o755)
            digest = "sha256:" + "a" * 64
            for scenario, attempt, discarded, pushed, actual, tags, delete in [
                ("stale attempt", "2", "true", digest, digest, ["1.2.3"], False),
                ("already public", "1", "", digest, digest, ["1.2.3"], False),
                ("never pushed", "1", "true", "", digest, ["1.2.3"], False),
                ("other digest", "1", "true", digest, "other", ["1.2.3"], False),
                ("shared", "1", "true", digest, digest, ["1.2.3", "latest"], False),
                ("owned orphan", "1", "true", digest, digest, ["1.2.3"], True),
            ]:
                with self.subTest(scenario=scenario):
                    (root / "deleted").unlink(missing_ok=True)
                    packages = [{"name": actual, "id": 42, "metadata": {"container": {"tags": tags}}}]
                    env = dict(PATH=tmp, GITHUB_REPOSITORY="fixture/project", GITHUB_STEP_SUMMARY="summary",
                               GITHUB_RUN_ATTEMPT=attempt, PIN_ATTEMPT="1", DRAFT_DELETED=discarded,
                               IMAGE_DIGEST=pushed, PACKAGES=json.dumps(packages))
                    subprocess.run(["/bin/bash", "-eo", "pipefail", "-c", script], cwd=root, env=env, check=True)
                    self.assertEqual(delete, (root / "deleted").exists())

    def test_freeze_callers_pass_only_the_two_environment_secrets(self):
        jobs = jobs_of(self.workflow)
        reusable = WORKFLOW.with_name("release-freeze.yml").read_text()
        self.assertIn("    environment: release-freeze", jobs_of(reusable)["change"])
        expected = {"RELEASE_FREEZE_APP_ID", "RELEASE_FREEZE_PRIVATE_KEY"}
        for name in ("freeze", "unfreeze"):
            caller = jobs[name]
            self.assertNotIn("secrets: inherit", caller)
            self.assertIn("    secrets:\n", caller)
            self.assertEqual(expected, set(re.findall(
                r"^      (RELEASE_FREEZE_\w+): \$\{\{ secrets\.\1 \}\}$", caller, re.M)))
        for key in expected:
            self.assertIn(f"      {key}:\n        required: true", reusable)

    def test_unfreeze_is_independent_of_release_outcome_and_cleanup(self):
        inputs = {"check-main-ci": True, "check-nightly": True, "build-cloud-dev": True}
        jobs = jobs_of(self.workflow)
        self.assertEqual(set(jobs) - {"unfreeze"}, set(prerequisites(jobs["unfreeze"])))
        for job in jobs.keys() - {"unfreeze"}:
            for verdict in ("failure", "cancelled"):
                with self.subTest(job=job, verdict=verdict):
                    results = simulate_release(self.workflow, inputs, {job: verdict})
                    self.assertEqual("success", results["unfreeze"])
                    if job in {"version", "freeze", "approve", "draft"}:
                        self.assertEqual("skipped", results["publish"])

    def test_maintenance_cannot_skip_full_nightly(self):
        inputs = {"maintenance-tag": "v0.9.0", "check-nightly": False, "build-cloud-dev": False}
        results = simulate_release(self.workflow, inputs, {"nightly": "failure"})
        self.assertEqual("failure", results["nightly"])
        self.assertEqual("skipped", results["publish"])

    def test_failed_required_jobs_block_approval(self):
        inputs = {"check-main-ci": True, "check-nightly": True, "build-cloud-dev": True}
        for job in ("version", "nightly", "cli-native", "release-images", "gates", "draft", "cloud-dev"):
            with self.subTest(job=job):
                results = simulate_release(self.workflow, inputs, {job: "failure"})
                self.assertEqual("skipped", results["approve"])
                self.assertEqual("skipped", results["publish"])

    def test_release_checks_have_no_temporary_exception(self):
        cli = CLI_WORKFLOW.read_text()
        for marker in ("v080-exception", "skip_release_tests", "skip-release-tests"):
            self.assertNotIn(marker, self.workflow)
            self.assertNotIn(marker, cli)
            self.assertNotIn(marker, IMAGE_WORKFLOW.read_text())

    def test_removing_the_completeness_dependency_is_detected(self):
        mutated = re.sub(r"(  cloud-dev:\n.*?^    needs:) [^\n]+", r"\1 [version, gates]",
                         self.workflow, count=1, flags=re.MULTILINE | re.DOTALL)
        with self.assertRaisesRegex(AssertionError, "must succeed before Cloud dev"):
            require_completeness_before_dev(mutated, self.distribution)

    def test_removing_the_executable_check_is_detected(self):
        mutated = re.sub(r"^        run: bash .*prepare-release-distribution\.sh[^\n]+", "",
                         self.workflow, flags=re.MULTILINE)
        with self.assertRaisesRegex(AssertionError, "one executable distribution-completeness check"):
            require_completeness_before_dev(mutated, self.distribution)

    def test_removing_the_manifest_from_the_distribution_script_is_detected(self):
        mutated = self.distribution.replace(".github/scripts/release-manifest.sh", "true")
        with self.assertRaisesRegex(AssertionError, "must run the release manifest check"):
            require_completeness_before_dev(self.workflow, mutated)

    def test_bypassing_failed_prerequisites_is_detected(self):
        mutated = self.workflow.replace("      && needs.draft.result == 'success'\n    permissions:",
                                        "    permissions:", 1)
        self.assertNotEqual(self.workflow, mutated)
        with self.assertRaises(AssertionError):
            require_completeness_before_dev(mutated, self.distribution)

    def test_skipping_the_completeness_step_is_detected(self):
        self.require_step_override_rejected("if: false")

    def test_tolerating_a_failed_completeness_step_is_detected(self):
        self.require_step_override_rejected("continue-on-error: true")

    def require_step_override_rejected(self, override):
        _, step = completeness_check(jobs_of(self.workflow))
        header = step.splitlines()[0] + "\n"
        self.assertIn(header, self.workflow)
        mutated = self.workflow.replace(header, header + f"        {override}\n", 1)
        with self.assertRaisesRegex(AssertionError, "step must not skip or tolerate failure"):
            require_completeness_before_dev(mutated, self.distribution)


if __name__ == "__main__":
    unittest.main()
