#!/usr/bin/env python3
"""Replay the AMD64 image-smoke workflow step without a Docker daemon."""

import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest


WORKFLOW = Path(__file__).resolve().parents[1] / "workflows" / "ci.yml"
INPUT = '          python3 deploy/cloud/prepare-test-inputs.py'
COMMANDS = r"""
stage() {
  printf 'stage:%s\n' "$1"
  if [[ "$CANCEL_AT" == "$1" ]]; then
    kill -s "$CANCEL_SIGNAL" "$$"
  fi
  case "$1" in
    create) return "$CREATE_EXIT" ;;
    bootstrap) return "$BOOTSTRAP_EXIT" ;;
    smoke) return "$SMOKE_EXIT" ;;
    cleanup) return "$CLEANUP_EXIT" ;;
  esac
}
python3() {
  if [[ "$1" == "-" ]]; then command python3 "$@"; else stage prepare; fi
}
docker() {
  case "$1:$2" in
    buildx:create)
      stage create || return "$?"
      printf 'owned:%s\n' "$4" ;;
    buildx:inspect) stage bootstrap ;;
    buildx:rm)
      printf 'removed:%s\n' "$3"
      stage cleanup ;;
    *) return 99 ;;
  esac
}
bash() { stage smoke; }
if [[ -n "$CANCEL_BEFORE" ]]; then
  trap 'if [[ "${BASH_COMMAND#run_stage }" == "$CANCEL_BEFORE"* ]]; then
    trap - DEBUG
    kill -s "$CANCEL_SIGNAL" "$$"
  fi' DEBUG
fi
"""


def workflow_step():
    job = WORKFLOW.read_text().split("\n  image-smoke:\n", 1)[1]
    run = INPUT + job.split(INPUT, 1)[1].split("\n      - name:", 1)[0]
    return textwrap.dedent(run)


class ImageSmokeWorkflowTest(unittest.TestCase):
    def run_step(self, expected, *, cleanup=True, smoke=True, forbidden_stage=None, **settings):
        with tempfile.TemporaryDirectory() as directory:
            mock = Path(directory) / "probe"
            mock.write_text('#!/bin/bash\nif [[ "$0" == */uname && "$PROBE_TERM" == 1 ]]; then kill -TERM "$$"; fi\n')
            mock.chmod(0o700)
            for name in ("uname", "docker", "containerd", "df"):
                (mock.parent / name).symlink_to(mock)
            env = dict(os.environ, PATH=directory + os.pathsep + os.environ["PATH"],
                       IMAGE_ARCH="amd64", GITHUB_RUN_ID="fixture", GITHUB_RUN_ATTEMPT="1",
                       TAPSTATE_TEST_CLOUD_RELEASE_DIR=directory, CANCEL_AT="", CANCEL_SIGNAL="TERM",
                       CREATE_EXIT="0", BOOTSTRAP_EXIT="0", SMOKE_EXIT="0", CLEANUP_EXIT="0",
                       PROBE_TERM="0", CANCEL_BEFORE="")
            env.update(settings)
            result = subprocess.run(["bash", "-e", "-c", COMMANDS + workflow_step()], env=env,
                                    capture_output=True, text=True, timeout=15, check=False)
        events = result.stdout.splitlines()
        self.assertEqual(result.returncode, expected, (events, result.stderr))
        self.assertEqual("stage:smoke" in events, smoke, events)
        if forbidden_stage:
            self.assertNotIn(f"stage:{forbidden_stage}", events)
        self.assertEqual(events.count("stage:cleanup"), int(cleanup), events)
        owned = [event.removeprefix("owned:") for event in events if event.startswith("owned:")]
        removed = [event.removeprefix("removed:") for event in events if event.startswith("removed:")]
        self.assertEqual(owned, removed, events)
        self.assertEqual(len(removed), int(cleanup), events)
        return result.stderr

    def test_recorded_cancellation_prevents_the_next_command(self):
        for signal, status in (("INT", 130), ("TERM", 143)):
            with self.subTest(signal=signal, stage="create"):
                self.run_step(status, CANCEL_BEFORE="docker buildx create",
                              CANCEL_SIGNAL=signal, cleanup=False, smoke=False,
                              forbidden_stage="create")
            with self.subTest(signal=signal, stage="smoke"):
                self.run_step(status, CANCEL_BEFORE="bash deploy/docker/image-smoke.sh",
                              CANCEL_SIGNAL=signal, smoke=False)

    def test_creation_failure_has_no_cleanup(self):
        self.run_step(19, CREATE_EXIT="19", cleanup=False, smoke=False)

    def test_creation_failure_survives_cancellation_without_cleanup(self):
        for signal in ("INT", "TERM"):
            with self.subTest(signal=signal):
                self.run_step(19, CREATE_EXIT="19", CANCEL_AT="create", CANCEL_SIGNAL=signal,
                              cleanup=False, smoke=False)

    def test_bootstrap_failure_survives_cleanup_failure(self):
        error = self.run_step(18, BOOTSTRAP_EXIT="18", CLEANUP_EXIT="24", smoke=False)
        self.assertIn("cleanup failed (exit 24)", error)

    def test_smoke_failure_survives_cancellation_and_cleanup_failure(self):
        for signal in ("INT", "TERM"):
            with self.subTest(signal=signal):
                error = self.run_step(17, SMOKE_EXIT="17", CLEANUP_EXIT="24",
                                      CANCEL_AT="smoke", CANCEL_SIGNAL=signal)
                self.assertIn("cleanup failed (exit 24)", error)

    def test_cancellation_after_successful_smoke_remains_visible(self):
        for signal, status in (("INT", 130), ("TERM", 143)):
            with self.subTest(signal=signal):
                self.run_step(status, CANCEL_AT="smoke", CANCEL_SIGNAL=signal)

    def test_cleanup_failure_after_success_is_visible(self):
        error = self.run_step(24, CLEANUP_EXIT="24")
        self.assertIn("cleanup failed (exit 24)", error)

    def test_probe_signal_is_best_effort(self):
        error = self.run_step(0, PROBE_TERM="1")
        self.assertIn("interrupted (signal 15): ['uname', '-r']", error)


if __name__ == "__main__":
    unittest.main()
