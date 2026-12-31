#!/usr/bin/env python3
"""Replay the AMD64 image-smoke workflow step without a Docker daemon."""

import os
from pathlib import Path
import signal
import subprocess
import tempfile
import textwrap
import time
import unittest


WORKFLOW = Path(__file__).resolve().parents[1] / "workflows" / "ci.yml"
INPUT = '          python3 deploy/cloud/prepare-test-inputs.py'
COMMANDS = r"""
stage() {
  printf 'stage:%s\n' "$1"
  if [[ "$CANCEL_AT" == "$1" ]]; then
    kill -s "$CANCEL_SIGNAL" "$STEP_PID"
  fi
  case "$1" in
    create) return "$CREATE_EXIT" ;;
    bootstrap) return "$BOOTSTRAP_EXIT" ;;
    smoke)
      if [[ -n "$LONG_SMOKE" ]]; then
        command python3 "$LONG_SMOKE" "$TAPSTATE_TEST_CLOUD_RELEASE_DIR" "$IGNORE_TERM" "$NESTED_GROUP" || return "$?"
      fi
      return "$SMOKE_EXIT" ;;
    cleanup) return "$CLEANUP_EXIT" ;;
  esac
}
python3() {
  case "$1:$2" in
    -:*) command python3 "$@" ;;
    .github/scripts/image-smoke-stage.py:run)
      local script="$1" directory="$3"
      shift 3
      if [[ "$CANCEL_WINDOW" == pre-session && "$1:$2:$3" == docker:buildx:create ]]; then
        touch "$TAPSTATE_TEST_CLOUD_RELEASE_DIR/pre-session-ready"
        for ((attempt=0; attempt<200; attempt++)); do
          [[ ! -e "$TAPSTATE_TEST_CLOUD_RELEASE_DIR/release" ]] || break
          sleep 0.02
        done
      fi
      exec python3 "$script" run "$directory" bash -c '"$@"' fixture "$@"
      ;;
    .github/scripts/image-smoke-stage.py:stop)
      command python3 "$@" || return "$?"
      if [[ "$CANCEL_WINDOW" == pre-session ]]; then
        touch "$TAPSTATE_TEST_CLOUD_RELEASE_DIR/stop-seen"
      fi
      ;;
    *) stage prepare ;;
  esac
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
export STEP_PID=$$
export -f stage docker bash
if [[ "$CANCEL_AT" == cleanup ]]; then
  unset -f docker
fi
if [[ -n "$CANCEL_BEFORE" ]]; then
  trap 'if [[ "${BASH_COMMAND#run_stage }" == "$CANCEL_BEFORE"* ]]; then
    trap - DEBUG
    kill -s "$CANCEL_SIGNAL" "$$"
  fi' DEBUG
fi
if [[ "$CANCEL_AFTER_SMOKE" == 1 ]]; then
  set -T
  trap 'if [[ "$BASH_COMMAND" == stage_pid= && -n "${stage_pid:-}" && -s "$stage_result" &&
              "$(cat "$stage_result")" == "$SMOKE_EXIT" ]]; then
    printf "injected:recorded-status\n"
    trap - DEBUG
    kill -s "$CANCEL_SIGNAL" "$$"
  fi' DEBUG
fi
"""


CLEANUP_DOCKER = r'''#!/bin/bash
case "$1:$2" in
  buildx:create)
    stage create || exit "$?"
    printf 'owned:%s\n' "$4"
    ;;
  buildx:inspect)
    if [[ "$4" == --bootstrap ]]; then stage bootstrap; fi
    ;;
  buildx:rm)
    printf 'removed:%s\n' "$3"
    stage cleanup
    ;;
esac
'''

CANCELLATION_PS = r'''#!/bin/bash
snapshot="$(/bin/ps "$@")" || exit
root="$TAPSTATE_TEST_CLOUD_RELEASE_DIR"
if mkdir "$root/ps-intercept" 2>/dev/null; then
  touch "$root/release"
  for ((attempt=0; attempt<100; attempt++)); do
    case "$CANCEL_WINDOW" in
      late-group) [[ ! -s "$root/nested-ready" ]] || break ;;
      known-exit) compgen -G "$root/image-smoke-stage.*/status" >/dev/null && break ;;
    esac
    sleep 0.02
  done
fi
printf '%s\n' "$snapshot"
'''


def workflow_step():
    job = WORKFLOW.read_text().split("\n  image-smoke:\n", 1)[1]
    run = INPUT + job.split(INPUT, 1)[1].split("\n      - name:", 1)[0]
    return textwrap.dedent(run)


class ImageSmokeWorkflowTest(unittest.TestCase):
    def run_step(self, expected, *, cleanup=True, smoke=True, forbidden_stage=None, interrupt=None,
                 ignore_term=False, nested_group=False, **settings):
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
                       PROBE_TERM="0", CANCEL_BEFORE="", LONG_SMOKE="", IGNORE_TERM=str(int(ignore_term)),
                       RUNNER_TEMP=directory, NESTED_GROUP=str(int(nested_group)),
                       CANCEL_AFTER_SMOKE="0", CANCEL_WINDOW="")
            env.update(settings)
            if env["CANCEL_AT"] == "cleanup":
                docker = mock.parent / "docker"
                docker.unlink()
                docker.write_text(CLEANUP_DOCKER)
                docker.chmod(0o700)
            if env["CANCEL_WINDOW"] in ("late-group", "known-exit"):
                ps = mock.parent / "ps"
                ps.write_text(CANCELLATION_PS)
                ps.chmod(0o700)
            command = ["bash", "-e", "-c", COMMANDS + workflow_step()]
            if interrupt is None:
                result = subprocess.run(command, env=env, capture_output=True, text=True,
                                        timeout=15, check=False)
            elif env["CANCEL_WINDOW"] == "pre-session":
                result = self.interrupt_before_session(command, env, Path(directory), interrupt)
            else:
                result = self.interrupt_smoke(command, env, Path(directory), interrupt)
        events = result.stdout.splitlines()
        self.assertEqual(result.returncode, expected, (events, result.stderr))
        if settings.get("CANCEL_AFTER_SMOKE") == "1":
            self.assertIn("injected:recorded-status", events)
        self.assertEqual("stage:smoke" in events, smoke, events)
        if forbidden_stage:
            self.assertNotIn(f"stage:{forbidden_stage}", events)
        self.assertEqual(events.count("stage:cleanup"), int(cleanup), events)
        owned = [event.removeprefix("owned:") for event in events if event.startswith("owned:")]
        removed = [event.removeprefix("removed:") for event in events if event.startswith("removed:")]
        self.assertEqual(owned, removed, events)
        self.assertEqual(len(removed), int(cleanup), events)
        return result.stderr

    def wait_for_marker(self, path, step):
        deadline = time.monotonic() + 5
        while not path.exists():
            self.assertIsNone(step.poll(), f"step exited before creating {path.name}")
            self.assertLess(time.monotonic(), deadline, f"missing fixture marker {path.name}")
            time.sleep(0.02)

    def interrupt_before_session(self, command, env, directory, interrupt):
        with subprocess.Popen(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True, start_new_session=True) as step:
            try:
                self.wait_for_marker(directory / "pre-session-ready", step)
                step.send_signal(interrupt)
                self.wait_for_marker(directory / "stop-seen", step)
                with self.assertRaises(subprocess.TimeoutExpired):
                    step.wait(timeout=0.25)
            finally:
                (directory / "release").touch()
            stdout, stderr = step.communicate(timeout=5)
            return subprocess.CompletedProcess(command, step.returncode, stdout, stderr)

    def interrupt_smoke(self, command, env, directory, interrupt):
        smoke = directory / "long-smoke.py"
        smoke.write_text(textwrap.dedent("""
            import os
            from pathlib import Path
            import signal
            import subprocess
            import sys
            import time

            root = Path(sys.argv[1])
            mode = os.environ["CANCEL_WINDOW"]
            if sys.argv[2] == "nested":
                (root / "nested-starting").write_text(str(os.getpid()))
                (root / "nested-starting").rename(root / "nested-ready")
                time.sleep(25)
                sys.exit(0)

            def terminate(signum, _frame):
                (root / "forwarded").write_text(str(signum))
                if sys.argv[2] == "0":
                    sys.exit(143)

            signal.signal(signal.SIGTERM, terminate)
            if sys.argv[3] == "1":
                os.setpgrp()
            (root / "starting").write_text(str(os.getpid()))
            (root / "starting").rename(root / "ready")
            if mode:
                until = time.monotonic() + 6
                while not (root / "release").exists() and time.monotonic() < until:
                    time.sleep(0.01)
                if mode == "known-exit":
                    sys.exit(int(os.environ["SMOKE_EXIT"]))
                child = subprocess.Popen([sys.executable, __file__, str(root), "nested"],
                                         preexec_fn=os.setpgrp)
                sys.exit(child.wait())
            time.sleep(25)
        """))
        env["LONG_SMOKE"] = str(smoke)
        ready = directory / "ready"
        child = None
        completed = False
        with subprocess.Popen(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True, start_new_session=True) as step:
            try:
                self.wait_for_marker(ready, step)
                child = int(ready.read_text())
                step.send_signal(interrupt)
                try:
                    stdout, stderr = step.communicate(timeout=4)
                except subprocess.TimeoutExpired:
                    raise AssertionError("step and smoke child did not terminate after cancellation") from None
                completed = True
                if env["CANCEL_WINDOW"] == "known-exit":
                    self.assertTrue((directory / "release").exists(), "status race was not injected")
                    self.assertFalse((directory / "forwarded").exists(), "completed stage was signalled")
                else:
                    self.assertEqual((directory / "forwarded").read_text(), str(int(signal.SIGTERM)))
                if env["CANCEL_WINDOW"] == "late-group":
                    self.assertTrue((directory / "nested-ready").exists(), "late group did not start")
                return subprocess.CompletedProcess(command, step.returncode, stdout, stderr)
            finally:
                if step.poll() is None:
                    os.killpg(step.pid, signal.SIGKILL)
                if not completed:
                    nested = directory / "nested-ready"
                    for pid in (child, int(nested.read_text()) if nested.exists() else None):
                        if pid is not None:
                            try:
                                os.kill(pid, signal.SIGKILL)
                            except ProcessLookupError:
                                pass

    def test_inflight_smoke_cancellation_only_signals_the_entry_shell(self):
        for interrupt, code in ((signal.SIGINT, 130), (signal.SIGTERM, 143)):
            for ignore_term, nested_group in ((False, False), (True, False), (False, True), (True, True)):
                with self.subTest(interrupt=interrupt, ignore_term=ignore_term, nested_group=nested_group):
                    self.run_step(code, interrupt=interrupt, ignore_term=ignore_term, nested_group=nested_group)

    def test_cancellation_before_session_creation_keeps_the_marker_until_the_supervisor_exits(self):
        for interrupt, code in ((signal.SIGINT, 130), (signal.SIGTERM, 143)):
            with self.subTest(interrupt=interrupt):
                self.run_step(code, interrupt=interrupt, CANCEL_WINDOW="pre-session",
                              cleanup=False, smoke=False, forbidden_stage="create")

    def test_cancellation_stops_a_group_created_after_the_first_scan(self):
        self.run_step(130, interrupt=signal.SIGINT, CANCEL_WINDOW="late-group")

    def test_failure_recorded_during_the_cancellation_scan_stays_primary(self):
        for status in (137, 143):
            with self.subTest(status=status):
                warning = self.run_step(status, interrupt=signal.SIGINT, CANCEL_WINDOW="known-exit",
                                        SMOKE_EXIT=str(status), CLEANUP_EXIT="24")
                self.assertIn("cleanup failed (exit 24)", warning)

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

    def test_completed_smoke_status_survives_cancellation(self):
        for status in (137, 143):
            with self.subTest(status=status):
                self.run_step(status, SMOKE_EXIT=str(status), CANCEL_AFTER_SMOKE="1", CANCEL_SIGNAL="INT")

    def test_cancellation_during_external_cleanup_preserves_status_and_diagnostic(self):
        for signal, cancel_status in (("INT", 130), ("TERM", 143)):
            for smoke_status in (0, 17):
                with self.subTest(signal=signal, smoke_status=smoke_status):
                    warning = self.run_step(smoke_status or cancel_status, CANCEL_AT="cleanup",
                                            CANCEL_SIGNAL=signal, SMOKE_EXIT=str(smoke_status),
                                            CLEANUP_EXIT="24")
                    self.assertIn("cleanup failed (exit 24)", warning)
                    self.assertNotIn("No such file or directory", warning)

    def test_cleanup_failure_after_success_is_visible(self):
        error = self.run_step(24, CLEANUP_EXIT="24")
        self.assertIn("cleanup failed (exit 24)", error)

    def test_probe_signal_is_best_effort(self):
        error = self.run_step(0, PROBE_TERM="1")
        self.assertIn("interrupted (signal 15): ['uname', '-r']", error)


if __name__ == "__main__":
    unittest.main()
