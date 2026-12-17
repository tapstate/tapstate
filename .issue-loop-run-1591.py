"""Run the single retained Stop case and distinguish the reported failure from setup errors."""

import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from xml.etree import ElementTree

CASE = "KeepingStopAfterPartialSharedSnapshotIT"
METHOD = "keepingStopSettlesAfterALaterSharedSourceRejectsItsModel"
MARKER = "EXPECTED_DEFECT_PARTIAL_SHARED_SNAPSHOT_STOP:"
RESOURCES = Path("/Users/samuel/tapstate/memory/.issue-loop/resources/1591")
DEFAULT = RESOURCES / "b9ba42f230f04b9387ce2a62d55b30e7/tmp"


def outcome(returncode, report):
    cases = ElementTree.parse(report).getroot().findall("testcase")
    if len(cases) != 1 or cases[0].get("name") != METHOD:
        return 2
    case = cases[0]
    if case.find("error") is not None or case.find("skipped") is not None:
        return 2
    failure = case.find("failure")
    if failure is None:
        return 0 if returncode == 0 else 2
    if (returncode == 1 and failure.get("type") == "java.lang.AssertionError"
            and failure.get("message", "").startswith(MARKER)):
        return 1
    return 2


def main():
    supplied = Path(os.environ.get("TMPDIR", "")).resolve()
    tmp = supplied if supplied.name == "tmp" and supplied.parent.parent == RESOURCES else DEFAULT
    owner = tmp.parent.name
    label = "io.tapstate.issue-loop.owner"
    env = dict(os.environ, TMPDIR=str(tmp), TMP=str(tmp), TEMP=str(tmp),
               TESTCONTAINERS_RYUK_DISABLED="true", TAPSTATE_TEST_CONTAINER_LABELS=f"{label}={owner}")
    env["JAVA_TOOL_OPTIONS"] = (env.get("JAVA_TOOL_OPTIONS", "") + f" -Djava.io.tmpdir={tmp}").strip()
    subprocess.run(["docker", "info", "--format", "{{.ServerVersion}}"], env=env, check=True)

    root = Path(__file__).resolve().parent
    run = Path(tempfile.mkdtemp(dir=tmp, prefix="retained-stop-"))
    source = run / "source"
    shutil.copytree(root, source, ignore=shutil.ignore_patterns(".git", ".issue-loop*", "target", "__pycache__"))
    connectors = Path(env.get("CONNECTORS_DIR", str(DEFAULT / "connectors"))).resolve()
    command = [
        "mvn", "-o", "-B", "-ntp", "-pl", "e2e", "-am",
        "-Dtest=NoUnitTestsSelected", "-Dsurefire.failIfNoSpecifiedTests=false",
        f"-Dit.test={CASE}#{METHOD}", "-Dfailsafe.failIfNoSpecifiedTests=false", "-Dapi.version=1.44",
        f"-Dtapstate.e2e.connectors-dir={connectors}", f"-Dtapstate.e2e.resource-owner={owner}",
        f"-Dtapstate.e2e.resource-owner-label={label}", "-Dtapstate.e2e.mongo-tmpfs=true", "verify",
    ]
    report = source / f"e2e/target/failsafe-reports/TEST-io.tapstate.e2e.{CASE}.xml"
    print(f"Running {CASE}#{METHOD}. Report: {report}", flush=True)
    result = subprocess.run(command, cwd=source, env=env, check=False)
    return outcome(result.returncode, report)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, subprocess.CalledProcessError, ElementTree.ParseError) as exc:
        print(f"Probe setup or execution failed: {exc}", file=sys.stderr)
        sys.exit(2)
