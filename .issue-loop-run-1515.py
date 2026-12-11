"""Run the one real-connector regression and distinguish its assertion from setup failures."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from xml.etree import ElementTree

CASE = "PostgresAddColumnClearingStopIT"
METHOD = "acceptedRefreshUnderLoadDoesNotStrandThePipeline"
RESOURCE = Path("/Users/samuel/tapstate/memory/.issue-loop/resources/1515")
DEFAULT = RESOURCE / "572ca2af24bc4bfbbbc2e39e82a1ef48/tmp"
JARS = RESOURCE / "c7204f3b227d499aa1c8dda173a3f301/tmp/connectors"


def main():
    tmp = Path(os.environ.get("TMPDIR", "")).resolve()
    if tmp.parent.parent != RESOURCE or tmp.name != "tmp":
        tmp = DEFAULT
    env = dict(os.environ, TMPDIR=str(tmp), TMP=str(tmp), TEMP=str(tmp), TESTCONTAINERS_RYUK_DISABLED="true")
    env["JAVA_TOOL_OPTIONS"] = (env.get("JAVA_TOOL_OPTIONS", "") + f" -Djava.io.tmpdir={tmp}").strip()
    subprocess.run(["docker", "info", "--format", "{{.ServerVersion}}"], env=env, check=True)
    root = Path(__file__).resolve().parent
    work = Path(tempfile.mkdtemp(dir=tmp, prefix="probe-"))
    shutil.copytree(root, work / "source", ignore=shutil.ignore_patterns(".git", ".issue-loop*", "target", "__pycache__"))
    source = work / "source"
    connectors = Path(env.get("CONNECTORS_DIR", str(JARS)))
    command = ["mvn", "-o", "-B", "-ntp", "-T", "2", "-pl", "e2e", "-am", "-Dtest=NoUnitTestsSelected",
               "-Dsurefire.failIfNoSpecifiedTests=false", f"-Dit.test={CASE}#{METHOD}",
               "-Dfailsafe.failIfNoSpecifiedTests=false", "-Dapi.version=1.44",
               f"-Dtapstate.it.jvmArgs=-Djava.io.tmpdir={tmp}", f"-Dtapstate.e2e.connectors-dir={connectors}",
               "-Dtapstate.e2e.resource-owner-label=io.tapstate.issue-loop.owner",
               f"-Dtapstate.e2e.resource-owner={tmp.parent.name}", "verify"]
    print(f"Running {CASE}#{METHOD} in {source}", flush=True)
    build = subprocess.run(command, cwd=source, env=env)
    report = source / f"e2e/target/failsafe-reports/TEST-io.tapstate.e2e.{CASE}.xml"
    tests = ElementTree.parse(report).getroot().findall("testcase")
    if len(tests) != 1 or tests[0].get("name") != METHOD:
        return 2
    case = tests[0]
    if case.find("error") is not None or case.find("skipped") is not None:
        return 2
    failure = case.find("failure")
    if failure is None:
        return 0 if build.returncode == 0 else 2
    if build.returncode == 1 and failure.get("type") == "java.lang.AssertionError" and (
            failure.get("message", "").startswith("EXPECTED_DEFECT_TS0480015:")):
        return 1
    return 2


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, subprocess.CalledProcessError, ElementTree.ParseError) as exc:
        print(f"Probe setup or execution failed: {exc}", file=sys.stderr)
        sys.exit(2)
