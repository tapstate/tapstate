#!/usr/bin/env bash
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
python3 -B - "$here/connector-maven-inputs.py" <<'PY'
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

def call(*args, expected=0):
    result = subprocess.run([sys.executable, sys.argv[1], *map(str, args)],
                            text=True, capture_output=True)
    assert result.returncode == expected, result.stderr
    return result.stdout.strip()

with TemporaryDirectory() as directory:
    root = Path(directory)
    source, stable, overlay, assembled = (root / name for name in
                                          ("source", "stable", "overlay", "assembled"))
    group = Path("io/tapstate")
    cloud = group / "cloud-sdk" / "1-SNAPSHOT"
    reactor = group / "app" / "1"
    (source / cloud).mkdir(parents=True)
    (source / reactor).mkdir(parents=True)
    pinned = cloud / "cloud-sdk-1-20261125.033410-1.pom"
    dynamic = cloud / "cloud-sdk-1-SNAPSHOT.pom"
    (source / pinned).write_text("explicit")
    (source / dynamic).write_text("effective dependency model")
    (source / cloud / "_remote.repositories").write_text(
        f"{pinned.name}>nexus=\n{dynamic.name}>nexus=\n")
    timestamp = cloud / "cloud-sdk-1-20261125.033402-1.pom"
    (source / timestamp).write_text("effective dependency model")
    with (source / cloud / "_remote.repositories").open("a") as tracking:
        tracking.write(f"{timestamp.name}>nexus=\n")
    (source / cloud / "maven-metadata-nexus.xml").write_text(
        "<metadata><versioning><snapshotVersions><snapshotVersion>"
        "<extension>pom</extension><value>1-20261125.033402-1</value>"
        "</snapshotVersion></snapshotVersions></versioning></metadata>"
    )
    pins = source / "example" / "pins" / "1"
    pins.mkdir(parents=True)
    (pins / "pins-1.pom").write_text(
        "<project xmlns='http://maven.apache.org/POM/4.0.0'><properties>"
        "<pin>1-20261125.033402-1</pin></properties><dependencies><dependency>"
        "<groupId>io.tapstate</groupId><artifactId>sibling</artifactId>"
        "<version>${pin}</version></dependency><dependency>"
        "<groupId>io.tapstate</groupId><artifactId>cloud-sdk</artifactId>"
        "<version>1-20261125.033410-1</version></dependency></dependencies></project>"
    )
    sibling = group / "sibling" / "1-SNAPSHOT"
    (source / sibling).mkdir(parents=True)
    pinned_timestamp = sibling / "sibling-1-20261125.033402-1.pom"
    alias = sibling / "sibling-1-SNAPSHOT.pom"
    for path in (pinned_timestamp, alias):
        (source / path).write_text("same published model")
    (source / sibling / "_remote.repositories").write_text(
        f"{pinned_timestamp.name}>nexus=\n{alias.name}>nexus=\n"
    )
    (source / sibling / "maven-metadata-nexus.xml").write_bytes(
        (source / cloud / "maven-metadata-nexus.xml").read_bytes()
    )
    legacy = group / "legacy" / "1-SNAPSHOT"
    (source / legacy).mkdir(parents=True)
    legacy_files = ["legacy-1-SNAPSHOT.pom", "legacy-1-20261125.033402-1.pom",
                    "legacy-1-20261124.033402-1.pom"]
    for name in legacy_files:
        (source / legacy / name).write_text(name)
    (source / legacy / "_remote.repositories").write_text(
        "".join(f"{name}>nexus=\n" for name in legacy_files)
    )
    (source / legacy / "maven-metadata-nexus.xml").write_text(
        "<metadata><versioning><snapshot><timestamp>20261125.033402</timestamp>"
        "<buildNumber>1</buildNumber></snapshot></versioning></metadata>"
    )
    (source / reactor / "app-1.pom").write_text("local reactor output")
    (source / reactor / "_remote.repositories").write_text("app-1.pom>=\n")
    (source / cloud / f"{dynamic.name}.lastUpdated").touch()

    call("split", source, stable, overlay)
    assert (stable / pinned).read_text() == "explicit"
    assert not (stable / dynamic).exists()
    assert not (stable / timestamp).exists()
    assert (overlay / timestamp).is_file()
    assert (stable / pinned_timestamp).is_file()
    assert not (overlay / alias).exists()
    assert not (stable / alias).exists()
    assert all((overlay / legacy / name).is_file() for name in legacy_files)
    assert not (stable / legacy).exists()
    assert not (stable / reactor / "app-1.pom").exists()
    assert not list(overlay.rglob("*.lastUpdated"))
    assert (overlay / dynamic).read_text() == "effective dependency model"
    call("combine", stable, assembled)
    call("combine", overlay, assembled)
    assert set((assembled / cloud / "_remote.repositories").read_text().split()) == {
        f"{pinned.name}>nexus=", f"{dynamic.name}>nexus=", f"{timestamp.name}>nexus=",
    }
    manifest = root / "manifest.json"
    call("seal", stable, overlay, manifest)
    assert call("inspect", stable, manifest).splitlines() == [
        "io.tapstate:cloud-sdk:1-SNAPSHOT:pom", "io.tapstate:legacy:1-SNAPSHOT:pom",
    ]
    call("same-model", overlay, manifest)
    (overlay / timestamp).rename(overlay / cloud / "cloud-sdk-1-20261126.033402-2.pom")
    call("same-model", overlay, manifest)
    (overlay / dynamic).write_text("new dependency model")
    call("same-model", overlay, manifest, expected=1)
    manifest_before = json.loads(manifest.read_text())
    (stable / pinned).unlink()
    call("inspect", stable, manifest, expected=1)
    assert json.loads(manifest.read_text()) == manifest_before

    pom = pins / "pins-1.pom"
    pom.write_text(pom.read_text().replace("</dependencies>",
        "<dependency><groupId>io.tapstate</groupId><artifactId>sibling</artifactId>"
        "<version>1-SNAPSHOT</version></dependency></dependencies>"))
    both_stable, both_overlay = root / "both-stable", root / "both-overlay"
    call("split", source, both_stable, both_overlay)
    assert (both_stable / pinned_timestamp).is_file()
    assert (both_overlay / alias).is_file()

    selected = root / "selected.json"
    approved_url = "https://nexus.tapdata.net/repository/maven-snapshots/"
    origin = f"nexus-snapshots-{hashlib.sha1(approved_url.encode()).hexdigest()}"
    (source / cloud / "_remote.repositories").write_text(f"{timestamp.name}>{origin}=\n")
    metadata_path = source / cloud / "maven-metadata-nexus-snapshots.xml"
    metadata_path.write_text(
        "<metadata><groupId>io.tapstate</groupId><artifactId>cloud-sdk</artifactId>"
        "<versioning><snapshotVersions><snapshotVersion><extension>pom</extension>"
        "<value>1-20261125.033402-1</value></snapshotVersion></snapshotVersions></versioning></metadata>"
    )
    call("snapshot-lock", source, selected)
    before = json.loads(selected.read_text())
    assert before["io.tapstate:cloud-sdk:1-SNAPSHOT:pom:"]["version"] == "1-20261125.033402-1"
    (source / timestamp).write_text("different remote bytes")
    call("snapshot-lock", source, selected)
    assert json.loads(selected.read_text()) != before

print("connector Maven input smoke: timestamp coexistence, repository provenance, model drift and missing dependency passed")
PY
python3 -B - "$here/connector-maven-inputs.sh" <<'PY'
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

with TemporaryDirectory() as directory:
    root = Path(directory)
    bin_dir = root / "bin"
    bin_dir.mkdir()
    for name, body in {
        "timeout": '''
verbose=false
if [ "$1" = --verbose ]; then
  verbose=true
  shift
fi
shift 2
"$@"
status=$?
if [ "$verbose" = true ] && [ "$status" = 137 ] && [ "$MODE" = forced-timeout ]; then
  echo "timeout: sending signal KILL to command 'mvn'" >&2
fi
exit "$status"
''',
        "sleep": 'exit 0',
        "mvn": '''
printf '%s\n' "$*" >> "$TEST_LOG"
case "$*" in
  *" -o "*) exit 0 ;;
esac
if [ "$MODE" = metadata ]; then
  if [ -f "$RUNNER_TEMP/current-origins" ]; then
    current="$RUNNER_TEMP/connector-maven/resolve/org/example/demo/1-SNAPSHOT"
    cp "$RUNNER_TEMP/current-origins" "$current/_remote.repositories" || exit 1
    if [ -f "$RUNNER_TEMP/replace-selected" ]; then
      echo replaced > "$current/demo-1-20261221.011203-1.jar"
      echo replaced > "$current/demo-1-SNAPSHOT.jar"
    fi
    if [ -f "$RUNNER_TEMP/changed" ]; then
      echo changed > "$current/demo-1-20261220.011203-1.jar"
    fi
  fi
  if [ "$RETRY_PREFIX" = true ]; then
    if [ "$(wc -l < "$TEST_LOG" | tr -d ' ')" = 1 ]; then
      echo "$WARNING"
      echo '[ERROR] Could not transfer artifact from/to central (https://repo.maven.apache.org/maven2): HTTP Status: 429'
      exit 1
    fi
  else
    echo "$WARNING"
  fi
  if [ "$FAIL_BUILD" = true ]; then
    echo '[ERROR] Non-resolvable import POM'
    exit 1
  fi
  echo '[INFO] BUILD SUCCESS'
  exit 0
fi
case "$MODE" in
  persistent)
    echo '[ERROR] Could not transfer artifact from/to central (https://repo.maven.apache.org/maven2): HTTP Status: 429'
    exit 1 ;;
  unrelated)
    echo '[ERROR] Compilation failed'
    exit 1 ;;
  stalled)
    exit 124 ;;
  killed)
    echo '[INFO] Downloaded from central: example-1.jar'
    exit 137 ;;
esac
if [ "$MODE" = transient ] && [ "$(wc -l < "$TEST_LOG" | tr -d ' ')" = 1 ]; then
  echo '[ERROR] Could not transfer artifact from/to central (https://repo.maven.apache.org/maven2): HTTP Status: 429'
  exit 1
fi
if [ "$MODE" = truncated ] && [ "$(wc -l < "$TEST_LOG" | tr -d ' ')" -eq 1 ]; then
  echo '[ERROR] Could not transfer artifact from/to central (https://repo.maven.apache.org/maven2): Premature end of Content-Length'
  exit 1
fi
for argument; do
  case "$argument" in
    -Dmaven.repo.local=*) repo=${argument#*=} ;;
  esac
done
path="$repo/org/example/example/1"
mkdir -p "$path"
echo artifact > "$path/example-1.pom"
echo 'example-1.pom>central=' > "$path/_remote.repositories"
if [ "$MODE" = slow ] || [ "$MODE" = forced-timeout ]; then
  case "$(wc -l < "$TEST_LOG" | tr -d ' ')" in
    1)
      touch "$path/example-1.jar"
      echo '[INFO] Downloaded from central: example-1.jar'
      if [ "$MODE" = forced-timeout ]; then exit 137; fi
      exit 124 ;;
    2)
      test -f "$path/example-1.pom" && test ! -e "$path/example-1.jar" || exit 1 ;;
  esac
fi
''',
    }.items():
        script = bin_dir / name
        script.write_text("#!/bin/sh\n" + body + "\n")
        script.chmod(0o755)

    checkout = root / "checkout"
    scripts = checkout / ".github/scripts"
    scripts.mkdir(parents=True)
    helper = Path(sys.argv[1])
    shutil.copyfile(helper.with_suffix(".py"), scripts / "connector-maven-inputs.py")
    shutil.copyfile(helper.with_name("maven_repository_sources.py"), scripts / "maven_repository_sources.py")
    subprocess.run(["git", "init", "-q", str(checkout)], check=True)

    (checkout / "pom.xml").write_text(
        "<project><properties><plugin.dependency.version>3.8.1</plugin.dependency.version>"
        "<plugin.failsafe.version>3.5.2</plugin.failsafe.version></properties></project>"
    )
    tests = checkout / "e2e/src/test/java/io/tapstate/e2e"
    tests.mkdir(parents=True)
    current_test = tests / "CliOfflineHelpIT.java"
    current_test.touch()

    # Model the runner's cached stable repository and per-run archive as separate paths.
    def prepare(name, mode, cache=None, progress=None):
        run = root / name
        run.mkdir()
        if cache:
            shutil.copytree(cache, run / "connector-maven/cache")
        if progress:
            shutil.copytree(progress, run / "connector-maven/progress")
        env = dict(os.environ, RUNNER_TEMP=str(run), GITHUB_OUTPUT=str(run / "outputs"),
                   GITHUB_RUN_ID=name, SOURCE_SHA="candidate", TEST_LOG=str(run / "calls"),
                   PATH=f"{bin_dir}:{os.environ['PATH']}", MODE=mode)
        result = subprocess.run(["bash", sys.argv[1], "prepare"], cwd=checkout, env=env,
                                text=True, capture_output=True)
        return run, env, result

    apache = ("[WARNING] Could not transfer metadata /.meta/prefixes.txt from/to "
              "apache.snapshots (https://repository.apache.org/snapshots): HTTP Status: 503")
    ow2 = ("[WARNING] Could not transfer metadata /.meta/prefixes.txt from/to ow2-snapshot "
           "(https://repository.ow2.org/nexus/content/repositories/snapshots): HTTP Status: 403")
    required = apache.replace("/.meta/prefixes.txt", "org.example:demo:1-SNAPSHOT/maven-metadata.xml")
    timeout = apache.replace("HTTP Status: 503", "Connect to repository.apache.org:443 "
                             "[repository.apache.org/37.27.138.133] failed: Connect timed out")
    required_timeout = timeout.replace("/.meta/prefixes.txt", "org.example:demo:1-SNAPSHOT/maven-metadata.xml")
    for name, warning in (("apache-timeout", timeout), ("timeout-missing", timeout), ("timeout-build", timeout),
                          ("reject-required", required_timeout), ("reject-mixed", timeout + "\n" + required_timeout),
                          ("reject-host", timeout.replace("repository.apache.org", "other.example")),
                          ("reject-id", timeout.replace("apache.snapshots", "other")),
                          ("reject-reason", timeout.replace("Connect timed out", "Read timed out")),
                          ("reject-path", timeout.replace("prefixes.txt", "prefixes.txt.bak")),
                          ("apache", apache), ("ow2", ow2), ("ow2-503", ow2.replace("403", "503")),
                          ("mixed", apache + "\n" + required), ("cached", ow2 + "\n[WARNING] metadata "
                           "org.example:demo:1-SNAPSHOT/maven-metadata.xml failed to transfer"),
                          ("similar", apache.replace("prefixes.txt", "prefixes.txt.bak")),
                          ("build", ow2), ("missing", apache), ("stale", apache), ("origin", ow2),
                          ("conflict", apache), ("bytes", ow2), ("absent", apache), ("untracked", ow2),
                          ("history", apache), ("changed-seed", apache), ("fresh-unlocked", ow2),
                          ("selected-seed", apache), ("pinned-seed", ow2),
                          ("selected-drift", apache), ("pinned-drift", ow2),
                          ("maven", apache), ("maven-untracked", ow2),
                          ("retry-missing", apache), ("retry-valid", ow2)):
        run = root / name
        work = run / "connector-maven"
        artifact = "maven" if name.startswith("maven") else "demo"
        snapshot = work / f"resolve/org/example/{artifact}/1-SNAPSHOT"
        snapshot.mkdir(parents=True)
        version = "1-20261221.011203-1"
        jar = f"{artifact}-{version}.jar"
        (snapshot / jar).write_bytes(b"resolved")
        (snapshot / f"{artifact}-1-SNAPSHOT.jar").write_bytes(b"resolved")
        origin = "unknown" if name == "origin" else "nexus-snapshots"
        (snapshot / "_remote.repositories").write_text(
            f"{jar}>{origin}=\n{artifact}-1-SNAPSHOT.jar>{origin}=\n")
        if name not in ("missing", "retry-missing", "timeout-missing"):
            selected = version.replace("1221", "1220") if name == "stale" else version
            (snapshot / "maven-metadata-nexus-snapshots.xml").write_text(
                f"<metadata><groupId>org.example</groupId><artifactId>{artifact}</artifactId>"
                "<versioning><snapshotVersions><snapshotVersion><extension>jar</extension>"
                f"<value>{selected}</value></snapshotVersion></snapshotVersions></versioning></metadata>")
        if name in ("history", "changed-seed", "fresh-unlocked"):
            old = "demo-1-20261220.011203-1.jar"
            (snapshot / old).write_bytes(b"older")
            with (snapshot / "_remote.repositories").open("a") as record:
                record.write(f"{old}>nexus-snapshots=\n")
            if name == "changed-seed":
                (run / "changed").touch()
            if name != "fresh-unlocked":
                shutil.copyfile(snapshot / "_remote.repositories", run / "current-origins")
                seed = run / "shared-maven-cache/repository/org/example/demo/1-SNAPSHOT"
                seed.mkdir(parents=True)
                (seed / old).write_bytes(b"older")
                (seed / "_remote.repositories").write_text(f"{old}>nexus-snapshots=\n")
        if name.startswith(("pinned-", "selected-")):
            seed = run / "shared-maven-cache/repository/org/example/demo/1-SNAPSHOT"
            seed.mkdir(parents=True)
            shutil.copyfile(snapshot / jar, seed / jar)
            (seed / "_remote.repositories").write_text(f"{jar}>nexus-snapshots=\n")
            shutil.copyfile(snapshot / "_remote.repositories", run / "current-origins")
            if name.startswith("pinned-"):
                (snapshot / "maven-metadata-nexus-snapshots.xml").unlink()
                (work / "resolve/pin.pom").write_text(
                    "<project><dependencies><dependency><groupId>org.example</groupId>"
                    f"<artifactId>demo</artifactId><version>{version}</version>"
                    "</dependency></dependencies></project>")
            if name.endswith("-drift"):
                (run / "replace-selected").touch()
        if name in ("untracked", "maven-untracked"):
            (snapshot / "_remote.repositories").unlink()
            release = work / "resolve/org/example/other/1"
            release.mkdir(parents=True)
            (release / "other-1.jar").write_bytes(b"other")
            (release / "_remote.repositories").write_text("other-1.jar>central=\n")
        if name == "bytes":
            (snapshot / "demo-1-SNAPSHOT.jar").write_bytes(b"different")
        if name == "absent":
            (snapshot / jar).unlink()
        if name == "conflict":
            shutil.copyfile(snapshot / "maven-metadata-nexus-snapshots.xml",
                            snapshot / "maven-metadata-central.xml")
            with (snapshot / "_remote.repositories").open("a") as record:
                record.write(f"{jar}>central=\n")
        env = dict(os.environ, RUNNER_TEMP=str(run), CONNECTOR_MAVEN_PUBLIC_INPUTS="true",
                   GITHUB_RUN_ID=name, SOURCE_SHA="candidate", TEST_LOG=str(run / "calls"),
                   PATH=f"{bin_dir}:{os.environ['PATH']}", MODE="metadata", WARNING=warning,
                   RETRY_PREFIX=str(name.startswith("retry-")).lower(), FAIL_BUILD=str(name in ("build", "timeout-build")).lower())
        result = subprocess.run(["bash", sys.argv[1], "prepare-ci"], cwd=checkout, env=env,
                                text=True, capture_output=True)
        log = result.stdout + result.stderr
        assert warning in log, log
        if name.startswith("retry-"):
            assert "Transient Central transfer failure" in log and log.count(warning) == 1, log
            assert len((run / "calls").read_text().splitlines()) == 3
        if name in ("apache", "apache-timeout", "ow2", "ow2-503", "history", "selected-seed",
                    "pinned-seed", "maven", "retry-valid"):
            assert result.returncode == 0, log
            assert len((run / "calls").read_text().splitlines()) == (3 if name == "retry-valid" else 2)
            lock = json.loads((work / "run/snapshots.json").read_text())
            if name == "pinned-seed":
                assert lock == {}
                assert (work / "stable/org/example/demo/1-SNAPSHOT" / jar).read_bytes() == b"resolved"
            else:
                assert lock[f"org.example:{artifact}:1-SNAPSHOT:jar:"]["version"] == version
            subprocess.run(["bash", sys.argv[1], "verify"], cwd=checkout, env=env, check=True)
        else:
            assert result.returncode != 0 and not list(run.rglob("*.tar.gz")), (name, log)
            if name in ("build", "timeout-build"):
                assert "Non-resolvable import POM" in log
            elif name == "changed-seed":
                assert f"Changed Maven SNAPSHOT seed: {old}" in log, log
            elif name.endswith("-drift"):
                assert f"Changed Maven SNAPSHOT seed: {jar}" in log, log
            elif name in ("mixed", "cached", "similar") or name.startswith("reject-"):
                assert "Could not establish current Maven SNAPSHOT metadata" in log
            else:
                diagnostic = {"maven-untracked": "Untracked Maven SNAPSHOT input: maven-1-",
                              "untracked": "Untracked Maven SNAPSHOT input",
                              "conflict": "Conflicting Maven SNAPSHOT sources",
                              "absent": "Missing Maven SNAPSHOT file"}.get(name, "Unverified Maven SNAPSHOT input")
                assert diagnostic in log, log

    for mode, expected_calls, expected_status in [
        ("persistent", 3, 1), ("unrelated", 1, 1), ("stalled", 1, 124), ("killed", 1, 137),
    ]:
        run, _, result = prepare(mode, mode)
        assert result.returncode == expected_status, result.stdout + result.stderr
        assert len((run / "calls").read_text().splitlines()) == expected_calls
        assert not (run / "outputs").exists()
        assert not list(run.rglob("*.tar.gz"))

    for mode in ("slow", "forced-timeout"):
        run, _, result = prepare(mode, mode)
        assert result.returncode == 0, result.stdout + result.stderr
        assert "Retrying with the same repository." in result.stdout
        assert len((run / "calls").read_text().splitlines()) == 7

    truncated, _, result = prepare("truncated", "truncated")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Transient Central transfer failure" in result.stdout
    assert len((truncated / "calls").read_text().splitlines()) == 7

    cold, env, result = prepare("cold", "transient")
    assert result.returncode == 0, result.stdout + result.stderr
    calls = (cold / "calls").read_text().splitlines()
    assert len(calls) == 7 and all(" -o " in command for command in calls[-3:])
    assert "refreshed=true" in (cold / "outputs").read_text()
    cache = cold / "connector-maven/cache"
    warm, _, result = prepare("warm", "unrelated", cache)
    assert result.returncode == 0, result.stdout + result.stderr
    assert not (warm / "calls").exists()
    assert "refreshed=false" in (warm / "outputs").read_text()
    shutil.rmtree(cold / "m2")
    restore = ["bash", sys.argv[1], "restore"]
    subprocess.run(restore, env=env, check=True, capture_output=True)
    assert (cold / "m2/org/example/example/1/example-1.pom").read_text() == "artifact\n"
    wrong_run = subprocess.run(restore, env=dict(env, GITHUB_RUN_ID="warm"), capture_output=True)
    assert wrong_run.returncode != 0

    failed, failed_env, failure = prepare("first-prewarm", "persistent")
    assert failure.returncode == 1
    partial = failed / "connector-maven/resolve/org/example/partial/1"
    partial.mkdir(parents=True)
    (partial / "partial-1.pom").write_text("already downloaded")
    (partial / "_remote.repositories").write_text("partial-1.pom>central=\n")
    subprocess.run(["bash", sys.argv[1], "retain-progress"], cwd=checkout, env=failed_env, check=True)
    staged = failed / "connector-maven/progress"
    assert (staged / "repository/org/example/partial/1/partial-1.pom").is_file()
    assert not (failed / "connector-maven/cache").exists()
    resumed, _, result = prepare("resumed", "normal", progress=staged)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Resuming retained stable Maven downloads." in result.stdout
    assert (resumed / "m2/org/example/partial/1/partial-1.pom").read_text() == "already downloaded"
    os.utime(staged / "retained", (1, 1))
    newer, _, result = prepare("newer", "unrelated", cache, staged)
    assert result.returncode == 0, result.stdout + result.stderr
    assert not (newer / "calls").exists()

    current_test.unlink()
    historical_test = tests / "CliArtifactApplyDeadlineIT.java"
    historical_test.touch()
    historical, _, result = prepare("historical", "normal")
    assert result.returncode == 0, result.stdout + result.stderr
    historical_calls = (historical / "calls").read_text().splitlines()
    assert len(historical_calls) == 6
    assert all("-Dit.test=CliArtifactApplyDeadlineIT" in call for call in historical_calls[2::3])
    historical_test.unlink()
    earlier, _, result = prepare("earlier", "normal")
    assert result.returncode == 0, result.stdout + result.stderr
    earlier_calls = (earlier / "calls").read_text().splitlines()
    assert len(earlier_calls) == 8
    assert all("surefire-junit-platform:3.5.2" in call for call in earlier_calls[1::4])
    assert all("-DskipITs verify" in call for call in earlier_calls[3::4])

print("connector Maven control smoke: bounded retry, failure isolation and warm reuse passed")
PY
