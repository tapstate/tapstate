#!/usr/bin/env bash
set -euo pipefail

helper=(python3 "$(dirname "$0")/connector-maven-inputs.py")
sha256=(sha256sum)
if ! command -v sha256sum >/dev/null; then
  sha256=(shasum -a 256)
fi
work="$RUNNER_TEMP/connector-maven"
cache="$work/cache"
run="$work/run"
repo="$work/resolve"
stable="$work/stable"
overlay="$work/overlay"
progress="$work/progress"
mkdir -p "$work"
export MAVEN_OPTS="${MAVEN_OPTS:-} -Djava.io.tmpdir=$RUNNER_TEMP"

settings=
if [[ "${NIGHTLY_MAVEN_USE_PROXY:-}" == true && ( "$1" == prepare || "$1" == restore ) ]]; then
  settings="$work/mirror-settings.xml"
  "${helper[@]}" mirror-settings "$HOME/.m2/settings.xml" "$settings"
fi

case "$1" in
  key)
    {
      git ls-files -z -- '**/pom.xml' pom.xml '.mvn/**' '.github/maven-settings*' \
        '.github/scripts/setup-ci-maven.sh' \
        '.github/scripts/_ci-shards.py' '.github/scripts/_connector-witnesses.py' \
        '.github/workflows/nightly-maven.yml' '.github/workflows/reactor-regression.yml' \
        '.github/workflows/real-connectors.yml' | xargs -0 "${sha256[@]}"
      "${sha256[@]}" .github/scripts/connector-maven-inputs.{sh,py}
      for file in "${MAVEN_HOME:?}/conf/settings.xml" "$HOME/.m2/settings.xml" "$HOME/.m2/toolchains.xml"; do
        if [[ -f "$file" ]]; then "${sha256[@]}" < "$file"; fi
      done
      printf '%s\n' "${NIGHTLY_MAVEN_USE_PROXY:-}"
      java -version 2>&1
      mvn -v | sed -n '/Apache Maven /p'
      uname -sm
    } | "${sha256[@]}" | awk '{ print $1 }'
    exit
    ;;
  restore|verify)
    cd "$run"
    test "$(cat identity)" = "$SOURCE_SHA:$GITHUB_RUN_ID"
    "${sha256[@]}" -c connector-maven-inputs.tar.gz.sha256
    if [[ "$1" == restore ]]; then
      mkdir "$RUNNER_TEMP/m2"
      tar -xzf connector-maven-inputs.tar.gz -C "$RUNNER_TEMP/m2"
    fi
    exit
    ;;
  retain-progress)
    # After an offline verification failure the downloaded repository has already been split.
    rm -rf "$progress"
    mkdir -p "$progress/repository"
    if [[ -d "$repo" ]]; then
      "${helper[@]}" split "$repo" "$progress/repository" "$work/progress-overlay"
    else
      cp -a "$stable/." "$progress/repository/"
    fi
    "${helper[@]}" seal "$progress/repository" "$work/no-overlay" "$progress/manifest.json"
    touch "$progress/retained"
    echo 'saved=true' >> "$GITHUB_OUTPUT"
    exit
    ;;
  prepare) ;;
  *) exit 2 ;;
esac

# Leave time for cache publication and for saving manual progress on failure.
preparation_deadline=$((SECONDS + 65 * 60))

run_maven() {
  local attempt=1 status remaining timed_out limit=720 offline=false
  if [[ "$1" == -o ]]; then
    limit=480
    offline=true
  fi
  if [[ -n "$settings" ]]; then
    set -- --settings "$settings" "$@"
  fi
  while true; do
    remaining=$((preparation_deadline - SECONDS))
    if (( remaining <= 0 )); then
      echo "Maven preparation exceeded its time budget." >&2
      return 124
    fi
    if (( remaining > limit )); then
      remaining=$limit
    fi
    if LANGUAGE=C timeout --verbose --kill-after=10s "${remaining}s" \
         mvn -B -Dstyle.color=never "$@" > "$work/maven.log" 2>&1; then
      cat "$work/maven.log"
      return
    else
      status=$?
    fi
    cat "$work/maven.log" >&2
    timed_out=false
    # Status 137 alone can also come from a kill outside the timeout supervisor.
    if [[ "$status" == 124 ]] || {
      [[ "$status" == 137 ]] &&
        grep -Eq '^g?timeout: sending signal KILL to command ' "$work/maven.log"
    }; then
      timed_out=true
      echo "Maven command reached its time limit after ${remaining}s." >&2
    fi
    if [[ "$attempt" == 3 ]]; then
      return "$status"
    fi
    if grep -Eq '^\[ERROR\].*from/to central \([^)]*\).*429' "$work/maven.log"; then
      # Preserve resolved artifacts, including SNAPSHOT selections; expire only failed Central transfers.
      python3 - "$repo" "$work/maven.log" <<'PY'
from pathlib import Path
import re
import sys

repository, log = map(Path, sys.argv[1:])
central = {url.replace(":", r"\:") for url in re.findall(
    r"from/to central \(([^)]*)\).*429", log.read_text())}
for marker in repository.rglob("*.lastUpdated"):
    lines = marker.read_text().splitlines(keepends=True)
    if any("429" in line and any(url in line for url in central) for line in lines):
        marker.write_text("".join(line for line in lines
                                  if not any(url in line for url in central)))
PY
      sleep "$((attempt * 5))"
    elif [[ "$timed_out" == true && "$offline" == false ]] &&
         grep -Fq '[INFO] Downloaded from ' "$work/maven.log"; then
      echo "Maven downloaded dependencies before timing out. Retrying with the same repository."
    else
      return "$status"
    fi
    if [[ "$timed_out" == true ]]; then
      "${helper[@]}" discard-untracked "$repo" || return
    fi
    attempt=$((attempt + 1))
  done
}

prepare_goals() {
  local tests=e2e/src/test/java/io/tapstate/e2e
  local it_args=()
  run_maven "$@" -DskipTests clean install || return
  if [[ -f "$tests/CliOfflineHelpIT.java" ]]; then
    it_args=('-Dit.test=CliOfflineHelpIT#nonHelpArgumentsStillResolveTheServer')
  elif [[ -f "$tests/CliArtifactApplyDeadlineIT.java" ]]; then
    it_args=('-Dit.test=CliArtifactApplyDeadlineIT')
  else
    # Historical sources can predate both self-contained tests. Resolve the
    # lazy JUnit provider explicitly and still run the e2e verification lifecycle.
    run_maven "$@" -pl e2e "org.apache.maven.plugins:maven-dependency-plugin:$dependency_plugin:get" \
      "-Dartifact=org.apache.maven.surefire:surefire-junit-platform:$failsafe_plugin" || return
    it_args=(-DskipITs)
  fi
  # The reactor uses the same JUnit platform provider and each module's verify hooks.
  run_maven "$@" -DskipTests verify || return
  run_maven "$@" -pl e2e -Dtest=__connector_maven_no_unit_tests__ \
    -Dsurefire.failIfNoSpecifiedTests=false \
    "-Dtapstate.it.jvmArgs=-Djava.io.tmpdir=$RUNNER_TEMP" "${it_args[@]}" verify
}

dependency_plugin=$(sed -n 's/.*<plugin.dependency.version>\(.*\)<\/plugin.dependency.version>.*/\1/p' pom.xml)
failsafe_plugin=$(sed -n 's/.*<plugin.failsafe.version>\(.*\)<\/plugin.failsafe.version>.*/\1/p' pom.xml)

mkdir -p "$repo" "$stable" "$overlay" "$run"
warm=false
# Clean rebuilds establish a new baseline once verified. Ignore a progress
# checkpoint when a newer verified cache has already superseded it.
if [[ -f "$progress/manifest.json" && "$progress/retained" -nt "$cache/verified" ]]; then
  "${helper[@]}" seed "$progress/repository" "$progress/manifest.json" "$repo"
  echo 'Resuming retained stable Maven downloads.'
elif [[ -f "$cache/manifest.json" ]]; then
  if coordinates=$("${helper[@]}" inspect "$cache/repository" "$cache/manifest.json"); then
    warm=true
  fi
  if [[ -d "$cache/repository" ]]; then
    if [[ "$warm" == true ]]; then
      cp -a "$cache/repository/." "$repo/"
    else
      "${helper[@]}" seed "$cache/repository" "$cache/manifest.json" "$repo"
    fi
  fi
fi

if [[ "$warm" == true ]]; then
  while IFS= read -r coordinate; do
    [[ -n "$coordinate" ]] || continue
    run_maven -C -N "-Dmaven.repo.local=$repo" \
      "org.apache.maven.plugins:maven-dependency-plugin:$dependency_plugin:get" \
      "-Dartifact=$coordinate" -Dtransitive=false
  done <<< "$coordinates"
  "${helper[@]}" split "$repo" "$stable" "$overlay"
  if ! "${helper[@]}" same-model "$overlay" "$cache/manifest.json"; then
    warm=false
  fi
fi

if [[ "$warm" == false ]]; then
  rm -rf "$cache/repository"
  prepare_goals -C "-Dmaven.repo.local=$repo"
  rm -rf "$stable" "$overlay"
  mkdir "$stable" "$overlay"
  "${helper[@]}" split "$repo" "$stable" "$overlay"
fi

assembled="$work/assembled"
mkdir "$assembled"
"${helper[@]}" combine "$stable" "$assembled"
"${helper[@]}" combine "$overlay" "$assembled"
tar -cf - -C "$assembled" . | gzip -1 > "$run/connector-maven-inputs.tar.gz"
rm -rf "$assembled" "$repo"
printf '%s:%s\n' "$SOURCE_SHA" "$GITHUB_RUN_ID" > "$run/identity"
(cd "$run" && "${sha256[@]}" connector-maven-inputs.tar.gz > connector-maven-inputs.tar.gz.sha256)

if [[ "$warm" == false ]]; then
  # Verify the exact shard input in a fresh Maven repository, without reactor artifacts.
  bash "$0" restore
  # Force the verifier through the build from clean outputs as well.
  git ls-files -z -- '**/pom.xml' pom.xml | while IFS= read -r -d '' pom; do
    rm -rf "$(dirname "$pom")/target"
  done
  prepare_goals -o "-Dmaven.repo.local=$RUNNER_TEMP/m2"
  "${helper[@]}" seal "$stable" "$overlay" "$work/manifest.json"
  rm -rf "$cache"
  mkdir "$cache"
  mv "$stable" "$cache/repository"
  mv "$work/manifest.json" "$cache/manifest.json"
  touch "$cache/verified"
fi

echo "digest=$("${sha256[@]}" "$cache/manifest.json" | awk '{print $1}')" >> "$GITHUB_OUTPUT"
echo "refreshed=$([[ "$warm" == false ]] && echo true || echo false)" >> "$GITHUB_OUTPUT"
