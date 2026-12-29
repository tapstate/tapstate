#!/usr/bin/env bash
set -euo pipefail

helper=(python3 "$(dirname "$0")/connector-maven-inputs.py")
transfer_retry=(python3 "$(dirname "$0")/maven-transfer-retry.py")
sha256=(sha256sum)
if ! command -v sha256sum >/dev/null; then
  sha256=(shasum -a 256)
fi
work="${CONNECTOR_MAVEN_WORK:-$RUNNER_TEMP/connector-maven}"
cache="$work/cache"
run="$work/run"
repo="$work/resolve"
stable="$work/stable"
overlay="$work/overlay"
progress="$work/progress"
mkdir -p "$work"
export MAVEN_OPTS="${MAVEN_OPTS:-} -Djava.io.tmpdir=$RUNNER_TEMP"

settings=
if [[ "${NIGHTLY_MAVEN_USE_PROXY:-}" == true && ( "$1" == prepare || "$1" == prepare-ci || "$1" == prepare-image || "$1" == restore || "$1" == seal || "$1" == verify || "$1" == settings ) ]]; then
  settings="$work/mirror-settings.xml"
  "${helper[@]}" mirror-settings "$HOME/.m2/settings.xml" "$settings"
fi

seal_run() {
  local assembled="$work/assembled"
  mkdir -p "$run"
  mkdir "$assembled"
  "${helper[@]}" combine "$stable" "$assembled"
  "${helper[@]}" combine "$overlay" "$assembled"
  local files=(connector-maven-inputs.tar.gz)
  if [[ "${CONNECTOR_MAVEN_PUBLIC_INPUTS:-}" == true ]]; then
    if [[ -z "$(find "$assembled" -name _remote.repositories -type f -print -quit)" ]]; then
      echo 'Maven preparation produced no verified public dependency files.' >&2
      return 1
    fi
    "${helper[@]}" snapshot-lock "$assembled" "$run/snapshots.json"
    printf '%s\n' "${SHARED_MAVEN_CACHE_KEY:-cold}" > "$run/generation"
    files+=(snapshots.json generation)
  fi
  tar -cf - -C "$assembled" . | gzip -1 > "$run/connector-maven-inputs.tar.gz"
  printf '%s:%s\n' "$SOURCE_SHA" "$GITHUB_RUN_ID" > "$run/identity"
  (cd "$run" && "${sha256[@]}" "${files[@]}" > connector-maven-inputs.tar.gz.sha256)
  rm -rf "$assembled"
}

case "$1" in
  settings)
    test -n "$settings"
    printf '%s\n' "$settings"
    exit
    ;;
  seal)
    "${helper[@]}" split "$2" "$stable" "$overlay"
    seal_run
    exit
    ;;
  key)
    {
      git ls-files -z -- '**/pom.xml' pom.xml '.mvn/**' '.github/maven-settings*' \
        '.github/scripts/setup-ci-maven.sh' \
        '.github/scripts/_ci-shards.py' '.github/scripts/_connector-witnesses.py' \
        '.github/workflows/nightly-maven.yml' '.github/workflows/reactor-regression.yml' \
        '.github/workflows/real-connectors.yml' | xargs -0 "${sha256[@]}"
      "${sha256[@]}" "$(dirname "$0")"/connector-maven-inputs.{sh,py} "$(dirname "$0")/maven_repository_sources.py"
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
    if [[ -f generation ]]; then
      printf 'Sealed Maven inputs seeded from %s\n' "$(cat generation)"
    fi
    if [[ "$1" == restore ]]; then
      destination=${CONNECTOR_MAVEN_DESTINATION:-$RUNNER_TEMP/m2}
      mkdir "$destination"
      tar -xzf connector-maven-inputs.tar.gz -C "$destination"
    fi
    exit
    ;;
  retain-progress)
    # After an offline verification failure the downloaded repository has already been split.
    rm -rf "$progress"
    mkdir -p "$progress/repository"
    if [[ -d "$repo" ]]; then
      "${helper[@]}" split "$repo" "$progress/repository" "$work/progress-overlay"
    elif [[ -d "$stable" ]]; then
      cp -a "$stable/." "$progress/repository/"
    elif [[ -d "$cache/repository" ]]; then
      cp -a "$cache/repository/." "$progress/repository/"
    else
      echo 'No completed Maven downloads are available to retain.'
      exit 0
    fi
    "${helper[@]}" seal "$progress/repository" "$work/no-overlay" "$progress/manifest.json"
    touch "$progress/retained"
    echo 'saved=true' >> "$GITHUB_OUTPUT"
    exit
    ;;
  prepare|prepare-ci|prepare-image) ;;
  *) exit 2 ;;
esac

# Leave time for cache publication and for saving manual progress on failure.
preparation_deadline=$((SECONDS + 65 * 60))

# Resolver uses the repository prefix list to filter requests. It does not
# select versions. Keep every other metadata failure fatal, even in a mixed log.
prefix_warning=false
mode=$1
run_maven() {
  local attempt=1 status metadata remaining timed_out limit=720 offline=false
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
         mvn -B -Dstyle.color=never \
           -Daether.transport.http.connectTimeout=10000 \
           -Daether.transport.http.requestTimeout=60000 \
           -Daether.transport.http.retryHandler.count.central=2 \
           -Daether.transport.http.retryHandler.intervalMax.central=30000 \
           "$@" > "$work/maven.log" 2>&1; then
      status=0
    else
      status=$?
    fi
    # Retry attempts share the repository. Remember a prefix warning even
    # when a later successful attempt does not repeat it.
    metadata=$(awk '
      BEGIN {
        apache = "[WARNING] Could not transfer metadata /.meta/prefixes.txt from/to apache.snapshots " \
                 "(https://repository.apache.org/snapshots): Connect to repository.apache.org:443 "
      }
      /^\[WARNING\] Could not transfer metadata \/\.meta\/prefixes\.txt from\/to [^ ]+ \(https:\/\/[^ )]+\): HTTP Status: (403|503)$/ { prefix=1; next }
      index($0, apache) == 1 &&
        substr($0, length(apache) + 1) ~ /^\[repository\.apache\.org\/[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+\] failed: Connect timed out$/ { prefix=1; next }
      tolower($0) ~ /could not transfer metadata|metadata .*failed to transfer/ { other=1 }
      END { if (prefix) print "prefix"; if (other) print "other" }
    ' "$work/maven.log") || {
      cat "$work/maven.log" >&2
      echo "Could not inspect Maven metadata warnings." >&2
      return 1
    }
    if [[ "$metadata" == *prefix* ]]; then
      prefix_warning=true
    fi
    if [[ "$status" == 0 ]]; then
      cat "$work/maven.log"
      if [[ "$metadata" == *other* || ( -n "$metadata" &&
            ( "$mode" != prepare-ci || "${CONNECTOR_MAVEN_PUBLIC_INPUTS:-}" != true ) ) ]]; then
        echo "Could not establish current Maven SNAPSHOT metadata." >&2
        return 1
      fi
      return 0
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
    if [[ "$offline" == false ]] && "${transfer_retry[@]}" retryable "$work/maven.log"; then
      if ! "${transfer_retry[@]}" clear "$repo" "$work/maven.log"; then
        echo 'Warning: could not clear all failed Central markers.' >&2
      fi
      echo 'Transient Central transfer failure. Retrying with the same repository.'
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
  if [[ "$1" == -o ]]; then
    run_maven "$@" -DskipTests clean install || return
  else
    run_maven "$@" -U -DskipTests clean install || return
    set -- "$@" -nsu
  fi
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
shared_repository=${CONNECTOR_MAVEN_SHARED_REPOSITORY:-$RUNNER_TEMP/shared-maven-cache/repository}
if [[ -d "$shared_repository" ]]; then
  cp -a "$shared_repository/." "$repo/"
fi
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

if [[ -n "${MAVEN_CENTRAL_EVIDENCE:-}" ]]; then
  "${helper[@]}" record-seed "$repo"
fi

if [[ "$1" == prepare-ci ]]; then
  run_maven -U -C -T 2 "-Dmaven.repo.local=$repo" -DskipTests install
  run_maven -nsu -C -N "-Dmaven.repo.local=$repo" \
    "org.apache.maven.plugins:maven-dependency-plugin:$dependency_plugin:get" \
    "-Dartifact=org.apache.maven.surefire:surefire-junit-platform:$failsafe_plugin"
  if [[ "$prefix_warning" == true ]]; then
    "${helper[@]}" verify-snapshots "$repo" "$shared_repository"
  fi
  exec bash "$0" seal "$repo"
fi
if [[ "$1" == prepare-image ]]; then
  run_maven -U -C "-Dmaven.repo.local=$repo" -pl app -am -DskipTests clean package
  "${helper[@]}" split "$repo" "$stable" "$overlay"
  seal_run
  bash "$0" restore
  run_maven -o "-Dmaven.repo.local=$RUNNER_TEMP/m2" -pl app -am -DskipTests clean package
  exit
fi

if [[ "$warm" == true ]]; then
  while IFS= read -r coordinate; do
    [[ -n "$coordinate" ]] || continue
    run_maven -U -C -N "-Dmaven.repo.local=$repo" \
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

seal_run
rm -rf "$repo"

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
