#!/usr/bin/env bash
set -euo pipefail

main="$GITHUB_WORKSPACE/main"
candidate="$GITHUB_WORKSPACE/candidate"
budget="$main/.github/scripts/performance-with-budget.sh"
inputs="$RUNNER_TEMP/review-manifests"
output="$RUNNER_TEMP/review-batch"
connectors="$RUNNER_TEMP/review-connectors"
mkdir -p "$output"/{main,candidate} "$RUNNER_TEMP/performance-batch"
job_stop=$(($(date +%s) + 340 * 60))
if (( job_stop < STOP_AT )); then
  export STOP_AT=$job_stop
fi

# Keep the workload harness, connectors, images and hardware the same for both application builds.
connector_ids=$(jq -er --argjson batch "$BATCH" '
  [.batches[] | select(.index == $batch) | .entries[].case
   | .source, (.workload_spec.scenario.additional_source_connectors // [])[]] | unique | .[]
  ' "$inputs/candidate/manifest.json")
connector_args=()
while IFS= read -r connector; do
  connector_args+=(--include-connector "$connector")
done <<< "$connector_ids"

bash "$budget" "connector preparation" python3 -B "$main/deploy/cloud/prepare-test-inputs.py" \
  --mongodb-only --with-dummy "${connector_args[@]}" --output "$connectors" > "$output/main/connectors.log" 2>&1
for database in mongo postgres:16 mysql:8.0; do
  connector="${database%%:*}"
  if [[ "$connector" == mongo ]]; then
    database="$TAPSTATE_BENCHMARK_MONGO_IMAGE"
  fi
  if [[ "$connector" == mongo ]] || grep -Fxq "$connector" <<< "$connector_ids"; then
    bash "$budget" "database image pull" docker pull "$database" > "$output/main/$connector-pull.log" 2>&1
    bash "$budget" "database image inspection" docker image inspect "$database" --format '{{json .RepoDigests}}' \
      > "$output/main/$connector-image.json"
    cp "$output/main/$connector-image.json" "$output/candidate/"
  fi
done
{
  printf 'Image %s %s\n' "${ImageOS:-unknown}" "${ImageVersion:-unknown}"
  uname -a
  lscpu
  free -m
  df -h "$RUNNER_TEMP"
  java -version
  mvn -version
} > "$output/main/environment.txt" 2>&1
cp "$output/main/environment.txt" "$output/candidate/"

for revision in main candidate; do
  (
    cd "$GITHUB_WORKSPACE/$revision"
    bash "$budget" "$revision application build" mvn -B -T 2 -pl app,e2e -am -DskipTests package \
      > "$output/$revision/build.log" 2>&1
  )
done

failed=0
for revision in main candidate; do
  source="$GITHUB_WORKSPACE/$revision"
  shopt -s nullglob
  jars=("$source"/app/target/app-*-boot.jar)
  if (( ${#jars[@]} != 1 )); then
    printf 'Expected exactly one packaged application boot JAR for %s.\n' "$revision" >&2
    exit 1
  fi
  sha256sum "${jars[0]}" "$connectors"/*.jar > "$output/$revision/artifacts.sha256"
  python3 -B "$candidate/benchmarks/runner.py" run \
    --manifest "$inputs/$revision/manifest.json" --batch "$BATCH" --stop-at-epoch-seconds "$STOP_AT" \
    --application-source "$source" --boot-jar "${jars[0]}" --connectors "$connectors" \
    --endpoint-latency-probe --backlog-completion-probe --snapshot-completion-probe \
    --output "$output/$revision/run" || failed=1
done
exit "$failed"
