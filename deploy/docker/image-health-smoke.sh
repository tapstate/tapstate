#!/usr/bin/env bash
# Use the PR image when supplied, or build the same target from the reactor's packaged server.
set -euo pipefail
work=$(mktemp -d "${TMPDIR:-/tmp}/health.XXXXXXXX")
server=
built=
owner=${TAPSTATE_HEALTH_SMOKE_OWNER:-$$}
state_dir=${TAPSTATE_RUNTIME_STATE_DIR:-/run/tapstate}
cleanup() {
    local status=$?
    if [[ -n "$server" ]]; then docker rm -f "$server" >/dev/null 2>&1 || true; fi
    if [[ -n "$built" ]]; then docker image rm "$built" >/dev/null 2>&1 || true; fi
    rm -rf "$work" || true
    exit "$status"
}
trap cleanup EXIT
if [[ "${1:-}" == --cleanup-owner ]]; then
    owner=${2:?missing health smoke owner}
    while IFS= read -r container; do
        [[ -z "$container" ]] || docker rm -f "$container" >/dev/null 2>&1 || true
    done < <(docker ps -aq --filter "label=io.tapstate.health-smoke.owner=$owner")
    while IFS= read -r image_id; do
        [[ -z "$image_id" ]] || docker image rm -f "$image_id" >/dev/null 2>&1 || true
    done < <(docker images -q --filter "label=io.tapstate.health-smoke.owner=$owner" | sort -u)
    exit 0
fi
image=$1
if [[ "$1" == --jar ]]; then
    mkdir -p "$work/app/target"
    cp "$2" "$work/app/target/app-smoke-boot.jar"
    image="tapstate:health-$(basename "$work" | tr '[:upper:]' '[:lower:]')"
    docker build -q --label "io.tapstate.health-smoke.owner=$owner" -t "$image" -f "$(dirname "$0")/Dockerfile" "$work"
    built=$image
fi

labels=(--label "io.tapstate.health-smoke.owner=$owner")
if [[ -n "${TAPSTATE_ISSUE_LOOP_OWNER:-}" ]]; then
    labels+=(--label "io.tapstate.issue-loop.owner=$TAPSTATE_ISSUE_LOOP_OWNER")
fi
server=$(docker create "${labels[@]}" --network none -e SDK_STATUS_SENDER_ENABLED=false \
    -e 'JAVA_TOOL_OPTIONS=-Xmx512m -XX:ActiveProcessorCount=2' "$image" --role=all)
echo 'server.port=9090' > "$work/application.properties"
chmod 644 "$work/application.properties"
docker cp "$work/application.properties" "$server:/var/lib/tapstate/application.properties"
docker start "$server" >/dev/null

assert_healthy() {
    local port=$1
    for _ in {1..120}; do
        if [[ "$(docker inspect -f '{{.State.Health.Status}}' "$server")" == healthy ]]; then
            docker exec "$server" curl -fsS "http://127.0.0.1:$port/healthz"
            return
        fi
        [[ "$(docker inspect -f '{{.State.Running}}' "$server")" == true ]] || break
        sleep 1
    done
    docker inspect -f '{{json .State.Health}}' "$server" >&2
    echo "Expected a healthy image on port $port" >&2
    exit 1
}
assert_healthy 9090
previous=$(docker exec "$server" cat "$state_dir/health")
echo 'server.port=9091' > "$work/application.properties"
docker cp "$work/application.properties" "$server:/var/lib/tapstate/application.properties"
docker restart "$server" >/dev/null
assert_healthy 9091

# Even a reachable port must fail if the record belongs to the previous process.
probe=$(docker inspect -f '{{index .Config.Healthcheck.Test 1}}' "$server")
docker exec "$server" mv "$state_dir/health" "$state_dir/current"
printf '%s 9091\n' "${previous% *}" | docker exec -i "$server" sh -c 'cat > "${TAPSTATE_RUNTIME_STATE_DIR:-/run/tapstate}/health"'
if docker exec "$server" sh -c "$probe"; then
    echo "Accepted a stale process record" >&2
    exit 1
fi
docker exec "$server" mv "$state_dir/current" "$state_dir/health"
docker exec "$server" sh -c "$probe"
