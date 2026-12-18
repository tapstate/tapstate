#!/usr/bin/env bash
#
# Container smoke suite for the Tapstate server image.
#
# The container counterpart of the jar-level dist smoke: it verifies the *built image* as a black box,
# the things that only exist once the jar is wrapped in an image and run by a container runtime, which
# a JVM unit test and the dist smoke cannot see:
#   1. the container boots against a store and its built-in HEALTHCHECK reaches "healthy" -- the exact
#      signal a compose `depends_on: service_healthy` gates a dependent on -- while running as the
#      unprivileged uid;
#   2. `docker stop` delivers SIGTERM to java as PID 1 and the container exits 0 (an orderly stop),
#      not the 137 (128+9, SIGKILL at the grace deadline) or 143 (128+15, the JVM's default signal
#      disposition) a broken shutdown path would report;
#   3. an unsupported --role is rejected with the coded diagnostic and a non-zero exit, before the
#      application context starts.
#
# The smoke installs three independent databases on a throwaway replica set through the real local
# owner channel, restarts, and creates the first administrator before testing authenticated routes.
# The Mongo connector comes from explicit, verified test inputs; it is never baked into the OP image.
# There is no source data flow or Pipeline in this fixture.
#
# The same image is built once for the host's native architecture and smoked here; the multi-arch
# (amd64 + arm64) publish is a separate release step. Running this suite on a native runner of each
# architecture is how both are covered without emulation.
#
# Usage:
#   deploy/docker/image-smoke.sh [--build] [IMAGE]
#     --build   build the boot jar and the image first
#               (mvn -pl app -am clean package -DskipTests; docker build -f deploy/docker/Dockerfile .)
#     IMAGE     image ref to smoke (default: tapstate:image-smoke)
#
# Exit 0 iff every check passes.

set -euo pipefail
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_PREFIX GIT_QUARANTINE_PATH

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DOCKERFILE="deploy/docker/Dockerfile"
IMAGE="tapstate:image-smoke"
DO_BUILD=0
for arg in "$@"; do
  case "$arg" in
    --build) DO_BUILD=1 ;;
    -*) echo "unknown option: $arg" >&2; exit 2 ;;
    *)  IMAGE="$arg" ;;
  esac
done

red()   { printf '\033[31m%s\033[0m\n' "$1"; }
green() { printf '\033[32m%s\033[0m\n' "$1"; }
bold()  { printf '\033[1m%s\033[0m\n' "$1"; }

PASS=0
FAIL=0
# check / check_not gate on a command's exit status; the `if` guard keeps `set -e` from aborting the
# suite on an asserted-false condition. check passes when the command succeeds, check_not when it fails.
check() {
  local desc="$1"; shift
  if "$@"; then green "  PASS: $desc"; PASS=$((PASS + 1)); else red "  FAIL: $desc"; FAIL=$((FAIL + 1)); fi
}
check_not() {
  local desc="$1"; shift
  if "$@"; then red "  FAIL: $desc"; FAIL=$((FAIL + 1)); else green "  PASS: $desc"; PASS=$((PASS + 1)); fi
}

NET="tapstate-smoke-net-$$"
MONGO="tapstate-smoke-mongo-$$"
SERVER="tapstate-image-smoke-$$"
VOLUME="tapstate-image-smoke-state-$$"
VOLUME_CREATED=0
WORK="$(mktemp -d)"
MONGO_STARTING=0

# Invoked through the EXIT trap, which ShellCheck 0.9 does not follow.
# shellcheck disable=SC2317,SC2329
mongo_diagnostics() {
  bold "Mongo fixture state (first 4096 bytes)"
  docker inspect -f 'status={{.State.Status}} running={{.State.Running}} exitCode={{.State.ExitCode}} oomKilled={{.State.OOMKilled}} error={{json .State.Error}}' \
    "$MONGO" 2>&1 | head -c 4096 || true
  printf '\n'
  bold "Final Mongo readiness stderr (last 4096 bytes)"
  tail -c 4096 "$WORK/mongo-readiness.err" 2>/dev/null || true
  printf '\n'
  bold "Mongo fixture logs (last 100 lines, up to 16384 bytes)"
  docker logs --tail 100 "$MONGO" 2>&1 | tail -c 16384 || true
  printf '\n'
}

# Containers before the network they attach to (a network with attached containers will not remove).
# Invoked through the EXIT trap, which ShellCheck 0.9 does not follow.
# shellcheck disable=SC2317,SC2329
cleanup() {
  local status=$?
  if [[ $status -ne 0 && $MONGO_STARTING -eq 1 ]]; then
    mongo_diagnostics >&2 || true
  fi
  docker rm -fv "$SERVER" "$MONGO" >/dev/null 2>&1 || true
  if [[ $VOLUME_CREATED -eq 1 ]]; then docker volume rm "$VOLUME" >/dev/null 2>&1 || true; fi
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -rf "$WORK" || true
  exit "$status"
}
trap 'cleanup' EXIT

health_of() { docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$1" 2>/dev/null || echo gone; }
is_running() { [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null || echo false)" = "true" ]; }

clear_failed_central_markers() {
  local repository="$1" log_file="$2"
  python3 - "$repository" "$log_file" <<'PY'
from pathlib import Path
import re
import sys

repository, log_path = map(Path, sys.argv[1:])
urls = {
    url.rstrip("/").replace(":", r"\:")
    for url in re.findall(
        r"^\[ERROR\].*from/to central \(([^)]+)\)",
        log_path.read_text(errors="replace"),
        re.M,
    )
}
if not urls or not repository.is_dir():
    sys.exit(0)

url_alt = "(?:" + "|".join(re.escape(u) for u in sorted(urls)) + ")"
artifact_key_re = re.compile(
    r"^(?:@default-[^=]+-)?" + url_alt + r"/?\.(?:lastUpdated|error)$"
)
metadata_key_re = re.compile(
    r"^(?:central\.)?maven-metadata-central\.xml(?:/@default-[^=]+-" + url_alt + r"/?)?\.(?:lastUpdated|error)$"
)

def strip_failed_entries(marker, key_re):
    lines = marker.read_text(errors="replace").splitlines(keepends=True)
    has_error = False
    for line in lines:
        if "=" not in line or line.lstrip().startswith("#"):
            continue
        key, _, value = line.partition("=")
        if key_re.match(key) and key.endswith(".error") and value.strip():
            has_error = True
            break
    if not has_error:
        return
    kept = []
    for line in lines:
        if "=" in line and not line.lstrip().startswith("#"):
            key, _, _ = line.partition("=")
            if key_re.match(key):
                continue
        kept.append(line)
    if any(line.strip() and not line.lstrip().startswith("#") for line in kept):
        marker.write_text("".join(kept))
    else:
        marker.unlink()

had_error = False
for pattern, key_re in (("*.lastUpdated", artifact_key_re), ("resolver-status.properties", metadata_key_re)):
    for marker in repository.rglob(pattern):
        try:
            strip_failed_entries(marker, key_re)
        except OSError as exc:
            print(f"Warning: could not update Maven marker {marker}: {exc}", file=sys.stderr)
            had_error = True

sys.exit(1 if had_error else 0)
PY
}

run_image_maven() {
  local remaining attempt=1 max_attempts=3 status=0 delay=0 log_file="$WORK/image-smoke-maven.log"
  local maven_repo="${TAPSTATE_IMAGE_SMOKE_MAVEN_REPOSITORY:-$HOME/.m2/repository}"
  local -a maven_cmd=(
    "$@" -B -ntp
    -Daether.transport.http.connectTimeout=10000
    -Daether.transport.http.requestTimeout=60000
    -Daether.transport.http.retryHandler.count.central=2
    -Daether.transport.http.retryHandler.intervalMax.central=30000
  )
  if [[ -n ${TAPSTATE_IMAGE_SMOKE_MAVEN_SETTINGS:-} ]]; then
    maven_cmd+=(
      --settings "$TAPSTATE_IMAGE_SMOKE_MAVEN_SETTINGS"
      -Dmaven.repo.local="${TAPSTATE_IMAGE_SMOKE_MAVEN_REPOSITORY:?Maven dependency cache path is required}"
    )
  fi

  while true; do
    remaining=$(( maven_deadline - SECONDS ))
    if (( remaining <= 0 )); then
      red "Image smoke Maven build exceeded its ${maven_budget_minutes}-minute budget" >&2
      return 124
    fi
    # Give active transfers time to finish while bounding stalled requests and server backoff.
    local started=$SECONDS
    bold "Running Maven ${!#} (attempt ${attempt}/${max_attempts}, ${remaining}s left in the Maven budget)"
    set +e
    if [[ -n ${TAPSTATE_IMAGE_SMOKE_MAVEN_SETTINGS:-} ]] || command -v timeout >/dev/null 2>&1; then
      timeout --verbose --kill-after=10s "${remaining}s" "${maven_cmd[@]}" 2>&1 | tee "$log_file"
    else
      "${maven_cmd[@]}" 2>&1 | tee "$log_file"
    fi
    status=${PIPESTATUS[0]}
    set -e
    if (( status == 0 )); then
      bold "Maven ${!#} completed in $(( SECONDS - started ))s"
      return 0
    fi
    if (( status == 124 || attempt >= max_attempts )) || {
      (( status == 137 )) && grep -Eq '^g?timeout: sending signal KILL to command ' "$log_file"
    }; then
      return "$status"
    fi
    if ! grep -Eq '^\[ERROR\].*from/to central \([^)]*\).*(Premature end of Content-Length|Connection reset|Read timed out|Connect timed out|Remote host terminated|Unexpected end of file|Connection closed|([Ss]tatus code|HTTP Status):[[:space:]]*(408|429|500|502|503|504)([^[:digit:]]|$))' "$log_file"; then
      return "$status"
    fi
    delay=$(( attempt * 5 ))
    remaining=$(( maven_deadline - SECONDS ))
    if (( remaining <= delay )); then
      return "$status"
    fi
    if ! clear_failed_central_markers "$maven_repo" "$log_file"; then
      red "Warning: failed to clear some Central retry markers; continuing retry" >&2
    fi
    bold "Transient Central transfer failure on Maven ${!#}; retrying in ${delay}s (attempt $((attempt + 1))/${max_attempts})"
    sleep "$delay"
    attempt=$(( attempt + 1 ))
  done
}

if [[ $DO_BUILD -eq 1 ]]; then
  WEB="$WORK/web"
  mkdir -p "$WEB/fixtures/assets" "$WEB/apps/web" "$WORK/bin"
  printf '<!doctype html><html><head><title>Tapstate smoke</title></head><body><div id="root"></div><script type="module" src="/assets/app.js"></script></body></html>\n' >"$WEB/fixtures/index.html"
  printf 'window.__tapstateWebSmoke = true;\n' >"$WEB/fixtures/assets/app.js"
  printf 'dist/\n' >"$WEB/.gitignore"
  printf '{"packageManager":"pnpm@11.10.0"}\n' >"$WEB/package.json"
  printf 'lockfileVersion: 9.0\n' >"$WEB/pnpm-lock.yaml"
  git init -q "$WEB"
  git -C "$WEB" config user.email web-smoke@example.invalid
  git -C "$WEB" config user.name web-smoke
  git -C "$WEB" add .
  git -C "$WEB" commit -qm 'Create image smoke Web fixture'
  WEB_REVISION="$(git -C "$WEB" rev-parse HEAD)"
  TAPSTATE_REVISION="$(git -C "$REPO_ROOT" rev-parse HEAD)"
  RELEASE_VERSION=0.0.0-smoke
  # Only the compiler is synthetic. The real build wrapper binds the mode to these generated bytes,
  # and the real stager checks its attestation before the application is packaged.
  cat >"$WORK/bin/pnpm" <<'COMPILER'
#!/usr/bin/env bash
set -euo pipefail
if [ "$#" -ne 6 ] || [ "$1" != --filter ] || [ "$2" != web ] || [ "$3" != build ] \
    || [ "$4" != --mode ] || [ "$5" != onprem ] || [ "$6" != --emptyOutDir ]; then
  echo "synthetic image compiler requires the explicit onprem build contract" >&2
  exit 2
fi
test "${VITE_CLOUD_CONSOLE_URL+x}" != x
mkdir -p apps/web/dist/assets
cp fixtures/index.html apps/web/dist/index.html
cp fixtures/assets/app.js apps/web/dist/assets/app.js
COMPILER
  chmod +x "$WORK/bin/pnpm"
  PATH="$WORK/bin:$PATH" bash "$REPO_ROOT/scripts/build-web-assets.sh" \
      --web-root "$WEB" --web-revision "$WEB_REVISION" --web-profile onprem
  bold "staging Web fixture $WEB_REVISION into the Boot JAR"
  # `clean` so a prior ${revision} (e.g. a stale -SNAPSHOT) jar cannot linger beside the freshly built
  # one and make the Dockerfile's single-file COPY glob match two files and fail.
  bold "building boot jar (mvn -pl app -am clean package -DskipTests)…"
  maven_budget_minutes=20
  if [[ -n ${TAPSTATE_IMAGE_SMOKE_MAVEN_SETTINGS:-} && ${TAPSTATE_IMAGE_SMOKE_MAVEN_CACHE_HIT:-} != true ]]; then
    maven_budget_minutes=35
  fi
  maven_deadline=$(( SECONDS + maven_budget_minutes * 60 ))
  ( cd "$REPO_ROOT" && run_image_maven mvn -pl app -am clean )
  ( cd "$REPO_ROOT" && bash scripts/prepare-web-assets.sh \
      --web-root "$WEB" \
      --web-revision "$WEB_REVISION" \
      --web-profile onprem \
      --tapstate-revision "$TAPSTATE_REVISION" \
      --release-version "$RELEASE_VERSION" \
      --output app/target/generated-resources/tapstate-web )
  ( cd "$REPO_ROOT" && run_image_maven mvn -pl app -am -DskipTests package )
  bold "building image $IMAGE (docker build -f $DOCKERFILE)…"
  FILES_SHA256="$(sed -n 's/^files.sha256=//p' "$REPO_ROOT/app/target/generated-resources/tapstate-web/META-INF/tapstate-web.properties")"
  ( cd "$REPO_ROOT" && docker build -f "$DOCKERFILE" -t "$IMAGE" \
      --build-arg "TAPSTATE_RELEASE_VERSION=$RELEASE_VERSION" \
      --build-arg "TAPSTATE_REVISION=$TAPSTATE_REVISION" \
      --build-arg "TAPSTATE_WEB_REVISION=$WEB_REVISION" \
      --build-arg "TAPSTATE_WEB_FILES_SHA256=$FILES_SHA256" \
      --build-arg "TAPSTATE_WEB_PROFILE=onprem" \
      . )
  check "OCI image records the Tapstate source revision" test "$(docker image inspect -f '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$IMAGE")" = "$TAPSTATE_REVISION"
  check "OCI image records the Web source revision" test "$(docker image inspect -f '{{index .Config.Labels "io.tapstate.web.revision"}}' "$IMAGE")" = "$WEB_REVISION"
  check "OCI image records the Web asset manifest digest" test "$(docker image inspect -f '{{index .Config.Labels "io.tapstate.web.files.sha256"}}' "$IMAGE")" = "$FILES_SHA256"
  check "OCI image records the onprem Web profile" test "$(docker image inspect -f '{{index .Config.Labels "io.tapstate.web.profile"}}' "$IMAGE")" = onprem
  check "onprem OCI image carries no Cloud Console URL" test "$(docker image inspect -f '{{index .Config.Labels "io.tapstate.web.cloud-console-url"}}' "$IMAGE")" = ""
fi

if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
  red "image not found: $IMAGE (pass --build, or build it first)"; exit 2
fi

bold "0. bring up a throwaway single-member replica set for the store"
docker network create "$NET" >/dev/null
MONGO_STARTING=1
docker run -d --name "$MONGO" --network "$NET" mongo:7.0 --replSet rs0 --bind_ip_all >/dev/null
# Wait for mongod to accept connections, then initiate the set and wait for a primary. The advertised
# member host is irrelevant: the server addresses the set with directConnection, which bypasses topology
# discovery, so it reaches the member under its service name regardless of what the set advertises.
mongo_ready=0
for _ in $(seq 1 60); do
  if docker exec "$MONGO" mongosh --quiet --eval 'db.runCommand({ ping: 1 }).ok' 2>"$WORK/mongo-readiness.err" | grep -q 1; then
    mongo_ready=1; break
  fi
  sleep 1
done
[ "$mongo_ready" = 1 ] || { red "mongo did not accept connections"; exit 2; }
docker exec "$MONGO" mongosh --quiet --eval \
  "try { rs.status().ok } catch (e) { rs.initiate({ _id: 'rs0', members: [{ _id: 0, host: 'localhost:27017' }] }) }" \
  >/dev/null 2>&1 || true
primary=0
for _ in $(seq 1 60); do
  if docker exec "$MONGO" mongosh --quiet --eval 'db.hello().isWritablePrimary' 2>"$WORK/mongo-readiness.err" | grep -q true; then
    primary=1; break
  fi
  sleep 1
done
[ "$primary" = 1 ] || { red "mongo replica set did not elect a primary"; exit 2; }
MONGO_STARTING=0
green "  store ready (primary elected)"

if docker volume inspect "$VOLUME" >/dev/null 2>&1; then
  red "refusing to reuse an existing smoke state volume"; exit 2
fi
docker volume create "$VOLUME" >/dev/null
VOLUME_CREATED=1
python3 "$REPO_ROOT/deploy/docker/native-install-smoke.py" prepare --image "$IMAGE" --volume "$VOLUME"

bold "1. container boots against the store, HEALTHCHECK reaches healthy, runs as the unprivileged uid"
host_ip=""
if command -v ipconfig >/dev/null 2>&1; then
  host_ip="$(ipconfig getifaddr en0 2>/dev/null || true)"
fi
if [[ -z "$host_ip" ]]; then
  host_ip="$(ip route get 1.1.1.1 2>/dev/null | awk '{for (i = 1; i <= NF; i++) if ($i == "src") { print $(i + 1); exit }}' || true)"
fi
if [[ -z "$host_ip" ]]; then
  red "  FAIL: could not determine a host IP address for the published-port check"
  FAIL=$((FAIL + 1))
fi
if docker run -d --name "$SERVER" --network "$NET" \
     -e TZ=Etc/UTC \
     -e 'JAVA_TOOL_OPTIONS=-Xmx768m -XX:ActiveProcessorCount=2' \
     --mount "type=volume,src=$VOLUME,dst=/var/lib/tapstate" \
     -p "$host_ip::8080" \
     "$IMAGE" --role=all --tapstate.installation.directory=/var/lib/tapstate/installation \
     --tapstate.hz.jet.cooperative-thread-count=2 >/dev/null; then
  # Poll the container's own health -- the signal a dependent's service_healthy waits on. Break early
  # if the container exits before turning healthy: the embedded member + engine are the keep-alive
  # plane and must hold the process up.
  status=""
  for _ in $(seq 1 120); do
    status="$(health_of "$SERVER")"
    [[ "$status" == "healthy" ]] && break
    is_running "$SERVER" || break
    sleep 1
  done
  check "container reaches healthy (built-in HEALTHCHECK → /healthz)" test "$status" = "healthy"
  check "runs as uid 10001, not root" test "$(docker exec "$SERVER" id -u 2>/dev/null || echo NA)" = "10001"
  host_port="$(docker port "$SERVER" 8080/tcp | sed 's/.*://')"
  base_url="http://$host_ip:$host_port"
  http_ready=0
  for _ in $(seq 1 15); do
    if curl -fsS "$base_url/healthz" >/dev/null 2>&1; then http_ready=1; break; fi
    sleep 1
  done
  if [ "$http_ready" = 1 ]; then
    check "host IP and published port serve the packaged Web entry point" curl -fsS -H 'Accept: text/html' "$base_url/" -o "$WORK/root.html"
    check "host IP and published port serve a deep client route" curl -fsS -H 'Accept: text/html' "$base_url/pipelines/smoke/edit/api" -o "$WORK/deep.html"
    check "host IP and published port serve a referenced static asset" curl -fsS "$base_url/assets/app.js" -o "$WORK/app.js"
    check "root HTML is the packaged fixture" grep -qF "Tapstate smoke" "$WORK/root.html"
    check "deep route returns the same SPA entry" cmp -s "$WORK/root.html" "$WORK/deep.html"
    check "static asset is the packaged fixture" grep -qF "__tapstateWebSmoke" "$WORK/app.js"
    check "health endpoint responds over HTTP" curl -fsS "$base_url/healthz" -o /dev/null
    python3 "$REPO_ROOT/deploy/docker/native-install-smoke.py" install --server "$SERVER" \
      --mongo "mongodb://$MONGO:27017/{database}?directConnection=true" \
      --username smoke-admin --password smoke-password
    check "native setup and first-admin handoff reach the normal login entry" true
    host_port="$(docker port "$SERVER" 8080/tcp | sed 's/.*://')"
    base_url="http://$host_ip:$host_port"
    token="$(curl -fsS "$base_url/auth/login" -H 'Content-Type: application/json' \
      -d '{"username":"smoke-admin","password":"smoke-password"}' | jq -er '.token')"
    api_status="$(curl -sS -o "$WORK/api-not-found.txt" -w '%{http_code}' \
      -H "Authorization: Bearer $token" "$base_url/api/pipelines/web-packaging-smoke-missing")"
    check "unknown pipeline remains a server 404, not SPA HTML" test "$api_status" = "404"
    check "API 404 is a structured server response" jq -e '.code' "$WORK/api-not-found.txt"
  else
    red "  FAIL: HTTP listener did not become reachable after healthcheck"; FAIL=$((FAIL + 1))
  fi
else
  red "  FAIL: docker run did not start the container"; FAIL=$((FAIL + 1))
fi

bold "2. docker stop delivers SIGTERM; the container exits 0 (orderly), not 137/143"
if is_running "$SERVER"; then
  # 30s grace mirrors the compose stop_grace_period; the orderly shutdown closes the member and the
  # store client, then halts with 0. A wedged stop is SIGKILLed at the deadline (137); an unhandled
  # one exits on the JVM's default signal disposition (143).
  docker stop -t 30 "$SERVER" >/dev/null 2>&1 || true
  ec="$(docker inspect -f '{{.State.ExitCode}}' "$SERVER" 2>/dev/null || echo NA)"
  check "exit code 0 on SIGTERM (not 137/143)" test "$ec" = "0"
  # The member's own orderly-leave line proves the shutdown hooks ran, rather than the process merely
  # happening to end at 0.
  docker logs "$SERVER" >"$WORK/run.log" 2>&1 || true
  check "image uses the canonical server timezone" grep -qF "Server time zone: UTC (default)" "$WORK/run.log"
  check "member logged an orderly SHUTDOWN" grep -q "is SHUTDOWN" "$WORK/run.log"
else
  red "  FAIL: container was not running to stop (boot check failed above)"; FAIL=$((FAIL + 1))
fi

bold "3. unsupported --role is rejected with the coded diagnostic and a non-zero exit"
# No store needed: role validation is fail-fast, before the context (and any store contact) starts.
set +e
docker run --rm "$IMAGE" --role=nope >"$WORK/role-bad.txt" 2>&1; rc=$?
set -e
check     "exit 1 (coded ERROR severity)" test "$rc" -eq 1
check     "rendered the coded message"    grep -qF "Unsupported --role value 'nope'." "$WORK/role-bad.txt"
check_not "context never started (fail-fast before run)" grep -q "Started Bootstrap" "$WORK/role-bad.txt"

echo
if [[ $FAIL -eq 0 ]]; then green "image smoke: $PASS passed"; exit 0; else red "image smoke: $FAIL failed, $PASS passed"; exit 1; fi
