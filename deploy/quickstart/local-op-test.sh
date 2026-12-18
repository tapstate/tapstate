#!/usr/bin/env bash
# Exercise the checkout entry against a private Docker and HTTP fixture.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd -P)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cd "$tmp"
export PATH="$tmp:$PATH" FIXTURE_DIR="$here"
export TAPSTATE_ADMIN_USER=owner TAPSTATE_ADMIN_PASSWORD=fixture-password
export COMPOSE_PROJECT_NAME=other COMPOSE_FILE=unrelated.yml
# A demo signing key exported in the shell belongs to the demo, never to the local OP server.
export TAPSTATE_QUICKSTART_JWT_SECRET=demo-signing-key
export SOURCE_ID RELEASE_ID
SOURCE_ID="sha256:$(printf '%064d' 2)"
RELEASE_ID="sha256:$(printf '%064d' 1)"

cat > nc <<'SH'
#!/bin/sh
case "$SCENARIO" in
    occupied|gateway-port-owner|legacy-upgrade) exit 0 ;;
    *) exit 1 ;;
esac
SH
cat > curl <<'SH'
#!/bin/sh
echo "$*" >> http
case "$*" in
    */version) printf '{"version":"%s"}\n' "$RUNTIME" ;;
    */auth/storage-entry)
        ready=true
        if [ "$SCENARIO" = stalled ]; then
            ready=false
            echo 1181 > clock
        fi
        printf '{"mode":"OP","entry":"LOGIN","businessReady":%s}\n' "$ready" ;;
    *) exit 2 ;;
esac
SH

# Advance the clock at the blocking boundary, without sleeping for three minutes.
cat > ./date <<'SH'
#!/bin/sh
cat clock
SH
cat > docker <<'SH'
#!/usr/bin/env bash
set -eu
echo "$*" >> trace
if [[ $1 == context ]]; then
    [[ $* == 'context inspect fixture --format {{.Endpoints.docker.Host}}' ]]
    if [[ $SCENARIO == remote ]]; then echo ssh://other; else echo unix:///fixture.sock; fi
    exit
fi
[[ $1 == --context && $2 == fixture ]]
shift 2
case "$1" in
    info) [[ $SCENARIO != offline ]] ;;
    ps) if [[ -f container ]]; then echo server-id; fi ;;
    volume)
        if [[ $SCENARIO == foreign-volume ]]; then
            if [[ $2 == ls ]]; then echo volume; else echo '[{"Labels":{}}]'; fi
        fi ;;
    network) exit 0 ;;
    inspect)
        if [[ $2 == --format ]]; then
            case "$3" in
                '{{.Image}}')
                    if [[ $SCENARIO == wrong-id ]]; then echo unexpected; else cat image; fi ;;
                '{{.HostConfig.NetworkMode}}')
                    if [[ $SCENARIO == legacy-stale-server || $SCENARIO == legacy-detached-gateway ]]; then
                        if [[ $4 == gateway-id ]]; then
                            if [[ $SCENARIO == legacy-stale-server && ! -f gateway-recreated ]]; then
                                echo container:old-server-id
                            else
                                echo container:server-id
                            fi
                        else
                            echo tapstate-local-op_default
                        fi
                    elif [[ $4 == server-id ]]; then
                        if [[ $SCENARIO == stale-gateway && ! -f server-recreated ]]; then
                            echo container:old-gateway-id
                        else
                            echo container:gateway-id
                        fi
                    else
                        echo tapstate-local-op_default
                    fi ;;
                *) exit 2 ;;
            esac
            exit
        fi
        files="$FIXTURE_DIR/docker-compose.yml,$FIXTURE_DIR/docker-compose.local-op.yml"
        mount=tapstate-local-op_tapstate-quickstart-installation
        if [[ $SCENARIO == foreign ]]; then files=other.yml; fi
        if [[ $SCENARIO == wrong-mount ]]; then mount=other; fi
        if [[ $SCENARIO == oneoff ]]; then
            oneoff=True
        else
            oneoff=False
        fi
        srv_running=false
        gw_running=false
        srv_ports='{}'
        srv_bindings='{}'
        gw_ports='{}'
        if [[ $SCENARIO == gateway-port-owner ]]; then
            gw_running=true
            gw_ports='{"18080/tcp":[{"HostIp":"127.0.0.1","HostPort":"8080"}]}'
        elif [[ $SCENARIO == legacy-upgrade ]]; then
            srv_running=true
            srv_ports='{"18080/tcp":[{"HostIp":"127.0.0.1","HostPort":"8080"}]}'
            srv_bindings='{"18080/tcp":[{"HostIp":"127.0.0.1","HostPort":"8080"}]}'
        fi
        jq -n --arg oneoff "$oneoff" --arg files "$files" --arg mount "$mount" --arg id "$(cat image)" \
          --argjson srv_running "$srv_running" --argjson gw_running "$gw_running" \
          --argjson srv_ports "$srv_ports" --argjson srv_bindings "$srv_bindings" --argjson gw_ports "$gw_ports" '
          {Id:"server-id",Image:$id,Config:{Labels:{
              "com.docker.compose.project.config_files":$files,
              "com.docker.compose.service":"server","com.docker.compose.oneoff":$oneoff}},
           Mounts:[{Type:"volume",Name:$mount,Destination:"/var/lib/tapstate"}],
           HostConfig:{PortBindings:$srv_bindings},
           NetworkSettings:{Ports:$srv_ports},
           State:{Running:$srv_running}} |
          [.,
           {Id:"gateway-id",Image:"nginx@sha256:bbb",Config:{Labels:{
               "com.docker.compose.project.config_files":$files,
               "com.docker.compose.service":"browser-gateway","com.docker.compose.oneoff":"False"}},
            Mounts:[],
            NetworkSettings:{Ports:$gw_ports},
            State:{Running:$gw_running}},
           (.Id="setup-id" | .Image="ignored" | .Config.Labels["com.docker.compose.oneoff"]="True")]'
        ;;
    image)
        [[ $2 == inspect ]]
        case "$3" in
            ghcr.io/tapstate/tapstate@sha256:*)
                [[ $SCENARIO != uncached || -f pulled ]] || exit 1
                id=$RELEASE_ID
                version=$RELEASE_VERSION ;;
            "$SOURCE_ID") id=$3; version=$SOURCE_VERSION ;;
            "$RELEASE_ID") id=$3; version=$BOUND_VERSION ;;
            mongo@sha256:*|nginx@sha256:*) exit 0 ;;
            *) exit 2 ;;
        esac
        if [[ $SCENARIO == missing-label ]]; then
            echo '{"Config":{"Labels":{}}}'
            exit
        fi
        printf '{"Id":"%s","Os":"linux","Architecture":"arm64","Config":{"Labels":{"org.opencontainers.image.version":"%s"}}}\n' "$id" "$version"
        ;;
    pull)
        [[ $* == 'pull --platform linux/arm64 ghcr.io/tapstate/tapstate@sha256:'* ]]
        touch pulled ;;
    cp) [[ $2 == server-id:*/stage.json ]]; tar -cf - stage.json ;;
    exec)
        if [[ $3 == readlink ]]; then
            if [[ $SCENARIO == legacy-detached-gateway && $2 == gateway-id && ! -f gateway-restarted ]]; then
                echo 'net:[999]'
            else
                echo 'net:[123]'
            fi
        elif [[ $3 == curl && $* == *'http://127.0.0.1:18080/healthz'* ]]; then
            echo ok
        else
            exit 2
        fi ;;
    compose)
        shift
        [[ "$*" == "--env-file /dev/null --project-directory $FIXTURE_DIR -p tapstate-local-op -f $FIXTURE_DIR/docker-compose.yml -f $FIXTURE_DIR/docker-compose.local-op.yml "* ]]
        shift 10
        echo "$*" >> calls
        [[ -z ${TAPSTATE_QUICKSTART_JWT_SECRET+set} ]] || echo "$*" >> key-leaks
        case "$*" in
            'config --format json')
                echo '{"services":{"mongo":{"image":"mongo@sha256:aaa"},"browser-gateway":{"image":"nginx@sha256:bbb"}}}' ;;
            'stop server browser-gateway mongo'|'logs server browser-gateway mongo'|'stop browser-gateway server') ;;
            'up -d --wait --no-deps --no-build --pull never browser-gateway') ;;
            'up -d --wait --no-deps --no-build --pull never --force-recreate server')
                touch server-recreated ;;
            'up -d --wait --no-deps --no-build --pull never --force-recreate browser-gateway')
                touch gateway-recreated ;;
            'restart --no-deps browser-gateway')
                touch gateway-restarted ;;
            'run --rm --no-deps -T --entrypoint sh server '*)
                echo SETUP_REQUIRED > entry ;;
            'up -d --wait --no-build --pull never mongo browser-gateway server')
                if [[ $SCENARIO == hung ]]; then exec sleep 20; fi
                touch container
                case "$TAPSTATE_LOCAL_OP_IMAGE" in
                    ghcr.io/tapstate/tapstate@sha256:*) echo "$RELEASE_ID" > image ;;
                    "$SOURCE_ID") echo "$SOURCE_ID" > image ;;
                    *) exit 2 ;;
                esac ;;
            'ps -q server') echo server-id ;;
            'ps -q browser-gateway') echo gateway-id ;;
            *'/auth/storage-entry')
                printf '{"entry":"%s","businessReady":true}\n' "$(cat entry)" ;;
            *'stage.json'*) echo '{"managementUrl":"http://127.0.0.1:9988"}' ;;
            *'http://127.0.0.1:9988/'*)
                payload=$(cat)
                case "$*" in
                    */api/storage/status)
                        if [[ -f committed ]]; then
                            if [[ $SCENARIO == failed ]]; then
                                echo '{"setupPhase":"STORAGE_BOUND","businessPhase":"FAILED","allowedActions":["storage.setup.activate"]}'
                            else
                                echo '{"setupPhase":"STORAGE_BOUND","operationId":"op","setupGeneration":3}'
                                echo FIRST_ADMIN_REQUIRED > entry
                            fi
                        else
                            echo '{"setupPhase":"LOCAL_SETUP","operationId":"op","setupGeneration":3,"allowedActions":["storage.test","storage.setup.commit"]}'
                        fi ;;
                    */api/storage/test)
                        jq -e '.layer=="CACHE" and .operationId=="op" and .generation==3' <<<"$payload" >/dev/null
                        echo '{"testStamp":"proof"}' ;;
                    */api/storage/setup/commit)
                        jq -e '.operationId=="op" and .generation==3 and .testStamps.CACHE=="proof" and .candidate.cache.database=="tapstate_cache"' <<<"$payload" >/dev/null
                        touch committed
                        [[ $SCENARIO != lost-commit ]] || exit 1
                        echo FIRST_ADMIN_REQUIRED > entry
                        echo '{}' ;;
                    */installation/first-admin)
                        jq -e '.username=="owner" and .password=="fixture-password"' <<<"$payload" >/dev/null
                        echo LOGIN > entry
                        [[ $SCENARIO != lost-admin ]] || exit 1
                        echo '{}' ;;
                    *) exit 2 ;;
                esac
                echo 200 ;;
            *) exit 2 ;;
        esac ;;
    *) exit 2 ;;
esac
SH
chmod +x docker curl nc date

real_timeout=$(command -v timeout || command -v gtimeout)
export real_timeout
cat > timeout <<'SH'
#!/bin/sh
set -eu
case "$*" in
    *" stop server browser-gateway mongo")
        echo "$3" > stop-limit ;;
    *" up -d --wait --no-build --pull never mongo browser-gateway server")
        if [ "$SCENARIO" = hung ]; then
            echo "$3" > start-limit
            shift 3
            exec "$real_timeout" -k 1s 1s "$@"
        fi ;;
esac
exec "$real_timeout" "$@"
SH
chmod +x timeout

fail() {
    echo "FAIL: $SCENARIO: $*" >&2
    cat output >&2
    exit 1
}
prepare() {
    export SCENARIO=$1 RELEASE_VERSION=0.9.0 BOUND_VERSION=0.9.0 SOURCE_VERSION=0.10.0 RUNTIME=0.9.0
    cd "$tmp"
    mkdir "$1"
    cd "$1"
    : > trace
    : > calls
    : > http
    echo 1000 > clock
    echo LOGIN > entry
    echo "$RELEASE_ID" > image
    echo '{"installationId":"local","operationId":"op"}' > stage.json
    if [[ ${2:-existing} == existing ]]; then touch container; fi
}
count=0
run_case() {
    local expected=$1 rc=0
    shift
    "$real_timeout" 15s sh "$FIXTURE_DIR/quickstart.sh" local-op "$@" >output 2>&1 || rc=$?
    if grep -q 'fixture-password' output trace calls; then
        echo "FAIL: credential disclosed in $SCENARIO" >&2
        exit 1
    fi
    if grep -Eq '(^| )(down|rm|prune|build)( |$)|/storage/setup/activate| mysql| postgres' trace; then
        fail "unexpected operation"
    fi
    if [[ $expected == ok ]]; then
        [[ $rc == 0 ]] || fail "exit $rc"
    else
        [[ $rc != 0 && $rc != 137 ]] || fail "unexpected status $rc"
        grep -Fq "$expected" output || fail "missing $expected"
        if grep -Eq 'is ready|Open http' output; then fail 'false readiness'; fi
    fi
    echo "PASS $SCENARIO ${3:-$1}"
    count=$((count + 1))
}
invoke() { run_case "$1" --context fixture "${@:2}"; }
refuse() {
    invoke "$@"
    [[ ! -s calls && ! -e pulled ]] || fail "changed project during preflight"
    if grep -q ' compose ' trace; then fail 'called Compose'; fi
}
once() { [[ $(grep -Fc -- "$1" calls) == 1 ]] || fail "expected one $1"; }
ready() { grep -Fq 'tapstate-local-op is ready' output || fail "missing readiness"; }

prepare help
run_case ok help
[[ ! -s trace ]] || fail 'help contacted Docker'
prepare remote
refuse 'local Unix' start
[[ $(wc -l <trace) -eq 1 ]] || fail 'remote daemon contacted'
prepare offline
refuse 'already be running' start
prepare occupied empty
refuse 'occupied' start
[[ ! -s http ]] || fail 'accepted another listener'
prepare unrelated empty
refuse 'No identifiable server' stop

for verb in start stop logs; do
    prepare "old-$verb"
    BOUND_VERSION=0.8.99
    refuse '0.8.99' "$verb"
    grep -q 'minimum is 0.9.0' output || fail 'missing minimum'
    for scenario in foreign wrong-mount foreign-volume; do
        prepare "$scenario-$verb"
        SCENARIO=$scenario
        if [[ $scenario == foreign-volume ]]; then
            rm container
            refuse 'ownership' "$verb"
        else
            refuse 'different configuration' "$verb"
        fi
    done
done
for v in 0.8.99 0.9.0-rc.1 development ''; do
    prepare "release-$v" empty
    RELEASE_VERSION=$v
    refuse 'minimum is 0.9.0' start
    prepare "source-$v"
    SOURCE_VERSION=$v
    refuse 'minimum is 0.9.0' start --source-image "$SOURCE_ID" --source-version 0.9.0
done
prepare oneoff
refuse 'No identifiable server' logs
prepare missing-label
refuse 'version unknown' stop
prepare low-boot
refuse '0.8.99' start --source-image "$SOURCE_ID" --source-version 0.8.99
[[ ! -s trace ]] || fail 'contacted Docker for an unsupported Boot version'
prepare mismatch
refuse 'expected 0.9.0' start --source-image "$SOURCE_ID" --source-version 0.9.0
prepare stopped
invoke ok logs
once 'logs server browser-gateway mongo'
invoke ok stop
invoke ok stop
[[ $(grep -c '^stop server browser-gateway mongo$' calls) == 2 ]] || fail 'stop is not repeatable'
[[ $(cat stop-limit) =~ ^[0-9]+s$ && $(tr -d s <stop-limit) -ge 80 ]] || fail 'stop budget does not cover the server and MongoDB grace periods'

prepare switch
RUNTIME=0.10.0
invoke ok start --source-image "$SOURCE_ID" --source-version 0.10.0
ready
grep -q "$SOURCE_ID" output || fail 'source identity'
if grep -Eq 'stop browser-gateway|--force-recreate browser-gateway' calls; then fail 'unexpected gateway recreate during switch'; fi
: > calls
invoke 'explicitly' start
[[ ! -s calls ]] || fail 'implicit replacement'
RUNTIME=0.9.0
invoke ok start --published
ready
grep -q "$RELEASE_ID" output || fail 'published identity'
if grep -Eq 'stop browser-gateway|--force-recreate browser-gateway' calls; then fail 'unexpected gateway recreate during switch back'; fi
if grep -Eq ' run |/installation/first-admin|/api/storage/| pull ' trace; then fail 'unexpected setup during switch'; fi

prepare gateway-port-owner
invoke ok start
ready
if grep -q 'stop browser-gateway server' calls; then fail 'stopped healthy gateway-owned stack'; fi

prepare legacy-upgrade
invoke ok start
ready
once 'stop browser-gateway server'
stop_line=$(grep -n '^stop browser-gateway server$' calls | head -n 1 | cut -d: -f1)
up_line=$(grep -n '^up -d --wait --no-build --pull never mongo browser-gateway server$' calls | head -n 1 | cut -d: -f1)
[[ -n $stop_line && -n $up_line && $stop_line -lt $up_line ]] || fail 'legacy server was not stopped before recreation'

prepare stale-gateway
invoke ok start
ready
once 'up -d --wait --no-deps --no-build --pull never --force-recreate server'

legacy_dir="$tmp/legacy-checkout"
mkdir -p "$legacy_dir"
legacy_dir=$(cd "$legacy_dir" && pwd -P)
cp "$here/quickstart.sh" "$here/docker-compose.local-op.yml" "$legacy_dir/"
cat > "$legacy_dir/docker-compose.yml" <<'YAML'
services:
  mongo:
    image: mongo:7.0
  server:
    image: ghcr.io/tapstate/tapstate:0.10.0
    ports:
      - "127.0.0.1:8080:18080"
  browser-gateway:
    image: nginx:1.27.5-alpine
    network_mode: "service:server"
YAML
FIXTURE_DIR="$legacy_dir"
prepare legacy-stale-server
invoke ok start
ready
once 'up -d --wait --no-deps --no-build --pull never --force-recreate browser-gateway'
prepare legacy-detached-gateway
invoke ok start
ready
once 'restart --no-deps browser-gateway'
FIXTURE_DIR="$here"

prepare uncached empty
invoke ok start
ready
[[ $(grep -c ' pull ' trace) == 1 && -f pulled ]] || fail 'expected one pinned download'
once 'up -d --wait --no-deps --no-build --pull never browser-gateway'
once 'run --rm --no-deps'
gw_init_line=$(grep -n '^up -d --wait --no-deps --no-build --pull never browser-gateway$' calls | head -n 1 | cut -d: -f1)
run_init_line=$(grep -n '^run --rm --no-deps' calls | head -n 1 | cut -d: -f1)
[[ -n $gw_init_line && -n $run_init_line && $gw_init_line -lt $run_init_line ]] || fail 'browser-gateway was not started before installation initialization'
once '/api/storage/test'
once '/api/storage/setup/commit'
once '/installation/first-admin'
invoke ok start
ready
once 'run --rm --no-deps'
once '/installation/first-admin'

for scenario in lost-commit lost-admin; do
    prepare "$scenario" empty
    if [[ $scenario == lost-commit ]]; then
        invoke 'could not save' start
        SCENARIO=failed
        invoke 'explicitly resume' start
        SCENARIO=resuming
    else
        invoke 'could not create' start
        SCENARIO=login
    fi
    invoke ok start
    ready
    once 'run --rm --no-deps'
    once '/api/storage/test'
    once '/api/storage/setup/commit'
    once '/installation/first-admin'
done
prepare wrong-id
invoke 'running server image does not match' start
once 'up -d --wait --no-build --pull never mongo browser-gateway server'
prepare runtime
RUNTIME=0.10.0
invoke 'runtime reports 0.10.0' start
once 'up -d --wait --no-build --pull never mongo browser-gateway server'
prepare hung
invoke 'starting MongoDB and server failed' start
[[ $(cat start-limit) == 180s ]] || fail 'startup deadline'
if grep -Eq '^ps -q|storage-entry' calls; then fail 'continued after timeout'; fi
prepare stalled
invoke 'did not become ready' start
grep -q 'ps -a' output || fail 'missing diagnostic'
leaks=$(cat "$tmp"/*/key-leaks 2>/dev/null | head -n 1 || true); [[ -z $leaks ]] || fail "the demo signing key reached local OP Compose: $leaks"
echo "$count local OP checks passed"
