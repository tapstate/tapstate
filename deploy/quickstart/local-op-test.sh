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
export SOURCE_ID RELEASE_ID
SOURCE_ID="sha256:$(printf '%064d' 2)"
RELEASE_ID="sha256:$(printf '%064d' 1)"

cat > nc <<'SH'
#!/bin/sh
[ "$SCENARIO" = occupied ]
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
                '{{.HostConfig.NetworkMode}}') echo container:server-id ;;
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
        jq -n --arg oneoff "$oneoff" --arg files "$files" --arg mount "$mount" --arg id "$(cat image)" '
          {Id:"server-id",Image:$id,Config:{Labels:{
              "com.docker.compose.project.config_files":$files,
              "com.docker.compose.service":"server","com.docker.compose.oneoff":$oneoff}},
           Mounts:[{Type:"volume",Name:$mount,Destination:"/var/lib/tapstate"}],
           State:{Running:false}} |
          [., (.Id="setup-id" | .Image="ignored" | .Config.Labels["com.docker.compose.oneoff"]="True")]'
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
    exec) [[ $3 == readlink ]]; echo 'net:[123]' ;;
    compose)
        shift
        [[ "$*" == "--env-file /dev/null --project-directory $FIXTURE_DIR -p tapstate-local-op -f $FIXTURE_DIR/docker-compose.yml -f $FIXTURE_DIR/docker-compose.local-op.yml "* ]]
        shift 10
        echo "$*" >> calls
        case "$*" in
            'config --format json')
                echo '{"services":{"mongo":{"image":"mongo@sha256:aaa"},"browser-gateway":{"image":"nginx@sha256:bbb"}}}' ;;
            'stop browser-gateway server mongo'|'logs browser-gateway server mongo'|'stop browser-gateway') ;;
            'run --rm --no-deps -T --entrypoint sh server '*)
                echo SETUP_REQUIRED > entry ;;
            'up -d --wait --no-build --pull never mongo server')
                if [[ $SCENARIO == hung ]]; then exec sleep 20; fi
                touch container
                case "$TAPSTATE_LOCAL_OP_IMAGE" in
                    ghcr.io/tapstate/tapstate@sha256:*) echo "$RELEASE_ID" > image ;;
                    "$SOURCE_ID") echo "$SOURCE_ID" > image ;;
                    *) exit 2 ;;
                esac ;;
            'up -d --wait --no-deps --no-build --pull never '*browser-gateway) ;;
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
    *" stop browser-gateway server mongo")
        echo "$3" > stop-limit ;;
    *" up -d --wait --no-build --pull never mongo server")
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
    "$real_timeout" 15s sh "$here/quickstart.sh" local-op "$@" >output 2>&1 || rc=$?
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
once 'logs browser-gateway server mongo'
invoke ok stop
invoke ok stop
[[ $(grep -c '^stop browser-gateway server mongo$' calls) == 2 ]] || fail 'stop is not repeatable'
[[ $(cat stop-limit) =~ ^[0-9]+s$ && $(tr -d s <stop-limit) -ge 80 ]] || fail 'stop budget does not cover the server and MongoDB grace periods'

prepare switch
RUNTIME=0.10.0
invoke ok start --source-image "$SOURCE_ID" --source-version 0.10.0
ready
grep -q "$SOURCE_ID" output || fail 'source identity'
once '--force-recreate browser-gateway'
: > calls
invoke 'explicitly' start
[[ ! -s calls ]] || fail 'implicit replacement'
RUNTIME=0.9.0
invoke ok start --published
ready
grep -q "$RELEASE_ID" output || fail 'published identity'
once '--force-recreate browser-gateway'
if grep -Eq ' run |/installation/first-admin|/api/storage/| pull ' trace; then fail 'unexpected setup during switch'; fi

prepare uncached empty
invoke ok start
ready
[[ $(grep -c ' pull ' trace) == 1 && -f pulled ]] || fail 'expected one pinned download'
once 'run --rm --no-deps'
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
once 'up -d --wait --no-build --pull never mongo server'
prepare runtime
RUNTIME=0.10.0
invoke 'runtime reports 0.10.0' start
once 'up -d --wait --no-build --pull never mongo server'
prepare hung
invoke 'starting MongoDB and server failed' start
[[ $(cat start-limit) == 180s ]] || fail 'startup deadline'
if grep -q browser-gateway calls; then fail 'continued after timeout'; fi
prepare stalled
invoke 'did not become ready' start
grep -q 'ps -a' output || fail 'missing diagnostic'
echo "$count local OP checks passed"
