#!/usr/bin/env bash
# Exercise one Mongo startup failure through the real smoke script without a Docker daemon.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRATCH="$(mktemp -d)"
trap 'rm -rf "$SCRATCH"' EXIT
mkdir -p "$SCRATCH/bin"

cat > "$SCRATCH/bin/docker" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
record() { printf '%s\n' "$1" >> "$IMAGE_SMOKE_TEST_DIR/events"; }
unexpected() { record "unexpected: $*"; echo "unexpected fake Docker command: $*" >&2; exit 99; }
case "$1" in
    image)
        [ "$2" = inspect ] || unexpected "$@"
        exit 0 ;;
    network)
        case "$2" in
            create) record network-created ;;
            rm) record network-deleted ;;
            *) unexpected "$@" ;;
        esac
        exit 0 ;;
    run)
        [[ "$*" == *'mongo:7.0 --replSet rs0 --bind_ip_all'* ]] || unexpected "$@"
        while [ "$#" -gt 0 ]; do
            if [ "$1" = --name ]; then
                printf '%s\n' "$2" > "$IMAGE_SMOKE_TEST_DIR/mongo-name"
                break
            fi
            shift
        done
        [ -s "$IMAGE_SMOKE_TEST_DIR/mongo-name" ] || unexpected missing-mongo-name
        touch "$IMAGE_SMOKE_TEST_DIR/mongo-exists"
        record mongo-started
        echo fixture-container-id
        exit 0 ;;
    exec)
        [ "$2" = "$(cat "$IMAGE_SMOKE_TEST_DIR/mongo-name")" ] || unexpected "$@"
        [[ "$*" == *'db.runCommand({ ping: 1 }).ok'* ]] || unexpected "$@"
        [ -f "$IMAGE_SMOKE_TEST_DIR/mongo-exists" ] || unexpected exec-after-delete
        attempts=0
        if [ -f "$IMAGE_SMOKE_TEST_DIR/attempts" ]; then
            attempts="$(cat "$IMAGE_SMOKE_TEST_DIR/attempts")"
        fi
        attempts=$((attempts + 1))
        printf '%s\n' "$attempts" > "$IMAGE_SMOKE_TEST_DIR/attempts"
        record readiness-failed
        printf 'fixture-readiness-error-%s: MongoNetworkError: connect ECONNREFUSED 127.0.0.1:27017\n' "$attempts" >&2
        exit 17 ;;
    inspect|logs)
        [ "${!#}" = "$(cat "$IMAGE_SMOKE_TEST_DIR/mongo-name")" ] || unexpected "$@"
        # The control makes diagnostics unavailable after removal, just like the real fixture.
        [ -f "$IMAGE_SMOKE_TEST_DIR/mongo-exists" ] || unexpected diagnostics-after-delete
        if [ "$1" = inspect ]; then
            record inspect-before-delete
            printf '{"Status":"exited","Running":false,"ExitCode":42,"Error":"fixture startup failure"}\n'
        else
            record logs-before-delete
            tail_lines=""
            shift
            while [ "$#" -gt 0 ]; do
                case "$1" in
                    --tail) tail_lines="${2:-}"; shift ;;
                    --tail=*) tail_lines="${1#--tail=}" ;;
                esac
                shift
            done
            if [[ "$tail_lines" =~ ^[0-9]+$ ]] && [ "$tail_lines" -gt 0 ]; then
                record bounded-logs
            fi
            printf 'fixture-mongod-log-before-delete: fatal startup failure\n' >&2
        fi
        exit 0 ;;
    rm)
        [[ "$*" == *"$(cat "$IMAGE_SMOKE_TEST_DIR/mongo-name")"* ]] || unexpected "$@"
        record mongo-deleted
        rm -f "$IMAGE_SMOKE_TEST_DIR/mongo-exists"
        exit 0 ;;
    *) unexpected "$@" ;;
esac
STUB

cat > "$SCRATCH/bin/sleep" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
[ "$#" -eq 1 ] && [ "$1" = 1 ] || exit 99
# Skip wall-clock waiting while retaining every probe and its requested delay.
printf 'sleep-1\n' >> "$IMAGE_SMOKE_TEST_DIR/events"
STUB
chmod +x "$SCRATCH/bin/docker" "$SCRATCH/bin/sleep"

status=0
PATH="$SCRATCH/bin:$PATH" IMAGE_SMOKE_TEST_DIR="$SCRATCH" \
    bash "$HERE/image-smoke.sh" tapstate:fixture-diagnostics-test > "$SCRATCH/output" 2>&1 || status=$?

fail() {
    cat "$SCRATCH/output" >&2
    printf 'FAIL: %s\n' "$1" >&2
    exit 1
}

# Establish the reported path before asserting diagnostics: no build, server boot or setup failure.
[ "$status" -eq 2 ] || fail "smoke exited $status instead of the original startup failure code 2"
grep -Fq 'mongo did not accept connections' "$SCRATCH/output" || fail 'Mongo readiness failure was not reached'
if grep -q '^unexpected:' "$SCRATCH/events"; then
    cat "$SCRATCH/events" >&2
    fail 'the fake Docker boundary received an unexpected command'
fi
[ "$(cat "$SCRATCH/attempts")" -eq 60 ] || fail 'the original 60 readiness probes were not preserved'
[ "$(grep -c '^sleep-1$' "$SCRATCH/events")" -eq 60 ] || fail 'the original readiness delays were not preserved'
[ "$(grep -c '^mongo-started$' "$SCRATCH/events")" -eq 1 ] || fail 'the fixture was not started exactly once'
grep -qx mongo-deleted "$SCRATCH/events" || fail 'the fixture was not removed'
grep -qx network-deleted "$SCRATCH/events" || fail 'the fixture network was not removed'
[ ! -f "$SCRATCH/mongo-exists" ] || fail 'the fixture survived cleanup'

missing=()
if ! grep -Fq exited "$SCRATCH/output" || ! grep -Fq 42 "$SCRATCH/output"; then
    missing+=("container state/exit code")
fi
grep -Fq 'fixture-readiness-error-60: MongoNetworkError' "$SCRATCH/output" || missing+=("final readiness stderr")
grep -Fq 'fixture-mongod-log-before-delete' "$SCRATCH/output" || missing+=("Mongo logs")
grep -qx bounded-logs "$SCRATCH/events" || missing+=("bounded log capture")
deleted_line="$(grep -n '^mongo-deleted$' "$SCRATCH/events" | cut -d: -f1)"
for diagnostic in inspect-before-delete logs-before-delete; do
    diagnostic_line="$(grep -n "^$diagnostic$" "$SCRATCH/events" | cut -d: -f1 || true)"
    if [ -z "$diagnostic_line" ] || [ "$diagnostic_line" -ge "$deleted_line" ]; then
        missing+=("$diagnostic control")
    fi
done
if [ "${#missing[@]}" -gt 0 ]; then
    printf 'Observed: 60 failed probes, exit 2, fixture and network removed; Tapstate never started.\n' >&2
    fail "Mongo startup diagnostics missing before cleanup: ${missing[*]}"
fi
printf 'PASS: Mongo startup failure retains bounded diagnostics before deleting the fixture\n'

# Exercise transient Central transfer retry, non-transfer fail-fast, timeout fail-fast, and retry cap.
run_maven_retry_case() {
    local mode="$1"
    local case_dir="$SCRATCH/maven-$mode"
    local repo="$case_dir/m2"
    local settings="$case_dir/settings.xml"
    mkdir -p "$case_dir/bin" "$repo/org/example/keep/1.0" "$repo/org/graalvm/js/js-language/24.1.2"
    printf '<settings/>\n' > "$settings"
    printf 'keep-jar\n' > "$repo/org/example/keep/1.0/keep-1.0.jar"
    cat > "$repo/org/graalvm/js/js-language/24.1.2/js-language-24.1.2.jar.lastUpdated" <<'MARKER'
#NOTE: test fixture
https\://nexus.tapdata.net/repository/maven-releases/.lastUpdated=1700000000000
https\://nexus.tapdata.net/repository/maven-releases/.error=
https\://nexus.tapdata.net/repository/maven-central/.error=Could not transfer artifact org.graalvm.js\:js-language\:jar\:24.1.2 from/to central (https\://nexus.tapdata.net/repository/maven-central/)\: Premature end of Content-Length delimited message body
@default-central-https\://nexus.tapdata.net/repository/maven-central/.lastUpdated=1700000000001
MARKER
    cat > "$repo/org/graalvm/js/js-language/24.1.2/js-language-24.1.2.pom.lastUpdated" <<'MARKER'
#NOTE: central-only fixture
https\://nexus.tapdata.net/repository/maven-central/.error=Could not transfer artifact org.graalvm.js\:js-language\:pom\:24.1.2 from/to central (https\://nexus.tapdata.net/repository/maven-central/)\: Premature end of Content-Length delimited message body
@default-central-https\://nexus.tapdata.net/repository/maven-central/.lastUpdated=1700000000001
MARKER

    cat > "$case_dir/bin/timeout" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
[ "$1" = --verbose ] && [ "$2" = --kill-after=10s ] || { echo "unexpected timeout flags: $*" >&2; exit 98; }
[[ "$3" =~ ^[0-9]+s$ ]] || { echo "unexpected timeout budget: $3" >&2; exit 98; }
shift 3
if [ "$IMAGE_SMOKE_MAVEN_MODE" = timeout-no-retry ]; then
    printf 'timeout-124\n' >> "$IMAGE_SMOKE_MAVEN_DIR/events"
    printf '[ERROR] Could not transfer artifact org.graalvm.js:js-language:jar:24.1.2 from/to central (https://nexus.tapdata.net/repository/maven-central/): Premature end of Content-Length delimited message body\n'
    printf "timeout: sending signal TERM to command 'mvn'\n" >&2
    exit 124
fi
exec "$@"
STUB

    cat > "$case_dir/bin/mvn" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
count=0
if [ -f "$IMAGE_SMOKE_MAVEN_DIR/attempts" ]; then
    count="$(cat "$IMAGE_SMOKE_MAVEN_DIR/attempts")"
fi
count=$((count + 1))
printf '%s\n' "$count" > "$IMAGE_SMOKE_MAVEN_DIR/attempts"
printf 'mvn-attempt-%s\n' "$count" >> "$IMAGE_SMOKE_MAVEN_DIR/events"

marker="$TAPSTATE_IMAGE_SMOKE_MAVEN_REPOSITORY/org/graalvm/js/js-language/24.1.2/js-language-24.1.2.jar.lastUpdated"
central_only_marker="$TAPSTATE_IMAGE_SMOKE_MAVEN_REPOSITORY/org/graalvm/js/js-language/24.1.2/js-language-24.1.2.pom.lastUpdated"
keep="$TAPSTATE_IMAGE_SMOKE_MAVEN_REPOSITORY/org/example/keep/1.0/keep-1.0.jar"

if [ "$IMAGE_SMOKE_MAVEN_MODE" = transient-then-build-error ] && [ "$count" -eq 2 ]; then
    test -f "$keep" || { echo "existing cached jar was deleted" >&2; exit 95; }
    grep -Fq 'maven-releases' "$marker" || { echo "unrelated repository marker was lost" >&2; exit 96; }
    if grep -Fq 'maven-central' "$marker"; then
        echo "failed central marker was not cleared before retry" >&2
        exit 97
    fi
    test ! -e "$central_only_marker" || { echo "central-only failed marker was not removed before retry" >&2; exit 98; }
    printf '[ERROR] COMPILATION ERROR : cannot find symbol\n'
    exit 42
fi

printf '[ERROR] Could not transfer artifact org.graalvm.js:js-language:jar:24.1.2 from/to central (https://nexus.tapdata.net/repository/maven-central/): Premature end of Content-Length delimited message body (expected: 26,174,568; received: 25,053,944)\n'
exit 1
STUB

    cat > "$case_dir/bin/sleep" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
printf 'sleep-%s\n' "$1" >> "$IMAGE_SMOKE_MAVEN_DIR/events"
STUB
    chmod +x "$case_dir/bin/timeout" "$case_dir/bin/mvn" "$case_dir/bin/sleep"

    local status=0
    PATH="$case_dir/bin:$PATH" \
        IMAGE_SMOKE_MAVEN_DIR="$case_dir" \
        IMAGE_SMOKE_MAVEN_MODE="$mode" \
        TAPSTATE_IMAGE_SMOKE_MAVEN_SETTINGS="$settings" \
        TAPSTATE_IMAGE_SMOKE_MAVEN_REPOSITORY="$repo" \
        TAPSTATE_IMAGE_SMOKE_MAVEN_CACHE_HIT=false \
        bash "$HERE/image-smoke.sh" --build tapstate:maven-retry-test > "$case_dir/output" 2>&1 || status=$?

    local attempts=0
    if [ -f "$case_dir/attempts" ]; then
        attempts="$(cat "$case_dir/attempts")"
    fi

    case "$mode" in
        transient-then-build-error)
            if [ "$status" -ne 42 ] || [ "$attempts" -ne 2 ] || [ "$(grep -c '^sleep-5$' "$case_dir/events")" -ne 1 ]; then
                cat "$case_dir/output" >&2
                cat "$case_dir/events" >&2
                printf 'FAIL: transient retry + non-transfer fail-fast failed (status=%s attempts=%s)\n' "$status" "$attempts" >&2
                exit 1
            fi
            printf 'PASS: transient Central transfer error clears failed marker and retries once, then fails fast on build error\n'
            ;;
        timeout-no-retry)
            if [ "$status" -ne 124 ] || [ "$(grep -c '^timeout-124$' "$case_dir/events")" -ne 1 ] || grep -q '^sleep-' "$case_dir/events"; then
                cat "$case_dir/output" >&2
                cat "$case_dir/events" >&2
                printf 'FAIL: timeout exit 124 must not retry (status=%s)\n' "$status" >&2
                exit 1
            fi
            printf 'PASS: Maven budget timeout (124) exits immediately without retry\n'
            ;;
        bounded-exhaustion)
            if [ "$status" -ne 1 ] || [ "$attempts" -ne 3 ] \
                || [ "$(grep -c '^sleep-5$' "$case_dir/events")" -ne 1 ] \
                || [ "$(grep -c '^sleep-10$' "$case_dir/events")" -ne 1 ]; then
                cat "$case_dir/output" >&2
                cat "$case_dir/events" >&2
                printf 'FAIL: persistent Central transfer errors must stop after 3 attempts (status=%s attempts=%s)\n' "$status" "$attempts" >&2
                exit 1
            fi
            printf 'PASS: persistent Central transfer errors stop cleanly after 3 bounded attempts\n'
            ;;
    esac
}

run_maven_retry_case transient-then-build-error
run_maven_retry_case timeout-no-retry
run_maven_retry_case bounded-exhaustion
