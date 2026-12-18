#!/usr/bin/env bash
#
# Test harness for deploy/quickstart/quickstart.sh. Black-box, against local file:// stubs, with no
# network and no Docker. It covers the platform gate (reused from install.sh), the prepare phase (fetch
# the compose file and the CLI; generate .env and the demo work/), the demo
# workspace itself, and idempotency. The live run phase (docker compose up + the online verbs) is out of
# scope here -- the live end-to-end test covers it -- so the script runs with TAPSTATE_QUICKSTART_PREPARE_ONLY=1,
# which stops before Docker. A fake `uname` (and, for the musl case, a fake `ldd`) placed first on PATH
# drives the platform each run sees. Exit 0 iff every check passes.
set -uo pipefail
# Every case here runs the real installer, and the installer's default event endpoint is the
# production one. A harness that forgets to override it posts a forged install for each case it runs
# -- 21 from one run of this file -- into the very denominator that endpoint exists to collect, and
# not one of them is distinguishable from a real install afterwards. Point the default at a port
# nothing listens on: the send is refused instantly and the installer swallows it, exactly as it does
# for a user who is offline. A case that wants to observe an event still sets its own URL.
export TAPSTATE_TELEMETRY_URL="${TAPSTATE_TELEMETRY_URL:-http://127.0.0.1:1/e}"

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"          # deploy/quickstart -> repo root
QUICKSTART_SH="$HERE/quickstart.sh"
# Read the version off the script under test rather than restating it, so the release stub always serves
# exactly what the script will ask for and the two can never drift.
VERSION="$(sed -n 's/^CLI_VERSION="\(.*\)"$/\1/p' "$QUICKSTART_SH")"
[ -n "$VERSION" ] || { printf 'cannot read CLI_VERSION from %s\n' "$QUICKSTART_SH" >&2; exit 1; }

PASS=0; FAIL=0
ok()  { printf '  PASS  %s\n' "$1"; PASS=$((PASS + 1)); }
bad() { printf '  FAIL  %s\n' "$1"; FAIL=$((FAIL + 1)); }
sha256_of() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi; }

# --- CLI release stub (what install.sh fetches): download/v<ver>/tapstate-<ver>-<platform>.tar.gz ----
CLI_STUB="$(mktemp -d)"
make_cli() {   # $1 = platform; the fake binary just echoes, so a run phase (if ever reached) won't hang
  d="$CLI_STUB/download/v$VERSION"; mkdir -p "$d"; stage="$(mktemp -d)"
  mkdir -p "$stage/tapstate-cli-$VERSION/bin" "$stage/tapstate-cli-$VERSION/libexec"
  {
    printf '#!/bin/sh\n'
    cat <<'CLI'
case " $* " in
  *" -w "*" connectors -o json "*)
    printf '%s\n' 'The CLI refuses -w before a one-shot command' >&2
    exit 2 ;;
  *" connectors -o json "*)
    printf '%s\n' '{"connectors":[{"id":"mongodb","origin":"registered"},{"id":"mysql","origin":"registered"},{"id":"postgres","origin":"registered"}]}'
    exit 0 ;;
esac
CLI
    printf 'echo "tapstate %s %s"\n' "$VERSION" "$1"
  } > "$stage/tapstate-cli-$VERSION/bin/tapstate"
  chmod +x "$stage/tapstate-cli-$VERSION/bin/tapstate"
  printf '#!/bin/sh\necho mcp\n' > "$stage/tapstate-cli-$VERSION/libexec/tapstate-mcp"
  chmod +x "$stage/tapstate-cli-$VERSION/libexec/tapstate-mcp"
  echo license > "$stage/LICENSE"; echo notice > "$stage/NOTICE"
  a="tapstate-$VERSION-$1.tar.gz"; tar -czf "$d/$a" -C "$stage" "tapstate-cli-$VERSION" LICENSE NOTICE
  ( cd "$d" && sha256_of "$a" > "$a.sha256" ); rm -rf "$stage"
}
for p in darwin-arm64 darwin-x64 linux-x64 linux-arm64; do make_cli "$p"; done

# --- quickstart asset stub: the REAL repo files (install.sh, compose, mysql-init) ---
# Serving the real files means the smoke also proves the script fetches assets that actually exist at the
# paths it expects, and that the generated demo matches the real seed schema.
QS_STUB="$(mktemp -d)"
mkdir -p "$QS_STUB/install" "$QS_STUB/deploy/quickstart/mysql-init" \
         "$QS_STUB/deploy/quickstart/postgres-init"
cp "$REPO/install/install.sh"                              "$QS_STUB/install/install.sh"
cp "$REPO/deploy/quickstart/docker-compose.yml"           "$QS_STUB/deploy/quickstart/docker-compose.yml"
cp "$REPO/deploy/quickstart/mysql-init/01-orders.sql"     "$QS_STUB/deploy/quickstart/mysql-init/01-orders.sql"
cp "$REPO/deploy/quickstart/postgres-init/01-shipments.sql" "$QS_STUB/deploy/quickstart/postgres-init/01-shipments.sql"

trap 'rm -rf "$CLI_STUB" "$QS_STUB"' EXIT

# Set to an executable to place a fake `curl` first on PATH for the next run_prepare, so a test can
# make a transfer die the way a dropped link does. Empty means the real curl runs.
CURL_SHIM=""

# Run quickstart.sh's prepare phase in a demo dir with a faked platform.
#   run_prepare OS ARCH MUSL(glibc|musl) [REUSE_DEMO_DIR]
# Sets RC, OUT, DEMO. With REUSE_DEMO_DIR the same directory is reused (for the idempotency check).
run_prepare() {
  local fos="$1" farch="$2" fmusl="$3" reuse="${4:-}" shim
  if [ -n "$reuse" ]; then
    DEMO="$reuse"
  else
    DEMO="$(mktemp -d)/tapstate-demo"; mkdir -p "$DEMO"; cp "$QUICKSTART_SH" "$DEMO/quickstart.sh"
  fi
  shim="$(mktemp -d)"
  cat > "$shim/uname" <<EOF
#!/bin/sh
case "\$1" in -s) echo "$fos" ;; -m) echo "$farch" ;; *) echo unknown ;; esac
EOF
  chmod +x "$shim/uname"
  if [ "$fmusl" = musl ]; then
    printf '#!/bin/sh\necho "musl libc (x86_64)"\n' > "$shim/ldd"; chmod +x "$shim/ldd"
  fi
  # A recording xattr, so a test can prove the quarantine strip fires on macOS and nowhere else.
  cat > "$shim/xattr" <<EOF
#!/bin/sh
echo "\$*" >> "$DEMO/.xattr-calls"
EOF
  chmod +x "$shim/xattr"
  [ -z "$CURL_SHIM" ] || { cp "$CURL_SHIM" "$shim/curl"; chmod +x "$shim/curl"; }
  OUT="$(cd "$DEMO" && PATH="$shim:$PATH" \
    TAPSTATE_VERSION="${PIN_VERSION-$VERSION}" \
    TAPSTATE_BASE_URL="file://$CLI_STUB" \
    TAPSTATE_QUICKSTART_BASE_URL="file://$QS_STUB" \
    TAPSTATE_QUICKSTART_PREPARE_ONLY=1 \
    sh "$DEMO/quickstart.sh" 2>&1)"
  RC=$?
  rm -rf "$shim"
}

printf '\033[1mquickstart smoke — %s\033[0m\n' "$QUICKSTART_SH"

if [ "${1:-}" != --running-rerun ]; then
# --- platform gate: unsupported platforms fail before any fetch, demo dir left pristine --------------
# The gate reuses install.sh --print-platform. A refusal must exit non-zero, point the user elsewhere,
# and leave the demo directory holding nothing but the quickstart.sh they downloaded -- zero side effects.
neg_gate() {   # OS ARCH MUSL grep-for label
  run_prepare "$1" "$2" "$3"
  local residue; residue="$(find "$DEMO" -mindepth 1 ! -name quickstart.sh 2>/dev/null)"
  if [ "$RC" -ne 0 ] && printf '%s' "$OUT" | grep -qiE "$4" && [ -z "$residue" ]; then
    ok "$5"
  else
    bad "$5 (rc=$RC, residue='$residue'): $OUT"
  fi
}
neg_gate "MINGW64_NT-10.0" x86_64  glibc 'wsl|source'         "gate refuses Git Bash / MinGW, demo dir pristine"
neg_gate "Linux"           x86_64  musl  'musl'               "gate refuses musl libc, demo dir pristine"
neg_gate "Linux"           riscv64 glibc 'architecture|riscv' "gate refuses an unknown arch, demo dir pristine"

# --- prepare phase: a supported platform downloads everything the demo needs, with no build ----------
run_prepare Linux x86_64 glibc
PREP="$DEMO"
if [ "$RC" -eq 0 ]; then ok "prepare on a supported platform exits 0"; else bad "prepare exits 0 (rc=$RC): $OUT"; fi
have() { if [ -e "$PREP/$1" ]; then ok "$2"; else bad "$2 — missing $1"; fi; }
if [ -x "$PREP/tapstate" ]; then ok "installs the CLI in place as ./tapstate"; else bad "./tapstate not installed/executable: $OUT"; fi
have docker-compose.yml               "fetches the compose file into the demo dir"
have mysql-init/01-orders.sql         "fetches the demo seed SQL"
# Both seed dirs, because compose mounts both. A missing mount source is not an error Docker reports:
# it creates an empty directory and starts a database with no demo data, which surfaces much later as
# a pipeline that reads nothing.
have postgres-init/01-shipments.sql   "fetches the second engine's seed SQL"
if [ ! -e "$PREP/connectors" ] && [ -z "$(find "$PREP" -name '*-connector.jar' -print)" ] \
   && ! grep -q TAPSTATE_CONNECTORS_SEED_DIR "$PREP/docker-compose.yml"; then
  ok "uses the image's connector seeds without downloading JARs or overriding the seed directory"
else
  bad "quickstart prepared a legacy connector seed or override"
fi

# --- the pinned CLI version: it must resolve with TAPSTATE_VERSION unset, and match the build ---------
# Regression guard for a real defect. Every other check here passes TAPSTATE_VERSION explicitly, so the
# default path -- the only one a clean-machine user takes -- was never exercised. install.sh's default
# resolves the /releases/latest redirect, and GitHub fills that from full releases only; the CLI ships as
# a prerelease, so the lookup returned nothing and install.sh refused, stranding the quickstart at the
# CLI step. quickstart.sh now carries its own pin; an empty TAPSTATE_VERSION exercises that fallback
# exactly as an unset one does (both scripts test with :- / -n).
POM_VERSION="$(sed -n 's/.*<revision>\(.*\)<\/revision>.*/\1/p' "$REPO/pom.xml" | head -1)"
if [ "$VERSION" = "$POM_VERSION" ]; then
  ok "the pinned CLI version matches the build ($VERSION)"
else
  bad "pinned CLI version $VERSION does not match pom.xml revision $POM_VERSION — bump quickstart.sh"
fi

# run_prepare writes the shared RC/OUT/DEMO, and later checks still read the first run's; save and
# restore them so this extra run stays invisible to them.
saved_rc="$RC"; saved_out="$OUT"; saved_demo="$DEMO"
PIN_VERSION="" run_prepare Linux x86_64 glibc
if [ "$RC" -eq 0 ] && [ -x "$DEMO/tapstate" ]; then
  ok "with TAPSTATE_VERSION unset the CLI still installs, from the script's own pin"
else
  bad "with TAPSTATE_VERSION unset the CLI did not install (rc=$RC): $OUT"
fi
unset PIN_VERSION
RC="$saved_rc"; OUT="$saved_out"; DEMO="$saved_demo"

if [ ! -e "$PREP/.env" ]; then
  ok "preparation needs no administrator credentials"
else
  bad "preparation created an administrator credential file"
fi

# --- the demo workspace is generated, uses in-network addresses, and honours the CEL constraint ------
WORK="$PREP/work"
have work/source/orders_db.tap.yml           "generates the first engine's source resource"
# The second engine's half. Its seed has been fetched and mounted since the compose file grew a
# postgres service, but nothing read it: the demo generated a mysql source, a mongo target and one
# pipeline. A seeded database no resource names is indistinguishable from one that is not there.
have work/source/fulfillment_db.tap.yml      "generates the second engine's source resource"
# One pipeline over both, not one per engine. Two pipelines put each engine's rows in a collection of
# its own, which is two syncs standing next to each other; the object this demo is about only exists
# because a single pipeline reads both.
have work/pipeline/order_pipeline.tap.yml    "generates one pipeline over both engines"
pcount="$(find "$PREP/work/pipeline" -name '*.tap.yml' 2>/dev/null | wc -l | tr -d ' ')"
if [ "$pcount" = 1 ]; then
  ok "generates exactly one pipeline, so the demo has one collection to look at"
else
  bad "generated $pcount pipelines (want 1): $(find "$PREP/work/pipeline" -name '*.tap.yml' 2>/dev/null)"
fi
# The managed store is deliberately NOT here. It is the deployment's, registered by the server at
# startup, and a demo that shipped it as a file to apply would be teaching the opposite -- that the
# store is one more thing an author owns and has to hand back.
if [ ! -e "$WORK/source/views.tap.yml" ]; then
  ok "does not generate the managed store: the deployment provides it"
else
  bad "the managed store is still generated as a workspace file: $(cat "$WORK/source/views.tap.yml")"
fi
# Addresses use compose service names: the connector runs inside the server container, so 127.0.0.1
# would point the server at itself, not at the databases.
if grep -q 'host: mysql' "$WORK/source/orders_db.tap.yml" 2>/dev/null && ! grep -q '127.0.0.1' "$WORK/source/orders_db.tap.yml" 2>/dev/null; then
  ok "source addresses mysql by its compose service name, not loopback"
else
  bad "source is not addressed by service name: $(cat "$WORK/source/orders_db.tap.yml" 2>/dev/null)"
fi
if grep -q 'TAPSTATE_INSTALLATION_DIRECTORY:' "$PREP/docker-compose.yml" \
   && ! grep -q 'TAPSTATE_STORE_MONGO_URI:' "$PREP/docker-compose.yml"; then
  ok "the server reads its storage configuration from the installation directory"
else
  bad "the server is still configured for legacy storage bootstrap"
fi
stale="$(grep -rl 'warehouse' "$WORK" 2>/dev/null || true)"
if [ -z "$stale" ]; then
  ok "no resource in the generated workspace still says warehouse"
else
  bad "warehouse survives the rename in: $stale"
fi
vcount="$(cat "$WORK"/source/*.tap.yml "$WORK"/pipeline/*.tap.yml 2>/dev/null | grep -c '^version: tapstate/v1' || true)"
if [ "$vcount" = 3 ]; then ok "all three generated resources declare version: tapstate/v1"; else bad "version lines = $vcount (want 3)"; fi

# The second source is addressed the same way the first is, and it reads changes rather than only a
# snapshot. Both matter to the live check this demo exists to make possible: a row inserted by hand
# after the stack is up only crosses if the tail is running.
if grep -q 'host: postgres' "$WORK/source/fulfillment_db.tap.yml" 2>/dev/null \
   && ! grep -q '127.0.0.1' "$WORK/source/fulfillment_db.tap.yml" 2>/dev/null; then
  ok "the second source addresses postgres by its compose service name, not loopback"
else
  bad "second source is not addressed by service name: $(cat "$WORK/source/fulfillment_db.tap.yml" 2>/dev/null)"
fi
# Both streams carry changes, not just one. With the two engines assembled into a single object, a
# source left on snapshot contributes its seeded rows and then goes quiet - and the object still looks
# complete, because the other side keeps it moving. Which side went quiet is invisible from outside.
if grep -q 'mode: cdc' "$WORK/source/orders_db.tap.yml" 2>/dev/null \
   && grep -q 'mode: cdc' "$WORK/source/fulfillment_db.tap.yml" 2>/dev/null \
   && grep -q 'read_mode: snapshot_and_cdc' "$WORK/pipeline/order_pipeline.tap.yml" 2>/dev/null; then
  ok "both engines read changes, not only a snapshot"
else
  bad "one of the two halves is snapshot-only, so a hand-inserted row would never cross"
fi
# HARD CONSTRAINT: the decimal `amount` column cannot pass through a CEL expression in this preview, so
# the demo pipeline must never name it -- it only ever passes through untouched.
if ! grep -q 'amount' "$WORK/pipeline/order_pipeline.tap.yml" 2>/dev/null \
   && ! grep -qE '=[^#]*after\.(id|amount)' "$WORK/pipeline/order_pipeline.tap.yml" 2>/dev/null; then
  ok "the decimal amount column never appears in the pipeline (no numeric column in any CEL)"
else
  bad "a numeric column leaked into the pipeline: $(grep -nE 'amount|after\.(id|amount)' "$WORK/pipeline/order_pipeline.tap.yml" 2>/dev/null)"
fi

# --- the shape the demo exists to show: two engines assembled into one object ------------------------
# Each of these is a way the pipeline could still apply, still move rows, and no longer be the demo.
PIPE="$WORK/pipeline/order_pipeline.tap.yml"
if grep -qE '^source: *\[ *orders_db *, *fulfillment_db *\]' "$PIPE" 2>/dev/null; then
  ok "one pipeline reads both engines, named in a single source list"
else
  bad "the pipeline does not read both engines: $(grep -n '^source:' "$PIPE" 2>/dev/null)"
fi
if grep -q 'type: nest' "$PIPE" 2>/dev/null && grep -q 'path: shipments' "$PIPE" 2>/dev/null; then
  ok "the second engine's rows are placed inside the first engine's object, not beside it"
else
  bad "no nest placing shipments under the order: $(cat "$PIPE" 2>/dev/null)"
fi
# arrayKey is what identifies an element already in the array. Without it an updated shipment appends a
# second copy instead of moving the one it belongs to -- which the demo's own CDC walk would show, and
# which no assertion about the pipeline applying could see.
if grep -q 'arrayKey' "$PIPE" 2>/dev/null; then
  ok "array elements are identified, so a changed shipment moves rather than duplicates"
else
  bad "the embed carries no arrayKey: $(grep -n 'embed' -A 2 "$PIPE" 2>/dev/null)"
fi
# No serve block, and a view instead. A serve block would write the result into somebody else's system;
# declaring a view is the instruction to materialize it in the store the deployment already runs. The
# demo's whole "no second client, no URI to configure" claim rests on which of the two is here.
if grep -q '^view:' "$PIPE" 2>/dev/null && ! grep -q '^serve:' "$PIPE" 2>/dev/null; then
  ok "the pipeline declares a view and names no target: materializing is the declaration"
else
  bad "the pipeline still names a target instead of declaring a view: $(cat "$PIPE" 2>/dev/null)"
fi
# The materialized document has to say what identifies it. Missing, the run is refused at actuation --
# well after validate has passed, which is exactly where a generated workspace must not send a reader.
if grep -q 'primary_key:' "$PIPE" 2>/dev/null; then
  ok "the view says what identifies a document, so materializing is not refused later"
else
  bad "the view carries no primary_key: $(cat "$PIPE" 2>/dev/null)"
fi

# --- idempotency: a re-run keeps generated state and does not re-download verified assets ------------
run_prepare Linux x86_64 glibc; RE="$DEMO"
printf '# user-marker\n' >> "$RE/docker-compose.yml"   # a marker a re-download would erase
printf 'user-edit\n' > "$RE/work/marker"               # a user edit to the workspace
run_prepare Linux x86_64 glibc "$RE"                   # re-run over the same dir
if [ "$RC" -eq 0 ] \
   && [ ! -e "$RE/.env" ] \
   && [ -f "$RE/work/marker" ] \
   && grep -q '# user-marker' "$RE/docker-compose.yml"; then
  ok "a re-run keeps the workspace, and does not re-download assets"
else
  bad "re-run not idempotent (rc=$RC, work_marker=$([ -f "$RE/work/marker" ] && echo y || echo n), compose_marker=$(grep -q '# user-marker' "$RE/docker-compose.yml" && echo y || echo n))"
fi

# --- macOS quarantine: the strip fires on Darwin, and only there -------------------------------------
run_prepare Darwin arm64 glibc; DARWIN="$DEMO"
if [ -f "$DARWIN/.xattr-calls" ] && grep -q 'com.apple.quarantine' "$DARWIN/.xattr-calls" && grep -q 'tapstate' "$DARWIN/.xattr-calls"; then
  ok "strips the macOS quarantine attribute from the CLI on Darwin"
else
  bad "quarantine not stripped on Darwin: $(cat "$DARWIN/.xattr-calls" 2>/dev/null)"
fi
run_prepare Linux x86_64 glibc; LINUX="$DEMO"
if [ ! -f "$LINUX/.xattr-calls" ]; then
  ok "does not touch xattr on Linux (the strip is macOS-only)"
else
  bad "xattr called on Linux: $(cat "$LINUX/.xattr-calls" 2>/dev/null)"
fi

fi

# --- run phase (fakes): the live stack is the end-to-end test's to prove; here fakes pin what must not -
# regress -- the password reaches the CLI over stdin (never an argument), the online verbs are driven,
# and teardown is printed. A recording ./tapstate replaces the stub after prepare; a fake docker reports
# the server healthy so the wait ends. curl stays real, so the gate's install.sh fetch still works.
run_phase_fakes() {
  run_prepare Linux x86_64 glibc "${RUN_REUSE:-}"   # prepare a dir (installs the stub CLI); RUN_REUSE re-runs one
  # The installer writes paths using PWD, which collapses repeated separators from mktemp.
  RUN="$(cd "$DEMO" && pwd)" || return
  RUN_PW="quickstart-smoke-password"
  cat > "$RUN/tapstate" <<'CLI'
#!/bin/sh
printf '%s\n' "$*" >> .cli-argv
# The agent-token mint and the saved-token check are one-shot commands with nothing on stdin, so they are
# answered before the session recorder below reads it. The mint records which password it was handed
# through the environment; FAKE_AGENT_TOKEN empty is a server that issued nothing.
case " $* " in
  *" token create "*)
    printf 'pw=%s\n' "${TAPSTATE_PASSWORD:-}" >> .token-env
    [ -n "${FAKE_AGENT_TOKEN:-}" ] \
      && printf '{\n  "tokenId" : "tok-1",\n  "scope" : "WRITE",\n  "token" : "%s"\n}\n' "$FAKE_AGENT_TOKEN"
    exit 0 ;;
  *" ls ") [ "${FAKE_TOKEN_ACCEPTED:-no}" = yes ]; exit $? ;;
  *" -w "*" connectors -o json "*)
    printf '%s\n' 'The CLI refuses -w before a one-shot command' >&2
    exit 2 ;;
  *" connectors -o json "*)
    printf 'connectors -o json\n' >> .cli-stdin
    case "${FAKE_GATEWAY:-}" in
      detached|stalled|stale-peer)
        if [ ! -e .gateway-ready ]; then
          printf '%s\n' 'error: TS0330018' >&2
          exit 1
        fi ;;
    esac
    if [ "${FAKE_CATALOG_UNAVAILABLE:-no}" = yes ] ||
       { [ "${FAKE_BUSINESS_READINESS:-}" = delayed ] && [ ! -e .business-ready ]; }; then
      printf '%s\n' 'error: control.storage-unavailable' >&2
      exit 1
    fi
    printf '%s\n' '{"connectors":[{"id":"mongodb","origin":"registered"},{"id":"mysql","origin":"registered"},{"id":"postgres","origin":"registered"}]}'
    exit 0 ;;
esac
printf '%s\n' "${TAPSTATE_PASSWORD:-}" >> .login-env
cat >> .cli-stdin
# A REPL keeps reading after a refusal but retains its status when the session ends.
# Keep output and status independent so cases can exercise both non-zero exits and
# diagnostics from a CLI that still exits zero.
[ -n "${FAKE_CLI_OUT:-}" ] && printf '%s\n' "$FAKE_CLI_OUT"
exit "${FAKE_CLI_STATUS:-0}"
CLI
  chmod +x "$RUN/tapstate"
  local shim; shim="$(mktemp -d)"
  # the $1 is the fake uname's own argument -- it must stay literal.
  # shellcheck disable=SC2016
  printf '#!/bin/sh\ncase "$1" in -s) echo Linux ;; -m) echo x86_64 ;; *) echo unknown ;; esac\n' > "$shim/uname"
  # A java whose major version the case chooses, so which way the agent configuration goes does not
  # depend on whatever runtime the machine running this suite happens to have.
  mkdir -p "$shim/jdk/bin"
  cat > "$shim/java" <<JAVA
#!/bin/sh
printf '    java.home = $shim/jdk\n    java.specification.version = ${FAKE_JAVA_MAJOR:-17}\n' >&2
JAVA
  cp "$shim/java" "$shim/jdk/bin/java"; chmod +x "$shim/jdk/bin/java"
  cat > "$shim/docker" <<'DOCK'
#!/bin/sh
case "$*" in
  'compose stop browser-gateway server')
    printf '%s\n' stop-legacy >> .init-calls
    exit 0 ;;
  'compose up -d --no-deps browser-gateway')
    printf '%s\n' up-gateway >> .init-calls
    exit 0 ;;
  'compose run --rm --no-deps '*)
    printf '%s\n' run-server >> .init-calls
    exit 0 ;;
  'compose ps -q browser-gateway')
    [ -z "${FAKE_GATEWAY:-}" ] || echo gateway-id
    exit 0 ;;
  'compose config --format json'|'compose --env-file '*' config --format json')
    [ "${FAKE_COMPOSE_CONFIG:-ok}" = ok ] || { echo 'yaml: line 1: did not find expected key' >&2; exit 1; }
    env_file=.env
    [ "$2" != --env-file ] || env_file="$3"
    # Compose refuses a lone quote that closes nothing, as the closing line of a value left behind reads;
    # after an opening quote with no close on its line, the same quote ends that value instead.
    awk "/^[A-Z_]+=['\"]\$/ { open = 1; next } /^['\"]\$/ { if (!open) bad = 1; open = 0 } END { exit bad }" \
      "$env_file" 2>/dev/null || { echo "failed to read $env_file: unexpected character" >&2; exit 1; }
    # Compose's own reading of the key, reduced to the forms these cases write: an opening quote with no
    # close on its line is a value that runs on, and here holds nothing but the line break.
    key="$(sed -n 's/^[[:space:]]*TAPSTATE_QUICKSTART_JWT_SECRET[[:space:]]*=//p' "$env_file" 2>/dev/null | tail -n 1 \
      | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' -e 's/^"\(.*\)"$/\1/' -e "s/^'$//")"
    if [ -n "${TAPSTATE_QUICKSTART_JWT_SECRET+set}" ]; then key="$TAPSTATE_QUICKSTART_JWT_SECRET"; fi
    if grep -q 'TAPSTATE_CONTROL_AUTH_JWTSECRET:' docker-compose.yml; then
      jq -n --arg key "$key" '{services: {server: {environment: {TAPSTATE_CONTROL_AUTH_JWTSECRET: $key}}}}'
    else
      echo '{"services": {"server": {"environment": {}}}}'
    fi
    exit 0 ;;
  'compose ps -q server')
    if [ -e .server-recreated ]; then
      echo server-id-recreated
    else
      echo server-id
    fi
    exit 0 ;;
  'inspect server-id')
    if [ "${FAKE_LEGACY_RUNNING_SERVER:-no}" = yes ]; then
      printf '%s\n' '[{"State":{"Running":true},"NetworkSettings":{"Ports":{"18080/tcp":[{"HostIp":"127.0.0.1","HostPort":"8080"}]}},"HostConfig":{"PortBindings":{"18080/tcp":[{"HostIp":"127.0.0.1","HostPort":"8080"}]}}}]'
    else
      printf '%s\n' '[{"State":{"Running":true},"NetworkSettings":{"Ports":{}},"HostConfig":{"PortBindings":{}}}]'
    fi
    exit 0 ;;
  'inspect --format {{.HostConfig.NetworkMode}} server-id')
    if [ "${FAKE_GATEWAY_TOPOLOGY:-gateway-owns}" = server-owns ] || [ "${FAKE_GATEWAY:-}" = independent ]; then
      echo demo_default
    elif [ "${FAKE_GATEWAY:-}" = stale-peer ]; then
      echo container:old-gateway-id
    else
      echo container:gateway-id
    fi
    exit 0 ;;
  'inspect --format {{.HostConfig.NetworkMode}} gateway-id')
    if [ "${FAKE_GATEWAY_TOPOLOGY:-gateway-owns}" = server-owns ] && [ "${FAKE_GATEWAY:-}" != independent ]; then
      if [ "${FAKE_GATEWAY:-}" = stale-peer ]; then
        echo container:old-server-id
      else
        echo container:server-id
      fi
    else
      echo demo_default
    fi
    exit 0 ;;
  'exec server-id readlink /proc/1/ns/net') echo 'net:[100]'; exit 0 ;;
  'exec gateway-id readlink /proc/1/ns/net')
    case "${FAKE_GATEWAY:-}" in
      detached|stalled|independent) echo 'net:[200]' ;;
      *) echo 'net:[100]' ;;
    esac
    exit 0 ;;
  'compose restart --no-deps server')
    printf '%s\n' restart-server >> .gateway-calls
    [ "${FAKE_BUSINESS_READINESS:-}" != delayed ] || [ -e .business-ready ]
    exit $? ;;
  'compose restart --no-deps browser-gateway')
    printf '%s\n' restart >> .gateway-calls
    [ "${FAKE_BUSINESS_READINESS:-}" != delayed ] || [ -e .business-ready ]
    exit $? ;;
  'compose up -d --no-deps --force-recreate server')
    printf '%s\n' recreate-server >> .gateway-calls
    touch .server-recreated
    [ "${FAKE_BUSINESS_READINESS:-}" != delayed ] || [ -e .business-ready ]
    exit $? ;;
  'compose up -d --no-deps --force-recreate browser-gateway')
    printf '%s\n' recreate-gateway >> .gateway-calls
    [ "${FAKE_BUSINESS_READINESS:-}" != delayed ] || [ -e .business-ready ]
    exit $? ;;
  *"http://127.0.0.1:18080/healthz"*)
    printf '%s\n' health >> .gateway-calls
    if [ "${FAKE_GATEWAY:-}" = stale-peer ]; then
      if [ "${FAKE_GATEWAY_TOPOLOGY:-gateway-owns}" = server-owns ]; then
        expected_calls="$(printf 'recreate-gateway\nhealth\nhealth')"
        if [ "$(cat .gateway-calls)" = "$expected_calls" ]; then
          touch .gateway-ready
          exit 0
        fi
      else
        expected_calls="$(printf 'recreate-server\nhealth\nhealth')"
        if [ "$2" = server-id-recreated ] && [ "$(cat .gateway-calls)" = "$expected_calls" ]; then
          touch .gateway-ready
          exit 0
        fi
      fi
      exit 1
    fi
    expected_calls="$(printf 'restart-server\nhealth\nhealth')"
    if [ "${FAKE_GATEWAY_TOPOLOGY:-gateway-owns}" = server-owns ]; then
      expected_calls="$(printf 'restart\nhealth\nhealth')"
    fi
    if [ "${FAKE_GATEWAY:-}" = detached ] && [ "$(cat .gateway-calls)" = "$expected_calls" ]; then
      touch .gateway-ready
      exit 0
    fi
    exit 1 ;;
  *"/auth/storage-entry"*)
    entry="${FAKE_INITIAL_ENTRY:-SETUP_REQUIRED}"
    [ ! -f .storage-committed ] || entry=FIRST_ADMIN_REQUIRED
    [ ! -f .first-admin-created ] || entry=LOGIN
    business_ready=false
    if [ "$entry" = LOGIN ]; then
      business_ready=true
      case "${FAKE_BUSINESS_READINESS:-}" in
        delayed)
          if [ -e .business-probed ]; then
            touch .business-ready
          else
            touch .business-probed
            business_ready=false
          fi ;;
        stalled) business_ready=false ;;
      esac
    fi
    printf '{"entry":"%s","businessReady":%s}\n' "$entry" "$business_ready"
    exit 0 ;;
  *'stage.json'*)
    printf '%s\n' '{"managementUrl":"http://127.0.0.1:31917"}'
    exit 0 ;;
  *"/api/storage/status"*)
    cat >/dev/null
    printf '%s\n200' '{"setupPhase":"LOCAL_SETUP","operationId":"test-operation","setupGeneration":1}'
    exit 0 ;;
  *"/api/storage/test"*)
    cat > .storage-test
    case "${FAKE_CACHE_PROFILE:-PASSED}" in
      OLD)
        if jq -e '.acceptCacheProfile == true' .storage-test >/dev/null; then
          touch .storage-profile-requested
          printf '%s\n400' '{"code":"TS0210001"}'
        else
          printf '%s\n200' '{"testStamp":"storage-test-proof"}'
        fi ;;
      SLOW)
        printf '%s\n200' '{"testStamp":"storage-test-proof","cacheProfile":{"status":"SLOW","ping":{"p50Ms":1,"samples":5,"target":5},"write":{"elapsedMs":55}}}' ;;
      *)
        printf '%s\n200' '{"testStamp":"storage-test-proof","cacheProfile":{"status":"PASSED"}}' ;;
    esac
    exit 0 ;;
  *"/api/storage/setup/commit"*)
    cat > .storage-commit
    touch .storage-committed
    printf '%s\n200' '{"setupPhase":"STORAGE_BOUND"}'
    exit 0 ;;
  *"/installation/first-admin"*)
    cat > .first-admin-request
    if [ "${FAKE_ADMIN_FAILURE:-no}" = yes ]; then
        printf '%s\n403' '{"code":"TS0210017"}'
    else
        touch .first-admin-created
        printf '%s\n200' '{"phase":"COMPLETE"}'
    fi
    exit 0 ;;
  *"{{.Name}}"*) echo "${FAKE_SERVER_NAME:-tapstate-demo-server-1}"; exit 0 ;;
esac
# The count is answered per collection rather than once for all of them. That is what lets a case drive
# "the first engine arrived and the second did not" - the shape a demo wired to only one of its two
# sources actually produces, and the one a check on a single total cannot tell apart from success.
for a in "$@"; do
  [ "$a" = ps ] && { echo '{"Health":"healthy"}'; exit 0; }
  [ "$a" = exec ] && {
    case "$*" in
      *shipments*) echo "${FAKE_SHIPMENT_ROWS:-6}" ;;
      *)           echo "${FAKE_TARGET_ROWS:-5}" ;;
    esac
    exit 0
  }
done
exit 0
DOCK
  chmod +x "$shim/uname" "$shim/docker" "$shim/java"
  local launcher=(sh)
  if [ "${FAKE_CACHE_PROFILE:-}" = SLOW ]; then
    launcher=(python3 -c 'import subprocess, sys; sys.exit(subprocess.run(sys.argv[1:], start_new_session=True).returncode)' sh)
  fi
  RUN_OUT="$(cd "${RUN_CWD:-$RUN}" && PATH="$shim:$PATH" \
    TAPSTATE_VERSION="$VERSION" TAPSTATE_BASE_URL="file://$CLI_STUB" \
    TAPSTATE_QUICKSTART_BASE_URL="file://$QS_STUB" \
    FAKE_TARGET_ROWS="${1:-5}" FAKE_SHIPMENT_ROWS="${2:-6}" \
    TAPSTATE_ADMIN_USER=smoke-owner TAPSTATE_ADMIN_PASSWORD="$RUN_PW" \
    FAKE_INITIAL_ENTRY="${FAKE_INITIAL_ENTRY:-}" FAKE_ADMIN_FAILURE="${FAKE_ADMIN_FAILURE:-}" \
    FAKE_CACHE_PROFILE="${FAKE_CACHE_PROFILE:-}" \
    FAKE_CLI_OUT="${FAKE_CLI_OUT:-}" \
    FAKE_CLI_STATUS="${FAKE_CLI_STATUS:-0}" \
    FAKE_BUSINESS_READINESS="${FAKE_BUSINESS_READINESS:-}" FAKE_CATALOG_UNAVAILABLE="${FAKE_CATALOG_UNAVAILABLE:-no}" \
    FAKE_GATEWAY="${FAKE_GATEWAY:-}" FAKE_GATEWAY_TOPOLOGY="${FAKE_GATEWAY_TOPOLOGY:-}" \
    FAKE_LEGACY_RUNNING_SERVER="${FAKE_LEGACY_RUNNING_SERVER:-no}" \
    FAKE_AGENT_TOKEN="${FAKE_AGENT_TOKEN-tsk_fake_agent_token}" FAKE_TOKEN_ACCEPTED="${FAKE_TOKEN_ACCEPTED:-no}" \
    FAKE_JAVA_MAJOR="${FAKE_JAVA_MAJOR:-17}" JAVA_HOME='' \
    TAPSTATE_QUICKSTART_POLL_SECONDS=0 \
    "${launcher[@]}" "$RUN/quickstart.sh" 2>&1)"; RUN_RC=$?
  rm -rf "$shim"
}

running_rerun_case() {
  # START on RUNNING is the session's only refusal, and the real REPL exits 1. Both renderings of
  # that refusal are covered: the stable code the CLI prints now, written the way 0.9.0 prints it
  # (code, message, solution), and the legacy identity it printed before the code migration. Faking
  # only the legacy one is how this case stayed green while every real re-run failed.
  for code in TS0280001 lifecycle.illegal-transition; do
    FAKE_CLI_STATUS=1 FAKE_CLI_OUT="error: $code
  Cannot start a pipeline in state RUNNING.
  Only certain actions are valid from each state; check the pipeline's current state first." run_phase_fakes
    unset FAKE_CLI_OUT FAKE_CLI_STATUS
    if [ "$RUN_RC" -eq 0 ] && printf '%s' "$RUN_OUT" | grep -Fq 'quickstart: pipeline started. The stack is running.'; then
      ok "an already-running pipeline permits a quickstart re-run ($code)"
    else
      bad "an already-running pipeline rejected the re-run ($code, rc=$RUN_RC): $RUN_OUT"
    fi
  done
}

business_readiness_cases() {
  FAKE_INITIAL_ENTRY=LOGIN FAKE_BUSINESS_READINESS=delayed run_phase_fakes
  if [ "$RUN_RC" -eq 0 ] && [ -f "$RUN/.business-ready" ] \
     && [ "$(grep -c '^connectors -o json$' "$RUN/.cli-stdin")" -eq 1 ] \
     && grep -Fq 'apply source/orders_db.tap.yml' "$RUN/.cli-stdin" \
     && printf '%s' "$RUN_OUT" | grep -Fq 'waiting for the business services to start'; then
    ok "waits for the business signal before making one catalog query"
  else
    bad "the configured stack ran before business readiness (rc=$RUN_RC): $RUN_OUT"
  fi

  FAKE_INITIAL_ENTRY=LOGIN FAKE_BUSINESS_READINESS=stalled run_phase_fakes
  if [ "$RUN_RC" -ne 0 ] && [ ! -e "$RUN/.cli-stdin" ] \
     && printf '%s' "$RUN_OUT" | grep -Fq 'the business services did not finish starting' \
     && printf '%s' "$RUN_OUT" | grep -Fq 'docker compose logs --tail=80 server' \
     && printf '%s' "$RUN_OUT" | grep -Fq 'rerun Quickstart from this directory'; then
    ok "names the stalled business startup and gives log and recovery commands"
  else
    bad "stalled startup ran commands or omitted recovery guidance (rc=$RUN_RC): $RUN_OUT"
  fi

  FAKE_INITIAL_ENTRY=LOGIN FAKE_CATALOG_UNAVAILABLE=yes run_phase_fakes
  if [ "$RUN_RC" -ne 0 ] && [ "$(grep -c '^connectors -o json$' "$RUN/.cli-stdin")" -eq 1 ] \
     && printf '%s' "$RUN_OUT" | grep -Fq 'control.storage-unavailable' \
     && ! grep -Fq 'apply source/orders_db.tap.yml' "$RUN/.cli-stdin"; then
    ok "reports a catalog refusal after readiness without retrying or applying"
  else
    bad "catalog refusal was retried, hidden, or ignored (rc=$RUN_RC): $RUN_OUT"
  fi
}

browser_gateway_cases() {
  # Current topology: browser-gateway owns the shared network namespace and server joins it.
  FAKE_INITIAL_ENTRY=LOGIN FAKE_BUSINESS_READINESS=delayed FAKE_GATEWAY=detached run_phase_fakes
  if [ "$RUN_RC" -eq 0 ] && [ -f "$RUN/.gateway-calls" ] \
     && [ "$(cat "$RUN/.gateway-calls")" = "$(printf 'restart-server\nhealth\nhealth')" ] \
     && [ "$(grep -c '^connectors -o json$' "$RUN/.cli-stdin")" -eq 1 ]; then
    ok "restarts the detached server once when browser-gateway owns the shared namespace"
  else
    bad "the detached server did not recover under gateway-owned namespace (rc=$RUN_RC): $RUN_OUT"
  fi

  for gateway in '' healthy independent; do
    FAKE_INITIAL_ENTRY=LOGIN FAKE_GATEWAY="$gateway" run_phase_fakes
    if [ "$RUN_RC" -eq 0 ] && [ ! -e "$RUN/.gateway-calls" ]; then
      ok "skips gateway recovery on a re-run in the ${gateway:-missing} gateway case"
    else
      bad "unexpected recovery for the ${gateway:-missing} gateway configuration (rc=$RUN_RC): $RUN_OUT"
    fi
  done

  FAKE_INITIAL_ENTRY=LOGIN FAKE_GATEWAY=stalled run_phase_fakes
  if [ "$RUN_RC" -ne 0 ] && [ -f "$RUN/.gateway-calls" ] \
     && [ "$(cat "$RUN/.gateway-calls")" = "$(printf 'restart-server\nhealth\nhealth\nhealth\nhealth\nhealth')" ] \
     && [ "$(grep -c '^connectors -o json$' "$RUN/.cli-stdin")" -eq 1 ] \
     && printf '%s\n' "$RUN_OUT" | grep -Fxq 'error: TS0330018'; then
    ok "bounds the gateway health wait and lets the CLI report a remaining connection failure"
  else
    bad "the gateway health wait did not preserve the CLI failure (rc=$RUN_RC): $RUN_OUT"
  fi

  FAKE_INITIAL_ENTRY=LOGIN FAKE_BUSINESS_READINESS=delayed FAKE_GATEWAY=stale-peer run_phase_fakes
  if [ "$RUN_RC" -eq 0 ] && [ -f "$RUN/.gateway-calls" ] \
     && [ "$(cat "$RUN/.gateway-calls")" = "$(printf 'recreate-server\nhealth\nhealth')" ] \
     && [ "$(grep -c '^connectors -o json$' "$RUN/.cli-stdin")" -eq 1 ]; then
    ok "recreates server when it still references a stale browser-gateway container ID"
  else
    bad "the stale browser-gateway peer ID did not recreate server (rc=$RUN_RC): $RUN_OUT"
  fi

  # Legacy topology compatibility: existing demo directories where browser-gateway joins service:server.
  FAKE_GATEWAY_TOPOLOGY=server-owns FAKE_INITIAL_ENTRY=LOGIN FAKE_BUSINESS_READINESS=delayed FAKE_GATEWAY=detached run_phase_fakes
  if [ "$RUN_RC" -eq 0 ] && [ -f "$RUN/.gateway-calls" ] \
     && [ "$(cat "$RUN/.gateway-calls")" = "$(printf 'restart\nhealth\nhealth')" ] \
     && [ "$(grep -c '^connectors -o json$' "$RUN/.cli-stdin")" -eq 1 ]; then
    ok "still restarts the detached browser gateway once for legacy server-owned directories"
  else
    bad "the legacy detached browser gateway did not recover (rc=$RUN_RC): $RUN_OUT"
  fi

  FAKE_GATEWAY_TOPOLOGY=server-owns FAKE_INITIAL_ENTRY=LOGIN FAKE_BUSINESS_READINESS=delayed FAKE_GATEWAY=stale-peer run_phase_fakes
  if [ "$RUN_RC" -eq 0 ] && [ -f "$RUN/.gateway-calls" ] \
     && [ "$(cat "$RUN/.gateway-calls")" = "$(printf 'recreate-gateway\nhealth\nhealth')" ] \
     && [ "$(grep -c '^connectors -o json$' "$RUN/.cli-stdin")" -eq 1 ]; then
    ok "recreates browser-gateway when it still references a stale legacy server container ID"
  else
    bad "the stale legacy server peer ID did not recreate browser-gateway (rc=$RUN_RC): $RUN_OUT"
  fi

  FAKE_GATEWAY_TOPOLOGY=server-owns FAKE_INITIAL_ENTRY=LOGIN FAKE_GATEWAY=stalled run_phase_fakes
  if [ "$RUN_RC" -ne 0 ] && [ -f "$RUN/.gateway-calls" ] \
     && [ "$(cat "$RUN/.gateway-calls")" = "$(printf 'restart\nhealth\nhealth\nhealth\nhealth\nhealth')" ] \
     && [ "$(grep -c '^connectors -o json$' "$RUN/.cli-stdin")" -eq 1 ] \
     && printf '%s\n' "$RUN_OUT" | grep -Fxq 'error: TS0330018'; then
    ok "still bounds the legacy gateway health wait and preserves the CLI failure"
  else
    bad "the legacy gateway health wait did not preserve the CLI failure (rc=$RUN_RC): $RUN_OUT"
  fi

  # Initialization ordering: start browser-gateway before `compose run --no-deps server` only when
  # server joins service:browser-gateway, preserving legacy compose directories.
  FAKE_INITIAL_ENTRY=LOGIN run_phase_fakes
  if [ "$RUN_RC" -eq 0 ] && [ -f "$RUN/.init-calls" ] \
     && [ "$(cat "$RUN/.init-calls")" = "$(printf 'up-gateway\nrun-server')" ]; then
    ok "starts browser-gateway before initializing installation when server joins its namespace"
  else
    bad "did not start browser-gateway before compose run server (rc=$RUN_RC, calls=$(cat "$RUN/.init-calls" 2>/dev/null)): $RUN_OUT"
  fi

  FAKE_LEGACY_RUNNING_SERVER=yes FAKE_INITIAL_ENTRY=LOGIN run_phase_fakes
  if [ "$RUN_RC" -eq 0 ] && [ -f "$RUN/.init-calls" ] \
     && [ "$(cat "$RUN/.init-calls")" = "$(printf 'stop-legacy\nup-gateway\nrun-server')" ]; then
    ok "stops running legacy server containers before pre-starting browser-gateway during migration"
  else
    bad "did not stop running legacy server before starting browser-gateway (rc=$RUN_RC, calls=$(cat "$RUN/.init-calls" 2>/dev/null)): $RUN_OUT"
  fi

  run_prepare Linux x86_64 glibc
  local legacy_demo="$DEMO"
  cat > "$legacy_demo/docker-compose.yml" <<'YAML'
services:
  server:
    image: ghcr.io/tapstate/tapstate:0.10.0
    environment:
      TAPSTATE_INSTALLATION_DIRECTORY: /var/lib/tapstate/installation
    ports:
      - "127.0.0.1:8080:18080"
  browser-gateway:
    image: nginx:1.27.5-alpine
    network_mode: "service:server"
YAML
  RUN_REUSE="$legacy_demo" FAKE_GATEWAY_TOPOLOGY=server-owns FAKE_INITIAL_ENTRY=LOGIN run_phase_fakes
  if [ "$RUN_RC" -eq 0 ] && [ -f "$RUN/.init-calls" ] \
     && [ "$(cat "$RUN/.init-calls")" = "run-server" ]; then
    ok "skips pre-starting browser-gateway for a legacy server-owned compose file"
  else
    bad "pre-started browser-gateway on a legacy compose file (rc=$RUN_RC, calls=$(cat "$RUN/.init-calls" 2>/dev/null)): $RUN_OUT"
  fi
}

if [ "${1:-}" = --business-readiness ]; then
  business_readiness_cases
  [ "$FAIL" -eq 0 ]
  exit $?
fi

if [ "${1:-}" = --browser-gateway ]; then
  browser_gateway_cases
  [ "$FAIL" -eq 0 ]
  exit $?
fi

# Run only this regression, sharing the suite's local assets and run-phase fakes.
if [ "${1:-}" = --running-rerun ]; then
  running_rerun_case
  [ "$FAIL" -eq 0 ]
  exit $?
fi

run_phase_fakes
if [ "$RUN_RC" -eq 0 ] && grep -Fq -- '-u smoke-owner' "$RUN/.cli-argv" \
   && ! grep -Fq "$RUN_PW" "$RUN/.cli-argv" && grep -Fqx "$RUN_PW" "$RUN/.login-env" \
   && ! grep -Fq "$RUN_PW" "$RUN/.cli-stdin" && ! grep -Fqs "$RUN_PW" "$RUN/.env"; then
  ok "the supplied administrator credentials reach the CLI without saving or printing the password"
else
  bad "the CLI did not receive the administrator credentials as expected"
fi
# .env holds the session signing key and nothing else: one line, 64 hex characters, owner-only.
if [ "$(grep -c '' "$RUN/.env" 2>/dev/null)" = 1 ] && grep -Eqx 'TAPSTATE_QUICKSTART_JWT_SECRET=[0-9a-f]{64}' "$RUN/.env" \
   && [ -n "$(find "$RUN/.env" -perm 600)" ]; then
  ok "the session signing key is generated once into an owner-only .env"
else
  bad "the session signing key was not written as one owner-only line in .env"
fi

redacted_stdin() { cat "$RUN/.cli-stdin"; }

if grep -q '^connectors -o json$' "$RUN/.cli-stdin" 2>/dev/null \
   && grep -q 'discover-schema fulfillment_db' "$RUN/.cli-stdin" 2>/dev/null \
   && grep -q 'apply source/fulfillment_db.tap.yml' "$RUN/.cli-stdin" 2>/dev/null; then
  ok "drives the second engine's connector, source and discovery too"
else
  bad "the second engine is not driven: $(redacted_stdin)"
fi
if ! grep -q '^register ' "$RUN/.cli-stdin" && grep -q '^apply' "$RUN/.cli-stdin" 2>/dev/null && grep -q 'start order_pipeline' "$RUN/.cli-stdin" 2>/dev/null; then
  ok "applies and starts using the preinstalled connectors"
else
  bad "online verbs not driven: $(redacted_stdin)"
fi
# Exactly one start. Two would mean the workspace grew a second pipeline again, which is the shape this
# demo moved away from -- and a stream that starts one pipeline and silently leaves another stopped
# looks identical from here to one that has only ever had one.
starts="$(grep -c '^start ' "$RUN/.cli-stdin" 2>/dev/null || true)"
if [ "$starts" = 1 ]; then
  ok "starts one pipeline, because there is one"
else
  bad "started $starts pipelines (want 1): $(grep '^start ' "$RUN/.cli-stdin" 2>/dev/null)"
fi
# The order, not just the presence. Each pipeline maps a row field, which the server refuses to apply
# until the source it reads has a discovered schema -- while the discovery needs the source applied.
# So the stream must apply the source alone, discover it, and only then apply the workspace. Presence
# checks matched the old broken stream just as happily; only the line order pins the fix.
#
# Both engines are held to it, separately. The second engine's pipeline maps a row field exactly like
# the first's, so it is under the same rule -- and checking only the first would pass a stream that
# discovers fulfillment_db after the workspace apply, which is the same defect wearing the other engine.
check_apply_order() {   # $1 = source id
  _src="$(grep -n "^apply source/$1.tap.yml\$" "$RUN/.cli-stdin" 2>/dev/null | head -1 | cut -d: -f1)"
  _disc="$(grep -n "^discover-schema $1\$" "$RUN/.cli-stdin" 2>/dev/null | head -1 | cut -d: -f1)"
  _full="$(grep -n '^apply$' "$RUN/.cli-stdin" 2>/dev/null | head -1 | cut -d: -f1)"
  if [ -n "$_src" ] && [ -n "$_disc" ] && [ -n "$_full" ] \
      && [ "$_src" -lt "$_disc" ] && [ "$_disc" -lt "$_full" ]; then
    ok "applies $1 alone, discovers it, then applies the workspace -- in that order"
  else
    bad "apply/discover ordering for $1 (source-apply=$_src discover=$_disc full-apply=$_full): $(redacted_stdin)"
  fi
}
check_apply_order orders_db
check_apply_order fulfillment_db
if printf '%s' "$RUN_OUT" | grep -q 'down -v' && printf '%s' "$RUN_OUT" | grep -qi 'images remain'; then
  ok "prints teardown on completion (down -v, images noted)"
else
  bad "no teardown printed: $RUN_OUT"
fi
# Run in place -- a saved script executed where it sits -- the directory is the user's and holds their
# files. Offering `rm -rf` on it is a command that destroys unrelated work, printed to someone who has
# just been told everything above was safe to copy. This run is exactly that shape.
if ! printf '%s' "$RUN_OUT" | grep -q 'rm -rf'; then
  ok "a directory the quickstart did not create is never offered for removal"
else
  bad "offered to rm -rf a directory it does not own: $(printf '%s' "$RUN_OUT" | grep 'rm -rf')"
fi
if printf '%s' "$RUN_OUT" | grep -q 'this directory is yours'; then
  ok "and says so, rather than leaving the teardown looking incomplete"
else
  bad "silently omitted the removal line instead of saying why: $RUN_OUT"
fi

# The other half, or the pair proves nothing: a script that never offers removal would pass both
# assertions above. Run from an empty directory, the quickstart makes tapstate-demo, owns it, and there
# the whole-directory removal is the correct advice.
saved_out="$RUN_OUT"; saved_rc="$RUN_RC"
OWNED="$(mktemp -d)"
RUN_CWD="$OWNED" run_phase_fakes
if printf '%s' "$RUN_OUT" | grep -q 'rm -rf tapstate-demo'; then
  ok "a directory the quickstart created is offered for removal by name"
else
  bad "own directory not offered for removal: $RUN_OUT"
fi
if [ -d "$OWNED/tapstate-demo" ]; then
  ok "and that directory is the one it made, not the caller's"
else
  bad "the run did not make its own directory under $OWNED"
fi
rm -rf "$OWNED"
RUN_OUT="$saved_out"; RUN_RC="$saved_rc"
# Telling someone to publish the port is the half of the advice that does not work on its own: the
# set registers its member under a container-internal name, so a driver that discovers the topology
# dials the host's own loopback and is refused. The note has to carry directConnection with it.
if printf '%s' "$RUN_OUT" | grep -q 'ports: \["127.0.0.1:27017:27017"\]' \
   && printf '%s' "$RUN_OUT" | grep -q 'directConnection=true' \
   && printf '%s' "$RUN_OUT" | grep -qi 'replicaSet=rs0'; then
  ok "says how to reach the store from the host, and why directConnection is required"
else
  bad "host access to the store is undocumented or incomplete: $RUN_OUT"
fi
# Stopping and destroying are different intentions and the demo has to offer both. Until it did, the
# only documented way out deleted the data, so a user who just wanted their laptop back had to guess
# -- and guessing wrong on this one is unrecoverable.
if printf '%s' "$RUN_OUT" | grep -q 'docker compose stop' \
   && printf '%s' "$RUN_OUT" | grep -qi 'keep its data'; then
  ok "offers a non-destructive stop, and says the data survives it"
else
  bad "no non-destructive stop offered: $RUN_OUT"
fi
# The warning has to sit on the destructive line itself. Asserting that the word appears somewhere in
# the output is satisfied by the CDC walkthrough's DELETE statement, several screens further up.
if printf '%s' "$RUN_OUT" | grep 'down -v' | grep -qi 'delet'; then
  ok "the destructive teardown says on its own line that it deletes data"
else
  bad "the down -v line does not say what it destroys: $(printf '%s' "$RUN_OUT" | grep 'down -v')"
fi
# The snapshot payoff is a real row count, printed with no user action, and it names both engines (the
# fake docker returns 5 orders and 6 shipments). Naming them is the point: one number for the pair
# would leave the reader unable to tell which engine produced it, and the demo's whole claim is that
# two of them did.
if printf '%s' "$RUN_OUT" | grep -q '5 orders from MySQL' \
   && printf '%s' "$RUN_OUT" | grep -q '6 of them, in one object per order'; then
  ok "prints what was assembled automatically (no user action), naming both engines"
else
  bad "assembly counts not printed: $RUN_OUT"
fi
# The CDC section walks all three operations -- consistent with a pipeline that no longer drops deletes.
# They are spread across the two engines on purpose now: the parent moves in MySQL, the array elements
# arrive and leave from PostgreSQL, and that spread is the demonstration. A walk that stayed on one
# engine would show three operations and none of the thing this demo is about.
if printf '%s' "$RUN_OUT" | grep -q 'INSERT INTO orders' \
   && printf '%s' "$RUN_OUT" | grep -q 'UPDATE orders' \
   && printf '%s' "$RUN_OUT" | grep -q 'DELETE FROM shipments'; then
  ok "the CDC section demonstrates insert, update and delete"
else
  bad "CDC section does not walk insert/update/delete: $RUN_OUT"
fi
# And it shows a change made in the second engine reaching the object the first engine roots. This is
# the whole reason the second engine is wired in, and the read it is verified by has to be the array
# inside that object -- a walk that inserted into PostgreSQL and then read a collection of its own
# would demonstrate two syncs, which is what this demo stopped being.
if printf '%s' "$RUN_OUT" | grep -q 'INSERT INTO shipments' \
   && printf '%s' "$RUN_OUT" | grep -q 'order_state.findOne({id:1})?.shipments?.length'; then
  ok "a change in the second engine is shown reaching the first engine's object"
else
  bad "no second-engine change demonstrated inside the assembled object: $RUN_OUT"
fi
# Every wait printed for the user to paste is bounded. An unbounded `until` returns in a second when
# the change arrives and hangs forever, in silence, when it does not -- and a recording of this demo
# structurally cannot show that, because on the recording machine it always returns. Counted rather
# than spot-checked: one unbounded loop among four is the whole defect.
unbounded="$(printf '%s' "$RUN_OUT" | grep -c 'until docker compose exec.*; do sleep 1; done' || true)"
loops="$(printf '%s' "$RUN_OUT" | grep -c '^  i=0; until docker compose exec' || true)"
if [ "$unbounded" = 0 ] && [ "$loops" -ge 1 ]; then
  ok "every wait a reader is told to paste is bounded ($loops of them), none can hang"
else
  bad "$unbounded unbounded wait(s) printed, $loops bounded: $(printf '%s' "$RUN_OUT" | grep 'until docker compose')"
fi
# A bound that gives up silently is the same trap wearing a timer. Each one has to say what it saw, so
# a reader can tell "nothing is arriving" from "this machine is slow", and where to look next.
if printf '%s' "$RUN_OUT" | grep -q 'docker compose logs --tail 50 server'; then
  ok "a wait that runs out says what it observed and where to look"
else
  bad "a wait can run out with nothing actionable printed: $RUN_OUT"
fi
# ...and it has to answer non-zero, or the same lines pasted into a script pass having waited out a
# change that never came. `false` rather than `exit`: the reader may be standing in that shell, and
# `exit` would close it. Counted against the loops so a bound left without one is not summed away.
# The $i here is the reader's shell variable in the printed text, not this script's -- single quotes.
# shellcheck disable=SC2016
gaveup="$(printf '%s' "$RUN_OUT" | grep -c 'done; \[ "$i" -lt 60 \] || false' || true)"
if [ "$gaveup" = "$loops" ] && [ "$loops" -ge 1 ]; then
  ok "every bounded wait answers non-zero when it gives up ($gaveup of $loops)"
else
  bad "$gaveup of $loops bounded waits answer non-zero when they give up"
fi
# The demo names the collection a reader should find, beside the command that lists it. The whole
# "no second client, no URI to configure" claim is about what they find when they look, so the name
# has to be in front of them rather than left to be recognised in a listing.
#
# Asserted on the name, not on the sentence around it. The sentence this once pinned said "one
# collection", which a real machine contradicts: a bare listing shows the two source tables as well,
# because it lists what every declared source holds. One collection in the *store* is the claim; the
# earlier wording made it sound like one line of output, and this assertion held that wording in
# place until somebody ran it by hand.
if printf '%s' "$RUN_OUT" | grep -q 'show collections' \
   && printf '%s' "$RUN_OUT" | grep -q 'views.order_state'; then
  ok "the demo points at exactly one collection, named"
else
  bad "the demo does not name the single collection a reader should find: $RUN_OUT"
fi

# The three-layer storage setup must finish before first-admin and login.
run_phase_fakes
if [ "$RUN_RC" -eq 0 ] && jq -e '.layer == "CACHE" and .acceptCacheProfile == true and .candidate.configuration.database == "tapstate_config" and .candidate.cache.database == "tapstate_cache" and .candidate.master.database == "views"' "$RUN/.storage-test" >/dev/null \
   && jq -e '.testStamps.CACHE == "storage-test-proof" and (has("confirmSlowCache") | not)' "$RUN/.storage-commit" >/dev/null \
   && jq -e --arg pw "$RUN_PW" '.username == "smoke-owner" and .password == $pw' "$RUN/.first-admin-request" >/dev/null; then
  ok "tests the bundled MongoDB, commits storage and creates the requested administrator"
else
  bad "native setup did not complete as expected (rc=$RUN_RC): $RUN_OUT"
fi

FAKE_CACHE_PROFILE=OLD run_phase_fakes
if [ "$RUN_RC" -eq 0 ] && [ -f "$RUN/.storage-profile-requested" ] \
   && jq -e '(has("acceptCacheProfile") | not)' "$RUN/.storage-test" >/dev/null \
   && jq -e '.testStamps.CACHE == "storage-test-proof" and (has("confirmSlowCache") | not)' "$RUN/.storage-commit" >/dev/null; then
  ok "retries an older server's unsupported profile field with the original request"
else
  bad "legacy CACHE setup did not fall back correctly (rc=$RUN_RC): $RUN_OUT"
fi

FAKE_CACHE_PROFILE=SLOW run_phase_fakes
if [ "$RUN_RC" -ne 0 ] && [ ! -e "$RUN/.storage-commit" ] \
   && printf '%s' "$RUN_OUT" | grep -Fq 'CACHE test write: 55 ms' \
   && printf '%s' "$RUN_OUT" | grep -Fq 'Rerun Quickstart in a terminal'; then
  ok "reports slow CACHE measurements and requires consent before committing without a terminal"
else
  bad "headless slow CACHE setup omitted measurements or proceeded (rc=$RUN_RC): $RUN_OUT"
fi

FAKE_INITIAL_ENTRY=UNAVAILABLE run_phase_fakes
if [ "$RUN_RC" -ne 0 ] && [ ! -e "$RUN/.cli-stdin" ]; then
  ok "does not start the pipeline before installation is ready"
else
  bad "the pipeline ran while installation was unavailable"
fi

FAKE_ADMIN_FAILURE=yes run_phase_fakes
if [ "$RUN_RC" -ne 0 ] && [ ! -e "$RUN/.cli-stdin" ] \
   && printf '%s' "$RUN_OUT" | grep -q 'HTTP 403, TS0210017'; then
  ok "reports the administrator setup refusal before driving the CLI"
else
  bad "the administrator setup refusal was lost (rc=$RUN_RC): $RUN_OUT"
fi

# An authentication failure must be named where it happens. Without this the run still fails -- but it
# fails 30 seconds later on "did not reach the target (0 of 5 rows)", which sends the reader to the server
# log to investigate a pipeline that was never started. The discriminating part is that the run below
# delivers its rows: a check that merely required a non-zero exit would pass on the row count alone.
for auth_code in control.auth-failed TS0210002 cli.not-authenticated TS0330021; do
  for auth_status in 0 1; do
    FAKE_CLI_OUT="error: $auth_code" FAKE_CLI_STATUS="$auth_status" run_phase_fakes
    unset FAKE_CLI_OUT FAKE_CLI_STATUS
    if [ "$RUN_RC" -ne 0 ] && printf '%s' "$RUN_OUT" | grep -q 'could not log in' \
       && ! printf '%s' "$RUN_OUT" | grep -q 'did not reach the target'; then
      ok "auth failure $auth_code with exit $auth_status retains credential recovery guidance"
    else
      bad "auth failure $auth_code with exit $auth_status not named at the point it happened (rc=$RUN_RC): $RUN_OUT"
    fi
  done
done

FAKE_INITIAL_ENTRY=LOGIN run_phase_fakes
if [ "$RUN_RC" -eq 0 ] && [ -f "$RUN/.cli-stdin" ] && [ ! -e "$RUN/.first-admin-request" ] \
   && [ ! -e "$RUN/.storage-commit" ]; then
  ok "a configured stack signs in without recreating storage or an administrator"
else
  bad "the configured stack did not resume correctly (rc=$RUN_RC): $RUN_OUT"
fi

# A verb the server refused has to stop the run where it was refused, and the session's exit status is
# the one thing that cannot do it: a rejected line is printed and the read loop takes the next one, so a
# session in which nothing worked ends exactly the way a healthy one does, with 0. Reported from a
# from-scratch install of a published release, where a refused connector registration went through to the
# row-count wait and came out half a minute later as "the two engines were not assembled ... docker
# compose logs server" -- for a failure several steps earlier that was not the server's. The
# discriminating part, as in the auth cases above, is that the run below delivers its rows: a check that
# merely required a non-zero exit would pass on the row count alone.
#
# The two shapes a refusal can take are pinned separately, because the script reads them with two
# different patterns. A failure the CLI can name is a coded diagnostic, and opens with the `error: <code>`
# header every face of the CLI renders failures with. A refusal whose response body carried no code has
# none to open with and arrives as the client's own sentence for it, under the same indent a message
# gets -- which is the shape the reported one took, since all that is known of its body is that nothing
# in it could be read as a code.
FAKE_CLI_OUT='  The server refused the connector registration.' run_phase_fakes
unset FAKE_CLI_OUT
if [ "$RUN_RC" -ne 0 ] && printf '%s' "$RUN_OUT" | grep -q 'a verb failed' \
   && ! printf '%s' "$RUN_OUT" | grep -q 'were not assembled' \
   && ! printf '%s' "$RUN_OUT" | grep -q 'docker compose logs server'; then
  ok "a refusal the CLI could not put a code on stops the run where it was refused"
else
  bad "an uncoded refusal reached the row count (rc=$RUN_RC): $RUN_OUT"
fi
FAKE_CLI_OUT="error: connector.not-registered
  No connector 'postgres' is registered." run_phase_fakes
unset FAKE_CLI_OUT
if [ "$RUN_RC" -ne 0 ] && printf '%s' "$RUN_OUT" | grep -q 'a verb failed' \
   && ! printf '%s' "$RUN_OUT" | grep -q 'were not assembled' \
   && ! printf '%s' "$RUN_OUT" | grep -q 'docker compose logs server'; then
  ok "a coded refusal in the session's output stops the run too"
else
  bad "a coded refusal reached the row count (rc=$RUN_RC): $RUN_OUT"
fi

FAKE_CLI_OUT='request failed: 127.0.0.1:8080 is unreachable' run_phase_fakes
unset FAKE_CLI_OUT
if [ "$RUN_RC" -ne 0 ] && printf '%s' "$RUN_OUT" | grep -q 'a verb failed' \
   && ! printf '%s' "$RUN_OUT" | grep -q 'waiting for the two engines'; then
  ok "an unreachable server stops setup before the row-count wait"
else
  bad "a request failure reached the row count (rc=$RUN_RC): $RUN_OUT"
fi

# A re-run reaches the same START refusal as the real lifecycle machine. Only that
# exact diagnostic is benign; another failed verb in the session must still stop it.
running_rerun_case
business_readiness_cases
browser_gateway_cases
for refusal in 'error: connector.not-registered' \
               'error: TS0280001
  Cannot start a pipeline in state FAILED.' \
               'request failed: 127.0.0.1:8080 is unreachable'; do
  for cli_status in 0 1; do
    FAKE_CLI_STATUS="$cli_status" FAKE_CLI_OUT="error: TS0280001
  Cannot start a pipeline in state RUNNING.
$refusal" run_phase_fakes
    unset FAKE_CLI_OUT FAKE_CLI_STATUS
    if [ "$RUN_RC" -ne 0 ] && printf '%s' "$RUN_OUT" | grep -q 'a verb failed' \
       && ! printf '%s' "$RUN_OUT" | grep -q 'waiting for the two engines'; then
      ok "an already-running refusal (CLI exit $cli_status) does not hide $refusal"
    else
      bad "another failure was hidden by the re-run exception (rc=$RUN_RC): $RUN_OUT"
    fi
  done
done

# A non-zero exit needs a matching refusal to explain it; abnormal statuses are
# failures even when the session also printed the tolerated RUNNING diagnostic.
for cli_status in 1 2 137; do
  cli_output=""
  if [ "$cli_status" -ne 1 ]; then
    cli_output="error: TS0280001
  Cannot start a pipeline in state RUNNING."
  fi
  FAKE_CLI_STATUS="$cli_status" FAKE_CLI_OUT="$cli_output" run_phase_fakes
  unset FAKE_CLI_OUT FAKE_CLI_STATUS
  if [ "$RUN_RC" -ne 0 ] && printf '%s' "$RUN_OUT" | grep -q "the CLI exited $cli_status" \
     && ! printf '%s' "$RUN_OUT" | grep -q 'waiting for the two engines'; then
    ok "an unexplained or abnormal CLI exit $cli_status stops setup"
  else
    bad "an unexplained or abnormal CLI exit $cli_status was tolerated (rc=$RUN_RC): $RUN_OUT"
  fi
done

# --- the three ways in: browser, agent, CLI ------------------------------------------------------------
# The closing message offers the browser first, the agent second and the CLI third. The order is the
# product's: the browser needs nothing installed, so it is the option a first reader should meet first.
run_phase_fakes
browser_at="$(printf '%s\n' "$RUN_OUT" | grep -n 'In the browser' | cut -d: -f1)"
agent_at="$(printf '%s\n' "$RUN_OUT" | grep -n 'With your AI agent' | cut -d: -f1)"
cli_at="$(printf '%s\n' "$RUN_OUT" | grep -n 'From the CLI' | cut -d: -f1)"
if [ -n "$browser_at" ] && [ -n "$agent_at" ] && [ -n "$cli_at" ] \
   && [ "$browser_at" -lt "$agent_at" ] && [ "$agent_at" -lt "$cli_at" ] \
   && printf '%s' "$RUN_OUT" | grep -q 'http://127.0.0.1:8080 on this machine'; then
  ok "the closing message offers the browser, then an agent, then the CLI"
else
  bad "the three ways in are missing or out of order (browser $browser_at, agent $agent_at, cli $cli_at): $RUN_OUT"
fi

# The agent configuration carries a write credential, so it is written for this user alone and the
# token itself never reaches the terminal -- a recorded or pasted demo would otherwise publish it. The
# mint is handed the admin password through the environment, never as an argument.
config="$RUN/tapstate-mcp.json"
mode="$(stat -c %a "$config" 2>/dev/null || stat -f %Lp "$config" 2>/dev/null)"
if [ "$RUN_RC" -eq 0 ] && [ "$mode" = 600 ] && grep -q '"TAPSTATE_TOKEN": "tsk_fake_agent_token"' "$config" \
   && ! printf '%s' "$RUN_OUT" | grep -q 'tsk_fake_agent_token' \
   && grep -q "token create --scope write" "$RUN/.cli-argv" \
   && ! grep -Fq "$RUN_PW" "$RUN/.cli-argv" && grep -Fqx "pw=$RUN_PW" "$RUN/.token-env"; then
  ok "the agent token is written to an owner-only file and never printed"
else
  bad "agent token handling (rc=$RUN_RC, mode=$mode): $(sed 's/"TAPSTATE_TOKEN": "[^"]*"/<token>/' "$config" 2>/dev/null) / $RUN_OUT"
fi

# A native sidecar beside the CLI needs no Java at all, so the configuration is plain `tapstate mcp`. The
# stub bundle ships one, which is the shape a release with a native sidecar has.
if grep -q "\"command\": \"$RUN/tapstate\"" "$config" && ! grep -q JAVA_HOME "$config"; then
  ok "a native sidecar is run through the CLI with no Java runtime named"
else
  bad "the native sidecar configuration is wrong: $(sed 's/"TAPSTATE_TOKEN": "[^"]*"/<token>/' "$config" 2>/dev/null)"
fi

# Without a Java 21 and without a native sidecar, the sidecar runs on the server image's Java inside the
# server container's network namespace -- the one place the server is loopback, which is all the
# sidecar will speak plain HTTP to. The token goes in by name, so it is not on docker's command line.
libexec="$RUN/versions/$VERSION/libexec"
rm -f "$libexec/tapstate-mcp" && : > "$libexec/tapstate-mcp.jar"
RUN_REUSE="$RUN" run_phase_fakes
if grep -q '"--network", "container:tapstate-demo-server-1"' "$config" \
   && grep -q '"-e", "TAPSTATE_TOKEN"' "$config" \
   && grep -q '"--server", "http://127.0.0.1:8080"' "$config" \
   && grep -q "ghcr.io/tapstate/tapstate:$VERSION" "$config" \
   && ! grep -q JAVA_HOME "$config"; then
  ok "with no Java 21 the sidecar runs in the server image, beside the server"
else
  bad "the Docker sidecar configuration is wrong: $(sed 's/"TAPSTATE_TOKEN": "[^"]*"/<token>/' "$config" 2>/dev/null)"
fi

# With a Java 21 the configuration is the CLI's own `tapstate mcp`, and JAVA_HOME is pinned in it: an
# agent started from a desktop app does not inherit this shell's PATH and would not find the runtime.
rm -f "$config"
FAKE_JAVA_MAJOR=21 RUN_REUSE="$RUN" run_phase_fakes
if grep -q "\"command\": \"$RUN/tapstate\"" "$config" \
   && grep -q '"mcp", "--server", "http://127.0.0.1:8080", "--allow-write"' "$config" \
   && grep -q '"JAVA_HOME": "/.*/jdk"' "$config"; then
  ok "with a Java 21 the agent runs the CLI's own sidecar, with that runtime pinned"
else
  bad "the local sidecar configuration is wrong: $(sed 's/"TAPSTATE_TOKEN": "[^"]*"/<token>/' "$config" 2>/dev/null)"
fi

# A re-run keeps a token the server still accepts, and replaces one it does not -- the store was wiped
# with down -v -- rather than leaving the agent with a credential that fails on its first call.
FAKE_AGENT_TOKEN=tsk_second FAKE_TOKEN_ACCEPTED=yes RUN_REUSE="$RUN" run_phase_fakes
kept="$(grep -c '"TAPSTATE_TOKEN": "tsk_fake_agent_token"' "$config" || true)"
FAKE_AGENT_TOKEN=tsk_second FAKE_TOKEN_ACCEPTED=no RUN_REUSE="$RUN" run_phase_fakes
if [ "$kept" = 1 ] && grep -q '"TAPSTATE_TOKEN": "tsk_second"' "$config"; then
  ok "a re-run keeps an accepted agent token and replaces a rejected one"
else
  bad "agent token re-run handling (kept=$kept): $(sed 's/"TAPSTATE_TOKEN": "[^"]*"/<token>/' "$config" 2>/dev/null)"
fi

# A re-run keeps the session signing key: a new one would sign every browser out.
key_before="$(cat "$RUN/.env" 2>/dev/null)"
RUN_REUSE="$RUN" run_phase_fakes
if [ "$RUN_RC" -eq 0 ] && [ -n "$key_before" ] && [ "$(cat "$RUN/.env")" = "$key_before" ]; then
  ok "a re-run keeps the session signing key"
else
  bad "a re-run changed or lost the session signing key (rc=$RUN_RC)"
fi

# An .env the user edited: world-readable, the key left blank, and a last line with no newline. The
# blank key is replaced (the server would otherwise sign with a new key each start), the other setting
# keeps its value instead of swallowing the key, and the file ends owner-only.
chmod 644 "$RUN/.env"
printf 'TAPSTATE_QUICKSTART_JWT_SECRET=\nCOMPOSE_PROJECT_NAME=demo' > "$RUN/.env"
RUN_REUSE="$RUN" run_phase_fakes
if [ "$RUN_RC" -eq 0 ] && grep -qx 'COMPOSE_PROJECT_NAME=demo' "$RUN/.env" \
   && [ "$(grep -c '^TAPSTATE_QUICKSTART_JWT_SECRET=' "$RUN/.env")" = 1 ] \
   && grep -Eqx 'TAPSTATE_QUICKSTART_JWT_SECRET=[0-9a-f]{64}' "$RUN/.env" \
   && [ -n "$(find "$RUN/.env" -perm 600)" ]; then
  ok "a blank signing key is replaced, the line before it kept, and .env made owner-only"
else
  bad "an edited .env was not repaired (rc=$RUN_RC): $(sed 's/=[0-9a-f]\{64\}$/=<key>/' "$RUN/.env" 2>/dev/null)"
fi

# Compose reads `KEY= value` as the value, so a key written with a space after the = is kept, not replaced.
printf 'TAPSTATE_QUICKSTART_JWT_SECRET= user-chosen-key\n' > "$RUN/.env"
RUN_REUSE="$RUN" run_phase_fakes
if [ "$RUN_RC" -eq 0 ] && [ "$(cat "$RUN/.env")" = 'TAPSTATE_QUICKSTART_JWT_SECRET= user-chosen-key' ]; then
  ok "a signing key with a space after the = is kept"
else
  bad "a signing key with a space after the = was replaced (rc=$RUN_RC)"
fi

# A Compose file from before the key was passed to the server: the rerun still succeeds, and says that
# sessions will not survive a restart there, without touching the user's file.
sed -i.bak '/TAPSTATE_CONTROL_AUTH_JWTSECRET:/d' "$RUN/docker-compose.yml"
RUN_REUSE="$RUN" run_phase_fakes
if [ "$RUN_RC" -eq 0 ] && grep -q 'does not pass the session signing key' <<<"$RUN_OUT" \
   && ! grep -q 'TAPSTATE_CONTROL_AUTH_JWTSECRET:' "$RUN/docker-compose.yml"; then
  ok "an older Compose file that drops the signing key is reported, not rewritten"
else
  bad "an older Compose file without the signing key was not reported (rc=$RUN_RC)"
fi
mv "$RUN/docker-compose.yml.bak" "$RUN/docker-compose.yml"

# A quoted blank is a blank to Compose, so it is replaced like a bare one.
printf 'TAPSTATE_QUICKSTART_JWT_SECRET=""\n' > "$RUN/.env"
RUN_REUSE="$RUN" run_phase_fakes
if [ "$RUN_RC" -eq 0 ] && grep -Eqx 'TAPSTATE_QUICKSTART_JWT_SECRET=[0-9a-f]{64}' "$RUN/.env"; then
  ok "a quoted blank signing key is replaced"
else
  bad "a quoted blank signing key was kept (rc=$RUN_RC): $(sed 's/=[0-9a-f]\{64\}$/=<key>/' "$RUN/.env" 2>/dev/null)"
fi

# A blank written as a quoted value over two lines is one Compose reads, but dropping its first line would
# leave the closing quote behind and a file Compose refuses. The run stops instead and .env is untouched.
printf "COMPOSE_PROJECT_NAME=demo\nTAPSTATE_QUICKSTART_JWT_SECRET='\n'\n" > "$RUN/.env"
env_before="$(cat "$RUN/.env")"
RUN_REUSE="$RUN" run_phase_fakes
if [ "$RUN_RC" -ne 0 ] && [ "$(cat "$RUN/.env")" = "$env_before" ] \
   && printf '%s' "$RUN_OUT" | grep -q 'remove it from .env and run again' && ! ls "$RUN"/.env.?* >/dev/null 2>&1; then
  ok "a signing key assignment that cannot be rewritten stops the run and leaves .env as it was"
else
  bad "a multi-line blank signing key was not refused cleanly (rc=$RUN_RC): $(cat "$RUN/.env")"
fi
printf 'TAPSTATE_QUICKSTART_JWT_SECRET=""\n' > "$RUN/.env"
RUN_REUSE="$RUN" run_phase_fakes

# A blank TAPSTATE_QUICKSTART_JWT_SECRET exported in the shell outranks .env, but it is not the saved key:
# that key stays, and the run says the server will not be started with it.
key_before="$(cat "$RUN/.env")"
TAPSTATE_QUICKSTART_JWT_SECRET='' RUN_REUSE="$RUN" run_phase_fakes
if [ "$RUN_RC" -eq 0 ] && [ "$(cat "$RUN/.env")" = "$key_before" ] \
   && printf '%s' "$RUN_OUT" | grep -q 'is set in this shell and overrides the key in .env'; then
  ok "a blank signing key exported in the shell keeps the saved key and is reported"
else
  bad "a blank exported signing key replaced the saved key or went unreported (rc=$RUN_RC)"
fi

# A Compose file Compose cannot read is not a blank key: the saved key stays, and the run stops.
key_before="$(cat "$RUN/.env")"
FAKE_COMPOSE_CONFIG=broken RUN_REUSE="$RUN" run_phase_fakes
if [ "$RUN_RC" -ne 0 ] && [ "$(cat "$RUN/.env")" = "$key_before" ] \
   && printf '%s' "$RUN_OUT" | grep -q 'could not read the Compose configuration'; then
  ok "a Compose configuration that fails to load leaves the saved signing key alone"
else
  bad "a failed Compose configuration lookup changed .env or did not stop the run (rc=$RUN_RC)"
fi

# A read-only .env that already holds a key is only read: the re-run succeeds and the file stays read-only.
chmod 400 "$RUN/.env"
key_before="$(cat "$RUN/.env")"
RUN_REUSE="$RUN" run_phase_fakes
if [ "$RUN_RC" -eq 0 ] && [ "$(cat "$RUN/.env")" = "$key_before" ] && [ -n "$(find "$RUN/.env" -perm 400)" ]; then
  ok "a read-only .env holding a key is read, not rewritten"
else
  bad "a read-only .env holding a key broke the re-run (rc=$RUN_RC): $RUN_OUT"
fi
chmod 600 "$RUN/.env"

# A key that is already there is kept even when the file was world-readable; only the mode changes.
chmod 644 "$RUN/.env"
key_before="$(cat "$RUN/.env")"
RUN_REUSE="$RUN" run_phase_fakes
if [ "$RUN_RC" -eq 0 ] && [ "$(cat "$RUN/.env")" = "$key_before" ] && [ -n "$(find "$RUN/.env" -perm 600)" ]; then
  ok "an existing signing key is kept and its world-readable .env made owner-only"
else
  bad "an existing world-readable .env was not tightened or lost its key (rc=$RUN_RC)"
fi

# The agent path is extra. A server that issues no token still ends in the demo's success, with the
# browser and CLI paths intact, and says why the agent is not set up instead of naming a missing file.
FAKE_AGENT_TOKEN='' run_phase_fakes
if [ "$RUN_RC" -eq 0 ] && [ ! -f "$RUN/tapstate-mcp.json" ] \
   && printf '%s' "$RUN_OUT" | grep -q 'Not set up: no agent token could be created' \
   && ! printf '%s' "$RUN_OUT" | grep -q 'claude --mcp-config' \
   && printf '%s' "$RUN_OUT" | grep -q 'From the CLI'; then
  ok "a failed agent setup is reported and does not fail the demo"
else
  bad "a failed agent setup (rc=$RUN_RC): $RUN_OUT"
fi

# A run whose online verbs did not take must fail, loudly and non-zero. The REPL is the reason this
# needs its own check: an interactive session does not end because one command was rejected, so it
# exits 0 whether register / apply / start succeeded or errored, and set -e sees nothing wrong. The
# row count is therefore the script's only evidence that a pipeline is actually moving data, and a run
# that reports an empty target while exiting 0 is the worst of both -- it reads as success everywhere
# a machine looks. The stack is deliberately left standing on the failure path: the server log is the
# next thing to read, and tearing the stack down would take it away.
run_phase_fakes 0
if [ "$RUN_RC" -ne 0 ] && printf '%s' "$RUN_OUT" | grep -q 'were not assembled'; then
  ok "fails non-zero when the pipeline delivers nothing to the target"
else
  bad "an empty target was reported as success (rc=$RUN_RC): $RUN_OUT"
fi
# And the half that is easy to leave unchecked: the first engine's rows arrive and the second engine's
# never do. That is not a hypothetical shape - it is exactly what a demo which fetches, registers and
# starts only the mysql half produces, and it was this script's own state until the second engine was
# wired in. A run verified on one total reports it as success, because that total is the one the
# working half fills.
run_phase_fakes 5 0
if [ "$RUN_RC" -ne 0 ] && printf '%s' "$RUN_OUT" | grep -q 'were not assembled'; then
  ok "fails non-zero when the first engine's orders arrive with nothing embedded in them"
else
  bad "a run missing the second engine was reported as success (rc=$RUN_RC): $RUN_OUT"
fi
# The same checks must not fire on a run that did deliver both: the failure paths above are worth
# nothing if they also reject the successful one.
run_phase_fakes 5 6
if [ "$RUN_RC" -eq 0 ] \
   && printf '%s' "$RUN_OUT" | grep -q '5 orders from MySQL' \
   && printf '%s' "$RUN_OUT" | grep -q '6 of them, in one object per order'; then
  ok "still succeeds when both engines' seeded rows are in the target"
else
  bad "a delivering run was rejected (rc=$RUN_RC): $RUN_OUT"
fi

# --- what the release serves: one pinned version, and a stack that pulls rather than builds ----------
# The demo directory a user lands in is not a checkout. Two things follow, and neither can be left as a
# step someone performs at release time -- an omitted step here does not fail the release, it fails the
# user, weeks later, on a machine nobody is watching.
#
# First, the assets the script fetches must come from the same release as the CLI it pins. Pointing the
# base at a branch would hand out a CLI frozen at one version alongside a compose file that keeps moving,
# and the mismatch would appear only on the user's machine. Deriving the base from the pin means the
# release tag is the single thing that decides, and the pin is already checked against the build above.
# Both patterns below are read as text, not evaluated: the point is that the source carries an
# unexpanded ${CLI_VERSION}, so a literal is what must be matched.
# shellcheck disable=SC2016
DEFAULT_QBASE="$(sed -n 's/^ *qbase="\${TAPSTATE_QUICKSTART_BASE_URL:-\(.*\)}"$/\1/p' "$QUICKSTART_SH")"
# shellcheck disable=SC2016
case "$DEFAULT_QBASE" in
  *'${CLI_VERSION}'*)
    ok "the default asset base is derived from the pinned CLI version, not a branch" ;;
  *)
    bad "default asset base '$DEFAULT_QBASE' is not derived from CLI_VERSION — a branch keeps moving after the release" ;;
esac

# The replica-set member address is the one thing in this file a client outside the container reads.
# Registered as localhost it points every such client at its own loopback, and the connection refused
# there reads like a local firewall problem rather than a name that means nothing here. Asserting the
# service name also keeps replicaSet= URIs working for anything a user adds to the compose network.
if grep -q "rs.initiate({" "$HERE/docker-compose.yml" \
   && grep "rs.initiate({" "$HERE/docker-compose.yml" | grep -q "host: 'mongo:27017'"; then
  ok "the replica set registers its member under the service name, not localhost"
else
  bad "replica-set member address: $(grep "rs.initiate({" "$HERE/docker-compose.yml" || echo '(no rs.initiate call found)')"
fi

# Second, the compose file must name a published image. A `build:` key is unusable from a demo directory:
# its context points into a repository that is not there. The source path keeps its build through an
# explicit override file instead, so the released stack and the development stack stop being the same
# file trying to be both.
COMPOSE="$HERE/docker-compose.yml"
COMPOSE_DEV="$HERE/docker-compose.dev.yml"
if grep -qE '^\s*build:' "$COMPOSE"; then
  bad "docker-compose.yml still carries a build: — a demo directory has no repository to build from"
else
  ok "the released compose file has no build: (a demo directory cannot build)"
fi
if grep -qE '^\s*image:\s*ghcr\.io/' "$COMPOSE"; then
  ok "the released compose file pins a published registry image"
else
  bad "docker-compose.yml does not pin a ghcr.io image: $(grep -nE '^\s*image:' "$COMPOSE" | tr '\n' ' ')"
fi
# The bundled state store is the official upstream image, pulled like any other. Tapstate does not
# redistribute a MongoDB binary, and pulling a stock image in a compose file is the ordinary way to depend
# on one -- packaging it into the distribution instead would be a redistribution decision, made silently,
# by whoever edited this file. Assert the store service names an unqualified upstream image (no registry
# host, so Docker Hub's official library) rather than something built or re-hosted here.
STORE_IMAGE="$(awk '/^  mongo:/{f=1} f&&/image:/{print $2; exit}' "$COMPOSE")"
case "$STORE_IMAGE" in
  mongo:*)
    ok "the state store is the official upstream image ($STORE_IMAGE), not one repackaged here" ;;
  "")
    bad "no image found for the mongo service in $COMPOSE" ;;
  *)
    bad "the state store image is not the upstream official one: $STORE_IMAGE" ;;
esac
# The image tag drifting from the build is the same defect as the CLI pin drifting, and gets the same guard.
COMPOSE_TAG="$(sed -n 's|.*image:.*ghcr\.io/[^:]*:\(.*\)|\1|p' "$COMPOSE" | sed 's/}$//; s/.*:-//')"
if [ "$COMPOSE_TAG" = "$POM_VERSION" ]; then
  ok "the compose image tag matches the build ($COMPOSE_TAG)"
else
  bad "compose image tag '$COMPOSE_TAG' does not match pom.xml revision $POM_VERSION"
fi
if [ -f "$COMPOSE_DEV" ] && grep -qE '^\s*build:' "$COMPOSE_DEV"; then
  ok "the development override re-adds the build for the from-source path"
else
  bad "docker-compose.dev.yml missing or carries no build: — the from-source path would have no way to build"
fi

# browser-gateway must own the shared network namespace, published loopback port, and "server"
# alias so restarting the server container re-enters the same namespace without dropping host access.
GW_BLOCK="$(awk '/^  browser-gateway:/{f=1;next} /^  [a-z]/||/^[^ ]/{f=0} f{print}' "$COMPOSE")"
SRV_BLOCK="$(awk '/^  server:/{f=1;next} /^  [a-z]/||/^[^ ]/{f=0} f{print}' "$COMPOSE")"
if printf '%s\n' "$GW_BLOCK" | grep -Fq '"127.0.0.1:8080:18080"' \
   && printf '%s\n' "$GW_BLOCK" | grep -qE '^\s*-\s*server\s*$' \
   && ! printf '%s\n' "$GW_BLOCK" | grep -qE '^\s*network_mode:' \
   && printf '%s\n' "$SRV_BLOCK" | grep -qE '^\s*network_mode:\s*"service:browser-gateway"\s*$' \
   && printf '%s\n' "$SRV_BLOCK" | grep -qE '^\s*browser-gateway:\s*$' \
   && ! printf '%s\n' "$SRV_BLOCK" | grep -qE '^\s*ports:'; then
  ok "browser-gateway owns the published loopback port and namespace while server joins it"
else
  bad "compose namespace ownership is wrong (browser-gateway must own 127.0.0.1:8080:18080 and server alias; server must join service:browser-gateway)"
fi

# --- a compose fetched from a stale tree is pinned to this script's own version ----------------------
# The stub above serves the repository's own compose, which is in sync with the script, so nothing here
# could tell a script that pins from one that does not. Reality is the opposite: the script fetches this
# file from a release tag, and a tag's tree carries the PREVIOUS release's pins by construction -- the
# number is written inside the release runner, which never commits. So the case seeds exactly that and
# asks what reaches the demo directory.
#
# Shipped, this was a 0.4.1 CLI starting a 0.3.0 server. Nothing reported it: the file was present, the
# version it named existed, every container came up healthy, and the demo then could not log in.
STALE_STUB="$(mktemp -d)"
cp -R "$QS_STUB/." "$STALE_STUB/"
sed 's|image: ghcr.io/tapstate/tapstate:[^[:space:]]*|image: ghcr.io/tapstate/tapstate:0.0.1-stale|g' \
    "$QS_STUB/deploy/quickstart/docker-compose.yml" > "$STALE_STUB/deploy/quickstart/docker-compose.yml"
# The seed is checked before it is used. A substitution that quietly matched nothing would leave the
# stub in sync with the script, and the case would pass having tested the situation it exists to avoid.
if grep -q '0\.0\.1-stale' "$STALE_STUB/deploy/quickstart/docker-compose.yml"; then
  REAL_STUB="$QS_STUB"; QS_STUB="$STALE_STUB"
  run_prepare Linux x86_64 glibc
  QS_STUB="$REAL_STUB"
  if grep -q "image: ghcr.io/tapstate/tapstate:$VERSION" "$DEMO/docker-compose.yml" \
     && ! grep -q '0\.0\.1-stale' "$DEMO/docker-compose.yml"; then
    ok "a compose fetched from a stale tree is pinned to this script's version ($VERSION)"
  else
    bad "the fetched compose still names $(sed -n 's|.*image: ghcr.io/tapstate/tapstate:\([^[:space:]]*\).*|\1|p' "$DEMO/docker-compose.yml" | head -1) — the demo would run a server other than $VERSION"
  fi
else
  bad "could not seed a stale compose, so the pinning was never exercised"
fi
rm -rf "$STALE_STUB"

# --- the CLI's own words survive a CLI that fails ---------------------------------------------------
# Text, not behaviour: this smoke stops before Docker, and the line in question runs only against a live
# stack. It is checked at all because of what its absence looks like -- the script runs under `set -e`,
# and as a bare assignment `repl_out="$(... )"` ends the script AT that line when the CLI exits
# non-zero. The print and the diagnosis below it never run, and everything the CLI said, up to and
# including a stack trace, reaches the exit status and nowhere else. That shape was reported once as a
# CPU-specific fault and reproduced later on hardware where that could not be the cause.
if grep -qE '\|\| repl_status=\$\?' "$QUICKSTART_SH"; then
  ok "a failing CLI does not end the script before its output is printed"
else
  bad "the REPL capture is a bare assignment again — under set -e the CLI's output would be discarded"
fi
# And a failure the two named cases do not recognise still stops the run, rather than falling through to
# the row-count wait, which reports an empty target and sends the reader to a pipeline never started.
if grep -qE 'repl_status" -ne 0' "$QUICKSTART_SH"; then
  ok "a CLI failure the named cases do not match still stops the run"
else
  bad "nothing answers a non-zero CLI exit that is neither auth-failed nor not-authenticated"
fi

# --- a dropped transfer leaves no stump, and the run survives one -----------------------------------
# Drop the PostgreSQL seed SQL transfer to check partial-file recovery for an asset the demo fetches.
REAL_CURL="$(command -v curl 2>/dev/null || true)"
DROP_DIR="$(mktemp -d)"
cat > "$DROP_DIR/curl" <<EOF
#!/bin/sh
out=""; url=""; prev=""
for a in "\$@"; do
  [ "\$prev" = "-o" ] && out="\$a"
  case "\$a" in http://*|https://*|file://*) url="\$a" ;; esac
  prev="\$a"
done
case "\$url" in
  *01-shipments.sql)
    n=0; [ -f "$DROP_DIR/n" ] && n="\$(cat "$DROP_DIR/n")"
    if [ "\$n" -lt "\$(cat "$DROP_DIR/fail_times")" ]; then
      echo "\$((n + 1))" > "$DROP_DIR/n"
      [ -n "\$out" ] && head -c 8 "$QS_STUB/deploy/quickstart/postgres-init/01-shipments.sql" > "\$out"
      echo "curl: (18) Transferred a partial file" >&2
      exit 18
    fi ;;
esac
exec "$REAL_CURL" "\$@"
EOF
chmod +x "$DROP_DIR/curl"
SEED_BYTES="$(wc -c < "$QS_STUB/deploy/quickstart/postgres-init/01-shipments.sql" | tr -d ' ')"

if [ -z "$REAL_CURL" ]; then
  bad "no curl on PATH, so the dropped-transfer cases never ran"
else
  # One drop, then the link recovers -- which is what a flaky link does. The documented one-liner has
  # to survive this by itself: a user who must run it again is doing an undocumented manual step.
  CURL_SHIM="$DROP_DIR/curl"; echo 1 > "$DROP_DIR/fail_times"; rm -f "$DROP_DIR/n"
  run_prepare Linux x86_64 glibc
  DROP1="$DEMO"
  if [ "$RC" -eq 0 ] && cmp -s "$DROP1/postgres-init/01-shipments.sql" "$QS_STUB/deploy/quickstart/postgres-init/01-shipments.sql"; then
    ok "a transfer that drops once is retried, and the run completes on its own"
  else
    bad "one dropped transfer ended the run (rc=$RC, seed=$(wc -c < "$DROP1/postgres-init/01-shipments.sql" 2>/dev/null | tr -d ' ') of $SEED_BYTES bytes)"
  fi

  # A link that never recovers. The run must fail -- but it must not leave a partial file at the real
  # path, because that is what the next run would accept.
  CURL_SHIM="$DROP_DIR/curl"; echo 99 > "$DROP_DIR/fail_times"; rm -f "$DROP_DIR/n"
  run_prepare Linux x86_64 glibc
  DROP2="$DEMO"
  if [ "$RC" -ne 0 ] && [ ! -f "$DROP2/postgres-init/01-shipments.sql" ]; then
    ok "a transfer that never completes leaves nothing at the final path"
  else
    bad "a stump survived a failed transfer (rc=$RC, $(wc -c < "$DROP2/postgres-init/01-shipments.sql" 2>/dev/null | tr -d ' ') of $SEED_BYTES bytes at the real path)"
  fi

  # And the run after it recovers, which is the half the user actually hits: same directory, working
  # link, no manual deletion. Under the old guard the stump was read as "already have it" forever.
  CURL_SHIM=""
  run_prepare Linux x86_64 glibc "$DROP2"
  if [ "$RC" -eq 0 ] && cmp -s "$DROP2/postgres-init/01-shipments.sql" "$QS_STUB/deploy/quickstart/postgres-init/01-shipments.sql"; then
    ok "re-running after a failed transfer re-fetches the seed instead of accepting the stump"
  else
    bad "the re-run did not recover the seed (rc=$RC, $(wc -c < "$DROP2/postgres-init/01-shipments.sql" 2>/dev/null | tr -d ' ') of $SEED_BYTES bytes): $OUT"
  fi
  CURL_SHIM=""
fi
rm -rf "$DROP_DIR"

# --- the install event, seen from the path a first-time user actually takes -------------------------
# install-smoke.sh covers the installer in isolation. These three cover what only the composed flow can
# show: the quickstart calls install.sh TWICE (the platform gate, then the real install) and it drops
# the installer's stdout. Both facts are invisible from install.sh alone.
#
# The sink is a fixture, and a fixture that never started is one failure that says so. Reading a port it
# never published points every case below at an endpoint with no port, and each of them then fails as
# though the quickstart had sent the wrong thing.
#
# The sink and the wait for its port are the installer smoke's, sourced from install/ so a fix lands once.
# shellcheck source=install/_event-sink.sh
. "$REPO/install/_event-sink.sh"
if ! command -v python3 >/dev/null 2>&1; then
  bad "quickstart install event: python3 is needed for the local sink"
elif ! start_sink; then
  bad "quickstart install event: the local sink $SINK_FAILURE, so none of the install-event cases ran"
  stop_sink
else
  # like run_prepare, but keeps stdout and stderr apart -- the disclosure case is about which stream
  # a message lands on, so merging them would make that case unable to fail.
  qs_run() {   # $1 stdout file  $2 stderr file
    local outf="$1" errf="$2" shim
    DEMO="$(mktemp -d)/tapstate-demo"; mkdir -p "$DEMO"; cp "$QUICKSTART_SH" "$DEMO/quickstart.sh"
    # A sandboxed HOME, so "the installer wrote nothing outside the demo directory" is a claim that
    # can be checked at all. install.sh's default install directory is $HOME/.tapstate/bin, and the
    # quickstart's TAPSTATE_INSTALL_DIR="$PWD" is the only thing keeping the identifier out of it.
    QS_HOME="$(mktemp -d)"
    shim="$(mktemp -d)"
    # shellcheck disable=SC2016
    printf '#!/bin/sh\ncase "$1" in -s) echo Darwin ;; -m) echo arm64 ;; *) echo unknown ;; esac\n' > "$shim/uname"
    chmod +x "$shim/uname"
    printf '#!/bin/sh\nexit 0\n' > "$shim/xattr"; chmod +x "$shim/xattr"
    ( cd "$DEMO" && PATH="$shim:$PATH" \
      HOME="$QS_HOME" \
      TAPSTATE_VERSION="$VERSION" \
      TAPSTATE_BASE_URL="file://$CLI_STUB" \
      TAPSTATE_QUICKSTART_BASE_URL="file://$QS_STUB" \
        TAPSTATE_QUICKSTART_PREPARE_ONLY=1 \
      TAPSTATE_TELEMETRY_URL="$SINK_URL" \
      sh "$DEMO/quickstart.sh" >"$outf" 2>"$errf" )
    rm -rf "$shim"
  }

  qs_out="$(mktemp)"; qs_err="$(mktemp)"
  : > "$SINK_DIR/log"
  qs_run "$qs_out" "$qs_err"
  n_events="$(grep -c . "$SINK_DIR/log" 2>/dev/null | tr -d ' ')"

  # exactly one. The platform gate runs install.sh before the install does, so an event fired from
  # anywhere but the completed-install path doubles every quickstart install ever measured -- and the
  # doubling is invisible unless something counts the events of one whole run.
  if [ "$n_events" = "1" ]; then ok "a whole quickstart run produces exactly one install event"
  else bad "quickstart produced $n_events install event(s), expected exactly 1"; fi

  # the entry point must be distinguishable, or the two front doors cannot be compared at all
  if grep -q '"entrypoint":"quickstart"' "$SINK_DIR/log"; then ok "the event is tagged entrypoint=quickstart"
  else bad "event not tagged as quickstart: $(cat "$SINK_DIR/log")"; fi

  # the disclosure has to survive quickstart.sh dropping the installer's stdout. A disclosure written
  # to stdout disappears exactly here, on the path most first-time users take, while install-smoke's
  # own stderr case would still pass.
  if grep -qi 'anonymous install event' "$qs_err"; then
    ok "the disclosure survives the quickstart's dropped stdout"
  else
    bad "the disclosure never reached the user through the quickstart path"
  fi

  # the id lives in the demo directory, so the documented cleanup really does forget the installation
  id_here="$(find "$DEMO" -name '.installation-id' 2>/dev/null | head -1)"
  if [ -n "$id_here" ]; then ok "the installation id is inside the demo directory"
  else bad "no installation id under the demo directory -- it was written somewhere rm -rf will not reach"; fi

  # and it is the ONLY one: nothing was written where the documented cleanup cannot reach. Searched in
  # the sandboxed HOME, which is where install.sh puts things when the quickstart's
  # TAPSTATE_INSTALL_DIR seam is absent. The previous form of this case searched the demo directory
  # AFTER rm -rf had removed it, so it could never return anything and therefore could never fail --
  # it passed identically whether the product behaved or not.
  stray="$(find "$QS_HOME" -name '*installation*' 2>/dev/null | head -1)"
  if [ -z "$stray" ]; then ok "the installer writes no identifier outside the demo directory"
  else bad "an identifier was written outside the demo directory, where rm -rf will not reach: $stray"; fi

  demo_parent="$(dirname "$DEMO")"
  rm -rf "$demo_parent"
  left="$(find "$demo_parent" "$QS_HOME" -name '*installation*' 2>/dev/null | head -1)"
  if [ -z "$left" ]; then ok "rm -rf of the demo directory leaves no identifier anywhere"
  else bad "an identifier survived rm -rf of the demo directory: $left"; fi
  rm -rf "$QS_HOME"

  rm -f "$qs_out" "$qs_err"
  stop_sink
fi

# --- the harness itself must not report installs -----------------------------------------------------
# The subject of this case is one line at the top of this file, and losing that line is silent: the
# suite stays green while every case in it posts a forged install to the production endpoint.
case "${TAPSTATE_TELEMETRY_URL:-}" in
  "")             bad "the suite runs the installer with no endpoint override -- every case posts a real install event" ;;
  *tapstate.dev*) bad "the suite points the installer at the production endpoint: $TAPSTATE_TELEMETRY_URL" ;;
  *)              ok  "the suite's own install events go nowhere near the production endpoint" ;;
esac

# --- summary ----------------------------------------------------------------------------------------
echo
printf '\033[1mquickstart smoke: %d passed, %d failed\033[0m\n' "$PASS" "$FAIL"
[ "$FAIL" -eq 0 ]
