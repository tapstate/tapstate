#!/bin/sh
#
# tapstate quickstart — brings up the local demo from an empty directory: it downloads the compose stack,
# and the platform's CLI. The server image supplies the connectors. The script initializes storage,
# and runs the demo pipeline.
#
# Usage, either form:
#
#   curl -sSL <base>/quickstart.sh | sh
#
# Piped, the script takes a directory of its own (./tapstate-demo) so everything it adds stays inside
# one removable directory. Download-then-run works the same and is the form to pick when you want to
# read the script first, re-run it, or inspect a failure -- the saved file marks the directory to
# work in, so nothing nests:
#
#   mkdir tapstate-demo && cd tapstate-demo
#   curl -fLO <base>/quickstart.sh
#   sh quickstart.sh
#
# It never uses sudo, never edits a shell rc, and installs the CLI in place (./tapstate, not on PATH), so
# `rm -rf` of this directory removes everything it added. An unsupported platform fails before anything is
# fetched, leaving this directory as you found it.
#
# Environment seams:
#   TAPSTATE_QUICKSTART_BASE_URL  where install.sh, the compose file, and the seed SQL are fetched from.
#   TAPSTATE_BASE_URL             CLI release base, passed through to install.sh.
#   TAPSTATE_VERSION              pin the CLI version (default: the pinned CLI_VERSION below).
#   TAPSTATE_ADMIN_USER / TAPSTATE_ADMIN_PASSWORD  credentials for non-interactive runs.
#   TAPSTATE_QUICKSTART_PREPARE_ONLY  stop after preparing the directory, before Docker (used by tests).
#
# POSIX sh, no bashisms. All work is inside main().
set -eu

# The CLI release this quickstart installs. install.sh's own default resolves /releases/latest, and
# GitHub fills that only from full releases -- the CLI ships as a prerelease, so that lookup finds
# nothing and install.sh refuses, which would strand the quickstart at the CLI step on a clean machine.
# Pin it here to match the image version. This must
# match the version in pom.xml; quickstart-smoke.sh fails the build when the two drift apart.
CLI_VERSION="0.10.2"
local_op_context=
local_op_deadline=

die() {
    printf 'quickstart: %s\n' "$1" >&2
    exit 1
}

# Download $1 to the file $2 with whichever of curl / wget is present.
#
# The transfer lands in $2.part and is moved into place only once it has completed, so an interrupted
# one leaves nothing at the real path. That matters more than it reads: callers guard on existence
# alone, so a partial file sitting at the real path is read as "already have it" by every later run,
# and the corrupt result surfaces steps downstream with nothing naming the cause.
#
# Attempts resume the partial rather than restarting it -- a link that drops once on a 50 MB download
# tends to drop again, and restarting from zero each time can make no progress at all. The last
# attempt starts clean instead, which is the only way past a server that cannot serve ranges, or a
# .part that is already complete because a run was killed between the transfer and the move.
#
# It reports and returns non-zero rather than exiting, so the caller decides: under `set -e` an
# unguarded call ends the run exactly as it did before, and a caller that can do without the file
# keeps its own `|| ...`.
fetch() {
    _part="$2.part"
    _try=0
    # Two failures this download used to have, and they are the same failure wearing different
    # clothes: it said nothing while it worked, and it said nothing while it was dead.
    #
    # Silence was the whole user experience of the first step anyone takes with this product. The
    # binary is tens of megabytes; on an ordinary connection that is a minute or more of a terminal
    # that has printed nothing since the disclosure line, and the reader's only move is to guess
    # whether it is working. Measured: someone waited two minutes and then asked whether it had hung.
    # It had not.
    #
    # And there was no timeout of any kind, so a transfer that stalled outright hung forever and
    # looked EXACTLY like one that was merely slow. Two states that want opposite reactions, rendered
    # identically.
    #
    # So: show progress where a person is watching, and fail a dead transfer rather than hanging on
    # it. The speed floor is deliberately far below any working connection -- 1 KB/s averaged over 15
    # seconds -- because the job is to end a transfer that is not moving, NOT to punish a slow one.
    # A flat --max-time would do the opposite and cut off exactly the slow-but-working case that
    # needs the patience.
    #
    # That floor is curl's. wget has no minimum-rate option, so its path is an idle timeout instead: it
    # ends a transfer that has delivered nothing at all for the same window. A server trickling a byte
    # at a time would keep it alive; a connection that has died would not, and a dead one is what this
    # exists to end. Its retries are capped at curl's three, because wget's own default is twenty, and
    # twenty read timeouts per attempt is a stall that ends long after the reader has given up on it.
    #
    # Progress goes to stderr and only when stderr is a terminal. The quickstart drops this script's
    # stdout but shows its stderr, so a person piping the one-liner sees the bar; a log, a CI run and
    # anything reading the output stay byte-for-byte as quiet as before.
    #
    # wget's bar is --show-progress, which GNU wget only grew in 1.16; an older one (RHEL/CentOS 7
    # ships 1.14) rejects the flag and fails every attempt. It is asked for only when wget lists it,
    # so a wget that cannot draw the bar still downloads, quietly, as it did before.
    if [ -t 2 ]; then
        _curl_out="--progress-bar"; _wget_out="-q"
        if wget --help 2>&1 | grep -q -- '--show-progress'; then
            _wget_out="-q --show-progress"
        fi
    else
        _curl_out="-sS"; _wget_out="-q"
    fi
    # A local, not an environment variable: the smoke lifts this function out with sed and rewrites
    # the number so its case runs in seconds instead of minutes. Making it settable from outside would
    # put a knob on the shipped installer that exists only for a test.
    _stall_secs=15
    while [ "$_try" -lt 3 ]; do
        _try=$((_try + 1))
        [ "$_try" -lt 3 ] || rm -f "$_part"
        if command -v curl >/dev/null 2>&1; then
            # shellcheck disable=SC2086  # deliberately split: one flag or two, chosen just above
            curl -fL $_curl_out --retry 2 -C - \
                 --connect-timeout 20 --speed-limit 1024 --speed-time "$_stall_secs" \
                 "$1" -o "$_part" && { mv -f "$_part" "$2"; return 0; }
        elif command -v wget >/dev/null 2>&1; then
            # shellcheck disable=SC2086  # same
            wget $_wget_out -c --tries=3 --connect-timeout=20 --read-timeout="$_stall_secs" \
                 "$1" -O "$_part" && { mv -f "$_part" "$2"; return 0; }
        else
            die "neither curl nor wget is available to download $1."
        fi
    done
    printf 'quickstart: could not download %s -- %s attempts, the last from scratch.\n' "$1" "$_try" >&2
    # Only when there is one. A transfer that never opened leaves no .part, and promising a
    # resume of a file that is not there sends the reader looking for it.
    [ ! -f "$_part" ] || printf 'quickstart: what did arrive is kept at %s, so a later run resumes it.\n' "$_part" >&2
    return 1
}

# One number read out of the managed store, as a plain integer. A read that fails, or answers anything
# that is not a number, counts as zero: these are polled while the stack is still settling, and a
# half-started mongosh has to read as "not there yet" rather than abort the run.
read_number() {   # $1 = a mongosh expression evaluating to a number
    _c="$(docker compose exec -T mongo mongosh --quiet \
        'mongodb://mongo:27017/views?directConnection=true' \
        --eval "$1" 2>/dev/null | tr -d '[:space:]')"
    case "$_c" in ''|*[!0-9]*) _c=0 ;; esac
    printf '%s' "$_c"
}

# How many orders have been assembled and written.
count_orders() {
    read_number 'db.order_state.countDocuments()'
}

# How many shipments are sitting inside those orders, added up across every document.
#
# This is the reading that sees the second engine, and counting documents is not: an assembly wired to
# MySQL alone still writes five orders, each with an empty array, and a check on the document count
# calls that a success. What only the second engine can produce is elements inside the arrays, so that
# is what is counted. An order with no shipments has no array at all, hence the coalesce - a missing
# field is zero elements, not an error that reads as zero rows arrived.
count_embedded_shipments() {
    # The $-prefixed words here are Mongo aggregation operators and a field path, not shell expansions,
    # so the quoting is single on purpose.
    # shellcheck disable=SC2016
    read_number 'db.order_state.aggregate([{$group:{_id:null,n:{$sum:{$size:{$ifNull:["$shipments",[]]}}}}}]).toArray()[0]?.n ?? 0'
}

# Generate the demo workspace: two sources on different engines, and the one pipeline that assembles
# them into a single object. The addresses are compose service names because the connector runs inside
# the server container, where loopback is the server itself.
#
# There is no target here, and that is the point of the shape rather than an omission: declaring a view
# is the whole instruction to materialize it, so the pipeline names nowhere to write and the assembled
# documents land in the managed store the deployment already runs. A serve block would say where to
# write, which is a different thing - an exit into somebody else's system, not the query face.
#
# The two halves cannot be joined by either database: orders live in MySQL, shipments in PostgreSQL,
# and neither engine can see the other's table. That is what makes this worth demonstrating - it is not
# a view and not a join, and no single SQL statement anywhere can produce it.
generate_workspace() {
    mkdir -p work/source work/pipeline
    cat > work/source/orders_db.tap.yml <<'YAML'
version: tapstate/v1
kind: source
id: orders_db
connector: mysql
config: { host: mysql, port: 3306, database: appdb, username: root, password: secret }
mode: cdc
tables: [ orders ]
YAML
    # The second engine's source. Two settings are spelled differently from the MySQL source above, and
    # both are this connector's own spelling rather than a choice: the account is `user` where MySQL says
    # `username`, and a table is addressed by schema as well as by database. `mode: cdc` is what makes a
    # row inserted after the stack is up cross at all - a snapshot-only source would carry the seeded
    # rows and then nothing, which reads from outside as a demo that works.
    cat > work/source/fulfillment_db.tap.yml <<'YAML'
version: tapstate/v1
kind: source
id: fulfillment_db
connector: postgres
config: { host: postgres, port: 5432, database: appdb, schema: public, user: postgres, password: secret }
mode: cdc
tables: [ shipments ]
YAML
    # One pipeline over both sources. `from:` names each side under a short alias; the root is the order,
    # and each shipment is placed into an array on the order it belongs to.
    #
    # Three settings here are load-bearing and none is decoration. The child `key` identifies an element inside
    # the array is identified, so a shipment that is later updated or deleted moves the element it
    # belongs to rather than appending a second one. `primary_key` is how the materialized document is
    # addressed, and the run refuses without it. And `read_mode: snapshot_and_cdc` is what makes both
    # halves live: the seeded rows arrive by snapshot, and everything typed afterwards - into either
    # engine - arrives by change stream.
    cat > work/pipeline/order_pipeline.tap.yml <<'YAML'
version: tapstate/v1
kind: pipeline
id: order_pipeline
source: [ orders_db, fulfillment_db ]
settings: { read_mode: snapshot_and_cdc }
transforms:
  - id: assemble
    type: nest
    from: { order: orders, shipment: shipments }
    root:
      from: order
      key: [ id ]
      embed:
        - { from: shipment, on: { order_id: id }, as: array, path: shipments, key: [ id ] }
view:
  id: order_state
  from: assemble
  primary_key: id
YAML
}

# Closing instructions: how to watch the assembled object, exercise CDC on both engines, and remove
# everything. The teardown is printed because "back to a clean machine" is only honest if the images are
# called out too.
#
# Every wait printed here is bounded, and that is not tidiness. These lines are copied and pasted by
# somebody the script will never hear from again: an unbounded `until` returns in a second when the
# change arrives and hangs forever, silently, when it does not - and a recording of this demo cannot
# show that, because on the machine doing the recording it always returns. The bound is generous, taken
# for the slowest healthy machine rather than the fastest, so a normal run is never reported as a
# failure; when it does run out it says what was actually observed, which is what separates "nothing is
# arriving" from "this machine is slow": a count still at its starting value is the first, a count that
# moved and did not finish is the second.
# Wire an AI agent to this stack: a write-scoped machine token, and an MCP client configuration in
# tapstate-mcp.json that starts the sidecar with it. The agent then creates sources and pipelines itself.
#
# Optional by design. The demo has already succeeded when this runs, so nothing here fails the run: a
# step that cannot complete leaves agent_note saying why, and the browser and CLI paths stand on their
# own. The file name is the demo's own rather than .mcp.json, because a saved script run in place sits in
# the user's directory, and that name may already hold their configuration for something else.
#
# The sidecar ships as a jar unless a native one sits beside the CLI. A local Java 21 (or the native
# sidecar) runs it through `tapstate mcp`, and JAVA_HOME is written into the configuration because an
# agent launched from a desktop app does not inherit this shell's PATH. Without either, it runs on the
# server image's own Java, inside the server container's network namespace: the sidecar refuses plain
# HTTP to anything but loopback, and that namespace is where the server is loopback.
write_agent_config() {
    agent_config=tapstate-mcp.json
    agent_note=""
    server_url=http://127.0.0.1:8080
    # A token from an earlier run is kept while the server still accepts it. One it no longer accepts --
    # the store was wiped with down -v -- is replaced, rather than left to fail inside the agent.
    if [ -f "$agent_config" ]; then
        agent_token="$(sed -n 's/.*"TAPSTATE_TOKEN": *"\([^"]*\)".*/\1/p' "$agent_config" | head -n 1)"
        if [ -n "$agent_token" ] \
           && TAPSTATE_TOKEN="$agent_token" ./tapstate -c "$server_url" ls >/dev/null 2>&1; then
            return 0
        fi
    fi

    # The password travels in the environment, as everywhere else here, never as an argument.
    token_json="$(TAPSTATE_PASSWORD="$admin_pw" ./tapstate -c "$server_url" -u "$admin_user" \
        token create --scope write -o json 2>/dev/null)" || token_json=""
    agent_token="$(printf '%s' "$token_json" | tr -d '\n' \
        | sed -n 's/.*"token" *: *"\([A-Za-z0-9._~+\/=-]*\)".*/\1/p')"
    if [ -z "$agent_token" ]; then
        agent_note="no agent token could be created; make one yourself with: ./tapstate -c $server_url -u <username> token create --scope write"
        return 0
    fi

    # Every path below is written into JSON unescaped, so one that would need escaping is refused here.
    case "$PWD" in *\"*|*\\*)
        agent_note="this directory's path contains a quote or a backslash, so no agent configuration was written"
        return 0 ;;
    esac
    cli_link="$(readlink ./tapstate 2>/dev/null || true)"
    case "$cli_link" in
        "") cli_bin_dir="$PWD" ;;
        /*) cli_bin_dir="$(dirname "$cli_link")" ;;
        *)  cli_bin_dir="$PWD/$(dirname "$cli_link")" ;;
    esac
    libexec_dir=""
    if [ -d "$cli_bin_dir/../libexec" ]; then libexec_dir="$(cd "$cli_bin_dir/../libexec" && pwd -P)"; fi

    if [ -n "${JAVA_HOME:-}" ] && [ -x "$JAVA_HOME/bin/java" ]; then
        java_bin="$JAVA_HOME/bin/java"
    else
        java_bin="$(command -v java 2>/dev/null || true)"
    fi
    java_major=""; java_home=""
    if [ -n "$java_bin" ]; then
        java_props="$("$java_bin" -XshowSettings:properties -version 2>&1 || true)"
        java_major="$(printf '%s\n' "$java_props" | sed -n 's/^ *java\.specification\.version = \([0-9][0-9]*\).*/\1/p' | head -n 1)"
        java_home="$(printf '%s\n' "$java_props" | sed -n 's/^ *java\.home = //p' | head -n 1)"
    fi
    case "$java_home" in *\"*|*\\*) java_home="" ;; esac

    if [ -n "$libexec_dir" ] && [ -x "$libexec_dir/tapstate-mcp" ]; then
        agent_env=""
    elif [ -n "$java_major" ] && [ "$java_major" -ge 21 ] && [ -x "$java_home/bin/java" ]; then
        agent_env=",
        \"JAVA_HOME\": \"$java_home\""
    else
        agent_env=docker
    fi

    if [ "$agent_env" != docker ]; then
        agent_command="$PWD/tapstate"
        agent_args="\"mcp\", \"--server\", \"$server_url\", \"--allow-write\""
    else
        docker_bin="$(command -v docker)"
        server_container="$(docker compose ps --format '{{.Name}}' server 2>/dev/null | head -n 1)"
        case "$server_container" in
            ""|*[!A-Za-z0-9_.-]*)
                agent_note="the server container could not be named, so no agent configuration was written"
                return 0 ;;
        esac
        case "$libexec_dir" in *\"*|*\\*) libexec_dir="" ;; esac
        if [ -z "$libexec_dir" ] || [ ! -f "$libexec_dir/tapstate-mcp.jar" ]; then
            agent_note="the MCP sidecar was not found beside the CLI, so no agent configuration was written"
            return 0
        fi
        agent_command="$docker_bin"
        agent_args="\"run\", \"-i\", \"--rm\", \"--network\", \"container:$server_container\",
        \"-e\", \"TAPSTATE_TOKEN\", \"-v\", \"$libexec_dir:/opt/tapstate-mcp:ro\",
        \"--entrypoint\", \"java\", \"ghcr.io/tapstate/tapstate:${CLI_VERSION}\",
        \"-jar\", \"/opt/tapstate-mcp/tapstate-mcp.jar\", \"--server\", \"$server_url\", \"--allow-write\""
        agent_env=""
    fi

    # The token is a credential, so the file is created readable by this user alone, like .env.
    (
        umask 077
        cat > "$agent_config.tmp" <<EOF
{
  "mcpServers": {
    "tapstate": {
      "command": "$agent_command",
      "args": [$agent_args],
      "env": {
        "TAPSTATE_TOKEN": "$agent_token"$agent_env
      }
    }
  }
}
EOF
    ) && mv "$agent_config.tmp" "$agent_config" \
        || agent_note="the agent configuration could not be written to $agent_config"
}

print_next_steps() {
    demo_dir="$(basename "$PWD")"
    # Whole-directory removal is only ever offered for a directory this script made. Run in place --
    # a saved script executed where it sits -- the directory is the user's and holds their files, so
    # printing `rm -rf` on it puts a command that destroys unrelated work in front of someone who has
    # been told, correctly, that everything above was safe to copy.
    if [ "${demo_dir_is_ours:-no}" = yes ]; then
        removal_line="  cd .. && rm -rf $demo_dir  remove this directory (CLI, jars, workspace, agent configuration, .env signing key)"
    else
        removal_line="  this directory is yours, so nothing here removes it. What the quickstart added:
    tapstate tap versions/ mysql-init/ postgres-init/ work/ docker-compose.yml tapstate-mcp.json .env"
    fi
    # The agent block names the file only when there is one; otherwise it says why there is not, so the
    # option is never advertised over a configuration that was never written.
    if [ -z "${agent_note:-}" ]; then
        agent_lines="    1. Give your agent the Tapstate authoring skills. Without them it can write a pipeline that
       validates and runs but does not mean what you asked:
         npx --yes skills add tapstate/tapstate-skills
    2. Connect it: $agent_config in this directory starts Tapstate's MCP server with a write token.
         Claude Code:   claude --mcp-config $agent_config
         other agents:  copy its \"tapstate\" entry into the agent's MCP settings
    3. Ask it, for example:
         \"Create a pipeline that keeps a live copy of the shipments in fulfillment_db with only
          their id, carrier and status, start it, and tell me its status.\""
    else
        agent_lines="    Not set up: $agent_note"
    fi
    uri="mongodb://mongo:27017/views?directConnection=true"
    # How long a pasted wait keeps trying. Taken for the slowest healthy machine, not the fastest: a
    # single change crosses in about a second here, so a minute is not a guess at the duration but a
    # ceiling far above it - small enough that nobody sits in front of a hung terminal, large enough
    # that a loaded laptop is never told its working demo failed.
    cdc_wait_seconds=60
    cat <<EOF
quickstart: pipeline started. The stack is running.

What you have: one object per order, assembled out of two different databases. The orders are in
MySQL, their shipments are in PostgreSQL, and neither engine can see the other's table -- so this is
not a view and not a join. Tapstate keeps it fresh from both sides at once.

Three ways to use it:

  In the browser
    Open http://127.0.0.1:8080 on this machine and sign in with the administrator credentials you entered.
    From another computer, keep  ssh -N -L 127.0.0.1:18080:127.0.0.1:8080 <you>@<this host>  open
    and visit http://127.0.0.1:18080 instead.

  With your AI agent -- it creates and runs sources and pipelines for you
$agent_lines

  From the CLI -- for scripts, CI, and machines without a browser or an AI assistant
    ./tapstate -w work -c http://127.0.0.1:8080 -u <username>
    then, at the prompt:
      show collections                      three: the two sources, and views.order_state
      views.order_state.find({id:1})         one order, with its shipments inside it
      watch views.order_state {id:1}         the same object, redrawn as it changes
      status order_pipeline --watch          the pipeline behind it

See change-data-capture: change either database, watch the same object follow. Each wait below gives
up after ${cdc_wait_seconds}s, says what it saw, and answers non-zero -- so pasted into a script it
fails rather than passing quietly. It ends in \`false\` and not \`exit\` on purpose: \`exit\` would close
the shell you are standing in.

  # add a shipment in PostgreSQL -- it joins the array on order 1, which already has two
  docker compose exec postgres psql -U postgres -d appdb -c "INSERT INTO shipments VALUES (7,1,'ups','pending');"
  i=0; until docker compose exec -T mongo mongosh --quiet "$uri" --eval 'quit((db.order_state.findOne({id:1})?.shipments?.length ?? 0) >= 3 ? 0 : 1)'; do
    i=\$((i+1)); [ "\$i" -lt ${cdc_wait_seconds} ] || { echo "not assembled after ${cdc_wait_seconds}s; order 1 now holds \$(docker compose exec -T mongo mongosh --quiet "$uri" --eval 'print(db.order_state.findOne({id:1})?.shipments?.length ?? 0)') shipments (it started with 2). Look at: docker compose logs --tail 50 server"; break; }
    sleep 1
  done; [ "\$i" -lt ${cdc_wait_seconds} ] || false
  docker compose exec mongo mongosh --quiet "$uri" --eval 'db.order_state.find({id:1}).pretty()'

  # change the order itself in MySQL -- the parent column moves, the array stays where it is
  docker compose exec mysql mysql -uroot -psecret appdb -e "UPDATE orders SET customer='alicia' WHERE id=1;"
  i=0; until docker compose exec -T mongo mongosh --quiet "$uri" --eval 'quit(db.order_state.findOne({id:1})?.customer=="alicia"?0:1)'; do
    i=\$((i+1)); [ "\$i" -lt ${cdc_wait_seconds} ] || { echo "not updated after ${cdc_wait_seconds}s; order 1 still reads \$(docker compose exec -T mongo mongosh --quiet "$uri" --eval 'print(db.order_state.findOne({id:1})?.customer ?? "nothing")'). Look at: docker compose logs --tail 50 server"; break; }
    sleep 1
  done; [ "\$i" -lt ${cdc_wait_seconds} ] || false
  docker compose exec mongo mongosh --quiet "$uri" --eval 'db.order_state.find({id:1}).pretty()'

  # remove that shipment again -- the array shrinks back, in the same object
  docker compose exec postgres psql -U postgres -d appdb -c "DELETE FROM shipments WHERE id=7;"
  i=0; until docker compose exec -T mongo mongosh --quiet "$uri" --eval 'quit((db.order_state.findOne({id:1})?.shipments?.length ?? 0) <= 2 ? 0 : 1)'; do
    i=\$((i+1)); [ "\$i" -lt ${cdc_wait_seconds} ] || { echo "still there after ${cdc_wait_seconds}s; order 1 holds \$(docker compose exec -T mongo mongosh --quiet "$uri" --eval 'print(db.order_state.findOne({id:1})?.shipments?.length ?? 0)') shipments. Look at: docker compose logs --tail 50 server"; break; }
    sleep 1
  done; [ "\$i" -lt ${cdc_wait_seconds} ] || false

  # and a whole new order in MySQL, which arrives with no shipments yet
  docker compose exec mysql mysql -uroot -psecret appdb -e "INSERT INTO orders VALUES (6,'frank',60.00);"
  i=0; until docker compose exec -T mongo mongosh --quiet "$uri" --eval 'quit(db.order_state.countDocuments({id:6})?0:1)'; do
    i=\$((i+1)); [ "\$i" -lt ${cdc_wait_seconds} ] || { echo "order 6 did not arrive after ${cdc_wait_seconds}s; the view holds \$(docker compose exec -T mongo mongosh --quiet "$uri" --eval 'print(db.order_state.countDocuments())') orders (it started with 5). Look at: docker compose logs --tail 50 server"; break; }
    sleep 1
  done; [ "\$i" -lt ${cdc_wait_seconds} ] || false
  docker compose exec mongo mongosh --quiet "$uri" --eval 'db.order_state.find({id:6}).pretty()'

Reach the store from your own machine (optional -- the reads above go through the container):
  The store's port is not published, so nothing on your host can see it by default. To point a GUI or
  a driver at it, add  ports: ["127.0.0.1:27017:27017"]  to the mongo service in docker-compose.yml,
  re-run docker compose up -d, and connect with:
    mongodb://127.0.0.1:27017/views?directConnection=true
  Keep directConnection=true. This is a one-member replica set that registers its member under a name
  meaning something only inside the container, so a URI carrying replicaSet=rs0 makes the driver
  discover that name and dial an address on your own machine where nothing is listening.

Stop, and pick it up later (run in this directory):
  docker compose stop        stop the stack and keep its data (docker compose start resumes it)

Tear down -- this one is not reversible (run in this directory):
  docker compose down -v     stop the stack and delete its data (a re-run re-registers the connectors)
$removal_line
The pulled images remain; remove them with:  docker image rm <image>
EOF
}

admin_credentials_given() {
    [ -n "${TAPSTATE_ADMIN_USER:-}" ] && [ -n "${TAPSTATE_ADMIN_PASSWORD:-}" ]
}

# Fail before Docker starts anything when there is neither a terminal to ask in nor credentials to use.
# The questions themselves come later, once the server says whether an administrator already exists.
require_admin_credentials_source() {
    admin_credentials_given && return 0
    # In a subshell: a failed redirection on a special builtin such as `:` ends a non-interactive shell
    # outright, which would exit before die could say why.
    ( : 3<>/dev/tty ) 2>/dev/null \
        || die "enter administrator credentials in a terminal or set TAPSTATE_ADMIN_USER and TAPSTATE_ADMIN_PASSWORD."
}

# $1 = new       no administrator exists yet: the user chooses the credentials and confirms the password.
#      existing  an earlier run created one: the user enters its credentials, once.
read_admin_credentials() {
    if admin_credentials_given; then
        admin_user="$TAPSTATE_ADMIN_USER"
        admin_pw="$TAPSTATE_ADMIN_PASSWORD"
        return 0
    fi
    read_admin_terminal "$1" 3<>/dev/tty \
        || die "enter administrator credentials in a terminal or set TAPSTATE_ADMIN_USER and TAPSTATE_ADMIN_PASSWORD."
    if [ -z "$admin_user" ] || [ -z "$admin_pw" ]; then
        die "the administrator username and password are required."
    fi
}

read_admin_terminal() {
    if [ "$1" = new ]; then
        printf 'Create the administrator for this demo. Nothing is preset: you choose the credentials,\n' >&3
        printf 'and you sign in to the web UI with them. A re-run in this directory asks for them again.\n' >&3
        printf 'Choose a username for the new administrator [admin]: ' >&3
    elif [ "$1" = local ]; then
        printf 'Choose a username for the local administrator [admin]: ' >&3
    else
        printf 'This demo already has an administrator, created by an earlier run in this directory.\n' >&3
        printf "Enter the existing administrator's username [admin]: " >&3
    fi
    IFS= read -r admin_user <&3 || return 1
    admin_user="${admin_user:-admin}"
    if [ "$1" = existing ]; then
        read_hidden "Password: " || return 1
        admin_pw="$hidden"
        return 0
    fi
    while :; do
        read_hidden "Choose a password: " || return 1
        if [ -z "$hidden" ]; then
            printf 'The password cannot be empty.\n' >&3
            continue
        fi
        admin_pw="$hidden"
        read_hidden "Confirm the password: " || return 1
        [ "$hidden" = "$admin_pw" ] && return 0
        printf 'The passwords do not match. Try again.\n' >&3
    done
}

# Read one line from the terminal on fd 3 without echoing it, into $hidden.
read_hidden() {
    hidden=
    tty_settings="$(stty -g <&3)" || return 1
    trap 'stty "$tty_settings" <&3; exit 1' HUP INT TERM
    hidden_read=0
    if stty -echo <&3; then
        printf '%s' "$1" >&3
        IFS= read -r hidden <&3 || hidden_read=$?
    else
        hidden_read=1
    fi
    stty "$tty_settings" <&3 || hidden_read=1
    trap 'exit 1' HUP INT TERM
    printf '\n' >&3
    return "$hidden_read"
}

# $@ = the entries to wait for. TAPSTATE_QUICKSTART_WAIT_POLLS bounds the wait (default 300 polls, ten
# minutes at the default 2s): storage activation on a first start with cold disks has been measured at
# several minutes on a small VM, and a wait shorter than that fails a stack that is merely slow.
await_entry() {
    wait_polls="${TAPSTATE_QUICKSTART_WAIT_POLLS:-300}"
    case "$wait_polls" in
        ''|*[!0-9]*|0) die "TAPSTATE_QUICKSTART_WAIT_POLLS must be a whole number above zero." ;;
    esac
    i=0
    startup=
    entry=
    waiting_for_business=no
    while [ "$i" -lt "$wait_polls" ]; do
        if [ -n "$local_op_deadline" ] && [ "$(date +%s)" -ge "$local_op_deadline" ]; then
            die "The installation did not reach $* before the startup deadline."
        fi
        startup="$(quickstart_compose exec -T server curl -fsS --max-time 5 http://127.0.0.1:8080/auth/storage-entry 2>/dev/null \
            | jq -r '[.entry // "UNAVAILABLE", (.businessReady == true)] | join(":")')"
        entry="${startup%%:*}"
        for expected in "$@"; do
            if [ "$entry" = "$expected" ] && { [ "$expected" != LOGIN ] || [ "$startup" = LOGIN:true ]; }; then
                return 0
            fi
        done
        if [ -n "$local_op_context" ] && [ "$entry" = SETUP_REQUIRED ] && [ -n "${management_url:-}" ]; then
            if local_op_status=$(printf '{}' | setup_post /api/storage/status); then
                local_op_storage_status "$local_op_status"
            fi
        fi
        if [ "$startup" = LOGIN:false ] && [ "$waiting_for_business" = no ]; then
            printf 'quickstart: login is available; waiting for the business services to start\n'
            waiting_for_business=yes
        fi
        i=$((i + 1))
        sleep "$poll"
    done
    recovery="Inspect the startup logs with: docker compose logs --tail=80 server. After resolving the startup issue, rerun Quickstart from this directory to reuse your setup and data."
    if [ "$startup" = LOGIN:false ]; then
        die "login is available, but the business services did not finish starting. $recovery"
    fi
    die "the installation did not reach $* (last state: ${entry:-unavailable}). $recovery"
}

server_uses_gateway_network() {
    _compose_file="${local_op_base:-./docker-compose.yml}"
    [ -f "$_compose_file" ] || return 1
    awk '
        /^  server:[ \t]*$/ { in_server = 1; next }
        /^[^ \t#]/ || /^  [^ \t#]/ { in_server = 0 }
        in_server && /^[ \t]*network_mode:[ \t]*["'\'']?service:browser-gateway["'\'']?([ \t]*(#.*)?)?$/ { found = 1 }
        END { exit(found ? 0 : 1) }
    ' "$_compose_file"
}

recover_browser_gateway() {
    gateway_id="$(quickstart_compose ps -q browser-gateway 2>/dev/null)" || return 0
    [ -n "$gateway_id" ] || return 0
    server_id="$(quickstart_compose ps -q server 2>/dev/null)" || return 0
    [ -n "$server_id" ] || return 0
    server_mode="$(quickstart_docker inspect --format '{{.HostConfig.NetworkMode}}' "$server_id" 2>/dev/null)" || return 0
    recovery_service=""
    recovery_action=restart
    case "$server_mode" in
        "container:$gateway_id")
            recovery_service=server ;;
        container:*)
            recovery_service=server
            recovery_action=recreate ;;
        *)
            gateway_mode="$(quickstart_docker inspect --format '{{.HostConfig.NetworkMode}}' "$gateway_id" 2>/dev/null)" || return 0
            case "$gateway_mode" in
                "container:$server_id")
                    recovery_service=browser-gateway ;;
                container:*)
                    recovery_service=browser-gateway
                    recovery_action=recreate ;;
                *)
                    return 0 ;;
            esac ;;
    esac

    if [ "$recovery_action" = restart ]; then
        # Restarting whichever container owns the shared network namespace leaves its peer in the old one.
        server_net="$(quickstart_docker exec "$server_id" readlink /proc/1/ns/net 2>/dev/null)" || return 0
        gateway_net="$(quickstart_docker exec "$gateway_id" readlink /proc/1/ns/net 2>/dev/null)" || return 0
        [ "$server_net" != "$gateway_net" ] || return 0
        quickstart_compose restart --no-deps "$recovery_service" || return 0
    elif [ -n "$local_op_context" ]; then
        # Recreating the owning container changes its ID, so the joining peer must be recreated to re-bind.
        quickstart_compose up -d --wait --no-deps --no-build --pull never --force-recreate "$recovery_service" || return 0
    else
        quickstart_compose up -d --no-deps --force-recreate "$recovery_service" || return 0
    fi
    if [ "$recovery_service" = server ]; then
        if [ "$recovery_action" = recreate ]; then
            server_id="$(quickstart_compose ps -q server 2>/dev/null)" || return 0
            [ -n "$server_id" ] || return 0
        fi
        await_entry LOGIN
    fi

    # Wait for nginx to proxy requests in the shared namespace. The CLI still checks the host endpoint.
    gateway_attempt=1
    until quickstart_docker exec "$server_id" curl --noproxy 127.0.0.1 -fsS --max-time 2 \
        http://127.0.0.1:18080/healthz >/dev/null 2>&1; do
        [ "$gateway_attempt" -lt 5 ] || break
        gateway_attempt=$((gateway_attempt + 1))
        sleep "$poll"
    done
}

setup_post() {
    # The product's installation listener is reachable only inside the server container.
    response="$(quickstart_compose exec -T server curl -sS --max-time "${3:-90}" -w '\n%{http_code}' \
        -H 'Content-Type: application/json' --data-binary @- "$management_url$1")" || return 1
    status="${response##*
}"
    body="${response%
*}"
    if [ "$status" != 200 ]; then
        code="$(printf '%s' "$body" | jq -r '.code // empty' 2>/dev/null || true)"
        if [ "${2:-}" = profile ] && [ "$status" = 400 ]; then
            case "$code" in TS0210001|control.malformed-request) return 2 ;; esac
        fi
        printf 'quickstart: %s failed (HTTP %s%s)\n' "$1" "$status" "${code:+, $code}" >&2
        return 1
    fi
    printf '%s\n' "$body"
}

confirm_slow_cache() {
    printf '%s' "$1" | jq -r '
        .cacheProfile |
        "quickstart: CACHE ping median: \(.ping.p50Ms // "unavailable") ms (\(.ping.samples // 0)/\(.ping.target // 0) responses)",
        "quickstart: CACHE test write: \(.write.elapsedMs // "unavailable") ms"
    ' >&2
    ( : 3<>/dev/tty ) 2>/dev/null ||
        die "CACHE is slow. Rerun Quickstart in a terminal to review and confirm storage setup."
    { printf 'Continue with this CACHE? [y/N] ' >&3
      read -r answer <&3 || return 1; } 3<>/dev/tty
    case "$answer" in
        [yY]|[yY][eE][sS]) return 0 ;;
        *) return 1 ;;
    esac
}

configure_storage() {
    printf 'quickstart: configuring the bundled MongoDB\n'
    status_json="$(printf '{}' | setup_post /api/storage/status)" || die "could not read installation status"
    setup_phase=$(printf '%s' "$status_json" | jq -r .setupPhase)
    case "$setup_phase" in
        STORAGE_BOUND|COMPLETE)
            if [ -n "$local_op_context" ]; then
                local_op_storage_status "$status_json"
            fi
            return 0 ;;
    esac
    if [ -n "$local_op_context" ]; then
        printf '%s' "$status_json" | jq -e '
            (.setupPhase == "LOCAL_SETUP" or .setupPhase == "CONFIG_PREPARED")
            and ((.allowedActions // []) | index("storage.test") != null and index("storage.setup.commit") != null)
        ' >/dev/null || die "The original installation does not allow storage setup. Inspect it before retrying."
    fi
    setup="$(printf '%s' "$status_json" | jq -ce '
        def mongo($db): {kind: "MONGODB", database: $db, uri: ("mongodb://mongo:27017/" + $db + "?directConnection=true")};
        {operationId, generation: .setupGeneration, candidate: {
            configuration: mongo("tapstate_config"), cache: mongo("tapstate_cache"), master: mongo("views")
        }}')" || die "could not read the storage setup scope"
    test_request="$(printf '%s' "$setup" | jq -c '. + {layer: "CACHE"}')"
    test_result="$(printf '%s' "$test_request" | jq -c '. + {acceptCacheProfile: true}' \
        | setup_post /api/storage/test profile)" || {
        [ "$?" -eq 2 ] || die "could not test CACHE storage"
        test_result="$(printf '%s' "$test_request" | setup_post /api/storage/test)" \
            || die "could not test CACHE storage"
    }
    confirmed=false
    case "$(printf '%s' "$test_result" | jq -r '.cacheProfile.status // empty')" in
        PASSED|'') ;;
        SLOW)
            quickstart_prompt confirm_slow_cache "$test_result" || die "CACHE setup was declined. Rerun Quickstart to test again."
            confirmed=true ;;
        INSUFFICIENT_PING) die "CACHE returned too few ping responses. Check connectivity and rerun Quickstart." ;;
        ROLLBACK_UNCONFIRMED) die "CACHE test rollback was not confirmed. Verify that the test transaction ended before rerunning Quickstart." ;;
        *) die "CACHE storage test returned an unknown result" ;;
    esac
    stamp="$(printf '%s' "$test_result" | jq -er .testStamp)" || die "CACHE storage test returned no proof"
    # The commit waits on the store, and on a first start the store is the database initialising its files
    # beside two others doing the same: ten minutes, not ninety seconds. Local-op gives it whatever is left
    # of its own startup deadline.
    commit_max_time=600
    if [ -n "$local_op_context" ] && [ -n "${local_op_deadline:-}" ]; then
        commit_max_time=$((local_op_deadline - $(date +%s)))
        [ "$commit_max_time" -gt 0 ] || die "The installation did not reach storage setup before the startup deadline."
    fi
    printf '%s' "$setup" | jq -c --arg stamp "$stamp" --argjson confirmed "$confirmed" \
        '. + {testStamps: {CACHE: $stamp}} | if $confirmed then . + {confirmSlowCache: true} else . end' \
        | setup_post /api/storage/setup/commit '' "$commit_max_time" >/dev/null \
        || die "could not save the storage configuration"
}

# The key the server signs session tokens with. Without one it makes up a new key at every start, and
# every browser session ends with each restart. Generated once into .env beside the stack, where Compose
# reads it; a re-run keeps a key that is there. The file is held owner-only whether it is new or not,
# since a mode set at creation does not tighten a file that already existed.
ensure_session_signing_key() {
    if [ ! -e .env ]; then
        (umask 077 && : > .env) || die "could not create .env"
    fi
    # Group and other lose access; the owner's own bits are left alone, so a .env the user made read-only
    # stays read-only, and a re-run that only reads it still works.
    chmod go-rwx .env || die "could not make .env readable by this user alone"
    # Compose decides what the server receives -- its own .env syntax, quoting and comments -- so ask
    # Compose for the saved value rather than parse .env a second way here. A failed lookup stops the run;
    # it is never read as a blank key, so it cannot cause a saved key to be replaced.
    saved_compose="$(saved_compose_config)" || die "could not read the Compose configuration in this directory"
    signing_key="$(printf '%s' "$saved_compose" | jq -r "$signing_key_path // empty")" \
        || die "could not read the Compose configuration in this directory"
    if [ -z "$(printf '%s' "$signing_key" | tr -d '[:space:]')" ]; then
        signing_key="$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')"
        [ "${#signing_key}" -eq 64 ] || die "could not generate the session signing key"
        # Rewritten rather than appended: every earlier assignment, however spaced, is dropped instead of
        # left beside the new one, and grep ends an unterminated last line, so the line before the key keeps
        # its value. The copy is a fresh file from mktemp, owner-only from the start; grep's 1 means no other
        # lines, anything above it a read that failed.
        env_tmp="$(mktemp .env.XXXXXX)" || die "could not save the session signing key"
        env_rc=0
        grep -v '^[[:space:]]*TAPSTATE_QUICKSTART_JWT_SECRET[[:space:]]*=' .env > "$env_tmp" || env_rc=$?
        if [ "$env_rc" -gt 1 ] || ! printf 'TAPSTATE_QUICKSTART_JWT_SECRET=%s\n' "$signing_key" >> "$env_tmp"; then
            rm -f "$env_tmp"
            die "could not save the session signing key"
        fi
        # Dropping lines cannot rewrite every form Compose accepts: a quoted value spread over several lines
        # keeps its closing line, and a line inside another variable's multi-line value is that value's
        # text, not an assignment. So the copy replaces .env only if Compose reads it back with the new key
        # and every other setting exactly as before; otherwise .env is left as it was.
        if ! candidate_compose="$(saved_compose_config --env-file "$env_tmp" 2>/dev/null)" \
            || [ "$(printf '%s' "$candidate_compose" | jq -r "$signing_key_path // empty")" != "$signing_key" ] \
            || [ "$(printf '%s' "$candidate_compose" | jq -S "del($signing_key_path)")" \
                != "$(printf '%s' "$saved_compose" | jq -S "del($signing_key_path)")" ]; then
            rm -f "$env_tmp"
            die "could not add the session signing key to .env, which holds an assignment of TAPSTATE_QUICKSTART_JWT_SECRET this script cannot rewrite; remove it from .env and run again"
        fi
        mv -f "$env_tmp" .env || { rm -f "$env_tmp"; die "could not save the session signing key"; }
    fi
    # A TAPSTATE_QUICKSTART_JWT_SECRET exported in this shell outranks .env, even when blank. The saved key
    # is kept either way; the run says the server will not be started with it.
    if [ -n "${TAPSTATE_QUICKSTART_JWT_SECRET+set}" ] && [ "$TAPSTATE_QUICKSTART_JWT_SECRET" != "$signing_key" ]; then
        printf '%s\n' "quickstart: TAPSTATE_QUICKSTART_JWT_SECRET is set in this shell and overrides the key in .env;" \
            "            unset it so browser sessions survive a restart." >&2
    fi
}

signing_key_path='.services.server.environment.TAPSTATE_CONTROL_AUTH_JWTSECRET'

# The Compose configuration as the saved files alone make it, without this shell's own
# TAPSTATE_QUICKSTART_JWT_SECRET; arguments go to Compose.
saved_compose_config() {
    (unset TAPSTATE_QUICKSTART_JWT_SECRET; docker compose "$@" config --format json)
}

stop_legacy_server_for_gateway_migration() {
    legacy_server_id="$(quickstart_compose ps -q server 2>/dev/null)" || return 0
    [ -n "$legacy_server_id" ] || return 0
    legacy_server_json="$(quickstart_docker inspect "$legacy_server_id" 2>/dev/null)" || return 0
    if printf '%s' "$legacy_server_json" | jq -e '
        (.[0] // .) | .State.Running and (
            any(.NetworkSettings.Ports["18080/tcp"][]?; .HostPort != null)
            or any(.HostConfig.PortBindings["18080/tcp"][]?; .HostPort != null)
        )' >/dev/null 2>&1; then
        quickstart_compose stop browser-gateway server \
            || die "could not stop legacy server containers before starting the browser gateway"
    fi
}

initialize_installation() {
    if server_uses_gateway_network; then
        # Server joins browser-gateway's network namespace, so the gateway container must exist
        # before a one-off `compose run --no-deps server` starts. Stop any running legacy server
        # that still owns the published 18080/tcp port so browser-gateway can bind it cleanly.
        if [ -n "$local_op_context" ]; then
            quickstart_compose up -d --wait --no-deps --no-build --pull never browser-gateway \
                || die "could not start the browser gateway before initialization"
        else
            stop_legacy_server_for_gateway_migration
            quickstart_compose up -d --no-deps browser-gateway \
                || die "could not start the browser gateway before initialization"
        fi
    fi
    # The volume path is read from the container environment.
    # shellcheck disable=SC2016
    quickstart_compose run --rm --no-deps -T --entrypoint sh server -ec '
        dir=$TAPSTATE_INSTALLATION_DIRECTORY
        if [ ! -d "$dir" ]; then
            java -jar /opt/tapstate/tapstate.jar installation --initialize "--tapstate.installation.directory=$dir"
        elif [ "$1" = strict ]; then
            test -s "$dir/stage.json"
        fi
    ' initialization "${1:-demo}" || die "could not initialize the local installation directory"
}

read_management_url() {
    # Read stage.json through the container-only installation channel.
    # shellcheck disable=SC2016
    management_url="$(quickstart_compose exec -T server sh -ec 'cat "$TAPSTATE_INSTALLATION_DIRECTORY/stage.json"' \
        | jq -er '.managementUrl | select(test("^http://127[.]0[.]0[.]1:[0-9]+$"))')" \
        || die "could not read the local installation address"
}

create_first_admin() {
    # Send the password over stdin and let jq quote both fields.
    printf '%s' "$admin_pw" | jq -Rs --arg username "$admin_user" '{username: $username, password: .}' \
        | setup_post /installation/first-admin >/dev/null \
        || die "could not create the first administrator"
}

local_op_usage() {
    cat <<'USAGE'
Usage: sh deploy/quickstart/quickstart.sh local-op --context NAME start
       sh deploy/quickstart/quickstart.sh local-op --context NAME start --published
       sh deploy/quickstart/quickstart.sh local-op --context NAME start --source-image sha256:ID --source-version VERSION
       sh deploy/quickstart/quickstart.sh local-op --context NAME stop|logs
USAGE
}

quickstart_docker() {
    if [ -z "$local_op_context" ]; then
        docker "$@"
    else
        local_op_run docker --context "$local_op_context" "$@"
    fi
}

quickstart_compose() {
    if [ -z "$local_op_context" ]; then
        docker compose "$@"
    else
        # The demo's session signing key is the demo's alone: one exported in this shell for it is not
        # handed to the local OP server, which the empty env file already keeps from reading .env.
        (unset TAPSTATE_QUICKSTART_JWT_SECRET
         quickstart_docker compose --env-file /dev/null --project-directory "$TAPSTATE_LOCAL_OP_CHECKOUT" \
            -p tapstate-local-op -f "$local_op_base" -f "$local_op_overlay" "$@")
    fi
}

local_op_run() {
    local_op_remaining=15
    if [ -n "${local_op_deadline:-}" ]; then
        local_op_remaining=$((local_op_deadline - $(date +%s)))
        [ "$local_op_remaining" -gt 0 ] || return 124
    fi
    "$local_op_timeout" -k 1s "${local_op_remaining}s" "$@"
}

quickstart_prompt() {
    if [ -z "${local_op_deadline:-}" ]; then
        "$@"
    else
        local_op_prompt_started=$(date +%s)
        "$@" || return
        local_op_deadline=$((local_op_deadline + $(date +%s) - local_op_prompt_started))
    fi
}

local_op_version_gate() {
    if ! jq -en --arg v "$1" '
        $v | capture("^(?<major>0|[1-9][0-9]*)\\.(?<minor>0|[1-9][0-9]*)\\.(?<patch>0|[1-9][0-9]*)(?:-(?<pre>[0-9A-Za-z-]+(?:\\.[0-9A-Za-z-]+)*))?(?:\\+[0-9A-Za-z-]+(?:\\.[0-9A-Za-z-]+)*)?$")
        | select((.pre // "" | split(".") | any(test("^0[0-9]+$"))) | not)
        | .major != "0" or (.minor | length) > 1 or .minor == "9" and (.patch != "0" or .pre == null)
    ' >/dev/null; then
        die "Tapstate version ${1:-unknown} for $2 is unsupported. The minimum is 0.9.0."
    fi
}

local_op_diagnostic() {
    [ "$1" -eq 0 ] && return
    printf 'local-op: %s failed for tapstate-local-op (last entry: %s). Inspect the project:\n' \
        "$local_op_stage" "${entry:-unavailable}" >&2
    printf '  TAPSTATE_LOCAL_OP_CHECKOUT="%s" TAPSTATE_LOCAL_OP_IMAGE=%s docker --context "%s" compose --env-file /dev/null --project-directory "%s" -p tapstate-local-op -f "%s" -f "%s" ps -a\n' \
        "$TAPSTATE_LOCAL_OP_CHECKOUT" "$TAPSTATE_LOCAL_OP_IMAGE" "$local_op_context" "$TAPSTATE_LOCAL_OP_CHECKOUT" "$local_op_base" "$local_op_overlay" >&2
    printf 'Use the same command with logs --tail 80 instead of ps -a for service logs.\n' >&2
    return 0
}

local_op_resources() {
    local_op_containers='[]'
    local_op_ids=$(quickstart_docker ps -aq --filter 'label=com.docker.compose.project=tapstate-local-op')
    if [ -n "$local_op_ids" ]; then
        # Docker emits one hex ID per line.
        # shellcheck disable=SC2086
        local_op_containers=$(quickstart_docker inspect $local_op_ids)
    fi
    printf '%s' "$local_op_containers" | jq -e --arg base "$local_op_base,$local_op_overlay" '
        all(.[]; . as $container | .Config.Labels as $labels
            | $labels["com.docker.compose.project.config_files"] == $base
            and (if $labels["com.docker.compose.service"] == "server" then
                 any($container.Mounts[]; .Type == "volume" and .Name == "tapstate-local-op_tapstate-quickstart-installation" and .Destination == "/var/lib/tapstate")
             elif $labels["com.docker.compose.service"] == "mongo" then
                 any($container.Mounts[]; .Type == "volume" and .Name == "tapstate-local-op_tapstate-quickstart-mongo" and .Destination == "/data/db")
             else $labels["com.docker.compose.service"] == "browser-gateway" end))
        and ([.[] | select(.Config.Labels["com.docker.compose.oneoff"] == "False") |
              .Config.Labels["com.docker.compose.service"]] | group_by(.) | all(length == 1))
    ' >/dev/null || die "tapstate-local-op contains services from a different configuration."
    for local_op_resource in tapstate-quickstart-installation tapstate-quickstart-mongo; do
        local_op_name=tapstate-local-op_$local_op_resource
        local_op_found=$(quickstart_docker volume ls -q --filter "name=^$local_op_name$")
        [ -n "$local_op_found" ] || continue
        quickstart_docker volume inspect "$local_op_name" | jq -e --arg dir "$TAPSTATE_LOCAL_OP_CHECKOUT" --arg name "$local_op_resource" '
            .[0].Labels | .["com.docker.compose.project"] == "tapstate-local-op"
            and .["com.docker.compose.volume"] == $name
            and .["io.tapstate.local-op.checkout"] == $dir
        ' >/dev/null || die "Cannot verify ownership of $local_op_name."
    done
    local_op_found=$(quickstart_docker network ls -q --filter 'name=^tapstate-local-op_default$')
    if [ -n "$local_op_found" ]; then
        quickstart_docker network inspect tapstate-local-op_default | jq -e --arg dir "$TAPSTATE_LOCAL_OP_CHECKOUT" '
            .[0].Labels | .["com.docker.compose.project"] == "tapstate-local-op"
            and .["com.docker.compose.network"] == "default"
            and .["io.tapstate.local-op.checkout"] == $dir
        ' >/dev/null || die "Cannot verify ownership of tapstate-local-op_default."
    fi
    local_op_server=$(printf '%s' "$local_op_containers" | jq -c '[.[] |
        select(.Config.Labels["com.docker.compose.service"] == "server" and .Config.Labels["com.docker.compose.oneoff"] == "False")][0]')
}

local_op_image() {
    quickstart_docker image inspect "$1" --format '{{json .}}' |
        jq -ce '{id:.Id, version:.Config.Labels["org.opencontainers.image.version"], os:.Os, arch:.Architecture}'
}

local_op_read_entry() {
    local_op_run curl --noproxy '*' -fsS --max-time 3 http://127.0.0.1:8080/auth/storage-entry
}

local_op_storage_status() {
    case "$(printf '%s' "$1" | jq -r '.businessPhase // empty' 2>/dev/null)" in
        CLEANUP_REQUIRED)
            die "Storage cleanup is unconfirmed. Inspect the original installation before retrying." ;;
        UNAVAILABLE|FAILED)
            if printf '%s' "$1" | jq -e '(.allowedActions // []) | index("storage.setup.activate")' >/dev/null; then
                die "The original storage activation needs attention. Follow docs/storage/README.md to review and explicitly resume the original installation."
            fi
            die "The original storage setup is unavailable. Inspect it before retrying." ;;
    esac
}

local_op_gateway_ready() {
    local_op_gateway_id=$(quickstart_compose ps -q browser-gateway)
    [ -n "$local_op_gateway_id" ] || die "Browser gateway is not running."
    if server_uses_gateway_network; then
        local_op_binding=$(quickstart_docker inspect --format '{{.HostConfig.NetworkMode}}' "$local_op_server_id")
        if [ "$local_op_binding" != "container:$local_op_gateway_id" ]; then
            quickstart_compose up -d --wait --no-deps --no-build --pull never --force-recreate server
            local_op_server_id=$(quickstart_compose ps -q server)
            [ "$(quickstart_docker inspect --format '{{.HostConfig.NetworkMode}}' "$local_op_server_id")" = "container:$local_op_gateway_id" ] ||
                die "Server is attached to a different browser gateway."
            await_entry LOGIN
        fi
    else
        local_op_binding=$(quickstart_docker inspect --format '{{.HostConfig.NetworkMode}}' "$local_op_gateway_id")
        if [ "$local_op_binding" != "container:$local_op_server_id" ]; then
            quickstart_compose up -d --wait --no-deps --no-build --pull never --force-recreate browser-gateway
            local_op_gateway_id=$(quickstart_compose ps -q browser-gateway)
            [ "$(quickstart_docker inspect --format '{{.HostConfig.NetworkMode}}' "$local_op_gateway_id")" = "container:$local_op_server_id" ] ||
                die "Browser gateway is attached to a different server."
        fi
    fi
    recover_browser_gateway
    local_op_server_net=$(quickstart_docker exec "$local_op_server_id" readlink /proc/1/ns/net)
    local_op_gateway_net=$(quickstart_docker exec "$local_op_gateway_id" readlink /proc/1/ns/net)
    [ "$local_op_server_net" = "$local_op_gateway_net" ] || die "Browser gateway network namespace does not match the server."
    while :; do
        local_op_state=$(local_op_read_entry 2>/dev/null) || local_op_state=
        if printf '%s' "$local_op_state" | jq -e '.mode == "OP" and .entry == "LOGIN" and .businessReady == true' >/dev/null 2>&1; then
            break
        fi
        [ "$(date +%s)" -lt "$local_op_deadline" ] || die "The ordinary loopback endpoint did not become ready."
        sleep 1
    done
    local_op_runtime=$(local_op_run curl --noproxy '*' -fsS --max-time 3 http://127.0.0.1:8080/version | jq -r '.version // empty')
    [ "$local_op_runtime" = "$local_op_wanted_version" ] ||
        die "Loopback runtime reports ${local_op_runtime:-unknown}, expected $local_op_wanted_version."
}

local_op_main() {
    if [ "${1:-help}" = help ] && [ "$#" -le 1 ]; then
        local_op_usage
        return
    fi
    [ "$#" -ge 3 ] && [ "$1" = --context ] && [ -n "$2" ] || { local_op_usage >&2; return 2; }
    local_op_context=$2
    local_op_verb=$3
    shift 3
    local_op_published=ghcr.io/tapstate/tapstate@sha256:23f1c269dfce5a4d4606b9f6088dba0f037c5032135b1998bcae1b64c2729784
    local_op_selection=default
    local_op_selected=$local_op_published
    local_op_wanted_version=0.9.0
    case "$local_op_verb:$#" in
        start:0|stop:0|logs:0) ;;
        start:1)
            [ "$1" = --published ] || { local_op_usage >&2; return 2; }
            local_op_selection=published ;;
        start:4)
            [ "$1" = --source-image ] && [ "$3" = --source-version ] || { local_op_usage >&2; return 2; }
            printf '%s\n' "$2" | grep -Eq '^sha256:[0-9a-f]{64}$' || die "Supply the immutable local image ID."
            local_op_selection=source
            local_op_selected=$2
            local_op_wanted_version=$4 ;;
        *) local_op_usage >&2; return 2 ;;
    esac
    local_op_timeout=$(command -v timeout || command -v gtimeout) ||
        die "GNU timeout is required (coreutils on macOS)."
    command -v jq >/dev/null || die "jq is required."
    if [ "$local_op_selection" = source ]; then
        local_op_version_gate "$local_op_wanted_version" "$local_op_selected"
    fi
    local_op_endpoint=$(local_op_run docker context inspect "$local_op_context" --format '{{.Endpoints.docker.Host}}') ||
        die "Cannot inspect Docker context $local_op_context."
    case "$local_op_endpoint" in
        unix:///*) ;;
        *) die "Select a local Unix Docker context." ;;
    esac
    quickstart_docker info --format '{{.ServerVersion}}' >/dev/null ||
        die "Docker must already be running in $local_op_context."

    TAPSTATE_LOCAL_OP_CHECKOUT=$(CDPATH='' cd -- "$(dirname "$0")" && pwd -P)
    TAPSTATE_LOCAL_OP_IMAGE=$local_op_selected
    COMPOSE_REMOVE_ORPHANS=false
    export TAPSTATE_LOCAL_OP_CHECKOUT TAPSTATE_LOCAL_OP_IMAGE COMPOSE_REMOVE_ORPHANS
    local_op_base=$TAPSTATE_LOCAL_OP_CHECKOUT/docker-compose.yml
    local_op_overlay=$TAPSTATE_LOCAL_OP_CHECKOUT/docker-compose.local-op.yml
    [ -f "$local_op_base" ] && [ -f "$local_op_overlay" ] || die "Run local-op from a Tapstate checkout."
    local_op_stage='project preflight'
    trap 'local_op_diagnostic "$?"' EXIT
    local_op_resources
    local_op_previous_id=$(printf '%s' "$local_op_server" | jq -r '.Image // empty')
    if [ -n "$local_op_previous_id" ]; then
        local_op_previous=$(local_op_image "$local_op_previous_id") ||
            die "Cannot identify the existing server image $local_op_previous_id."
        local_op_version_gate "$(printf '%s' "$local_op_previous" | jq -r '.version // empty')" "$local_op_previous_id"
    fi
    case "$local_op_verb" in
        stop|logs)
            [ -n "$local_op_previous_id" ] || die "No identifiable server in tapstate-local-op."
            local_op_stage=$local_op_verb
            # Compose stops these in dependency order, so the grace periods add up: the server's 30s first,
            # then the gateway and MongoDB's 30s, with room left for the client itself.
            if [ "$local_op_verb" = stop ]; then
                local_op_deadline=$(( $(date +%s) + 90 ))
            fi
            quickstart_compose "$local_op_verb" server browser-gateway mongo
            return ;;
    esac

    if [ "$local_op_selection" = default ] && [ -n "$local_op_previous_id" ]; then
        local_op_default_id=$(local_op_image "$local_op_published" | jq -r .id)
        [ "$local_op_default_id" = "$local_op_previous_id" ] ||
            die "Select the existing source image explicitly or use start --published."
    fi
    command -v nc >/dev/null || die "nc is required to check the loopback port."
    if ! printf '%s' "$local_op_containers" | jq -e 'any(.[];
        .State.Running
        and .Config.Labels["com.docker.compose.oneoff"] == "False"
        and (.Config.Labels["com.docker.compose.service"] == "server"
             or .Config.Labels["com.docker.compose.service"] == "browser-gateway")
        and any(.NetworkSettings.Ports["18080/tcp"][]?; .HostIp == "127.0.0.1" and .HostPort == "8080"))' >/dev/null &&
        local_op_run nc -z -w 1 127.0.0.1 8080 >/dev/null 2>&1; then
        die "127.0.0.1:8080 is occupied by another listener."
    fi
    if [ "$local_op_selection" = source ]; then
        [ -n "$local_op_previous_id" ] || die "Start and initialize the published environment before selecting a source image."
        if [ "$local_op_previous_id" != "$local_op_selected" ]; then
            local_op_read_entry | jq -e '.mode == "OP" and .entry == "LOGIN" and .businessReady == true' >/dev/null ||
                die "Start the existing image and complete installation before switching to a different source image."
        fi
    elif ! local_op_image "$local_op_selected" >/dev/null 2>&1; then
        local_op_stage='pulling the pinned published server image'
        docker --context "$local_op_context" pull --platform linux/arm64 "$local_op_selected"
    fi
    local_op_meta=$(local_op_image "$local_op_selected") || die "Cannot inspect selected image $local_op_selected."
    local_op_actual_version=$(printf '%s' "$local_op_meta" | jq -r '.version // empty')
    local_op_version_gate "$local_op_actual_version" "$local_op_selected"
    [ "$local_op_actual_version" = "$local_op_wanted_version" ] ||
        die "Image $local_op_selected reports $local_op_actual_version, expected $local_op_wanted_version."
    printf '%s' "$local_op_meta" | jq -e '.os == "linux" and .arch == "arm64"' >/dev/null ||
        die "The verified recipe requires linux/arm64 images."
    local_op_selected_id=$(printf '%s' "$local_op_meta" | jq -r .id)
    [ "$local_op_selection" != source ] || [ "$local_op_selected_id" = "$local_op_selected" ] ||
        die "Docker selected a different local image ID."

    local_op_stage='resolving pinned dependencies'
    local_op_dependencies=$(quickstart_compose config --format json | jq -er '.services.mongo.image, .services["browser-gateway"].image')
    for local_op_dependency in $local_op_dependencies; do
        if ! quickstart_docker image inspect "$local_op_dependency" >/dev/null 2>&1; then
            docker --context "$local_op_context" pull --platform linux/arm64 "$local_op_dependency"
        fi
    done

    local_op_deadline=$(( $(date +%s) + 180 ))
    poll=1
    switching=no
    if [ -z "$local_op_previous_id" ]; then
        local_op_stage='initializing the installation directory'
        initialize_installation strict
    else
        local_op_stage='checking the original installation directory'
        quickstart_docker cp "$(printf '%s' "$local_op_server" | jq -r .Id):/var/lib/tapstate/installation/stage.json" - |
            tar -xOf - | jq -e '.installationId != null and .operationId != null' >/dev/null ||
            die "The original installation stage is unavailable. Preserve its volume."
        if [ "$local_op_previous_id" != "$local_op_selected_id" ]; then
            switching=yes
        fi
        if server_uses_gateway_network && printf '%s' "$local_op_server" | jq -e '
            .State.Running and (
                any(.NetworkSettings.Ports["18080/tcp"][]?; .HostPort != null)
                or any(.HostConfig.PortBindings["18080/tcp"][]?; .HostPort != null)
            )' >/dev/null; then
            local_op_stage='stopping legacy containers before gateway migration'
            quickstart_compose stop browser-gateway server
        fi
    fi
    local_op_stage='starting MongoDB and server'
    quickstart_compose up -d --wait --no-build --pull never mongo browser-gateway server
    local_op_server_id=$(quickstart_compose ps -q server)
    [ -n "$local_op_server_id" ] && [ "$(quickstart_docker inspect --format '{{.Image}}' "$local_op_server_id")" = "$local_op_selected_id" ] ||
        die "The running server image does not match $local_op_selected_id."

    local_op_stage='checking the original installation state'
    if [ "$local_op_selection" = source ] || [ "$switching" = yes ]; then
        await_entry LOGIN
    else
        await_entry SETUP_REQUIRED FIRST_ADMIN_REQUIRED LOGIN
        if [ "$entry" != LOGIN ]; then
            read_management_url
        fi
        if [ "$entry" = SETUP_REQUIRED ]; then
            configure_storage
            await_entry FIRST_ADMIN_REQUIRED LOGIN
        fi
        if [ "$entry" = FIRST_ADMIN_REQUIRED ]; then
            local_op_stage='creating the first administrator'
            quickstart_prompt read_admin_credentials local
            create_first_admin
            await_entry LOGIN
        fi
    fi
    local_op_stage='verifying the ordinary loopback endpoint'
    local_op_gateway_ready
    printf 'tapstate-local-op is ready (Tapstate %s, image %s).\n' "$local_op_runtime" "$local_op_selected_id"
    if [ "$local_op_selection" = source ]; then
        printf 'Backend HTTP: http://127.0.0.1:8080\n'
    else
        printf 'Open http://127.0.0.1:8080/login in your browser.\n'
    fi
}

main() {
    # The piped form has no saved file and no stack beside it, so it takes a directory of its own --
    # everything this script adds must stay inside one removable directory. Either marker file says
    # "work here": the saved script is the download-then-run form, the compose file is a re-run of an
    # earlier one (piped re-runs land back in the same directory rather than nesting a second).
    # Whether this directory is ours decides what the teardown may offer. Working in place is a
    # supported form -- a saved script run where it sits -- and there the directory is the user's, with
    # their files in it.
    demo_dir_is_ours=no
    if [ ! -f ./quickstart.sh ] && [ ! -f ./docker-compose.yml ]; then
        mkdir -p tapstate-demo
        cd tapstate-demo
        demo_dir_is_ours=yes
        printf 'quickstart: working in %s\n' "$PWD"
    fi

    # The whole product runs as a compose stack, so a machine without Docker is refused here, before
    # anything is downloaded -- an actionable sentence beats "docker: command not found" three
    # downloads later. The prepare-only test seam deliberately skips this: it exists to stop before
    # Docker, so it must not require it. The CLI alone needs neither; say where to get it.
    if [ -z "${TAPSTATE_QUICKSTART_PREPARE_ONLY:-}" ]; then
        command -v jq >/dev/null 2>&1 || die "jq is required to initialize the demo."
        command -v docker >/dev/null 2>&1 \
            || die "Docker is required to run the stack. Install Docker with the Compose v2 plugin, or install only the offline CLI:  curl -sSL https://install.tapstate.dev/cli | sh"
        docker compose version >/dev/null 2>&1 \
            || die "Docker is present but the Compose v2 plugin is not ('docker compose version' failed). Update Docker, or install only the offline CLI:  curl -sSL https://install.tapstate.dev/cli | sh"
    fi

    # Where the stack's assets come from: the same release the CLI is pinned to, derived from that pin
    # rather than named separately. A branch would keep moving after the release, handing a later user a
    # CLI frozen at one version beside a compose file from another -- a mismatch that shows up only on
    # their machine. Deriving it means the release tag decides both, and there is no step to remember.
    qbase="${TAPSTATE_QUICKSTART_BASE_URL:-https://raw.githubusercontent.com/tapstate/tapstate/v${CLI_VERSION}}"

    work="$(mktemp -d)"
    trap 'rm -rf "$work"' EXIT INT TERM

    # Platform gate: fetch install.sh into the throwaway work area and reuse its detection. This refuses
    # an unsupported platform (Windows shell, musl, unknown OS/arch) before anything is written into the
    # demo directory, and shares one copy of the uname mapping rather than duplicating it here.
    fetch "${qbase}/install/install.sh" "$work/install.sh"
    if ! platform="$(sh "$work/install.sh" --print-platform)"; then
        exit 1   # install.sh already said why (musl / Windows / unknown), pointing to WSL or source
    fi

    # After the platform gate, so an unsupported platform hears that first, and before the downloads: a
    # run with no terminal and no credentials in the environment cannot finish, and saying so now costs
    # nothing, where saying so after the CLI and the images has cost the user minutes.
    if [ -z "${TAPSTATE_QUICKSTART_PREPARE_ONLY:-}" ]; then
        require_admin_credentials_source
    fi

    # Fetch the stack into this directory, each asset only if absent, so a re-run neither re-downloads a
    # verified asset nor overwrites an edit the user made to it.
    #
    # Both seed directories are fetched, not just the one the demo pipeline reads. The compose file
    # mounts each of them, and a missing mount source is not an error Docker reports - it creates an
    # empty directory and starts a database with no demo data in it, which then fails much later as a
    # pipeline that reads nothing.
    mkdir -p mysql-init postgres-init
    # Fetched from the tag, then pinned to this script's own version. A release tag's tree carries the
    # previous release's pins by construction: the number is written into the tree inside the release
    # runner, which never commits, so the tag lands on the commit CI validated and that tree still says
    # the release before this one. The two files the install site serves are rewritten on the way out,
    # which is why the CLI installs correctly -- everything fetched from the tag afterwards is not, and
    # the compose file is the one of those that carries a version.
    #
    # Left as it shipped, the one-liner brings up the previous release's server under this release's
    # CLI. Measured on 0.4.1: a 0.4.1 CLI against a 0.3.0 server, whose discovery endpoint the newer
    # CLI cannot use, so the demo could not log in at all.
    #
    # An existing file is never rewritten -- a re-run keeps the stack it already has, and a compose the
    # user edited is theirs.
    if [ ! -f ./docker-compose.yml ]; then
        fetch "${qbase}/deploy/quickstart/docker-compose.yml" ./docker-compose.yml
        sed "s|image: ghcr.io/tapstate/tapstate:[^[:space:]]*|image: ghcr.io/tapstate/tapstate:${CLI_VERSION}|g" \
            ./docker-compose.yml > ./docker-compose.yml.pinned \
            && mv ./docker-compose.yml.pinned ./docker-compose.yml
        # The substitution is checked, not assumed. A compose file that writes the image reference any
        # other way leaves this a silent no-op, and a silent no-op here is the whole defect coming back
        # -- with a stack that starts, reports healthy, and runs the wrong server.
        left="$(grep -c "image: ghcr.io/tapstate/tapstate:${CLI_VERSION}" ./docker-compose.yml || true)"
        other="$(grep -c "image: ghcr.io/tapstate/tapstate:" ./docker-compose.yml || true)"
        if [ "$left" = 0 ] || [ "$left" != "$other" ]; then
            die "the compose file does not pin the server image the way this script expects; it would have started a server other than ${CLI_VERSION}"
        fi
    fi
    [ -f ./mysql-init/01-orders.sql ]        || fetch "${qbase}/deploy/quickstart/mysql-init/01-orders.sql" ./mysql-init/01-orders.sql
    [ -f ./postgres-init/01-shipments.sql ]  || fetch "${qbase}/deploy/quickstart/postgres-init/01-shipments.sql" ./postgres-init/01-shipments.sql

    # Install the CLI in place as ./tapstate, reusing install.sh wholesale (download, checksum, atomic
    # place). TAPSTATE_INSTALL_DIR here is the seam that keeps it out of PATH: `rm -rf` of this directory
    # removes it. install.sh's own stdout (a PATH hint that does not apply in place) is dropped; its
    # errors still surface and abort under set -e.
    if [ ! -x ./tapstate ]; then
        # TAPSTATE_ENTRYPOINT tells the install event which of the two front doors this was, so the
        # two paths can be compared. stdout stays dropped; the installer's disclosure is on stderr and
        # still reaches the user.
        TAPSTATE_INSTALL_DIR="$PWD" TAPSTATE_VERSION="${TAPSTATE_VERSION:-$CLI_VERSION}" \
            TAPSTATE_ENTRYPOINT=quickstart \
            sh "$work/install.sh" >/dev/null
        # A binary fetched by a browser carries macOS's quarantine attribute, which blocks it from running
        # until cleared; install.sh's atomic move preserves it. Strip it -- only on macOS, only if xattr
        # is present, and tolerating the case where the attribute was never set.
        case "$platform" in
            darwin-*) if command -v xattr >/dev/null 2>&1; then xattr -d com.apple.quarantine ./tapstate 2>/dev/null || true; fi ;;
        esac
    fi

    # Generate the demo workspace, unless one is already here: a re-run must not clobber edits the user
    # made to their resources.
    if [ ! -d work ]; then
        generate_workspace
    fi

    if [ -n "${TAPSTATE_QUICKSTART_PREPARE_ONLY:-}" ]; then
        return
    fi

    grep -q 'TAPSTATE_INSTALLATION_DIRECTORY:' docker-compose.yml \
        || die "this directory has an older demo Compose file. Run the installer from a new directory."

    # A Compose file is never rewritten, so one from before the key was passed to the server keeps working
    # but signs every browser out at each restart. Say so rather than replace the user's file, and write
    # no key that it would not read.
    if grep -q 'TAPSTATE_CONTROL_AUTH_JWTSECRET:' docker-compose.yml; then
        ensure_session_signing_key
    else
        printf '%s\n' "quickstart: this directory's Compose file does not pass the session signing key to the server," \
            "            so browser sessions end at each restart. For sessions that survive a restart, run the installer from a new directory." >&2
    fi
    initialize_installation
    docker compose up -d

    poll="${TAPSTATE_QUICKSTART_POLL_SECONDS:-2}"
    printf 'quickstart: waiting for the server\n'
    await_entry SETUP_REQUIRED FIRST_ADMIN_REQUIRED LOGIN
    # Ask only now: the server's state says whether the user is creating an administrator or entering
    # the one an earlier run created, and the questions differ.
    if [ "$entry" = LOGIN ]; then
        read_admin_credentials existing
    else
        read_admin_credentials new
    fi
    if [ "$entry" != LOGIN ]; then
        read_management_url
    fi
    if [ "$entry" = SETUP_REQUIRED ]; then
        configure_storage
        await_entry FIRST_ADMIN_REQUIRED LOGIN
    fi
    if [ "$entry" = FIRST_ADMIN_REQUIRED ]; then
        create_first_admin
        await_entry LOGIN
    fi

    recover_browser_gateway

    # Verify the image's registrations before applying the sources. A support-list entry alone
    # doesn't provide an installed connector.
    connectors="$(TAPSTATE_PASSWORD="$admin_pw" ./tapstate \
        -c http://127.0.0.1:8080 -u "$admin_user" connectors -o json)" \
        || die "could not read the connector registrations from the OP image"
    printf '%s\n' "$connectors" | jq -e \
        '[.connectors[] | select(.origin == "registered") | .id] |
         contains(["mongodb", "mysql", "postgres"])' >/dev/null \
        || die "the OP image must have MongoDB, MySQL, and PostgreSQL registered. Check the image version and server logs."

    # Apply and discover each source before applying the pipeline that reads its schema.
    repl_status=0
    repl_out="$(printf 'apply source/orders_db.tap.yml\napply source/fulfillment_db.tap.yml\ndiscover-schema orders_db\ndiscover-schema fulfillment_db\napply\nstart order_pipeline\nexit\n' \
        | TAPSTATE_PASSWORD="$admin_pw" ./tapstate -w work -c http://127.0.0.1:8080 -u "$admin_user" 2>&1)" || repl_status=$?
    # The status is taken beside the output rather than being left to `set -e`. As the bare assignment
    # it was, a CLI that exits non-zero ends the script AT this line: the print below never runs, the
    # `case` below it never runs, and everything the CLI said -- a refusal, a stack trace, ten frames of
    # it -- reaches the exit code and nowhere else. The one report of that shape blamed the CPU, and the
    # same silence was reproduced later on hardware where that could not be the cause.
    printf '%s\n' "$repl_out"
    case "$repl_out" in
        *TS0210002*|*control.auth-failed*|*cli.not-authenticated*|*TS0330021*)
            die "the CLI could not log in with those administrator credentials. Re-run with the ones you chose on the first run; if you no longer have them, start over with: docker compose down -v (in this directory; it deletes the demo's data), then run the installer again." ;;
    esac
    # Check both the session status and its diagnostics: a refusal now leaves the
    # REPL running but makes it exit 1, while older CLIs can still exit zero.
    # The verbs' own output carries the refusal's identity in one of two shapes. A failure the CLI can
    # name is a coded diagnostic and opens with `error: <code>`, the header every face of the CLI renders
    # failures with. A refusal whose response body carried no code has none to open with, and arrives as
    # the client's own sentence for it -- `The server refused ...` -- under the same indent a message
    # gets, with no header at all. That is the shape the reported registration refusal took, so a guard
    # reading the header alone would have let exactly that one through. Either shape means a verb the run
    # depends on did not take, and the run stops at it rather than half a minute later at the row count.
    #
    # START is intentionally refused for a pipeline already running on a re-run.
    # Remove only that adjacent code/message pair from the guard input, preserving
    # every other diagnostic (including another illegal transition). Keep the full
    # original output above so the exception never hides what the CLI actually said.
    # These are text renderings, not a machine-readable CLI status contract.
    #
    # The code is matched in both of its renderings. The CLI printed the legacy identity,
    # `lifecycle.illegal-transition`, until the product codes were migrated; it now prints the stable
    # one, TS0280001 (arch-tests' product-code-migrations.tsv maps the one to the other). Matching only
    # the legacy text let the migration turn every re-run of a running demo into "the CLI exited 1",
    # and the smoke stayed green because its fake CLI still spoke the old rendering. That is why the
    # live lane now re-runs the installer against the real CLI.
    verb_failures="$(printf '%s\n' "$repl_out" | awk '
        /error: (TS0280001|lifecycle[.]illegal-transition)$/ {
            if (pending != "") print pending
            pending = $0
            next
        }
        pending != "" {
            if ($0 == "  Cannot start a pipeline in state RUNNING.") {
                pending = ""
                next
            }
            print pending
            pending = ""
        }
        { print }
        END { if (pending != "") print pending }
    ')"
    # Only the normal refusal status can be explained by the removed START/RUNNING
    # diagnostic. An unexplained exit or a crash must still stop the run; any other
    # refusal left alongside the tolerated one is rejected by the text guard below.
    if [ "$repl_status" -ne 0 ] \
        && { [ "$repl_status" -ne 1 ] || [ "$verb_failures" = "$repl_out" ]; }; then
        die "the CLI exited $repl_status before the pipeline was started; its output is above"
    fi
    if printf '%s\n' "$verb_failures" | grep -q -e 'error: ' -e 'The server refused ' -e 'request failed: '; then
        die "a verb failed during pipeline setup; the CLI's output is above"
    fi

    # Snapshot verification, printed automatically: the demo's payoff is a real row count in the target,
    # not an "it should have worked". A fresh snapshot of the seeded rows is quick, but the read still
    # retries so a slow first run is not misreported as an empty target.
    echo 'quickstart: waiting for the two engines to be assembled into one object'
    seeded_orders=5      # rows the demo seed puts in MySQL
    seeded_shipments=6   # rows the demo seed puts in PostgreSQL, spread unevenly across four orders
    # Both halves are waited on, and both are named if the wait runs out. The second number is the one
    # that sees the second engine: an assembly wired to MySQL alone writes all five orders, each with an
    # empty array, so a check on the document count alone reports that as a success - and the half left
    # out would be the second engine, which is the whole reason there is a second one.
    orders=0; shipments=0; i=0
    while [ "$i" -lt 30 ]; do
        orders="$(count_orders)"
        shipments="$(count_embedded_shipments)"
        [ "$orders" -ge "$seeded_orders" ] && [ "$shipments" -ge "$seeded_shipments" ] && break
        i=$((i + 1)); sleep 2
    done

    # Falling out of that loop short is a failed run, and it has to be said with a non-zero exit. The
    # REPL above cannot say it: an interactive session does not end because one command was rejected,
    # so it exits 0 whether the verbs took or errored, and set -e sees nothing wrong. This count is the
    # only evidence the script has that a pipeline is moving data. The stack is left standing rather
    # than torn down -- the server log is the next thing to read, and a teardown would take it along.
    { [ "$orders" -ge "$seeded_orders" ] && [ "$shipments" -ge "$seeded_shipments" ]; } \
        || die "the two engines were not assembled (orders $orders of $seeded_orders, embedded shipments $shipments of $seeded_shipments); inspect it with: docker compose logs server"
    printf 'quickstart: %s orders from MySQL, each carrying its shipments from PostgreSQL -- %s of them, in one object per order\n' \
        "$orders" "$shipments"

    write_agent_config
    print_next_steps
}

if [ "${1:-}" = local-op ]; then
    shift
    local_op_main "$@"
else
    main "$@"
fi
