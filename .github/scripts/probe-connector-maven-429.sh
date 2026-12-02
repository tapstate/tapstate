#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
: "${TMPDIR:?Set TMPDIR to the task-owned temporary directory}"
export TMP="$TMPDIR" TEMP="$TMPDIR"
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
case_dir="$(mktemp -d "$TMPDIR/connector-429.XXXXXX")"
echo "Probe evidence: $case_dir"
version="$(sed -n 's|^distributionUrl=.*/apache-maven-\(.*\)-bin\.zip$|\1|p' .mvn/wrapper/maven-wrapper.properties)"
maven="$(find "${MAVEN_USER_HOME:-$HOME/.m2}/wrapper/dists/apache-maven-$version" -path '*/bin/mvn' -type f -print -quit)"
[[ -x "$maven" ]]
export PATH="$(dirname "$maven"):$PATH"
mvn -Dstyle.color=never --version | tee "$case_dir/version.log"
grep -Fq "Apache Maven $version (" "$case_dir/version.log"

export RUNNER_TEMP="$case_dir"
shared="$HOME/.m2/repository"
.github/scripts/ci-maven-cache.sh seed "$shared" "$RUNNER_TEMP/m2"
plugin=org/apache/maven/plugins/maven-clean-plugin/3.4.0/maven-clean-plugin-3.4.0.pom
rm "$RUNNER_TEMP/m2/$plugin"

python3 -u - "$case_dir/port" "$shared" "$plugin" > "$case_dir/http.log" 2>&1 <<'PY' &
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import sys
import threading

port_file, repository, plugin = sys.argv[1:]
plugin = "/" + plugin

class Handler(SimpleHTTPRequestHandler):
    remaining = 4
    lock = threading.Lock()
    transient = Path(port_file).with_name("transient")

    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=repository, **kwargs)

    def send_head(self):
        if self.path == plugin:
            with self.lock:
                limited = not self.transient.exists() or Handler.remaining > 0
                if self.transient.exists() and limited:
                    Handler.remaining -= 1
            if limited:
                self.send_error(429, "Too Many Requests")
                return None
        return super().send_head()

with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
    Path(port_file).write_text(str(server.server_port))
    server.serve_forever()
PY
server_pid=$!
trap 'kill "$server_pid" 2>/dev/null || true' EXIT
for attempt in {1..100}; do
    [[ ! -s "$case_dir/port" ]] || break
    kill -0 "$server_pid"
    sleep 0.05
done
port="$(cat "$case_dir/port")"
cat > "$case_dir/settings.xml" <<XML
<settings><mirrors><mirror>
  <id>central</id><mirrorOf>central</mirrorOf>
  <url>http://127.0.0.1:$port/</url>
</mirror></mirrors></settings>
XML
export MAVEN_ARGS="-s $case_dir/settings.xml -Dstyle.color=never"
install="$(awk '/name: Install the reactor without executing tests/{found=1; next} found && /run: /{sub(/^.*run: /,""); print; exit}' .github/workflows/real-connectors.yml)"
[[ "$install" == 'mvn -B -Dmaven.repo.local="$RUNNER_TEMP/m2" -DskipTests install' ]]
set +e
bash -ec "$install"$'\ntouch "$RUNNER_TEMP/witness-step-ready"' > "$case_dir/install.log" 2>&1
status=$?
set -e
if [[ "$status" -ne 0 && ! -e "$case_dir/witness-step-ready" ]] &&
   grep -E 'ERROR.*maven-clean-plugin:pom:3\.4\.0.*429' "$case_dir/install.log" &&
   grep -F "GET /$plugin HTTP/" "$case_dir/http.log" | grep -F ' 429 '; then
    echo "Baseline stopped before witness startup"
else
    tail -50 "$case_dir/install.log" >&2
    echo "Probe did not reproduce the expected failure (install exit: $status)." >&2
    exit 2
fi

# The original case stays red on the baseline. A candidate must also recover
# through the workflow's preparation and offline shard install.
workflow=.github/workflows/nightly-maven.yml
prepare="$(awk '/name: Resolve and verify Maven inputs/{found=1; next} found && /run: /{sub(/^.*run: /,""); print; exit}' "$workflow")"
[[ "$prepare" == 'bash .github/scripts/connector-maven-inputs.sh prepare' ]] || exit "$status"

if ! command -v timeout >/dev/null; then
    mkdir "$case_dir/bin"
    cat > "$case_dir/bin/timeout" <<'PYTHON'
#!/usr/bin/env python3
import subprocess
import sys

if sys.argv[1] == "--verbose":
    del sys.argv[1]
duration = sys.argv[2]
seconds = int(duration[:-1]) * {"m": 60, "s": 1}[duration[-1]]
try:
    sys.exit(subprocess.run(sys.argv[3:], timeout=seconds).returncode)
except subprocess.TimeoutExpired:
    sys.exit(124)
PYTHON
    chmod +x "$case_dir/bin/timeout"
    export PATH="$case_dir/bin:$PATH"
fi

mkdir "$case_dir/connector-maven"
mv "$case_dir/m2" "$case_dir/connector-maven/resolve"
# Give the candidate its own transfer failure, independent of baseline metadata.
marker="$case_dir/connector-maven/resolve/$plugin.lastUpdated"
if [[ -f "$marker" ]]; then
    mv "$marker" "$case_dir/baseline.lastUpdated"
fi
touch "$case_dir/transient"
export SOURCE_SHA="$(git rev-parse HEAD)" GITHUB_RUN_ID=probe GITHUB_OUTPUT="$case_dir/outputs"
if ! bash -ec "$prepare" > "$case_dir/prepare.log" 2>&1; then
    tail -50 "$case_dir/prepare.log" >&2
    exit 1
fi
grep -E 'ERROR.*maven-clean-plugin:pom:3\.4\.0.*429' "$case_dir/prepare.log"
grep -F "GET /$plugin HTTP/" "$case_dir/http.log" | grep -F ' 200 '
grep -Fx 'refreshed=true' "$GITHUB_OUTPUT"

mv "$case_dir/m2" "$case_dir/verified-m2"
bash .github/scripts/connector-maven-inputs.sh restore
MAVEN_ARGS="$MAVEN_ARGS -o" bash -ec "$install"$'\ntouch "$RUNNER_TEMP/witness-step-ready"' \
    > "$case_dir/candidate-install.log" 2>&1 || {
    tail -50 "$case_dir/candidate-install.log" >&2
    exit 1
}
test -f "$case_dir/witness-step-ready"
echo "Candidate recovered from HTTP 429 and completed the offline install before witness startup"
