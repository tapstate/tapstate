---
status: engineering-draft
publication: handoff
target: https://tapstate.dev/docs/local-op
---

# Run a single OP node locally

From a Tapstate checkout on an Apple Silicon Mac, start Docker Desktop and have
`jq`, `nc`, and GNU `timeout` (Homebrew `coreutils`, also named `gtimeout`)
on your PATH. The minimum supported Tapstate version is 0.9.0. Choose an
existing local Docker context. The example uses `desktop-linux`.

```sh
sh deploy/quickstart/quickstart.sh local-op --context desktop-linux start
```

The launcher selects the fixed Linux arm64 combination of Tapstate 0.9.0,
MongoDB 7.0.43, and Nginx 1.27.5-alpine. It fetches missing pinned images.
On first use, choose a local administrator when prompted. Once the launcher
reports ready, open [http://127.0.0.1:8080/login](http://127.0.0.1:8080/login)
and sign in. The setup listener stays inside the server container.

```sh
sh deploy/quickstart/quickstart.sh local-op --context desktop-linux logs
sh deploy/quickstart/quickstart.sh local-op --context desktop-linux stop
```

All commands use the `tapstate-local-op` Compose project. Use the same checkout
and context to restart it with the original start command. Stopping preserves
both named volumes and the account. You can still read logs after stopping.
After an interrupted setup, start from the same checkout and context so that the
server can resume the original installation. If it reports a failed activation,
follow the [OP storage guide](storage/README.md) for the original operation.

Run the launcher checks independently with `bash deploy/quickstart/local-op-test.sh`.
They use local fixtures and do not start containers.

## Check a failed start

Startup allows 180 seconds of machine work once the images are available.
Stopping all three services allows 60 seconds, including graceful shutdown.
Image downloads and time spent answering prompts are separate. A timeout can
leave services or an accepted installation operation in progress. Inspect the
project using the command printed with the failure, then retry the same project.

If port 8080 is occupied, check the existing listener before starting. If Docker
reports that its address pools are exhausted, it needs a free bridge subnet. For
a fresh project only, you can set `networks.default.ipam.config[0].subnet` in
`deploy/quickstart/docker-compose.local-op.yml` to a subnet you have checked
against local Docker networks and host routes. Keep that configuration for
subsequent starts on the same project. The launcher manages only that project.

## Verify a Java change locally

Start with the published node running. Save a Pipeline draft and note its name
and revision. Check the baseline with `curl --noproxy '*' -fsSi http://127.0.0.1:8080/healthz`.
Expect HTTP 200 and no `X-Local-OP` header.

Use a separate clean checkout of the 0.9.0 release source
(`87c545cf0211e1d60764cde7d3fde2da9728cd66`). In
`control/rest-api/src/main/java/io/tapstate/control/restapi/HealthController.java`,
replace the successful return in `healthz()` with this temporary marker.

```java
return ResponseEntity.ok().header("X-Local-OP", "source").body("ok");
```

From the release checkout, run this in a fresh shell with JDK 21, Maven,
Python 3 and curl. The release build sets the Maven revision explicitly.
Use the same release source and storage format for this round trip. A version
check alone cannot establish data compatibility.

```sh
set -eu
test "$(mvn -q -N -Drevision=0.9.0 help:evaluate -Dexpression=project.version -DforceStdout)" = 0.9.0
mvn -pl app -am -Drevision=0.9.0 -DskipTests package
set -- app/target/app-*-boot.jar
test "$#" -eq 1 && test -f "$1" || exit 1
BOOT_VERSION=$(python3 - "$1" <<'PY'
import io, sys, zipfile
with zipfile.ZipFile(sys.argv[1]) as boot:
    api, = [n for n in boot.namelist() if n.startswith("BOOT-INF/lib/rest-api-") and n.endswith(".jar")]
    with zipfile.ZipFile(io.BytesIO(boot.read(api))) as jar:
        properties = jar.read("tapstate-version.properties").decode().splitlines()
        version, = [line.split("=", 1)[1] for line in properties if line.startswith("version=")]
        print(version)
PY
)
test "$BOOT_VERSION" = 0.9.0
work=$(mktemp -d)
python3 deploy/cloud/stage-published-connectors.py --boot-jar "$1" \
  --profile onprem --stage-dir "$work/seeds"
printf 'services:\n  server:\n    image: tapstate:local-op-%s\n' "$$" > "$work/tag.yml"
TAPSTATE_ONPREM_CONNECTORS_CONTEXT="$work/seeds" docker --context desktop-linux compose \
  -f deploy/quickstart/docker-compose.yml -f deploy/quickstart/docker-compose.dev.yml \
  -f "$work/tag.yml" build --build-arg TAPSTATE_RELEASE_VERSION="$BOOT_VERSION" server
IMAGE_ID=$(docker --context desktop-linux image inspect "tapstate:local-op-$$" --format '{{.Id}}')
printf 'IMAGE_ID=%s BOOT_VERSION=%s\n' "$IMAGE_ID" "$BOOT_VERSION"
```

Return to the **original launcher checkout** in that shell. Only the server
image changes. The local build serves the backend API. Compare the reported
image ID with `$IMAGE_ID` and look for `X-Local-OP: source` on HTTP 200.

```sh
sh deploy/quickstart/quickstart.sh local-op --context desktop-linux start \
  --source-image "$IMAGE_ID" --source-version "$BOOT_VERSION"
curl --noproxy '*' -fsSi http://127.0.0.1:8080/healthz
```

Switch back explicitly and repeat the same request. Expect HTTP 200 with
the marker gone. Open a fresh browser session, sign in with the original
administrator and check the saved draft.

```sh
sh deploy/quickstart/quickstart.sh local-op --context desktop-linux start --published
curl --noproxy '*' -fsSi http://127.0.0.1:8080/healthz
```
