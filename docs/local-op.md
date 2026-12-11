# Run a single OP node locally

From a Tapstate checkout on an Apple Silicon Mac, start Docker Desktop and have
`jq`, `nc`, and GNU `timeout` (Homebrew `coreutils`, also named `gtimeout`)
on your PATH. Choose an existing local Docker context. The example uses
`desktop-linux`.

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
and context to restart it. Stopping preserves both named volumes and the account.
After an interrupted setup, start from the same checkout and context so that the
server can resume the original installation. If it reports a failed activation,
follow the [OP storage guide](storage/README.md) for the original operation.

## Check a failed start

Startup allows 180 seconds of machine work once the images are available.
Image downloads and time spent answering prompts are separate. A timeout can
leave services or an accepted installation operation in progress. Inspect the
project using the command printed with the failure, then retry the same project.

If port 8080 is occupied, check the existing listener before starting. If Docker
reports that its address pools are exhausted, it needs a free bridge subnet. For
a fresh project only, you can set `networks.default.ipam.config[0].subnet` in
`deploy/quickstart/docker-compose.local-op.yml` to a subnet you have checked
against local Docker networks and host routes. Keep that configuration for
subsequent starts on the same project. The launcher manages only that project.

## Select a locally built server

Start with the initialized, running published environment. Use an image from a
known compatible build with the same storage format. Pass the image ID and the
version read from the packaged Boot JAR. The launcher checks the image version
and refuses versions below 0.9.0.

```sh
sh deploy/quickstart/quickstart.sh local-op --context desktop-linux start \
  --source-image "$IMAGE_ID" --source-version "$BOOT_VERSION"

# After verifying the backend change over HTTP, return to the published image.
sh deploy/quickstart/quickstart.sh local-op --context desktop-linux start --published
```

After the switch back, sign in with the original administrator and check your
data. Both commands retain the same project and volumes.
