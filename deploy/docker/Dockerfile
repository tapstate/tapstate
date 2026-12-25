# Tapstate server image.
#
# Ships the Spring Boot repackaged jar, not the dist tar.gz: the jar's own manifest carries
# Add-Opens: java.base/java.lang, so a bare `java -jar` has the reflective open a PDK connector's
# config binding needs, with no command-line flags to keep in sync.
#
# Build context is the repository root, because the jar is read from app/target:
#   mvn -pl app -am -DskipTests package
#   docker build -f deploy/docker/Dockerfile -t tapstate:dev .
#
# The default development target takes connector JARs at runtime. Release targets carry a verified
# seed independent of the writable installation directory.

# The boot jar is resolved in a throwaway stage rather than copied straight onto its final path.
# The wildcard tolerates the version in the artifact name without pinning it here, but a glob onto a
# single destination is copied match by match over that one file, so two candidates are decided by
# name order rather than by intent -- and silently: the build neither errors nor warns. app/target is
# not cleaned between revisions, so a working copy that has built more than once holds a jar per
# revision, and a leftover whose version string sorts above the current one would ship in place of
# the build being verified. Copying into a directory keeps every match, so the step below can refuse
# anything but exactly one. The stage shares the final base image, so it downloads nothing extra, and
# none of its layers reach the shipped image.
FROM eclipse-temurin:21-jre-noble AS boot-jar
COPY app/target/app-*-boot.jar /jars/
RUN set -eu; \
    cd /jars; \
    set -- app-*-boot.jar; \
    if [ "$#" -ne 1 ]; then \
      echo "app/target/app-*-boot.jar matched $# files in the build context; it must match exactly one:" >&2; \
      printf '  app/target/%s\n' "$@" >&2; \
      echo "Delete the jars you do not want shipped, or rebuild with 'mvn -pl app -am clean package -DskipTests', then build the image again." >&2; \
      exit 1; \
    fi; \
    mv "$1" tapstate.jar

# Keep the Ubuntu 24.04 native-library ABI required by bundled connector runtimes.
FROM eclipse-temurin:21-jre-noble AS runtime-base

# Common OCI self-description. Only the public server target associates its package with the
# public source repository; the Cloud target retains independent package metadata.
LABEL org.opencontainers.image.title="Tapstate server" \
      org.opencontainers.image.description="Preview runtime: a single member by default, with opt-in cluster mode and MongoDB-persisted control-plane state and recovery positions. Restart recovery depends on the source and read mode; delivery is at-least-once. Not for production." \
      org.opencontainers.image.url="https://tapstate.com" \
      org.opencontainers.image.documentation="https://github.com/tapstate/tapstate/blob/main/docs/quickstart-online.md" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.vendor="Tapstate"

# curl serves the container healthcheck and leaves a way to inspect the running server from inside.
# Use the Azure Ubuntu mirror for the standard archive and keep Ubuntu Ports for arm64.
RUN sed -E -i \
      -e '/^URIs:/ s|http://|https://|g' \
      -e '/^URIs:/ s@https://(archive|security)\.ubuntu\.com/ubuntu@https://azure.archive.ubuntu.com/ubuntu@g' \
      /etc/apt/sources.list.d/ubuntu.sources \
 && apt-get update --error-on=any \
 && apt-get install -y --no-install-recommends curl \
 && rm -rf /var/lib/apt/lists/*

# The standard server uses a fixed, unprivileged uid. The Cloud target deliberately overrides it
# for bundled Db2 initialization; a numeric id keeps standard host-mount ownership legible.
RUN groupadd --gid 10001 tapstate \
 && useradd --uid 10001 --gid 10001 --create-home --shell /usr/sbin/nologin tapstate

# Several settings default to paths relative to the working directory (the plugin directory the
# server unpacks into, the log directory, the connector seed directory). The common WORKDIR supports
# the standard unprivileged user and is where a host mount is expected to land.
WORKDIR /var/lib/tapstate
RUN mkdir -p /var/lib/tapstate/plugins /var/lib/tapstate/logs /var/lib/tapstate/connectors \
 && chown -R tapstate:tapstate /var/lib/tapstate

# Already resolved to exactly one file by the stage above, so this names it outright.
COPY --from=boot-jar --chown=tapstate:tapstate /jars/tapstate.jar /opt/tapstate/tapstate.jar

# Keep per-build metadata out of the earlier installation layers so source changes can reuse them.
ARG TAPSTATE_RELEASE_VERSION=development
ARG TAPSTATE_REVISION=unknown
ARG TAPSTATE_WEB_REVISION=unknown
ARG TAPSTATE_WEB_FILES_SHA256=unknown
ARG TAPSTATE_WEB_PROFILE=unknown
ARG TAPSTATE_WEB_CLOUD_CONSOLE_URL=""
LABEL org.opencontainers.image.version="$TAPSTATE_RELEASE_VERSION" \
      org.opencontainers.image.revision="$TAPSTATE_REVISION" \
      io.tapstate.web.revision="$TAPSTATE_WEB_REVISION" \
      io.tapstate.web.files.sha256="$TAPSTATE_WEB_FILES_SHA256" \
      io.tapstate.web.profile="$TAPSTATE_WEB_PROFILE" \
      io.tapstate.web.cloud-console-url="$TAPSTATE_WEB_CLOUD_CONSOLE_URL"

USER tapstate

EXPOSE 8080

# The endpoint is pure liveness: it answers 200 while this process serves HTTP and asserts nothing
# about the store. That is sufficient here only because the server refuses to finish starting when
# the store is unreachable, so "serving HTTP at all" already implies the store verified once. It
# answers 503 once the process has declared itself broken -- its engine shut down for want of memory,
# with the process still up -- which is the one state only a restart recovers from.
HEALTHCHECK --interval=5s --timeout=3s --start-period=60s --retries=24 \
  CMD curl -fsS http://127.0.0.1:8080/healthz || exit 1

# Exec form, so java is PID 1 and receives SIGTERM directly. The server installs its own shutdown
# hook that closes the context and then halts with status 0, so a stopped container reports 0 rather
# than the 128+15 the JVM would otherwise exit with.
ENTRYPOINT ["java", "-jar", "/opt/tapstate/tapstate.jar"]

# Overridable: replacing it is how an operator passes a different role or extra Spring arguments.
CMD ["--role=all"]

# Each release profile supplies its own Boot JAR and verified connector context. Connector seeds have
# separate distribution terms from the server.
FROM runtime-base AS cloud
# Override the standard user: the bundled Db2 runtime registers its installation and client instance
# on first use. Keep libstdc++6 explicit as a native requirement, even when the base already supplies it.
USER root
RUN apt-get update --error-on=any \
 && apt-get install -y --no-install-recommends libxml2 libstdc++6 \
 && rm -rf /var/lib/apt/lists/*
# The Db2 bridge embeds an older static C++ runtime. Load the shared runtime first so IBM
# constructors do not bind to the bridge's incompatible static locale implementation.
ENV LD_PRELOAD=libstdc++.so.6
LABEL org.opencontainers.image.title="Tapstate Cloud cluster" \
      org.opencontainers.image.description="Tapstate Cloud cluster runtime with a verified connector seed" \
      io.tapstate.source="https://github.com/tapstate/tapstate" \
      io.tapstate.distribution="cloud" \
      org.opencontainers.image.licenses="NOASSERTION"
COPY --from=cloud_connectors /connectors/ /opt/tapstate/connectors/
COPY --from=cloud_connectors /release/ /opt/tapstate/release/
ENV TAPSTATE_CONNECTORS_SEED_DIR=/opt/tapstate/connectors
# This diagnostic Cloud image opts in without requiring deployment configuration changes.
ENV LOGGING_LEVEL_IO_TAPSTATE_DIAGNOSTICS_HTTP=DEBUG
RUN set -eu; \
    cd /opt/tapstate/connectors; \
    sha256sum -c /opt/tapstate/release/connectors.sha256; \
    test "$(find . -maxdepth 1 -type f -name '*-connector.jar' | wc -l | tr -d ' ')" = 4

FROM runtime-base AS onprem-base
LABEL org.opencontainers.image.source="https://github.com/tapstate/tapstate" \
      io.tapstate.distribution="onprem"

# Keep process-local state in a runtime volume. The sticky directory permits an explicitly overridden
# container user to publish the record, and the volume remains writable with a read-only rootfs.
USER root
RUN install -d -m 1777 -o tapstate -g tapstate /run/tapstate
VOLUME ["/run/tapstate"]
USER tapstate
ENV TAPSTATE_OP_IMAGE=true
ENV TAPSTATE_RUNTIME_STATE_DIR=/run/tapstate

# Match the publishing process's Linux start time (stat field 22) before using its bound port.
HEALTHCHECK --interval=5s --timeout=3s --start-period=60s --retries=24 \
  CMD state_dir="${TAPSTATE_RUNTIME_STATE_DIR:-/run/tapstate}"; port=$(awk 'NR != 1 || $0 !~ /^[1-9][0-9]* [0-9]+ [1-9][0-9]*$/ || $3 > 65535 {exit 1} \
    { if ((getline stat < ("/proc/" $1 "/stat")) != 1) exit 1; \
      sub(/^.*\) /, "", stat); split(stat, fields); if (fields[20] != $2) exit 1; print $3 } \
    END {if (NR != 1) exit 1}' "$state_dir/health") \
    && curl -fsS "http://127.0.0.1:$port/healthz" || exit 1

FROM onprem-base AS onprem-release
LABEL org.opencontainers.image.licenses="NOASSERTION"
COPY --from=onprem_connectors /connectors/ /opt/tapstate/connectors/
COPY --from=onprem_connectors /release/ /opt/tapstate/release/
COPY NOTICE /opt/tapstate/NOTICE
ENV TAPSTATE_CONNECTORS_SEED_DIR=/opt/tapstate/connectors
RUN cd /opt/tapstate/connectors && sha256sum -c /opt/tapstate/release/connectors.sha256

# Keep connector-free development builds available without release inputs.
FROM onprem-base AS server
