#!/usr/bin/env bash
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
home="${1:?Maven home}"
classes="$(mktemp -d "$RUNNER_TEMP/central-classes.XXXXXXXX")"
mkdir -p "$classes/META-INF/sisu"
resolver=Resolver1.java
if compgen -G "$home/lib/maven-resolver-spi-2.*.jar" >/dev/null; then
    resolver=Resolver2.java
fi
javac --release 17 -proc:none -cp "$home/lib/*" -d "$classes" "$here/CentralTransport.java" "$here/$resolver"
echo io.tapstate.ci.CentralTransport > "$classes/META-INF/sisu/javax.inject.Named"
cp "$here/public-paths.txt" "$classes/"
jar --create --file "$home/lib/ext/tapstate-central.jar" -C "$classes" .
if [[ "${2:-}" == --verify ]]; then
    javac --release 17 -proc:none -cp "$home/lib/*:$classes" -d "$classes" "$here/TransportSmoke.java"
    java -Dhttps.proxyHost=system.invalid -Dhttps.proxyPort=8124 -Dhttp.nonProxyHosts= \
        -cp "$home/lib/*:$classes" io.tapstate.ci.TransportSmoke

    # Keep the offline HTTP factory out of both the extension and the native transport smoke.
    fixture="$(mktemp -d "$RUNNER_TEMP/central-response.XXXXXXXX")"
    javac --release 17 -proc:none -cp "$home/lib/*:$classes" -d "$fixture" \
        "$here/HttpClients.java" "$here/DigestSmoke.java"
    java -cp "$fixture:$home/lib/ext/tapstate-central.jar:$home/lib/*" io.tapstate.ci.DigestSmoke
fi
