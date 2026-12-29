#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d "$RUNNER_TEMP/central-proxy.XXXXXXXX")"
printf '127.0.0.1 localhost\n' > "$work/hosts"

check_distribution() {
    local home="$1" version="$2" resolver="$3" classes="$work/$2"
    test -f "$home/lib/maven-core-$version.jar"
    mkdir "$classes"
    javac --release 17 -proc:none -cp "$home/lib/*" -d "$classes" \
        "$here/CentralTransport.java" "$here/$resolver.java" "$here/ProxySmoke.java"
    cp "$here/public-paths.txt" "$classes/"
    for route in settings system; do
        printf 'Maven %s: ' "$version"
        timeout --kill-after=3s 20s env -i PATH="$PATH" HOME="$work" \
            java -Duser.home="$work" -Djdk.net.hosts.file="$work/hosts" -Djava.net.useSystemProxies=false \
            -cp "$classes:$home/lib/*" io.tapstate.ci.ProxySmoke "$route"
    done
}

check_distribution "${1:?Maven home}" 3.10.0 Resolver2
# Match the publisher distribution without installing it into the job's Maven home.
archive="$work/maven.tar.gz"
sha512=831a8591fe20c8243b1dbe7d71e3244f31d1665b0804b2e825e38cbbe5ce0cafb8338851f90780735568773e0a6cd07bbec107cda0b896b008b861075358b6f6
curl --disable --fail --silent --show-error --proto '=https' --connect-timeout 10 --max-time 60 \
    https://archive.apache.org/dist/maven/maven-3/3.9.16/binaries/apache-maven-3.9.16-bin.tar.gz \
    --output "$archive"
echo "$sha512  $archive" | sha512sum --check --strict
tar -xzf "$archive" -C "$work"
check_distribution "$work/apache-maven-3.9.16" 3.9.16 Resolver1
