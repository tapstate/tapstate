#!/usr/bin/env bash
# Validate the actual reactor lifecycle before collecting remotely downloaded inputs.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
store="$RUNNER_TEMP/shared-maven-cache"
work="$RUNNER_TEMP/connector-maven"
export NIGHTLY_MAVEN_USE_PROXY=true
export CONNECTOR_MAVEN_PUBLIC_INPUTS=true
export MAVEN_CENTRAL_EVIDENCE="$RUNNER_TEMP/central-origin.json"
export CONNECTOR_MAVEN_INPUT_KEY
CONNECTOR_MAVEN_INPUT_KEY="$(bash "$here/connector-maven-inputs.sh" key)"
if [[ -f "$store/manifest.json" ]]; then
  python3 "$here/shared-maven-repository.py" verify "$store"
fi
if [[ "$RUNNER_ARCH" == ARM64 ]]; then
  bash "$here/connector-maven-inputs.sh" prepare-image
else
  bash "$here/connector-maven-inputs.sh" prepare
fi
candidate="$RUNNER_TEMP/maven-candidate-$RUNNER_ARCH"
mkdir -p "$candidate/repository"
# Preserve immutable timestamp files from the run overlay as well.
mkdir -p "$RUNNER_TEMP/maven-sealed-inputs"
tar -xzf "$work/run/connector-maven-inputs.tar.gz" -C "$RUNNER_TEMP/maven-sealed-inputs"
python3 "$here/shared-maven-repository.py" collect "$RUNNER_TEMP/maven-sealed-inputs" "$candidate/repository"
printf '%s\n' "$SOURCE_SHA" > "$candidate/source"
python3 "$here/shared-maven-repository.py" seal "$candidate" --central-evidence "$MAVEN_CENTRAL_EVIDENCE" --source-sha "$SOURCE_SHA"
du -sh "$candidate/repository"
