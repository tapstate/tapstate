"""Choose the shared upstream connector branch for the tested engine BOM."""

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path
from urllib.request import urlopen
from xml.etree import ElementTree

COMMON_LIB = "https://github.com/tapdata/tapdata-common-lib.git"
API_POM = "https://raw.githubusercontent.com/tapdata/tapdata-common-lib/{}/plugin-kit/{}/pom.xml"
HOST_ARTIFACTS = ("tapdata-pdk-api", "tapdata-api")
NS = {"m": "http://maven.apache.org/POM/4.0.0"}


def version_line(version):
    match = re.fullmatch(r"(\d+\.\d+\.\d+(?:\.\d+)?)(?:-SNAPSHOT|-\d{8}\.\d{6}-\d+)?", version)
    if not match:
        raise ValueError(f"Cannot determine a version line from {version!r}")
    return match[1]


def engine_versions(bom):
    root = ElementTree.parse(bom).getroot()
    dependencies = root.findall("m:dependencyManagement/m:dependencies/m:dependency", NS)
    versions = []
    for artifact in HOST_ARTIFACTS:
        matches = [
            dependency.findtext("m:version", "", NS).strip()
            for dependency in dependencies
            if dependency.findtext("m:groupId", "", NS).strip() == "io.tapdata"
            and dependency.findtext("m:artifactId", "", NS).strip() == artifact
        ]
        if len(matches) != 1:
            raise ValueError(f"Expected one managed io.tapdata:{artifact} dependency in {bom}")
        version = matches[0]
        if variable := re.fullmatch(r"\$\{([\w.-]+)\}", version):
            version = root.findtext(f"m:properties/m:{variable[1]}", "", NS).strip()
        versions.append(version_line(version))
    contract, entity = versions
    return contract, entity


def branch_head(branch):
    ref = f"refs/heads/{branch}"
    result = subprocess.run(
        ["git", "ls-remote", "--exit-code", "--heads", COMMON_LIB, ref],
        capture_output=True, text=True, timeout=45, check=False,
    )
    if result.returncode == 2 and not result.stdout.strip():
        return None
    if result.returncode:
        raise ValueError(f"Could not verify tapdata-common-lib {ref}: {result.stderr.strip()}")
    match = re.fullmatch(rf"([0-9a-f]{{40}})\t{re.escape(ref)}", result.stdout.strip())
    if not match:
        raise ValueError(f"Unexpected tapdata-common-lib response for {ref}")
    return match[1]


def select_branch(contract, entity):
    print(f"Engine tapdata-pdk-api {contract}, tapdata-api {entity}", file=sys.stderr)
    branch = f"release-v{contract}"
    revision = branch_head(branch)
    if revision:
        print(f"Found common-lib {branch} at {revision}", file=sys.stderr)
        return branch

    revision = branch_head("main")
    if not revision:
        raise ValueError(f"Common-lib has neither {branch} nor main")
    verified_versions = []
    for artifact, expected in zip(HOST_ARTIFACTS, (contract, entity)):
        with urlopen(API_POM.format(revision, artifact), timeout=30) as response:
            root = ElementTree.parse(response).getroot()
        actual = root.findtext("m:version", "", NS).strip()
        if version_line(actual) != expected:
            raise ValueError(
                f"Common-lib {branch} is absent and main at {revision} declares {artifact} {actual}, "
                f"expected engine {artifact} {expected}"
            )
        verified_versions.append(f"{artifact} {actual}")
    print(f"{branch} absent; verified common-lib main at {revision}: {', '.join(verified_versions)}", file=sys.stderr)
    return "main"


def verify_fallback_inputs(manifest, contract, entity):
    expected = dict(zip(HOST_ARTIFACTS, (contract, entity)))
    roots = json.loads(manifest.read_text())["roots"]
    found_contract = False
    for group, artifact, version, _, _ in roots:
        if group != "io.tapdata" or artifact not in expected:
            continue
        found_contract |= artifact == "tapdata-pdk-api"
        # Match the runtime's short 2.x alias while comparing the version lines.
        normalized = version_line(re.sub(r"^2\.(\d+)(?=-|$)", r"2.0.\1", version))
        actual_line = tuple(map(int, normalized.split(".")))
        engine_line = tuple(map(int, expected[artifact].split(".")))
        if actual_line > engine_line:
            raise ValueError(f"Main connector inputs require {artifact} {version}, newer than engine {artifact} {expected[artifact]}")
    if not found_contract:
        raise ValueError("Main connector inputs do not identify a resolved tapdata-pdk-api dependency")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bom", type=Path)
    parser.add_argument("--fallback-inputs", type=Path)
    args = parser.parse_args()
    try:
        versions = engine_versions(args.bom)
        if args.fallback_inputs:
            verify_fallback_inputs(args.fallback_inputs, *versions)
        else:
            print(select_branch(*versions))
    except (KeyError, TypeError, ValueError, OSError, ElementTree.ParseError, subprocess.SubprocessError) as error:
        parser.exit(1, f"Connector branch selection: {error}\n")


if __name__ == "__main__":
    main()
