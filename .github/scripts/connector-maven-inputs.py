"""Separate verified reactor dependencies from local build outputs."""
from collections import defaultdict
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
import xml.etree.ElementTree as ET


def digest(path):
    with path.open("rb") as stream:
        result = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(block)
        return result.hexdigest()


def inventory(root):
    return {p.relative_to(root).as_posix(): digest(p)
            for p in sorted(root.rglob("*")) if p.is_file() and not p.is_symlink()}


def dynamic_artifact(path):
    if path.count("/") < 3:
        return None
    group, artifact, version, name = path.rsplit("/", 3)
    prefix = f"{artifact}-{version}"
    if not version.endswith("-SNAPSHOT") or not name.startswith(prefix):
        return None
    suffix = name[len(prefix):]
    match = re.fullmatch(r"(?:-([^./]+))?\.(pom|jar|zip|war|xml)", suffix)
    if match:
        classifier, extension = match.groups()
        return ":".join(filter(None, (group.replace("/", "."), artifact, version, extension, classifier)))
    if re.match(r"[-.]", suffix) and not suffix.endswith((".sha1", ".sha256", ".md5", ".sha512")):
        raise ValueError(f"Unsupported Maven snapshot artifact: {path}")
    return None


def explicit_pins(repository):
    timestamp = re.compile(r"[^/\s]+-\d{8}\.\d{6}-\d+")
    property_reference = re.compile(r"\$\{([^{}]+)\}")
    tracked = subprocess.check_output(["git", "ls-files", "-z", "--", "pom.xml", "**/pom.xml"])
    project_poms = [Path(os.fsdecode(name)) for name in tracked.split(b"\0") if name]
    properties = defaultdict(set)
    references = set()
    for path in [*project_poms, *repository.rglob("*.pom")]:
        try:
            project = ET.parse(path).getroot()
        except ET.ParseError:
            if path in project_poms:
                raise
            continue
        for element in project.iter():
            element.tag = element.tag.rsplit("}", 1)[-1]
        for section in project.iter("properties"):
            for entry in section:
                if entry.text:
                    properties[entry.tag].add(entry.text.strip())
        for element in project.iter():
            if element.tag in {"parent", "dependency", "plugin", "extension"}:
                group = element.findtext("groupId")
                if element.tag == "plugin" and not group:
                    group = "org.apache.maven.plugins"
                artifact = element.findtext("artifactId")
                version = element.findtext("version")
                if group and artifact and version:
                    references.add((group.strip(), artifact.strip(), version.strip()))

    def values(expression, seen=frozenset()):
        match = property_reference.search(expression)
        if not match:
            yield expression
        elif match[1] not in seen:
            for value in properties[match[1]]:
                combined = expression.replace(match[0], value)
                yield from values(combined, seen | {match[1]})

    return {(group, artifact, version)
            for group_value, artifact_value, version_value in references
            for version in values(version_value) if timestamp.fullmatch(version)
            for group in values(group_value) for artifact in values(artifact_value)}


def snapshot_downloads(repository, directory, names, pinned):
    if not directory.name.endswith("-SNAPSHOT"):
        return set()
    group_path, artifact, version = directory.relative_to(repository).as_posix().rsplit("/", 2)
    group = group_path.replace("/", ".")
    downloads = set()
    for metadata in directory.glob("maven-metadata-*.xml"):
        if metadata.name == "maven-metadata-local.xml":
            continue
        for entry in ET.parse(metadata).findall("./versioning/snapshotVersions/snapshotVersion"):
            resolved = entry.findtext("value")
            extension = entry.findtext("extension")
            classifier = entry.findtext("classifier")
            if not resolved or not extension or (group, artifact, resolved) in pinned:
                continue
            suffix = (f"-{classifier}" if classifier else "") + f".{extension}"
            if f"{artifact}-{version}{suffix}" in names:
                downloads.add(f"{artifact}-{resolved}{suffix}")
    return downloads



def split(repository, stable, overlay):
    pinned = explicit_pins(repository)
    for record in repository.rglob("_remote.repositories"):
        directory = record.parent.relative_to(repository)
        if len(directory.parts) < 3:
            continue
        origins = {}
        installed = set()
        for line in record.read_text().splitlines():
            if not line.startswith("#") and ">" in line:
                name, origin = line.split(">", 1)
                if origin == "=":
                    installed.add(name)
                elif origin.endswith("="):
                    origins.setdefault(name, []).append(line)
        downloads = snapshot_downloads(repository, record.parent, origins, pinned)
        records = {}
        for name, entries in origins.items():
            source = record.parent / name
            if name in installed or not source.is_file():
                continue
            path = directory / name
            target = overlay if name in downloads or dynamic_artifact(path.as_posix()) else stable
            destination = target / path
            destination.parent.mkdir(parents=True, exist_ok=True)
            os.link(source, destination)
            records.setdefault(target, []).extend(entries)
        if stable in records and not directory.name.endswith("-SNAPSHOT"):
            for source in record.parent.glob("maven-metadata-*.xml"):
                if source.name != "maven-metadata-local.xml":
                    shutil.copyfile(source, stable / directory / source.name)
        for target, entries in records.items():
            (target / directory / record.name).write_text("\n".join(sorted(entries)) + "\n")
        if overlay in records:
            for source in record.parent.glob("maven-metadata-*.xml"):
                if source.name != "maven-metadata-local.xml":
                    shutil.copyfile(source, overlay / directory / source.name)


def model(overlay):
    return {name: value for name, value in inventory(overlay).items()
            if name.endswith(".pom") and dynamic_artifact(name)}


def read_manifest(path):
    try:
        state = json.loads(path.read_text())
        if isinstance(state["files"], dict):
            return state
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return {"files": {}}


def main():
    command, *args = sys.argv[1:]
    paths = list(map(Path, args))
    if command == "split":
        split(*paths)
    elif command == "seal":
        stable, overlay, manifest = paths
        content = inventory(stable)
        dynamic = [coordinate for name in inventory(overlay)
                   if (coordinate := dynamic_artifact(name))]
        manifest.write_text(json.dumps(
            {"files": content, "model": model(overlay), "dynamic": sorted(dynamic),
             "input": os.environ.get("CONNECTOR_MAVEN_INPUT_KEY", "")},
            sort_keys=True, separators=(",", ":")) + "\n")
    elif command == "inspect":
        stable, manifest = paths
        state = read_manifest(manifest)
        if ("dynamic" not in state or "model" not in state or state.get("input") != os.environ.get("CONNECTOR_MAVEN_INPUT_KEY", "")
                or inventory(stable) != state["files"]):
            sys.exit("Connector Maven seed is incomplete or corrupt")
        print("\n".join(state["dynamic"]))
    elif command == "seed":
        stable, manifest, repository = paths
        expected = read_manifest(manifest)["files"]
        for name, value in inventory(stable).items():
            if expected.get(name) == value:
                target = repository / name
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(stable / name, target)
    elif command == "same-model":
        overlay, manifest = paths
        sys.exit(model(overlay) != json.loads(manifest.read_text())["model"])
    elif command == "combine":
        source, repository = paths
        for item in sorted(source.rglob("*")):
            if not item.is_file():
                continue
            target = repository / item.relative_to(source)
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.name == "_remote.repositories" and target.exists():
                with target.open("a") as stream:
                    stream.write("\n" + item.read_text())
            elif target.name == "_remote.repositories":
                shutil.copyfile(item, target)
            else:
                os.link(item, target)
    else:
        sys.exit(f"Unknown connector Maven input operation: {command}")


if __name__ == "__main__":
    main()
