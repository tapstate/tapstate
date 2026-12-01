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


def snapshot_references(repository):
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
            for version in values(version_value) if version.endswith("-SNAPSHOT") or timestamp.fullmatch(version)
            for group in values(group_value) for artifact in values(artifact_value)}


def split_snapshots(directory, origins, reference_versions):
    version = directory.name
    if not version.endswith("-SNAPSHOT"):
        return set(), set()
    artifact = directory.parent.name
    prefix = f"{artifact}-{version.removesuffix('-SNAPSHOT')}-"
    timestamp = re.compile(re.escape(prefix) + r"(\d{8}\.\d{6}-\d+)([-.].+)")
    aliases = set()
    downloads = set()
    for name in origins:
        match = timestamp.fullmatch(name)
        if not match:
            continue
        resolved = f"{version.removesuffix('-SNAPSHOT')}-{match[1]}"
        if resolved not in reference_versions:
            # The filename identifies an unpinned snapshot even when metadata is
            # legacy, absent, or has rotated since this download.
            downloads.add(name)
            continue
        alias = f"{artifact}-{version}{match[2]}"
        if version in reference_versions or alias not in origins:
            continue
        pinned_file, alias_file = directory / name, directory / alias
        if pinned_file.is_file() and alias_file.is_file() and digest(pinned_file) == digest(alias_file):
            aliases.add(alias)
    return downloads, aliases


def split(repository, stable, overlay):
    references = defaultdict(set)
    for group, artifact, version in snapshot_references(repository):
        references[group, artifact].add(version)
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
        group, artifact, _ = directory.as_posix().rsplit("/", 2)
        downloads, pinned_aliases = split_snapshots(
            record.parent, origins.keys() - installed, references[group.replace("/", "."), artifact]
        )
        records = {}
        for name, entries in origins.items():
            source = record.parent / name
            if name in installed or name in pinned_aliases or not source.is_file():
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


def discard_untracked(repository):
    # A timed-out resolver may leave a downloaded file before it records its origin.
    # Maven can then use it as a local artifact even though split cannot share it.
    sidecars = (".sha1", ".sha256", ".sha512", ".md5", ".lastUpdated", ".part", ".lock")
    for directory, _, names in os.walk(repository):
        parent = Path(directory)
        parts = parent.relative_to(repository).parts
        if len(parts) < 3:
            continue
        artifact, version = parts[-2:]
        prefix = f"{artifact}-{version.removesuffix('-SNAPSHOT')}"
        record = parent / "_remote.repositories"
        tracked = set()
        if record.is_file():
            tracked = {line.partition(">")[0] for line in record.read_text().splitlines()
                       if ">" in line and not line.startswith("#") and line.endswith("=")}
        for name in names:
            if (name.startswith((prefix + "-", prefix + ".")) and name not in tracked
                    and not name.endswith(sidecars)):
                (parent / name).unlink()


def mirror_settings(source, target):
    url = "https://nexus.tapdata.net/repository/maven-central/"
    root = ET.parse(source).getroot() if source.is_file() else ET.Element("settings")
    namespace = root.tag.removesuffix("settings")
    if namespace:
        ET.register_namespace("", namespace[1:-1])
    mirrors = root.find(f"{namespace}mirrors")
    if mirrors is None:
        mirrors = ET.SubElement(root, f"{namespace}mirrors")
    for mirror in list(mirrors):
        if mirror.findtext(f"{namespace}id") == "central" or mirror.findtext(f"{namespace}mirrorOf") == "central":
            mirrors.remove(mirror)
    mirror = ET.Element(f"{namespace}mirror")
    # Maven Resolver tracks both the repository ID and the mirror URL.
    for name, value in (("id", "central"), ("mirrorOf", "central"), ("url", url)):
        ET.SubElement(mirror, f"{namespace}{name}").text = value
    mirrors.insert(0, mirror)
    ET.ElementTree(root).write(target, encoding="utf-8", xml_declaration=True)


def main():
    command, *args = sys.argv[1:]
    paths = list(map(Path, args))
    if command == "discard-untracked":
        discard_untracked(*paths)
    elif command == "mirror-settings":
        mirror_settings(*paths)
    elif command == "split":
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
