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

from maven_repository_sources import PUBLIC_REPOSITORIES, public_origins, verified_central_paths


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



def remote_files(record):
    origins = defaultdict(set)
    installed = set()
    for line in record.read_text().splitlines():
        name, separator, origin = line.partition(">")
        if line.startswith("#") or not separator or not origin.endswith("="):
            continue
        if name in {"", ".", ".."} or Path(name).name != name or "\\" in name:
            raise ValueError(f"Invalid Maven origin entry in {record}")
        if origin == "=":
            installed.add(name)
        else:
            origins[name].add(origin[:-1])
    return {name: ids for name, ids in origins.items() if name not in installed}


def snapshot_lock(repository, target, *, seed=None):
    # Before tolerating a prefix warning, check the original downloads. The
    # public split drops aliases and filters origins, losing that evidence.
    verify_downloads = seed is not None
    references = snapshot_references(repository) if verify_downloads else set()
    allowed = public_origins(include_legacy=True)
    entries = {}
    if verify_downloads:
        for directory in repository.rglob("*-SNAPSHOT"):
            if not directory.is_dir():
                continue
            record = directory / "_remote.repositories"
            tracked = {line.partition(">")[0] for line in record.read_text().splitlines()
                       if ">" in line and line.endswith("=")} if record.is_file() else set()
            # A repository metadata file can start with the artifact ID (e.g. maven).
            prefix = directory.parent.name + "-" + directory.name.removesuffix("-SNAPSHOT")
            artifact_name = re.compile(re.escape(prefix) + r"-(?:SNAPSHOT|[0-9]{8}\.[0-9]{6}-[0-9]+)[.-]")
            for path in directory.iterdir():
                if (artifact_name.match(path.name) and path.name not in tracked
                        and path.suffix in {".jar", ".pom", ".zip", ".war", ".xml"}):
                    raise ValueError(f"Untracked Maven SNAPSHOT input: {path.name}")
    for record in sorted(repository.rglob("_remote.repositories")):
        directory = record.parent
        base_version = directory.name
        if not base_version.endswith("-SNAPSHOT"):
            continue
        group, artifact, _ = directory.relative_to(repository).as_posix().rsplit("/", 2)
        group = group.replace("/", ".")
        origins = remote_files(record)
        verified = {}
        timestamp_prefix = base_version.removesuffix("-SNAPSHOT")
        version_pattern = re.compile(re.escape(timestamp_prefix) + r"-[0-9]{8}\.[0-9]{6}-[0-9]+")
        for path in sorted(directory.glob("maven-metadata-*.xml")):
            repo_id = path.name.removeprefix("maven-metadata-").removesuffix(".xml")
            if repo_id not in allowed:
                continue
            metadata = ET.parse(path).getroot()
            if ((metadata.findtext("groupId"), metadata.findtext("artifactId")) != (group, artifact)
                    or metadata.findtext("version") not in (None, base_version)):
                raise ValueError(f"Unexpected Maven SNAPSHOT metadata identity in {path}")
            values = metadata.findall("versioning/snapshotVersions/snapshotVersion")
            for value in values:
                extension = value.findtext("extension") or ""
                classifier = value.findtext("classifier") or ""
                resolved = value.findtext("value") or ""
                if not all(re.fullmatch(r"[A-Za-z0-9_.-]*", item) for item in (classifier, extension)):
                    raise ValueError(f"Invalid Maven SNAPSHOT metadata in {path}")
                if not extension or not version_pattern.fullmatch(resolved):
                    raise ValueError(f"Unresolved Maven SNAPSHOT timestamp in {path}")
                suffix = (f"-{classifier}" if classifier else "") + f".{extension}"
                filename = f"{artifact}-{resolved}{suffix}"
                source_url = allowed[repo_id]
                if not any(allowed.get(origin) == source_url for origin in origins.get(filename, ())):
                    continue  # Metadata can advertise extensions unused by this build.
                selected = directory / filename
                if not selected.is_file() or selected.is_symlink():
                    raise ValueError(f"Missing Maven SNAPSHOT file {filename}")
                coordinate = ":".join((group, artifact, base_version, extension, classifier))
                entry = {"source": source_url, "version": resolved, "sha256": digest(selected)}
                if coordinate in entries and entries[coordinate] != entry:
                    raise ValueError(f"Conflicting Maven SNAPSHOT sources for {coordinate}")
                entries[coordinate] = entry
                if verify_downloads:
                    verified[filename] = verified[f"{artifact}-{base_version}{suffix}"] = entry
        if verify_downloads:
            pins = {v for g, a, v in references if (g, a) == (group, artifact)}
            downloads, pinned_aliases = split_snapshots(directory, origins, pins)
            seed_dir = seed / directory.relative_to(repository)
            seed_record = seed_dir / "_remote.repositories"
            seeded = remote_files(seed_record) if seed_record.is_file() else {}
            for name, ids in origins.items():
                path = directory / name
                sources = {allowed.get(i) for i in ids}
                if not path.is_file() or path.is_symlink() or None in sources or len(sources) != 1:
                    raise ValueError(f"Unverified Maven SNAPSHOT input: {name}")
                # A timestamped seed is immutable even when pinned or selected
                # again. Comparing the current alias alone cannot detect both
                # local copies changing together.
                old = seed_dir / name
                if name in seeded and (seeded[name] != ids or not old.is_file()
                                       or old.is_symlink() or digest(old) != digest(path)):
                    raise ValueError(f"Changed Maven SNAPSHOT seed: {name}")
                if name in pinned_aliases or (
                        name not in downloads and not dynamic_artifact(path.relative_to(repository).as_posix())):
                    continue
                entry = verified.get(name)
                # Shared caches retain older timestamped files without metadata.
                # Never exempt an alias, a selected file or a changed download.
                if not entry and name in downloads and name in seeded:
                    continue
                if not entry or sources != {entry["source"]} or digest(path) != entry["sha256"]:
                    raise ValueError(f"Unverified Maven SNAPSHOT input: {name}")
    if verify_downloads:
        return
    target.write_text(json.dumps(entries, indent=2, sort_keys=True) + "\n")


def record_seed(repository):
    # A restored marker may have lost an origin in an older public-only split.
    evidence = Path(os.environ["MAVEN_CENTRAL_EVIDENCE"])
    seeded = {p.relative_to(repository).as_posix() for p in repository.rglob("*") if p.is_file()}
    for name in seeded.intersection(verified_central_paths()):
        old = Path(os.environ["RUNNER_TEMP"]) / "shared-maven-cache" / "repository" / name
        if old.is_file() and not old.is_symlink() and digest(old) == digest(repository / name):
            seeded.remove(name)
    evidence.with_suffix(".seed").write_text(json.dumps(sorted(seeded)))


def split(repository, stable, overlay):
    allowed = public_origins(include_legacy=True)
    public_only = os.environ.get("CONNECTOR_MAVEN_PUBLIC_INPUTS") == "true"
    evidence = os.environ.get("MAVEN_CENTRAL_EVIDENCE") if public_only else None
    if evidence:
        seeded = set(json.loads(Path(evidence).with_suffix(".seed").read_text()))
        central = next(k for k, url in public_origins().items() if url == PUBLIC_REPOSITORIES["central"])
        clean = {}
    references = defaultdict(set)
    for group, artifact, version in snapshot_references(repository):
        references[group, artifact].add(version)
    for record in repository.rglob("_remote.repositories"):
        directory = record.parent.relative_to(repository)
        if len(directory.parts) < 3:
            continue
        origins = remote_files(record)
        if evidence:
            # Decide before dropping private origins. Never write private IDs to the candidate.
            for name, ids in origins.items():
                path = directory / name
                source = record.parent / name
                if (ids == {central} and path.as_posix() not in seeded and source.is_file()
                        and not source.is_symlink() and "SNAPSHOT" not in path.as_posix().upper()
                        and name.endswith((".jar", ".pom", ".zip", ".war"))):
                    clean[path.as_posix()] = digest(source)
        if public_only:
            origins = {name: ids & allowed.keys() for name, ids in origins.items()}
            origins = {name: ids for name, ids in origins.items() if ids}
        group, artifact, _ = directory.as_posix().rsplit("/", 2)
        downloads, pinned_aliases = split_snapshots(
            record.parent, origins.keys(), references[group.replace("/", "."), artifact]
        )
        records = {}
        for name, repositories in origins.items():
            source = record.parent / name
            if name in pinned_aliases or not source.is_file() or source.is_symlink():
                continue
            entries = [f"{name}>{repo_id}=" for repo_id in sorted(repositories)]
            path = directory / name
            # Resolver materializes this alias from the timestamped file selected by metadata.
            if public_only and dynamic_artifact(path.as_posix()):
                continue
            target = overlay if name in downloads or dynamic_artifact(path.as_posix()) else stable
            destination = target / path
            destination.parent.mkdir(parents=True, exist_ok=True)
            os.link(source, destination)
            records.setdefault(target, []).extend(entries)
        for target, entries in records.items():
            (target / directory / record.name).write_text("\n".join(sorted(entries)) + "\n")
        if records:
            metadata_root = overlay if overlay in records else stable
            for source in record.parent.glob("maven-metadata-*.xml"):
                if source.name == "maven-metadata-local.xml":
                    continue
                repo_id = source.name.removeprefix("maven-metadata-").removesuffix(".xml")
                if not public_only or repo_id in allowed:
                    shutil.copyfile(source, metadata_root / directory / source.name)
    if evidence:
        Path(evidence).write_text(json.dumps(clean, sort_keys=True))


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
    root = ET.parse(source).getroot() if source.is_file() else ET.Element("settings")
    namespace = root.tag.removesuffix("settings")
    if namespace:
        ET.register_namespace("", namespace[1:-1])
    mirrors = root.find(f"{namespace}mirrors")
    if mirrors is None:
        mirrors = ET.SubElement(root, f"{namespace}mirrors")
    for mirror in list(mirrors):
        if (mirror.findtext(f"{namespace}id") in PUBLIC_REPOSITORIES
                or mirror.findtext(f"{namespace}mirrorOf") in PUBLIC_REPOSITORIES):
            mirrors.remove(mirror)
    for index, (repo_id, url) in enumerate(PUBLIC_REPOSITORIES.items()):
        mirror = ET.Element(f"{namespace}mirror")
        for name, value in (("id", repo_id), ("mirrorOf", repo_id), ("url", url)):
            ET.SubElement(mirror, f"{namespace}{name}").text = value
        mirrors.insert(index, mirror)
    ET.ElementTree(root).write(target, encoding="utf-8", xml_declaration=True)


def main():
    command, *args = sys.argv[1:]
    paths = list(map(Path, args))
    if command == "discard-untracked":
        discard_untracked(*paths)
    elif command == "mirror-settings":
        mirror_settings(*paths)
    elif command == "verify-snapshots":
        repository, seed = paths
        snapshot_lock(repository, None, seed=seed)
    elif command == "snapshot-lock":
        snapshot_lock(*paths)
    elif command == "record-seed":
        record_seed(*paths)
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
