"""Separate verified reactor dependencies from local build outputs."""
import hashlib
import json
import os
import re
import shutil
import sys
from pathlib import Path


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


def split(repository, stable, overlay):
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
        records = {}
        for name, entries in origins.items():
            source = record.parent / name
            if name in installed or not source.is_file():
                continue
            path = directory / name
            target = overlay if dynamic_artifact(path.as_posix()) else stable
            destination = target / path
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, destination)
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
            if name.endswith(".pom")}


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
            else:
                shutil.copyfile(item, target)
    else:
        sys.exit(f"Unknown connector Maven input operation: {command}")


if __name__ == "__main__":
    main()
