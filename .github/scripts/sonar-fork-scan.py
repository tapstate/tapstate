#!/usr/bin/env python3
"""Run the scanner with a trusted configuration and an isolated fork build's data."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def source_roots(source, kind):
    marker = f"src/{kind}/java/"
    entries = subprocess.check_output(
        ["git", "ls-files", "--stage", "-z", "--", f":(glob)**/{marker}**"],
        cwd=source,
    ).decode()
    roots = set()
    for entry in entries.split("\0"):
        if not entry:
            continue
        metadata, name = entry.split("\t", 1)
        if metadata.startswith("120000 "):
            raise ValueError(f"Symbolic link in Java source tree: {name}")
        if name.endswith(".java"):
            module = name[:name.index(marker)]
            roots.add(Path(module) / marker)
    return sorted(roots)


def artifact_files(inputs):
    files = []
    for path in inputs.rglob("*"):
        if path.is_symlink():
            raise ValueError(f"Symbolic link in scanner inputs: {path.relative_to(inputs)}")
        if not path.is_file():
            continue
        parts = path.relative_to(inputs).parts
        if (path.suffix == ".class" and
                any(pair in zip(parts, parts[1:]) for pair in
                    (("target", "classes"), ("target", "test-classes")))):
            files.append(path)
        elif path.suffix == ".jar" and parts[-3:-1] == ("target", "sonar-dependencies"):
            files.append(path)
        elif parts[-4:] == ("target", "site", "jacoco", "jacoco.xml"):
            files.append(path)
        else:
            raise ValueError(f"Unexpected scanner input: {path.relative_to(inputs)}")
    return sorted(files)


def bytecode_roots(files, inputs, roots, artifact_dir):
    paths = []
    for root in roots:
        compiled = inputs / root.parents[2] / "target" / artifact_dir
        if not any(path.is_relative_to(compiled) for path in files if path.suffix == ".class"):
            raise ValueError(f"Missing {artifact_dir} for {root}")
        paths.append(compiled)
    return paths


def path_list(paths):
    values = [str(path) for path in paths]
    if any("," in value or "\n" in value or "\r" in value for value in values):
        raise ValueError("Scanner paths must not contain commas or line breaks")
    return ",".join(values)


def scan(source, inputs, temporary):
    if not os.environ.get("SONAR_TOKEN") or not os.environ.get("SONAR_HOST_URL"):
        raise ValueError("Configure SONAR_TOKEN and SONAR_HOST_URL for fork analysis")
    files = artifact_files(inputs)
    production = source_roots(source, "main")
    tests = source_roots(source, "test")
    coverage = [path for path in files if path.name == "jacoco.xml"]
    if not production or not coverage:
        raise ValueError("Fork analysis requires Java sources and JaCoCo coverage")
    parameters = {
        "sonar.projectKey": "tapstate",
        "sonar.sources": path_list(production),
        "sonar.java.binaries": path_list(bytecode_roots(files, inputs, production, "classes")),
        "sonar.coverage.jacoco.xmlReportPaths": path_list(coverage),
        "sonar.pullrequest.key": os.environ["PR"],
        "sonar.pullrequest.branch": os.environ["HEAD_REF"],
        "sonar.pullrequest.base": os.environ["BASE_REF"],
        "sonar.scm.revision": os.environ["HEAD_SHA"],
        "sonar.working.directory": str(temporary / "fork-sonar-work"),
    }
    libraries = [path for path in files if path.suffix == ".jar"]
    if libraries:
        parameters["sonar.java.libraries"] = path_list(libraries)
    if tests:
        parameters["sonar.tests"] = path_list(tests)
        parameters["sonar.java.test.binaries"] = path_list(
            bytecode_roots(files, inputs, tests, "test-classes"))
        if libraries:
            parameters["sonar.java.test.libraries"] = path_list(libraries)
    # Keep the trusted settings outside the source checkout. The reactor's
    # full dependency list can exceed the OS limit for a single argument.
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=temporary,
                                     suffix=".properties") as settings:
        for name, value in parameters.items():
            escaped = value.replace("\\", "\\\\").replace("\r", "\\r").replace("\n", "\\n")
            settings.write(f"{name}={escaped}\n")
        settings.flush()
        subprocess.run(["sonar-scanner", f"-Dproject.settings={settings.name}"],
                       cwd=source, check=True)



if __name__ == "__main__":
    try:
        scan(*(Path(value).resolve(strict=True) for value in sys.argv[1:]))
    except (KeyError, OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"Fork Sonar analysis failed: {error}")
