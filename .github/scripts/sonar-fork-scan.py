#!/usr/bin/env python3
"""Run the scanner with a trusted configuration and an isolated fork build's data."""
from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET


def reactor_modules(source):
    # Read only the reactor module paths. Maven configuration is never evaluated
    # on the scanner runner.
    pending = [Path(".")]
    modules = set()
    while pending:
        module = pending.pop()
        if module in modules:
            continue
        pom = source / module / "pom.xml"
        if pom.resolve(strict=True) != pom:
            raise ValueError(f"Symbolic link in reactor path: {module}")
        children = ET.parse(pom).findall("./{*}modules/{*}module")
        for element in children:
            child = Path((element.text or "").strip())
            if child == Path(".") or child.is_absolute() or ".." in child.parts:
                raise ValueError(f"Invalid reactor module path in {module}")
            pending.append(module / child)
        modules.add(module)
    return modules


def source_roots(source, modules, kind):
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
        module = Path(name[:name.index(marker)])
        if module not in modules:
            continue
        if metadata.startswith("120000 "):
            raise ValueError(f"Symbolic link in Java source tree: {name}")
        if name.endswith(".java"):
            roots.add(module / marker)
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
    modules = reactor_modules(source)
    production = source_roots(source, modules, "main")
    tests = source_roots(source, modules, "test")
    coverage = [path for path in files if path.name == "jacoco.xml"]
    if not production or not coverage:
        raise ValueError("Fork analysis requires Java sources and JaCoCo coverage")
    # SonarQube 9.9 exposes this timestamp on the published PR snapshot.
    scan_date = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S%z")
    (temporary / "fork-sonar-expected-date.txt").write_text(scan_date)
    parameters = {
        "sonar.projectDate": scan_date,
        "sonar.projectKey": "tapstate",
        "sonar.sources": path_list(production),
        "sonar.java.binaries": path_list(bytecode_roots(files, inputs, production, "classes")),
        "sonar.coverage.jacoco.xmlReportPaths": path_list(coverage),
        "sonar.pullrequest.key": os.environ["PR"],
        "sonar.pullrequest.branch": os.environ["HEAD_REF"],
        "sonar.pullrequest.base": os.environ["BASE_REF"],
        "sonar.scm.revision": os.environ["HEAD_SHA"],
        "sonar.working.directory": str(temporary / "fork-sonar-work"),
        "sonar.scanner.metadataFilePath": str(temporary / "fork-sonar-task.txt"),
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
            # SonarScanner expands property placeholders before analysis.
            if "${" in value:
                raise ValueError(f"Property interpolation is not allowed in {name}")
            escaped = value.replace("\\", "\\\\").replace("\r", "\\r").replace("\n", "\\n")
            settings.write(f"{name}={escaped}\n")
        settings.flush()
        subprocess.run(["sonar-scanner", f"-Dproject.settings={settings.name}"],
                       cwd=source, check=True)



if __name__ == "__main__":
    try:
        scan(*(Path(value).resolve(strict=True) for value in sys.argv[1:]))
    except (KeyError, OSError, ValueError, ET.ParseError, subprocess.CalledProcessError) as error:
        sys.exit(f"Fork Sonar analysis failed: {error}")
