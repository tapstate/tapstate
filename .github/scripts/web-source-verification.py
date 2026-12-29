#!/usr/bin/env python3
"""Execute the full checks declared by a pinned frontend source revision."""

import argparse
import json
import re
import tempfile
from pathlib import Path
import subprocess
import sys


class SourceError(ValueError):
    pass


def package(root, path):
    target = root / path / "package.json"
    if not target.is_file():
        return None
    value = json.loads(target.read_text())
    if not isinstance(value.get("name"), str) or not isinstance(value.get("scripts", {}), dict):
        raise SourceError("Invalid source package manifest: " + path)
    return value


def commands(root, contract, phase):
    if contract not in {"op-current-v1", "op-0.9-v1", "op-0.10-v1"}:
        raise SourceError("Unknown frontend compatibility contract")
    modern = contract == "op-current-v1"
    root_package = package(root, ".")
    if root_package is None:
        raise SourceError("Pinned source has no workspace manifest")
    result = []

    def script(manifest, name, required=False, args=()):
        if manifest is None or name not in manifest.get("scripts", {}):
            if required:
                raise SourceError("Pinned source lacks required full check: " + name)
            return False
        command = ["pnpm", name, *args] if manifest is root_package else ["pnpm", "--filter", manifest["name"], name, *args]
        result.append(command)
        return True

    if phase == "checks":
        for name in ("typecheck", "lint", "ui:docs:check"):
            script(root_package, name, required=True)
        for app in ("web", "cloud"):
            manifest = package(root, "apps/" + app)
            script(manifest, "i18n:check", required=True)
            script(manifest, "test", required=True, args=("--maxWorkers=2",))
        e2e = package(root, "e2e")
        script(e2e, "test:runner", required=modern)
        if modern and (e2e is None or "test" not in e2e.get("scripts", {})
                       or not (root / "e2e/playwright.config.ts").is_file()):
            raise SourceError("Current frontend source lacks its full browser suite")
        if e2e is not None and "test" in e2e.get("scripts", {}) and not (root / "e2e/playwright.config.ts").is_file():
            raise SourceError("Pinned frontend browser suite has lost its configuration")
        if list((root / ".github/scripts").glob("test_*.py")):
            result.append([sys.executable, "-B", "-m", "unittest", "discover", "-s", ".github/scripts", "-p", "test_*.py"])
        for path in (".github/scripts/ci-selection.test.mjs", ".github/scripts/ci-smoke.test.mjs"):
            if (root / path).is_file():
                result.append(["node", "--test", path])
        script(package(root, "apps/cloud"), "build", required=True)
    elif phase == "browser":
        ui = package(root, "packages/ui")
        e2e = package(root, "e2e")
        has_ui_test = ui is not None and "test" in ui.get("scripts", {})
        has_smoke = e2e is not None and "test" in e2e.get("scripts", {})
        if has_ui_test or has_smoke:
            browser = ui if has_ui_test else e2e
            result.append(["pnpm", "--filter", browser["name"], "exec", "playwright", "install", "--only-shell", "--with-deps", "chromium"])
        docs = package(root, "packages/ui-docs")
        script(docs, "build", required=modern)
        if has_ui_test:
            script(ui, "test", args=("--maxWorkers=2",))
        elif not script(ui, "storybook:build"):
            raise SourceError("Pinned UI source has no complete browser or documentation build check")
    else:
        raise SourceError("Unknown source verification phase")
    return result


def inventory_files(values, root, app):
    if not isinstance(values, list):
        raise SourceError("Vitest discovery did not return a file inventory")
    app_root = (root / "apps" / app).resolve()
    files = []
    for value in values:
        name = value if isinstance(value, str) else value.get("file") if isinstance(value, dict) else None
        if not isinstance(name, str):
            raise SourceError("Vitest inventory has an invalid file identity")
        path = Path(name)
        if not path.is_absolute():
            path = root / path if name.startswith("apps/") else app_root / path
        try:
            relative = path.resolve().relative_to(app_root).as_posix()
        except ValueError as error:
            raise SourceError("Vitest file lies outside its pinned application") from error
        if not re.search(r"\.test\.[cm]?[jt]sx?$", relative) or relative in files:
            raise SourceError("Vitest inventory has an invalid or duplicate test file")
        files.append(relative)
    if not files:
        raise SourceError("Full Vitest discovery returned zero test files")
    return sorted(files)


def verify_vitest(discovery, report, root, app):
    expected = inventory_files(discovery, root, app)
    if (report.get("success") is not True or report.get("numFailedTests")
            or report.get("numFailedTestSuites") or not report.get("numPassedTests")
            or not isinstance(report.get("testResults"), list)):
        raise SourceError("Full Vitest execution did not report successful tests")
    executed, passed, skipped = [], 0, 0
    for suite in report["testResults"]:
        path = inventory_files([suite.get("name")], root, app)[0]
        assertions = suite.get("assertionResults")
        if not isinstance(assertions, list) or not any(item.get("status") == "passed" for item in assertions):
            raise SourceError("Vitest file has no successful executed assertion")
        for assertion in assertions:
            if assertion.get("status") == "passed":
                passed += 1
                continue
            known_conditional = (app == "web"
                and path == "features/pipelines/components/reference-wizard/PipelineAiCopilot.test.tsx"
                and assertion.get("title") == "consumes a Java-produced stream through the real AI SDK client"
                and assertion.get("status") in {"pending", "skipped", "todo"})
            if not known_conditional or skipped:
                raise SourceError("Vitest assertion failed or was unexpectedly skipped")
            skipped += 1
        executed.append(path)
    if sorted(executed) != expected or passed != report["numPassedTests"]:
        raise SourceError("Vitest executed a different full test inventory or count")
    return {"discoveredFiles": len(expected), "executedFiles": len(executed),
            "passedTests": passed, "knownConditionalSkips": skipped}


def run_vitest(root, app, command, directory):
    with tempfile.TemporaryDirectory(prefix="web-source-vitest-", dir=directory) as temporary:
        discovery, execution = Path(temporary) / "discovery.json", Path(temporary) / "execution.json"
        subprocess.run(["pnpm", "--filter", app, "exec", "vitest", "list", "--filesOnly", "--json=" + str(discovery)],
                       cwd=root, check=True, capture_output=True, text=True)
        subprocess.run([*command, "--reporter=json", "--outputFile=" + str(execution)], cwd=root, check=True)
        result = verify_vitest(json.loads(discovery.read_text()), json.loads(execution.read_text()), root, app)
        print("Full " + app + " test evidence " + json.dumps(result), flush=True)
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--contract", required=True)
    parser.add_argument("--phase", choices=("checks", "browser"), required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = args.root.resolve()
    checks = commands(root, args.contract, args.phase)
    if not checks:
        raise SourceError("No full source checks were discovered")
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    result = {"contract": args.contract, "phase": args.phase, "sourceRevision": revision,
              "checks": [], "unitTests": {}, "passed": False}
    try:
        for command in checks:
            print("Full pinned-source check " + " ".join(command), flush=True)
            if len(command) > 3 and command[1] == "--filter" and command[2] in {"web", "cloud"} and command[3] == "test":
                result["unitTests"][command[2]] = run_vitest(root, command[2], command, args.output.parent)
            else:
                subprocess.run(command, cwd=root, check=True)
            result["checks"].append(command)
        if args.phase == "checks":
            entry = root / "apps/cloud/dist/index.html"
            if not entry.is_file() or entry.stat().st_size == 0:
                raise SourceError("Pinned Console production build has no entry point")
        result["passed"] = True
    finally:
        args.output.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    try:
        main()
    except (SourceError, OSError, ValueError, subprocess.SubprocessError) as error:
        print("Full frontend source verification failed: " + str(error), file=sys.stderr)
        sys.exit(1)
