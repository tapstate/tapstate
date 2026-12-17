#!/usr/bin/env python3
"""Run an approved shared-delivery cohort and prepare an unsigned review draft."""

import argparse
from collections import defaultdict
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET


SCRIPTS = Path(__file__).resolve().parent
GATE = runpy.run_path(str(SCRIPTS / "shared-delivery.py"))
DISCOVERY = runpy.run_path(str(SCRIPTS / "_ci-shards.py"))
IDENTIFIER = r"[A-Za-z_$][A-Za-z0-9_$]*"
TARGET = re.compile(
    rf"(?P<class>{IDENTIFIER}(?:\.{IDENTIFIER})*)#(?P<method>{IDENTIFIER})"
    r"(?:\([A-Za-z0-9_.$, \[\]]*\)\[[1-9][0-9]*\])?"
)
PROVIDERS = {"unit": ("test", "surefire-reports"), "it": ("it.test", "failsafe-reports")}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def dump(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def candidate(repo, number, dispatch_branch=""):
    require(re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo) and number > 0,
            "An exact repository and pull request number are required.")
    gh = GATE["gh"]
    path = f"repos/{repo}"
    pr = gh(f"{path}/pulls/{number}")
    if (pr["state"] != "open" or pr["base"]["ref"] != "main"
            or (pr["base"].get("repo") or {}).get("full_name") != repo
            or (pr["head"].get("repo") or {}).get("full_name") != repo):
        return "ineligible", None
    require(not dispatch_branch or dispatch_branch == pr["head"]["ref"] != "main",
            "Dispatch verification from the published pull request branch.")
    pages = gh(f"{path}/issues/{number}/comments?per_page=100", "--paginate", "--slurp")
    shared, groups = GATE["collect"](
        pr, (comment for page in pages for comment in page),
        lambda login: gh(f"{path}/collaborators/{login}/permission")["permission"],
    )
    if not shared:
        return "ordinary", None
    if not groups["scope"]:
        return "missing_scope", None
    _, scope, primary, issues = GATE["approved_scope"](groups)
    head, base = pr["head"]["sha"], pr["base"]["sha"]
    require(all(GATE["OID"].fullmatch(sha) for sha in (head, base)), "Invalid candidate commit.")
    now = gh(f"{path}/git/ref/heads/main")["object"]["sha"]
    if now != base:
        return "stale", None
    return "selected", dict(repo=repo, pr=number, scope=scope, primary=primary,
                            scope_digest=GATE["sha256"](groups["scope"][-1][2]),
                            issues=issues, head=head, base=base)


def snapshot(repo, number, dispatch_branch=""):
    return candidate(repo, number, dispatch_branch)[1]


def target_keys(plan):
    return sorted({target for targets in plan["issues"].values() for target in targets})


def make_plan(path):
    number = os.environ.get("PR_NUMBER", "")
    require(re.fullmatch(r"[1-9][0-9]{0,9}", number), "A pull request number is required.")
    dispatch_branch = os.environ.get("DISPATCH_BRANCH", "")
    require(os.environ.get("GITHUB_EVENT_NAME") != "workflow_dispatch" or dispatch_branch,
            "Dispatch verification from the published pull request branch.")
    outcome, state = candidate(os.environ["GITHUB_REPOSITORY"], int(number), dispatch_branch)
    def record_selection(status):
        dump(path.with_name("selection.json"), dict(status=status, pr=int(number),
             repo=os.environ["GITHUB_REPOSITORY"], head=os.environ.get("EVENT_HEAD", "")))
    with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as outputs:
        if state is None:
            outputs.write("enabled=false\n")
            record_selection(outcome)
            print(f"Shared verification selection: {outcome}.")
            return
        commit = os.environ.get("EVENT_HEAD", "")
        if not GATE["OID"].fullmatch(commit) or state["head"] != commit:
            record_selection("stale")
            raise ValueError("The selected candidate was superseded or its full SHA was not supplied.")
        path_prefix = f'repos/{state["repo"]}'
        base, head = state["base"], state["head"]
        comparison = GATE["gh"](f"{path_prefix}/compare/{base}...{head}?per_page=1")
        if comparison["merge_base_commit"]["sha"] != base:
            outputs.write("enabled=false\n")
            record_selection("stale")
            print("The candidate is behind main. Wait for the next synchronized head.")
            return
        for target in target_keys(state):
            if not TARGET.fullmatch(target):
                record_selection("unsupported")
                raise ValueError(f"Manual evidence required for unsupported target: {target!r}")
        record_selection(outcome)
        dump(path, state)
        outputs.write(f'enabled=true\nhead={state["head"]}\ncloud=true\n')


def resolve_targets(plan, source):
    by_name = defaultdict(list)
    for test in DISCOVERY["discover"](source):
        name = test["class"]
        for alias in {name, name.rsplit(".", 1)[-1]}:
            by_name[alias].append(test)
    targets = {}
    for target in target_keys(plan):
        match = TARGET.fullmatch(target)
        require(match, f"Manual evidence required for unsupported target: {target!r}")
        matches = by_name[match["class"]]
        require(len(matches) == 1, f"Expected one reactor test class for {target!r}; found {len(matches)}.")
        targets[target] = dict(matches[0], method=match["method"], name=target.split("#", 1)[1])
    return targets


def execute(plan, source, evidence, maven_options):
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip()
    require(head == plan["head"], "The checked-out commit differs from the approved candidate.")
    require(subprocess.run(["git", "merge-base", "--is-ancestor", plan["base"], head],
                           cwd=source, check=False).returncode == 0,
            "The candidate is behind the planned main commit.")
    targets = resolve_targets(plan, source)
    modules = {test["module"] for test in targets.values()}
    for module in modules:
        for _, directory in PROVIDERS.values():
            reports = source / module / "target" / directory
            require(not list(reports.glob("TEST-*.xml")), f"Fresh test reports required: {reports}")
    evidence.mkdir(parents=True, exist_ok=False)
    dump(evidence / "targets.json", targets)
    command = ["mvn", "-B", "-ntp", "-Dapi.version=1.44", *maven_options,
               "-pl", ",".join(sorted(modules)), "-am", "verify"]
    for kind, (flag, _) in PROVIDERS.items():
        names = sorted({f'{test["class"]}#{test["method"]}'
                        for test in targets.values() if test["kind"] == kind})
        command.append(f'-D{flag}={",".join(names) or "__ci_shard_no_tests__"}')
    command.extend(["-Dsurefire.failIfNoSpecifiedTests=false", "-Dfailsafe.failIfNoSpecifiedTests=false"])
    proc = subprocess.run(command, cwd=source, check=False)
    for module in sorted(modules):
        for _, directory in PROVIDERS.values():
            relative = Path(module) / "target" / directory
            for report in sorted((source / relative).glob("TEST-*.xml")):
                require(report.is_file() and not report.is_symlink(), f"Unexpected report: {report}")
                destination = evidence / "junit" / relative / report.name
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(report, destination)
    dump(evidence / "execution.json", dict(head=head, base=plan["base"], exit_code=proc.returncode,
                                          run=os.environ.get("GITHUB_RUN_ID"),
                                          attempt=os.environ.get("GITHUB_RUN_ATTEMPT")))
    return proc.returncode


def collect_results(targets, evidence):
    cases = defaultdict(list)
    for path in sorted((evidence / "junit").rglob("TEST-*.xml")):
        suite = ET.parse(path).getroot()
        identity = suite.get("name")
        require(suite.tag == "testsuite" and path.name == f"TEST-{identity}.xml",
                f"Unrecognized JUnit report: {path.name}")
        for case in suite.findall("testcase"):
            require(case.get("classname") == identity, f"Unexpected case class in {path.name}")
            issues = {node.tag for node in case} & {"error", "failure", "skipped"}
            verdict = "failed" if issues & {"error", "failure"} else "skipped" if issues else "passed"
            cases[(path.parent.relative_to(evidence / "junit"), identity, case.get("name"))].append(verdict)

    results = {}
    selected = set()
    for target, test in targets.items():
        relative = Path(test["module"]) / "target" / PROVIDERS[test["kind"]][1]
        identity = relative, test["class"], test["name"]
        selected.add(identity)
        rows = cases.get(identity, [])
        results[target] = rows[0] if len(rows) == 1 else "duplicate" if rows else "missing"
    unrelated_failures = sum(rows.count("failed") for key, rows in cases.items() if key not in selected)
    return results, unrelated_failures


def report(plan, source, evidence, output):
    output.mkdir()
    try:
        return write_report(plan, source, evidence, output)
    except (ValueError, KeyError, OSError, subprocess.SubprocessError, ET.ParseError):
        verdict = output / "acceptance.json"
        if not verdict.exists():
            dump(verdict, dict(schema=1, status="execution_error", candidate=plan))
        raise


def write_report(plan, source, evidence, output):
    source_head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip()
    require(source_head == plan["head"], "Report test inventory requires the exact candidate tree.")
    execution = load(evidence / "execution.json")
    require(all(execution.get(key) == plan[key] for key in ("head", "base")), "Run identity changed.")
    targets = load(evidence / "targets.json")
    require(targets == resolve_targets(plan, source), "Executed target inventory differs from approval or source.")
    results, unrelated = collect_results(targets, evidence)
    current = snapshot(plan["repo"], plan["pr"])
    run, attempt = execution.get("run"), execution.get("attempt")
    require(run == os.environ["GITHUB_RUN_ID"] and run.isdecimal()
            and isinstance(attempt, str) and attempt.isdecimal()
            and 1 <= int(attempt) <= int(os.environ["GITHUB_RUN_ATTEMPT"]),
            "The test evidence belongs to a different GitHub Actions run.")
    link = f'https://github.com/{plan["repo"]}/actions/runs/{run}/attempts/{attempt}'
    current_candidate = plan == current
    lines = ["### Shared delivery verification", "",
             f'Head `{plan["head"]}` and main `{plan["base"]}`.',
             f'Maven exit status: {execution["exit_code"]}. Other failing cases: {unrelated}.', "",
             "| Issue | Approved target | JUnit result |", "| --- | --- | --- |"]
    for issue, approved in plan["issues"].items():
        for target in approved:
            lines.append(f"| #{issue} | `{target}` | {results[target]} |")
    can_draft = current_candidate and execution["exit_code"] == 0 and all(
        result == "passed" for result in results.values()
    )
    status = ("stale" if not current_candidate else
              "execution_error" if execution["exit_code"] else
              "passed" if can_draft else "incomplete")
    junit = evidence / "junit"
    report_digests = {path.relative_to(junit).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                      for path in sorted(junit.rglob("TEST-*.xml"))}
    dump(output / "acceptance.json", dict(
        schema=1, status=status, candidate=plan, evidence=link, attempt=int(attempt),
        maven_exit_code=execution["exit_code"], unrelated_failures=unrelated, junit_sha256=report_digests,
        issues={issue: {"primary": int(issue) == plan["primary"],
                        "targets": {target: results[target] for target in approved}}
                for issue, approved in plan["issues"].items()},
    ))
    if can_draft:
        draft = dict(scope=plan["scope"], head=plan["head"], base=plan["base"], results={
            issue: {target: dict(verdict="passed", evidence=link) for target in approved}
            for issue, approved in plan["issues"].items()
        })
        dump(output / "verification-draft.json", draft)
        marker = json.dumps(draft, sort_keys=True, separators=(",", ":"))
        (output / "verification-draft.md").write_text(
            f"<!-- tapstate-shared-verification {marker} -->\n\n" + "\n".join(lines) + "\n",
            encoding="utf-8",
        )
        lines.extend(["", "Review the raw JUnit and run logs alongside the candidate's test, build, and fixture changes.",
                      "If those changes make the run evidence inconclusive, verify the cases independently before publishing.",
                      "Publish using the existing maintainer verification and Ready procedure."])
    else:
        reason = "The approved scope, head, or main changed." if not current_candidate else (
            "Maven did not complete successfully." if execution["exit_code"] else
            "At least one approved target lacks a unique passing JUnit result."
        )
        lines.extend(["", f"No verification draft was produced. {reason}"])
    (output / "review.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    require(can_draft, "Review the evidence artifact for incomplete or outdated verification.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("plan").add_argument("plan", type=Path)
    run_parser = commands.add_parser("run")
    run_parser.add_argument("plan", type=Path)
    run_parser.add_argument("source", type=Path)
    run_parser.add_argument("evidence", type=Path)
    run_parser.add_argument("maven_options", nargs=argparse.REMAINDER)
    report_parser = commands.add_parser("report")
    report_parser.add_argument("plan", type=Path)
    report_parser.add_argument("source", type=Path)
    report_parser.add_argument("evidence", type=Path)
    report_parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.command == "plan":
        make_plan(args.plan)
    elif args.command == "run":
        sys.exit(execute(load(args.plan), args.source.resolve(), args.evidence.resolve(), args.maven_options))
    else:
        report(load(args.plan), args.source.resolve(), args.evidence, args.output)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, OSError, subprocess.SubprocessError, ET.ParseError) as error:
        sys.exit(f"Shared delivery verification: {error}")
