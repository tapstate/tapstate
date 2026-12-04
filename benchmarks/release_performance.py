"""Render performance claims from public, version-bound release evidence."""

import argparse
from functools import cache
import json
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory

from actions_review import issue_number
import baseline
import catalog


CODE = "tapstate/tapstate"
PUBLICATION = baseline.REPOSITORY
GITHUB = "https://github.com"
CLOSEOUT = re.compile(r"^<!-- tapstate-performance-closeout (\{.*\}) -->$", re.M)
CODE_PR = re.compile(rf"{re.escape(GITHUB)}/{CODE}/pull/([1-9][0-9]*)")
VERSION = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*")
UNAVAILABLE = "Public measurement evidence was unavailable for one or more performance changes."


class Unavailable(ValueError):
    pass


def require(condition):
    if not condition:
        raise Unavailable()


@cache
def read(repo, endpoint):
    return json.loads(baseline.get_bytes(f"https://api.github.com/repos/{repo}/{endpoint}"))


def index(revision):
    return json.loads(baseline.get_bytes(
        f"https://raw.githubusercontent.com/{PUBLICATION}/{revision}/{baseline.RELEASE_RECORD}"))


def ancestor(older, newer):
    check = subprocess.run(["git", "merge-base", "--is-ancestor", older, newer], check=False, capture_output=True)
    require(check.returncode in (0, 1))
    return check.returncode == 0


def git(*args):
    return subprocess.check_output(["git", *args], stderr=subprocess.DEVNULL)


def selected_rounds(rounds, number, release_base, release):
    retained = []
    for url, row in rounds.items():
        pr = CODE_PR.fullmatch(url)
        if row["disposition"] in {"reverted", "replaced"}:
            continue
        require(pr and row["disposition"] == "retained")
        merge = baseline.sha(row["merge"], 40)
        retained.append((int(pr[1]), merge, baseline.sha(row["verified_tree"], 40)))
    if not any(not ancestor(merge, release_base) for _, merge, _ in retained):
        return []
    if not all(ancestor(merge, release) for _, merge, _ in retained):
        return []
    for pr, merge, tree in retained:
        remote = read(CODE, f"pulls/{pr}")
        require(remote["merged"] is True and remote["merge_commit_sha"] == merge
                and issue_number(remote.get("body") or "") == number
                and git("rev-parse", f"{merge}^{{tree}}").decode().strip() == tree)
    return retained


def released_paths(rounds, measured, release):
    paths = set()
    for _, merged, _ in rounds:
        require(ancestor(merged, measured))
        names = git("diff-tree", "-r", "--no-commit-id", "--no-renames", "--name-only", "-z",
                    f"{merged}^1", merged)
        paths.update(name for name in names.split(b"\0") if name)
    require(paths)
    for path in sorted(paths):
        if git("--literal-pathspecs", "ls-tree", "-z", measured, "--", path) != git(
                "--literal-pathspecs", "ls-tree", "-z", release, "--", path):
            return False
    return True


def published_pair(number, published, directory):
    match = re.fullmatch(rf"{re.escape(GITHUB)}/{PUBLICATION}/pull/([1-9][0-9]*)", published["pr"])
    require(match)
    remote = read(PUBLICATION, f"pulls/{match[1]}")
    require(remote["merged"] is True and remote["base"]["ref"] == "main"
            and issue_number(remote.get("body") or "") == number
            and f"Performance main SHA: {published['code_sha']}" in (remote.get("body") or "").splitlines())
    merged = baseline.sha(remote["merge_commit_sha"], 40)
    commit = read(PUBLICATION, f"git/commits/{merged}")
    parents = commit["parents"]
    require(len(parents) == 2)
    parent = baseline.sha(parents[0]["sha"], 40)
    latest = baseline.sha(read(PUBLICATION, "commits/main")["sha"], 40)
    version = published["version"]
    environment = published["environment"]
    require(VERSION.fullmatch(version) and VERSION.fullmatch(environment))
    at_merge = index(merged)
    current = index(latest)
    starting = index(parent)
    previous = starting["active"][environment]
    require(VERSION.fullmatch(previous) and previous != version
            and starting["schema_version"] == at_merge["schema_version"] == current["schema_version"] == 1
            and at_merge["active"][environment] == version
            and current["versions"][version] == at_merge["versions"][version]
            and current["versions"][previous] == starting["versions"][previous])
    entry = current["versions"][version]
    require(all(entry[key] == published[key] for key in ("id", "environment", "code_sha", "commit", "sha256"))
            and entry["path"] == f"baselines/{environment}/{version}/baseline.json")
    require(read(PUBLICATION, f"compare/{merged}...{latest}")["status"] in {"ahead", "identical"}
            and read(PUBLICATION, f"compare/{baseline.sha(entry['commit'], 40)}...{merged}")["status"] == "ahead")
    pair = []
    for source_version in (previous, version):
        target = directory / source_version
        target.mkdir()
        record = current["versions"][source_version]
        require(record["path"] == f"baselines/{environment}/{source_version}/baseline.json"
                and read(PUBLICATION, f"compare/{baseline.sha(record['commit'], 40)}...{latest}")["status"]
                in {"ahead", "identical"})
        receipt = baseline.pin(target, environment, source_version, record_commit=latest, fetch=baseline.get_bytes)
        require(receipt["status"] == "available" and receipt["kind"] == "accepted" and receipt["id"] == published["id"])
        data = catalog.read_json(target / "baseline.json")
        require(data["schema_version"] == baseline.SOURCE_SCHEMA)
        pair.append(data)
    before, after = pair
    return before, after, f"{GITHUB}/{PUBLICATION}/blob/{entry['commit']}/{entry['path']}"


def gains(before, after, main):
    results, unavailable = [], False
    for case, row in sorted(after["cases"].items()):
        previous = before["cases"].get(case, {})
        if row["status"] != "completed":
            continue
        old, new = previous.get("current"), row["current"]
        if old == new:
            continue
        require(all(new["measurement"].get(key) == main[key] for key in ("run_id", "attempt"))
                and new["measurement"]["code_sha"] == main["sha"] and VERSION.fullmatch(case))
        if old is None or old["conditions"] != new["conditions"]:
            unavailable = True
            continue
        changes, comparable = [], False
        rules = after["comparison_rules"]["cases"].get(case, {})
        for arm, data in sorted(new["arms"].items()):
            require(VERSION.fullmatch(arm))
            earlier = old["arms"].get(arm, {}).get("metrics", {})
            for metric, groups in sorted(data["metrics"].items()):
                unit = baseline.metric_unit(metric)
                if not unit or not VERSION.fullmatch(metric) or metric not in rules:
                    continue
                for group in groups:
                    if group["availability"] != "measured":
                        continue
                    for other in earlier.get(metric, ()):
                        if (other["availability"] != "measured"
                                or any(other[key] != group[key] for key in baseline.SOURCE_METRIC_BINDING)):
                            continue
                        comparable = True
                        start, end = other["summary"]["median"], group["summary"]["median"]
                        if (start > end if rules[metric]["worse"] == "higher" else start < end):
                            changes.append(f"`{metric}` (`{arm}`) {start:g} to {end:g} {unit}")
        if changes:
            load = new["conditions"]["effective_load"]
            conditions = [f"{load[field]} {unit}" for field, unit in
                          (("rows", "rows"), ("rate", "events/s"), ("measurement_seconds", "s measured"))
                          if type(load.get(field)) is int and load[field] > 0]
            results.append((case, conditions, changes))
        unavailable |= not comparable
    return results, unavailable


def issue_gains(number, base, release):
    issue = read(CODE, f"issues/{number}")
    require("pull_request" not in issue and [label["name"] for label in issue["labels"]] == ["performance"])
    evidence = CLOSEOUT.findall(issue.get("body") or "")
    require(len(evidence) == 1)
    closeout = json.loads(evidence[0])
    if closeout["decision"] == "abort":
        require(issue["state"] == "closed")
        return [], False
    require(closeout["decision"] == "complete" and issue["state"] == "closed"
            and issue["state_reason"] == "completed")
    rounds = selected_rounds(closeout["rounds"], number, base, release)
    if not rounds:
        return [], False
    main = closeout["main_reports"][CODE]
    measured = baseline.sha(main["sha"], 40)
    published = closeout["baseline"]
    require(published["code_sha"] == measured)
    if not ancestor(measured, release) or not released_paths(rounds, measured, release):
        return [], False
    with TemporaryDirectory(prefix="release-performance-") as temporary:
        before, after, link = published_pair(number, published, Path(temporary))
    results, unavailable = gains(before, after, main)
    lines = []
    for case, conditions, changes in results:
        setup = ", ".join([f"`{after['environment']}`", *conditions])
        lines.append(f"* `{case}` ({setup}) observed {', '.join(changes)}. "
                     f"[Performance issue #{number}]({GITHUB}/{CODE}/issues/{number}) and "
                     f"[published baseline `{after['version']}`]({link}).")
    return lines, unavailable


def section(bodies, base, release):
    numbers, lines, unavailable = set(), [], False
    for body in bodies:
        try:
            number = issue_number(body, required=False)
        except ValueError:
            unavailable = True
            continue
        if number is not None:
            numbers.add(number)
    for number in sorted(numbers):
        try:
            notes, missing = issue_gains(number, base, release)
            lines.extend(notes)
            unavailable |= missing
        except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.CalledProcessError):
            unavailable = True
    if unavailable:
        if lines:
            lines.append("")
        lines.append(UNAVAILABLE)
    return "\n".join(["## Performance improvements", "", *lines]).strip() if lines else ""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base")
    parser.add_argument("release")
    parser.add_argument("input", type=Path)
    args = parser.parse_args()
    base = git("rev-parse", "--verify", f"{args.base}^{{commit}}").decode().strip()
    release = git("rev-parse", "--verify", f"{args.release}^{{commit}}").decode().strip()
    bodies = args.input.read_text().split("\0")
    print(section(bodies, base, release))


if __name__ == "__main__":
    main()
