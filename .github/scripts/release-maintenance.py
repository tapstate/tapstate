#!/usr/bin/env python3
"""Resolve the reviewed repository commits for a maintenance patch."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import quote

TAG = re.compile(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
SHA = re.compile(r"[0-9a-f]{40}")
ROOT = Path(__file__).resolve().parent


def api(repo, route, token, *, optional=False, paginate=False):
    args = ["gh", "api"]
    if paginate:
        args.extend(("--paginate", "--slurp"))
    result = subprocess.run(
        [*args, f"repos/{repo}/{route}"],
        env={**os.environ, "GH_TOKEN": token},
        capture_output=True, text=True, check=False,
    )
    if result.returncode:
        if optional and "(HTTP 404)" in result.stderr:
            return None
        raise ValueError(f"{repo}: {route}: {result.stderr.strip()}")
    return json.loads(result.stdout)


def version(tag):
    match = TAG.fullmatch(tag)
    return tuple(map(int, match.groups())) if match else None


def published(release):
    return bool(release["published_at"]) and not release["draft"] and not release["prerelease"]


def maintenance_branch(repo, tag, token):
    base = version(tag)
    if base is None or base < (0, 9, 0):
        raise ValueError("maintenance tag must be a published version at or above v0.9.0")
    pages = api(repo, "releases?per_page=100", token, paginate=True)
    versions = [
        version(release["tag_name"]) for page in pages for release in page
        if published(release) and version(release["tag_name"]) is not None
    ]
    if base not in versions:
        raise ValueError(f"{repo}: {tag} is not a published release")
    latest = max(versions)
    if base[0] != latest[0]:
        raise ValueError(f"{tag} must be on a minor line of the current major")
    newest = max(item for item in versions if item[:2] == base[:2])
    if newest != base:
        raise ValueError(f"{tag} is stale; use v{'.'.join(map(str, newest))}")
    return f"maintenance/{base[0]}.{base[1]}", f"{base[0]}.{base[1]}.{base[2] + 1}"


def commit(repo, ref, token):
    sha = api(repo, f"commits/{quote(ref, safe='')}", token)["sha"]
    if not SHA.fullmatch(sha):
        raise ValueError(f"{repo}: invalid commit returned for {ref}")
    return sha


def verify_protection(repo, branch, sha, token):
    rules = api(repo, f"rules/branches/{quote(branch, safe='')}", token)
    kinds = {rule["type"] for rule in rules}
    if not {"creation", "deletion", "non_fast_forward", "required_status_checks"} <= kinds:
        raise ValueError(f"{repo}: {branch} is missing required maintenance branch protections")
    if not any(
        rule["type"] == "pull_request"
        and rule["parameters"]["required_approving_review_count"] > 0
        and rule["parameters"]["require_code_owner_review"]
        for rule in rules
    ):
        raise ValueError(f"{repo}: {branch} requires protected code-owner review")
    for path in (".github/CODEOWNERS", "CODEOWNERS", "docs/CODEOWNERS"):
        codeowners = api(repo, f"contents/{path}?ref={sha}", token, optional=True)
        if codeowners and codeowners["size"] > 0:
            break
    else:
        raise ValueError(f"{repo}: {branch} has no CODEOWNERS file on the selected commit")
    subprocess.run(
        ["bash", str(ROOT / "checks-on-commit.sh"), "--exact-sha", "--sha", sha, "--from-ruleset", branch],
        env={**os.environ, "GITHUB_REPOSITORY": repo, "GH_TOKEN": token},
        stdout=sys.stderr, check=True,
    )


def select(repo, tag, branch, token, required):
    release = api(repo, f"releases/tags/{tag}", token)
    if not published(release):
        raise ValueError(f"{repo}: {tag} is not a published release")
    base = commit(repo, f"refs/tags/{tag}", token)
    head = api(repo, f"branches/{quote(branch, safe='')}", token, optional=True)
    if head is None:
        if required:
            raise ValueError(f"{repo}: missing maintenance branch {branch}")
        return tag, base
    if not head["protected"]:
        raise ValueError(f"{repo}: {branch} is unprotected")
    sha = head["commit"]["sha"]
    if not SHA.fullmatch(sha):
        raise ValueError(f"{repo}: invalid commit returned for {branch}")
    comparison = api(repo, f"compare/{base}...{sha}", token)
    if comparison["status"] not in {"ahead", "identical"}:
        raise ValueError(f"{repo}: {branch} does not descend from {tag}")
    verify_protection(repo, branch, sha, token)
    return branch, sha


def resolve(tag):
    repo = os.environ["GITHUB_REPOSITORY"]
    token = os.environ["GH_TOKEN"]
    satellite_token = os.environ["RELEASE_SATELLITE_TOKEN"]
    branch, release_version = maintenance_branch(repo, tag, token)
    entries = {"source": (repo, *select(repo, tag, branch, token, True))}
    satellites = [
        line.split("#", 1)[0].strip()
        for line in (ROOT.parent / "release-satellites.txt").read_text().splitlines()
    ]
    for satellite in filter(None, satellites):
        key = satellite.split("/")[1].removeprefix("tapstate-")
        entries[key] = (satellite, *select(satellite, tag, branch, satellite_token, False))
    return release_version, entries


def main():
    if len(sys.argv) not in (2, 5):
        sys.exit("usage: release-maintenance.py TAG [SOURCE_SHA WEB_SHA VERSION]")
    tag = sys.argv[1]
    try:
        release_version, entries = resolve(tag)
        if len(sys.argv) == 5:
            expected = (entries["source"][2], entries["web"][2], release_version)
            if tuple(sys.argv[2:]) != expected:
                raise ValueError("maintenance sources or version changed after the release pin")
            return
        print(f"version={release_version}")
        print(f"source_branch={entries['source'][1]}")
        for key, (repo, ref, sha) in entries.items():
            output = "sha" if key == "source" else f"{key}_sha"
            print(f"{output}={sha}")
            print(f"- `{repo}` / `{ref}` / `{sha}`", file=sys.stderr)
    except (ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"maintenance release: {error}")


if __name__ == "__main__":
    main()
