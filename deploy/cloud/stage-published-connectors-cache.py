#!/usr/bin/env python3
"""Coordinate published JAR fills through trusted GitHub jobs with per-digest queues."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import importlib.util
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlencode

SPEC = importlib.util.spec_from_file_location("published_connectors", Path(__file__).with_name("stage-published-connectors.py"))
assert SPEC is not None and SPEC.loader is not None
PUBLISHED = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PUBLISHED)

WORKFLOW = ".github/workflows/connector-cache-fill.yml"
RUN_VISIBILITY_WINDOW = 30
RUN_VISIBILITY_INTERVAL = 5
CALLERS = frozenset({
    ".github/workflows/release.yml", ".github/workflows/nightly-test.yml",
    ".github/workflows/nightly-feature-test.yml", ".github/workflows/nightly-batch.yml",
})


def command(arguments: list[str], *, timeout: int = 60, input_text: str | None = None) -> str:
    return subprocess.run(arguments, capture_output=True, text=True, input=input_text,
                          timeout=timeout, check=True).stdout


def lookup_response(output: str | bytes, diagnostic: dict) -> str:
    if isinstance(output, bytes):
        output = output.decode("utf-8", errors="replace")
    sections = re.split(r"\r?\n\r?\n", output, maxsplit=1)
    if len(sections) != 2 or not sections[0].startswith("HTTP/"):
        return output
    headers, body = sections
    status_line, *fields = headers.splitlines()
    status = re.fullmatch(r"HTTP/\S+ ([1-5][0-9]{2})(?: .*)?", status_line)
    if status:
        diagnostic["http_status"] = int(status[1])
    for field in fields:
        name, _, value = field.partition(":")
        value = value.strip()
        if name.lower() == "x-github-request-id" and re.fullmatch(r"[0-9A-Fa-f:]{8,80}", value):
            diagnostic["github_request_id"] = value
        if name.lower() == "x-ratelimit-remaining" and value == "0":
            diagnostic["rate_limit_exhausted"] = True
    return body


def transport_error(stderr: str) -> str:
    message = stderr.lower()
    for label, patterns in (
        ("timeout", ("timeout", "deadline exceeded")),
        ("dns", ("no such host", "could not resolve", "name resolution")),
        ("tls", ("tls:", "x509:", "certificate")),
        ("connection", ("connection refused", "connection reset", "network is unreachable")),
        ("eof", (" eof",)),
    ):
        if any(pattern in message for pattern in patterns):
            return label
    return "unknown"


def logged_run_lookup(arguments: list[str], context: dict) -> dict:
    diagnostic = dict(context, lookup_at=datetime.now(timezone.utc).isoformat(timespec="milliseconds"))
    try:
        body = lookup_response(command([*arguments, "--include"]), diagnostic)
        run = json.loads(body) if body.strip() else {}
        created_at = run.get("created_at") if isinstance(run, dict) else None
        if isinstance(created_at, str) and re.fullmatch(
                r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?Z", created_at):
            diagnostic["child_created_at"] = created_at
        return run
    except subprocess.CalledProcessError as error:
        lookup_response(error.stdout or "", diagnostic)
        if diagnostic.get("http_status", 0) < 400:
            diagnostic["transport_error"] = transport_error(error.stderr or "")
        raise
    except subprocess.TimeoutExpired as error:
        lookup_response(error.output or "", diagnostic)
        diagnostic["transport_error"] = "timeout"
        raise
    except OSError:
        diagnostic["transport_error"] = "cli_start_failure"
        raise
    finally:
        label = "run lookup retry" if "lookup_retry" in context else "first run lookup"
        print(f"connector cache {label}: " + json.dumps(diagnostic), file=sys.stderr)


def api(repo: str, route: str, payload: dict | None = None, *, lookup: dict | None = None) -> dict:
    endpoint = f"repos/{repo}/{route}" if route else f"repos/{repo}"
    arguments = ["gh", "api", endpoint]
    if payload is not None:
        arguments.extend(("--method", "POST", "--input", "-"))
    if lookup is not None:
        return logged_run_lookup(arguments, lookup)
    output = command(arguments, input_text=json.dumps(payload) if payload is not None else None)
    return json.loads(output) if output.strip() else {}


def first_fill_lookup(repo: str, run_id: int, context: dict, visibility_deadline: float | None) -> dict:
    route = f"actions/runs/{run_id}"
    retries = 0
    while True:
        lookup = dict(context, lookup_retry=retries) if retries else context
        try:
            return api(repo, route, lookup=lookup)
        except subprocess.CalledProcessError as error:
            diagnostic = {}
            lookup_response(error.stdout or "", diagnostic)
            # A successful dispatch can name a run before its detail endpoint can read it.
            if (visibility_deadline is None or diagnostic.get("http_status") != 404
                    or time.monotonic() + RUN_VISIBILITY_INTERVAL >= visibility_deadline):
                raise
            time.sleep(RUN_VISIBILITY_INTERVAL)
            if time.monotonic() >= visibility_deadline:
                raise
            retries += 1


def selection_name(profile: str, attempt: int) -> str:
    if profile not in {"onprem", "cloud"} or attempt < 1:
        raise ValueError("Expected an image profile and a positive run attempt")
    return f"published-connector-selection-{profile}-{attempt}"


def fill_title(parent: int, attempt: int, profile: str) -> str:
    return f"Connector cache | {parent}/{attempt}/{profile}"


def read_selection(path: Path, profile: str) -> list[dict]:
    selected = json.loads(path.read_text(), object_pairs_hook=PUBLISHED.STAGE.unique_object)
    PUBLISHED.verify_selection(selected, profile)
    for entry in selected:
        if not all(isinstance(entry.get(key), str) and entry[key] for key in
                   ("url", "version", "groupId", "artifactId", "pdkApiVersion")):
            raise ValueError("Incomplete published connector coordinate")
        parsed = PUBLISHED.urlsplit(entry["url"])
        if (parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password
                or parsed.query or parsed.fragment):
            raise ValueError("Invalid published connector URL")
    return selected


def receive_parent(repo: str, parent: int, attempt: int, profile: str, output: Path) -> list[dict]:
    repository = api(repo, "")
    if parent < 1 or attempt < 1:
        raise ValueError("Expected a positive producer run and attempt")
    run = api(repo, f"actions/runs/{parent}/attempts/{attempt}")
    branch = repository["default_branch"]
    path = run.get("path", "").split("@", 1)[0]
    if (run.get("head_branch") != branch or path not in CALLERS
            or (run.get("head_repository") or {}).get("id") != repository["id"]
            or run.get("run_attempt") != attempt or run.get("id") != parent):
        raise ValueError("Connector fill requires a trusted default-branch image run")
    if os.environ.get("GITHUB_REF") != f"refs/heads/{branch}":
        raise ValueError("Connector fill must use the default branch cache scope")
    name = selection_name(profile, attempt)
    # The unique artifact name includes the original producer attempt.
    command(["gh", "run", "download", str(parent), "--repo", repo, "--name", name, "--dir", str(output)])
    return read_selection(output / "release-connector-selection.json", profile)


def plan(repo: str, parent: int, attempt: int, profile: str, output: Path) -> None:
    output.mkdir(parents=True, exist_ok=True)
    selected = receive_parent(repo, parent, attempt, profile, output)
    entries = {}
    for entry in selected:
        previous = entries.setdefault(entry["sha256"], entry)
        if previous != entry:
            raise ValueError("A SHA-256 is associated with conflicting connector coordinates")
    bundle_digest = hashlib.sha256("".join(digest + "\n" for digest in sorted(entries)).encode()).hexdigest()
    matrix = {"include": [{"sha256": digest, "entry": json.dumps(entry, sort_keys=True),
                           "bundle_key": "published-connector-jars-v1-" + bundle_digest}
                          for digest, entry in sorted(entries.items())]}
    with open(os.environ["GITHUB_OUTPUT"], "a") as result:
        result.write("matrix=" + json.dumps(matrix, separators=(",", ":")) + "\n")


def verify_cached(entry: dict, cache_dir: Path) -> bool:
    candidate = cache_dir / f"{entry['sha256']}.jar"
    if not candidate.is_file() or candidate.is_symlink():
        return False
    try:
        PUBLISHED.inspect(candidate, entry)
    except (OSError, ValueError, KeyError, PUBLISHED.STAGE.StageError, PUBLISHED.zipfile.BadZipFile):
        return False
    return True


def fill(entry: dict, cache_dir: Path, seed_dir: Path | None = None) -> bool:
    """Called only inside a GitHub concurrency job after its cache restore."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    if verify_cached(entry, cache_dir):
        return False
    if seed_dir is not None and verify_cached(entry, seed_dir):
        with tempfile.TemporaryDirectory(prefix=".seed-", dir=cache_dir) as temporary:
            seeded = Path(temporary) / f"{entry['sha256']}.jar"
            shutil.copyfile(seed_dir / seeded.name, seeded)
            seeded.replace(cache_dir / seeded.name)
        return True
    with tempfile.TemporaryDirectory(prefix=".fill-", dir=cache_dir) as temporary:
        destination = Path(temporary) / f"{entry['id']}.jar"
        PUBLISHED.fetch_jar(entry, destination, cache_dir)
    return True


def hydrate(repo: str, parent: int, attempt: int, profile: str, selection: Path, cache_dir: Path,
            *, wait_seconds: int = 5400) -> None:
    if parent < 1 or attempt < 1:
        raise ValueError("Expected a positive producer run and attempt")
    selected = read_selection(selection, profile)
    title = fill_title(parent, attempt, profile)
    repository = api(repo, "")
    branch = repository["default_branch"]
    if os.environ.get("GITHUB_REF") != f"refs/heads/{branch}":
        raise ValueError("Coordinated fills require the default branch cache scope")
    payload = {"ref": branch, "inputs": {"parent-run": str(parent), "parent-attempt": str(attempt),
                                       "profile": profile}, "return_run_details": True}
    started = time.monotonic()
    deadline = started + wait_seconds
    run_id = None
    visibility_deadline = None
    try:
        response = api(repo, f"actions/workflows/{WORKFLOW.rsplit('/', 1)[1]}/dispatches", payload)
        run_id = response.get("workflow_run_id")
        if run_id is not None:
            visibility_deadline = min(deadline, time.monotonic() + RUN_VISIBILITY_WINDOW)
    except subprocess.CalledProcessError as error:
        if any(f"(HTTP {status})" in (error.stderr or "") for status in (400, 401, 403, 404, 422, 429)):
            raise
        # An ambiguous server/transport response can still have created a run.
    except subprocess.TimeoutExpired:
        # Reconcile a lost response without issuing a second dispatch.
        pass
    first_lookup = True
    while time.monotonic() < deadline:
        if run_id is None:
            query = urlencode({"branch": branch, "event": "workflow_dispatch", "per_page": 100})
            runs = api(repo, f"actions/workflows/{WORKFLOW.rsplit('/', 1)[1]}/runs?{query}")
            matching = [run for run in runs["workflow_runs"] if run.get("display_title") == title]
            if matching:
                run_id = min(run["id"] for run in matching)
            elif runs["total_count"] >= 100:
                raise ValueError("Cannot reconcile a fill dispatch with a truncated run list")
        if run_id is not None:
            if first_lookup:
                lookup = {"parent_run": parent, "parent_attempt": attempt, "profile": profile, "child_run": run_id}
                source_sha = os.environ.get("TAPSTATE_CACHE_SOURCE_SHA", "")
                if re.fullmatch(r"[0-9a-f]{40}", source_sha):
                    lookup["source_sha"] = source_sha
                run = first_fill_lookup(repo, run_id, lookup, visibility_deadline)
                first_lookup = False
            else:
                run = api(repo, f"actions/runs/{run_id}")
            if (run.get("id") != run_id or run.get("path", "").split("@", 1)[0] != WORKFLOW
                    or run.get("head_branch") != branch
                    or run.get("event") != "workflow_dispatch"):
                raise ValueError("Connector fill response belongs to another run")
            if run.get("display_title") != title:
                if (run["status"] != "completed" and run.get("display_title") == "Fill published connector cache"
                        and time.monotonic() < started + RUN_VISIBILITY_WINDOW):
                    time.sleep(RUN_VISIBILITY_INTERVAL)
                    continue
                raise ValueError("Connector fill response belongs to another run")
            if run["status"] == "completed":
                if run["conclusion"] != "success":
                    raise ValueError(f"Connector cache fill {run_id} did not succeed")
                break
        time.sleep(10)
    else:
        raise ValueError("Timed out waiting for published connector cache fills")
    cache_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="connector-cache-receipt-") as temporary:
        destination = Path(temporary)
        for entry in selected:
            digest = entry["sha256"]
            artifact = destination / digest
            command(["gh", "run", "download", str(run_id), "--repo", repo,
                     "--name", f"published-connector-jar-{digest}", "--dir", str(artifact)])
            receipt = json.loads((artifact / "entry.json").read_text())
            if receipt != entry:
                raise ValueError(f"Connector cache receipt differs for {entry['id']}")
            jar = artifact / f"{digest}.jar"
            PUBLISHED.inspect(jar, entry)
            cached = cache_dir / jar.name
            if verify_cached(entry, cache_dir):
                continue
            with tempfile.TemporaryDirectory(prefix=".receive-", dir=cache_dir) as received:
                path = Path(received) / jar.name
                shutil.copyfile(jar, path)
                path.replace(cached)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan", "fill", "verify", "probe", "hydrate"))
    parser.add_argument("--profile", choices=("onprem", "cloud"))
    parser.add_argument("--parent-run", type=int)
    parser.add_argument("--parent-attempt", type=int)
    parser.add_argument("--selection", type=Path)
    parser.add_argument("--cache-dir", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--seed-dir", type=Path)
    args = parser.parse_args()
    try:
        if args.command == "plan":
            plan(os.environ["GITHUB_REPOSITORY"], args.parent_run, args.parent_attempt, args.profile, args.output)
        elif args.command == "hydrate":
            hydrate(os.environ["GITHUB_REPOSITORY"], args.parent_run, args.parent_attempt, args.profile,
                    args.selection, args.cache_dir)
        else:
            entry = json.loads(os.environ["CONNECTOR_ENTRY"], object_pairs_hook=PUBLISHED.STAGE.unique_object)
            if not PUBLISHED.STAGE.SHA256.fullmatch(entry["sha256"]):
                raise ValueError("Invalid connector digest")
            if args.command == "probe":
                with open(os.environ["GITHUB_OUTPUT"], "a") as result:
                    result.write(f"valid={str(verify_cached(entry, args.cache_dir)).lower()}\n")
                return 0
            if args.command == "verify":
                if not verify_cached(entry, args.cache_dir):
                    raise ValueError("Published cache generation is unavailable or invalid")
                changed = False
            else:
                changed = fill(entry, args.cache_dir, args.seed_dir)
            (args.cache_dir / "entry.json").write_text(json.dumps(entry, sort_keys=True) + "\n")
            with open(os.environ["GITHUB_OUTPUT"], "a") as result:
                result.write(f"changed={str(changed).lower()}\n")
    except (OSError, ValueError, KeyError, PUBLISHED.STAGE.StageError,
            PUBLISHED.zipfile.BadZipFile, subprocess.SubprocessError) as error:
        print(f"published connector cache refused: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
