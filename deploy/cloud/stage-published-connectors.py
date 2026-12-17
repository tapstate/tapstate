#!/usr/bin/env python3
"""Select and stage official Maven connector releases using the packaged host's compatibility rules."""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import zipfile
from pathlib import Path
from urllib.parse import SplitResult, urlsplit

SPEC = importlib.util.spec_from_file_location("connector_stage", Path(__file__).with_name("stage-connectors.py"))
assert SPEC is not None and SPEC.loader is not None
STAGE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(STAGE)
ROOT = Path(__file__).resolve().parents[2]
OP_DEFAULT_CONNECTORS = ("mongodb", "mongodb-atlas")
# DNS, connect, partial transfer, timeout, TLS handshake, and send/receive failures.
RETRYABLE_CURL_EXITS = frozenset({5, 6, 7, 16, 18, 28, 35, 52, 55, 56, 92})
RETRYABLE_HTTP_STATUSES = frozenset({b"408", b"429", b"500", b"502", b"503", b"504"})


def select(boot_jar: Path, profile: str, java: str, extra: tuple[str, ...] = ()) -> list[dict]:
    command = [java, "-Dloader.main=io.tapstate.app.ConnectorBundleSelection", "-cp", str(boot_jar),
               "org.springframework.boot.loader.launch.PropertiesLauncher", profile, *extra]
    selection_timeout = int(os.environ.get("TAPSTATE_OP_SELECTION_TIMEOUT_SECONDS", "300"))
    try:
        process = subprocess.run(command, capture_output=True, check=True, timeout=selection_timeout)
        selected = json.loads(process.stdout, object_pairs_hook=STAGE.unique_object)
    except (OSError, subprocess.SubprocessError, ValueError) as failure:
        diagnostic = (failure.stderr or "").decode(errors="replace") if isinstance(
            failure, subprocess.CalledProcessError) else ""
        line = next((line for line in diagnostic.splitlines() if "Required connector" in line
                     or "No compatible published JAR" in line), "")
        raise STAGE.StageError(line.strip() or "packaged connector selection failed") from failure
    if not isinstance(selected, dict) or set(selected) != {"schemaVersion", "connectors"} or selected["schemaVersion"] != 1:
        raise STAGE.StageError("packaged connector selector returned an invalid response")
    return selected["connectors"]


def download(url: str, destination: Path) -> None:
    parsed = urlsplit(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise STAGE.StageError("connector selection contains an invalid download URL")
    download_timeout = int(os.environ.get("TAPSTATE_OP_DOWNLOAD_TIMEOUT_SECONDS", "120"))
    command = [
        "curl", "--fail", "--silent", "--show-error", "--location", "--proto", "=https", "--proto-redir", "=https",
        "--max-time", str(download_timeout), "--max-filesize", str(STAGE.MAX_JAR_BYTES), "--output", str(destination),
    ]
    diagnostics = os.environ.get("TAPSTATE_OP_DOWNLOAD_DIAGNOSTICS") == "1"
    attempts = 5 if os.environ.get("TAPSTATE_OP_DOWNLOAD_RETRY") == "1" else 1
    if diagnostics:
        command += [
            "--write-out",
            "http=%{http_code} effective_host=%{urle.host} remote_ip=%{remote_ip} redirects=%{num_redirects} "
            "dns=%{time_namelookup}s tcp=%{time_connect}s tls=%{time_appconnect}s "
            "first_byte=%{time_starttransfer}s redirect=%{time_redirect}s total=%{time_total}s bytes=%{size_download}",
        ]
    elif attempts > 1:
        command += ["--write-out", "http=%{http_code}"]
    command.append(url)
    for attempt in range(1, attempts + 1):
        started_at = time.monotonic()
        failure, retryable = download_attempt(command, download_timeout, destination, parsed, diagnostics)
        if failure is None:
            return
        destination.unlink(missing_ok=True)
        if not retryable or attempt == attempts:
            raise STAGE.StageError(f"{destination.name}: Maven artifact download failed ({failure})")
        delay = max(0.0, started_at + 30 - time.monotonic())
        print(f"Connector download {destination.name}: {failure}; retrying in {delay:.3f}s "
              f"(attempt {attempt + 1}/{attempts})", file=sys.stderr, flush=True)
        if delay > 0:
            time.sleep(delay)


def download_attempt(command: list[str], timeout: int, destination: Path,
                     parsed: SplitResult, diagnostics: bool) -> tuple[str | None, bool]:
    try:
        process = subprocess.run(command, capture_output=True, timeout=timeout + 5, check=False)
    except subprocess.TimeoutExpired:
        return "curl process timed out", True
    if diagnostics:
        artifact = parsed.path.rsplit("/", 1)[-1]
        metrics = process.stdout.decode(errors="replace")
        print(f"Connector download {destination.name}: artifact={artifact} host={parsed.hostname} "
              f"exit={process.returncode} {metrics}", file=sys.stderr, flush=True)
        if process.stderr:
            message = " ".join(process.stderr.decode(errors="replace").splitlines())
            message = re.sub(r"https?://\S+", "[URL]", message)
            print(f"Connector download {destination.name}: {message}", file=sys.stderr, flush=True)
    if process.returncode == 0:
        return None, False
    if process.returncode == 22:
        status = process.stdout.partition(b" ")[0].removeprefix(b"http=")
        failure = f"curl exit=22 http={status.decode()}" if status.isdigit() else "curl exit=22"
        return failure, status in RETRYABLE_HTTP_STATUSES
    return f"curl exit={process.returncode}", process.returncode in RETRYABLE_CURL_EXITS


def inspect(path: Path, selected: dict) -> tuple[dict, str]:
    digest, size = STAGE.sha256_and_size(path)
    if digest != selected["sha256"]:
        raise STAGE.StageError(f"{selected['id']}: JAR SHA-256 differs from the selected release")
    with zipfile.ZipFile(path) as jar:
        headers = STAGE.manifest_headers(jar.read("META-INF/MANIFEST.MF"))
        paths = []
        for name in jar.namelist():
            if "/" in name or not name.endswith(".json") or "spec" not in name.lower():
                continue
            try:
                tree = json.loads(jar.read(name))
            except (ValueError, UnicodeError):
                continue
            if isinstance(tree, dict) and isinstance(tree.get("properties"), dict) and tree["properties"].get("id") == selected["id"]:
                paths.append(name)
        if len(paths) != 1:
            raise STAGE.StageError(f"{selected['id']}: expected exactly one matching connector spec")
    if headers.get("Implementation-Version") != selected["version"]:
        raise STAGE.StageError(f"{selected['id']}: JAR version differs from the selected Maven release")
    authentication = headers.get("Authentication", "").strip().lower()
    release_stage = authentication if authentication in {"ga", "beta"} else "alpha"
    return {"id": selected["id"], "bytes": size, "sha256": digest,
            "upstreamRevision": headers.get("Git-Commit-Id"), "pdkApiVersion": selected["pdkApiVersion"],
            "specPath": paths[0], **{key: selected[key] for key in STAGE.COORDINATE_KEYS}}, release_stage


def verify_selection(selected: list[dict], profile: str, extra: tuple[str, ...] = ()) -> None:
    required = {"op": ("mongodb", *extra), "cloud": STAGE.CLOUD_IDS, "onprem": STAGE.PUBLISHED_ONPREM_IDS}
    ids = set(required[profile])
    if (not isinstance(selected, list) or len(selected) != len(ids)
            or any(not isinstance(entry, dict) or not isinstance(entry.get("id"), str) for entry in selected)
            or {entry["id"] for entry in selected} != ids):
        raise STAGE.StageError("packaged connector selection has an incomplete or duplicate profile")
    if any(not isinstance(entry.get("sha256"), str) or not STAGE.SHA256.fullmatch(entry["sha256"])
           for entry in selected):
        raise STAGE.StageError("packaged connector selection has an invalid SHA-256")


def fetch_jar(entry: dict, path: Path, cache_dir: Path | None) -> tuple[dict, str]:
    cached = cache_dir / (entry["sha256"] + ".jar") if cache_dir is not None else None
    if cached is not None and cached.is_file() and not cached.is_symlink():
        try:
            shutil.copyfile(cached, path)
            result = inspect(path, entry)
        except (STAGE.StageError, OSError, KeyError, zipfile.BadZipFile):
            print(f"Connector cache rejected: {entry['id']} sha256={entry['sha256']}", flush=True)
            path.unlink(missing_ok=True)
        else:
            print(f"Connector cache hit: {entry['id']} sha256={entry['sha256']}", flush=True)
            return result
    if cached is not None:
        print(f"Connector cache miss: {entry['id']} sha256={entry['sha256']}", flush=True)
    download(entry["url"], path)
    result = inspect(path, entry)
    if cached is not None:
        with tempfile.TemporaryDirectory(prefix=".jar-", dir=cache_dir) as temporary:
            verified = Path(temporary) / cached.name
            shutil.copyfile(path, verified)
            verified.replace(cached)
    return result


def stage(boot_jar: Path, profile: str, output: Path, java: str = "java", *,
          selection: list[dict] | None = None, extra: tuple[str, ...] = (),
          release_stage: str | None = None, cache_dir: Path | None = None) -> tuple[str, ...]:
    if output.exists() or output.is_symlink():
        raise STAGE.StageError("stage directory already exists; refusing to overwrite it")
    selected = select(boot_jar, profile, java, extra) if selection is None else selection
    verify_selection(selected, profile, extra)
    if cache_dir is not None:
        cache_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="maven-connector-bundle-") as temporary:
        jars = Path(temporary)
        entries = []
        for entry in selected:
            path = jars / f"{entry['id']}-connector.jar"
            locked, stage_label = fetch_jar(entry, path, cache_dir)
            if release_stage is None or entry["id"] in OP_DEFAULT_CONNECTORS or stage_label == release_stage:
                entries.append(locked)
            else:
                path.unlink()
        included = tuple(entry["id"] for entry in entries)
        licenses = []
        if profile != "cloud":
            for name in STAGE.REQUIRED_LICENSE_FILES:
                source = ROOT / "deploy/connectors/licenses" / name
                shutil.copyfile(source, jars / name)
                digest, size = STAGE.sha256_and_size(source)
                licenses.append({"name": name, "bytes": size, "sha256": digest})
        lock = jars / "connectors.lock.json"
        lock.write_text(json.dumps({"schemaVersion": 3, "connectors": entries, "licenseFiles": licenses}, indent=2) + "\n")
        STAGE.stage(lock, jars, output, included, profile=profile)
    if cache_dir is not None and profile == "onprem":
        current = {entry["sha256"] + ".jar" for entry in selected}
        for cached in cache_dir.glob("*.jar"):
            if cached.name not in current:
                cached.unlink()
    return included


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--boot-jar", required=True, type=Path)
    parser.add_argument("--profile", required=True, choices=("onprem", "cloud"))
    destination = parser.add_mutually_exclusive_group(required=True)
    destination.add_argument("--stage-dir", type=Path)
    destination.add_argument("--selection-output", type=Path)
    parser.add_argument("--selection-file", type=Path)
    parser.add_argument("--cache-dir", type=Path)
    parser.add_argument("--java", default="java")
    args = parser.parse_args()
    try:
        if args.selection_output is not None:
            selected = select(args.boot_jar, args.profile, args.java)
            verify_selection(selected, args.profile)
            args.selection_output.write_text(json.dumps(selected) + "\n")
            return 0
        selection = None
        if args.selection_file is not None:
            selection = json.loads(args.selection_file.read_text(), object_pairs_hook=STAGE.unique_object)
            verify_selection(selection, args.profile)
        stage(args.boot_jar, args.profile, args.stage_dir, args.java, selection=selection, cache_dir=args.cache_dir)
    except (STAGE.StageError, OSError, ValueError, KeyError, zipfile.BadZipFile, subprocess.SubprocessError) as failure:
        print(f"published connector staging refused: {failure}", file=sys.stderr)
        return 1
    print(f"staged verified {args.profile} Maven connector releases in {args.stage_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
