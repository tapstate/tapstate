#!/usr/bin/env python3
"""Reverify an original diagnostic OCI artifact without rebuilding or publishing it."""

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import zipfile

spec = importlib.util.spec_from_file_location("web_verification", Path(__file__).with_name("web-artifact-verification.py"))
verification = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verification)
require = verification.require
REPO = "tapstate/tapstate"
WORKFLOW = ".github/workflows/nightly-feature-test.yml"
MAX_IMAGE = 2 * 1024 ** 3
MAX_EVIDENCE = 4 * 1024 ** 2


def api(path):
    return verification.read_json(subprocess.check_output(["gh", "api", "repos/" + REPO + "/" + path], stderr=subprocess.PIPE))


def context(event, env):
    inputs = event.get("inputs") or {}
    require(env.get("GITHUB_REPOSITORY") == REPO and env.get("GITHUB_EVENT_NAME") == "workflow_dispatch"
            and env.get("GITHUB_REF", "").startswith("refs/heads/ws/")
            and env["GITHUB_REF"] != "refs/heads/" + event["repository"]["default_branch"],
            "Archive reverification requires an internal manual workstream dispatch")
    require(env.get("GITHUB_WORKFLOW_REF", "").startswith(REPO + "/" + WORKFLOW + "@"),
            "Archive reverification requires the registered Feature workflow")
    for key in ("reverify-run-id", "reverify-attempt", "reverify-artifact-id"):
        require(re.fullmatch(r"[1-9]\d*", str(inputs.get(key, ""))), "Missing exact original " + key)
    require(re.fullmatch(r"[a-f0-9]{40}", inputs.get("candidate-op-verifier-sha", "")),
            "Archive reverification requires an exact new verifier commit")
    require(not any(inputs.get(key) for key in ("source-sha", "candidate-op-runtime-sha", "candidate-op-web-sha"))
            and not any(str(inputs.get(key, "false")).lower() == "true" for key in ("connector-only", "reactor-only"))
            and inputs.get("connector-inputs", "upstream") == "upstream",
            "Archive reverification cannot mix build or formal inputs")
    return inputs


def artifact(items, run, name, selected=None, limit=MAX_EVIDENCE):
    require(items.get("total_count") == len(items.get("artifacts", [])), "Incomplete original artifact inventory")
    matches = [item for item in items["artifacts"] if item.get("name") == name
               and (selected is None or str(item.get("id")) == selected)]
    require(len(matches) == 1, "Expected one exact original " + name)
    item = matches[0]
    require(selected is None or str(item.get("id")) == selected, "Wrong original server artifact ID")
    owner = item.get("workflow_run", {})
    require(owner.get("id") == run["id"] and owner.get("head_sha") == run["head_sha"]
            and owner.get("head_branch") == run["head_branch"], "Artifact belongs to a different producer")
    require(item.get("expired") is False and type(item.get("size_in_bytes")) is int
            and 0 < item["size_in_bytes"] <= limit
            and re.fullmatch(r"sha256:[a-f0-9]{64}", item.get("digest", "")), "Unavailable original artifact")
    return item


def original(run, items, inputs):
    require(run.get("id") == int(inputs["reverify-run-id"])
            and run.get("run_attempt") == int(inputs["reverify-attempt"])
            and run.get("status") == "completed" and run.get("conclusion") in {"success", "failure"},
            "Original run or attempt is not the exact completed producer")
    require(run.get("repository", {}).get("full_name") == REPO
            and run.get("head_repository", {}).get("full_name") == REPO
            and run.get("path") in {WORKFLOW, ".github/workflows/nightly-test.yml"}
            and run.get("event") == "workflow_dispatch" and run.get("head_branch", "").startswith("ws/")
            and re.fullmatch(r"[a-f0-9]{40}", run.get("head_sha", "")), "Wrong original diagnostic producer")
    attempt = str(run["run_attempt"])
    return (artifact(items, run, "server-image", inputs["reverify-artifact-id"], MAX_IMAGE),
            artifact(items, run, "nightly-source-" + attempt),
            artifact(items, run, "packaged-web-browser-verify-only-nightly-" + attempt))


def file_digest(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def checked_zip(path, item):
    require(path.stat().st_size == item["size_in_bytes"]
            and "sha256:" + file_digest(path) == item["digest"], "Original Actions ZIP digest mismatch")
    return zipfile.ZipFile(path)


def download(item, directory):
    path = directory / (str(item["id"]) + ".zip")
    require(not path.exists(), "Refusing to download an original artifact twice")
    with path.open("xb") as output:
        subprocess.run(["gh", "api", "repos/" + REPO + "/actions/artifacts/" + str(item["id"]) + "/zip"],
                       stdout=output, stderr=subprocess.PIPE, check=True, timeout=600)
    with checked_zip(path, item):
        pass
    return path


def json_members(path, item):
    with checked_zip(path, item) as archive:
        result = {}
        require(0 < len(archive.infolist()) <= 8, "Unexpected original evidence inventory")
        for entry in archive.infolist():
            name = Path(entry.filename).name
            require(not entry.is_dir() and name.endswith(".json") and name not in result
                    and 0 < entry.file_size <= MAX_EVIDENCE, "Unexpected original evidence entry")
            result[name] = verification.read_json(archive.read(entry))
        return result


def validate_evidence(run, image, source, evidence):
    receipt = evidence["web-browser-receipt.json"]
    admission = evidence["web-browser-contract.json"]
    require(set(source) == {"nightly-source.json"}, "Unexpected diagnostic source archive")
    source = source["nightly-source.json"]
    if run["path"] == WORKFLOW and not {"candidate_web_sha", "diagnostic_only", "formal_acceptance"}.intersection(source):
        raise verification.VerificationError(
            "Unsupported Feature source without diagnostic identity. Older producers required "
            "candidate-op-runtime-sha alongside candidate-op-web-sha. Build a new diagnostic candidate.")
    require(source.get("profile") == "partial" and source.get("tested_sha") == receipt.get("runtime")
            and source.get("head_sha") == run["head_sha"]
            and str(source.get("run_id")) == str(run["id"])
            and str(source.get("attempt")) == str(run["run_attempt"])
            and source.get("candidate_web_sha") == receipt.get("web"), "Original diagnostic source identity mismatch")
    feature = run["path"] == WORKFLOW
    require(source.get("diagnostic_only" if feature else "diagnosticOnly") is True
            and source.get("formal_acceptance" if feature else "formalAcceptance") is False,
            "Original source is not an explicit diagnostic candidate")
    if feature:
        require(source.get("repository") == REPO and source.get("workflow") == run["path"]
                and source.get("event") == "workflow_dispatch" and source.get("eligible") is True,
                "Original Feature source provenance mismatch")
    require(receipt.get("repo") == REPO and receipt.get("workflow") == Path(run["path"]).name
            and receipt.get("run") == str(run["id"]) and receipt.get("attempt") == run["run_attempt"]
            and receipt.get("artifact") == str(image["id"]) and "origin" not in receipt,
            "Original receipt does not belong to the selected artifact")
    require(admission.get("mode") == "verify-only" and admission.get("suite") == "nightly"
            and admission.get("contract") in {"op-current-v1", "op-0.9-v1", "op-0.10-v1"}
            and admission.get("runtime") == receipt["runtime"] and admission.get("web") == receipt["web"]
            and admission.get("run") == receipt["run"] and admission.get("attempt") == str(receipt["attempt"])
            and re.fullmatch(r"[a-f0-9]{40}", admission.get("verifier", "")), "Original candidate admission mismatch")
    if source.get("verifier_sha"):
        require(source["verifier_sha"] == admission["verifier"], "Original verifier identity mismatch")
    if source.get("candidate_version"):
        require(source["candidate_version"] == receipt["version"], "Original candidate version mismatch")
    return receipt, admission


def compact(item):
    return {"id": str(item["id"]), "name": item["name"], "zipSha256": item["digest"][7:]}


def fetch(inputs, env, directory):
    run = api("actions/runs/" + inputs["reverify-run-id"] + "/attempts/" + inputs["reverify-attempt"])
    items = api("actions/runs/" + inputs["reverify-run-id"] + "/artifacts?per_page=100")
    image, source_item, evidence_item = original(run, items, inputs)
    source = json_members(download(source_item, directory), source_item)
    evidence = json_members(download(evidence_item, directory), evidence_item)
    old, admission = validate_evidence(run, image, source, evidence)
    for name in ("web-source-checks.json", "web-source-browser.json"):
        (directory / name).write_text(json.dumps(evidence[name]) + "\n")
    verification.verify_source_results([directory / "web-source-checks.json", directory / "web-source-browser.json"],
                                       old, admission["contract"])
    origin = {"repository": REPO, "workflow": old["workflow"], "run": old["run"], "attempt": old["attempt"],
              "artifact": old["artifact"], "zipSha256": image["digest"][7:], "receipt": old,
              "head": run["head_sha"], "sourceArtifact": compact(source_item), "evidenceArtifact": compact(evidence_item)}
    (directory / "original-artifact-metadata.json").write_text(json.dumps({
        "producer": {key: run[key] for key in ("id", "run_attempt", "path", "head_sha", "head_branch", "event", "status", "conclusion")},
        "artifacts": [image, source_item, evidence_item]}, indent=2) + "\n")
    print("Inbound original server Actions ZIP: " + str(image["size_in_bytes"]) + " bytes; download once, no OCI publication.", flush=True)
    archive_zip = download(image, directory)
    archive = directory / "server-image.tar"
    with checked_zip(archive_zip, image) as zipped:
        entries = zipped.infolist()
        require(len(entries) == 1 and entries[0].filename == "server-image.tar"
                and 0 < entries[0].file_size <= MAX_IMAGE, "Unexpected original OCI archive ZIP entry")
        with zipped.open(entries[0]) as archive_source, archive.open("xb") as target:
            import shutil
            shutil.copyfileobj(archive_source, target, 1024 * 1024)
    archive_zip.unlink()
    current = dict(env, SOURCE_SHA=old["runtime"], WEB_SHA=old["web"], WEB_FILES_SHA256=old["webFiles"],
                   RELEASE_VERSION=old["version"], SERVER_ARTIFACT_ID=old["artifact"])
    receipt = verification.create_receipt(archive, "nightly", current)
    require(all(receipt[key] == old[key] for key in ("archive", "platforms", "runtime", "web", "webFiles", "version", "artifact")),
            "Original OCI archive does not match its original receipt")
    receipt["origin"] = origin
    (directory / "web-browser-receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    (directory / "original-source.json").write_text(json.dumps(source, indent=2) + "\n")
    (directory / "original-admission.json").write_text(json.dumps(admission, indent=2) + "\n")
    if env.get("GITHUB_OUTPUT"):
        with Path(env["GITHUB_OUTPUT"]).open("a") as output:
            output.write("origin-zip=" + origin["zipSha256"] + "\n")
            for key, field in (("runtime", "runtime"), ("web", "web"), ("version", "version"), ("files", "webFiles"), ("artifact", "artifact")):
                output.write(key + "=" + old[field] + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--admit-only", action="store_true")
    args = parser.parse_args()
    event = verification.read_json(Path(os.environ["GITHUB_EVENT_PATH"]).read_bytes())
    inputs = context(event, os.environ)
    if args.admit_only:
        print("Manual verify-only archive request admitted; no artifact downloaded.")
        return
    require(args.output is not None, "Archive reverification requires an isolated output directory")
    args.output.mkdir()
    fetch(inputs, os.environ, args.output)


def failure_detail(error):
    if isinstance(error, KeyError):
        return "Missing required field or evidence file " + str(error)
    if not isinstance(error, subprocess.CalledProcessError):
        return str(error)
    # The API endpoint is local. A download error can also contain a signed redirect URL.
    detail = (error.stderr or b"").decode(errors="replace")
    detail = re.sub(r"https?://\S+", "[redacted URL]", detail)
    token = os.environ.get("GH_TOKEN")
    if token:
        detail = detail.replace(token, "[redacted]")
    command = " ".join(error.cmd)
    reason = " ".join(detail.split())[:500] or "no diagnostic output"
    return f"{command} (exit {error.returncode}): {reason}"


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError, zipfile.BadZipFile) as error:
        print("Archive reverification refused: " + failure_detail(error), file=sys.stderr)
        sys.exit(1)
