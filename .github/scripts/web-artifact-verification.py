#!/usr/bin/env python3
"""Bind packaged browser verification to the producer's immutable OCI artifact."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import subprocess
import tarfile


class VerificationError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise VerificationError(message)


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "Duplicate JSON field")
        result[key] = value
    return result


def read_json(data):
    return json.loads(data, object_pairs_hook=unique_object)


def identity(suite, env):
    workflow_ref = env.get("GITHUB_WORKFLOW_REF", "")
    match = re.fullmatch(r"tapstate/tapstate/\.github/workflows/([\w-]+\.yml)@.+", workflow_ref)
    require(match is not None, "Unrecognized producer workflow identity")
    workflow = match[1]
    allowed = {"release": {"release.yml"}, "nightly": {
        "nightly-batch.yml", "nightly-feature-test.yml", "nightly-test.yml",
    }}
    require(workflow in allowed[suite], "Producer workflow does not match the requested suite")
    require(env.get("GITHUB_REPOSITORY") == "tapstate/tapstate", "Unexpected producer repository")
    require(re.fullmatch(r"[1-9]\d*", env.get("GITHUB_RUN_ID", "")), "Invalid producer run ID")
    attempt = env.get("GITHUB_RUN_ATTEMPT", "")
    require(re.fullmatch(r"[1-9]\d*", attempt), "Invalid producer run attempt")
    return workflow, int(attempt)


def verification_mode(suite, mode, env):
    require(mode in {"formal", "verify-only"}, "Unknown browser verification mode")
    workflow, _ = identity(suite, env)
    if mode == "verify-only":
        require(suite == "nightly" and workflow in {"nightly-feature-test.yml", "nightly-test.yml"}
                and env.get("DIAGNOSTIC_CANDIDATE") == "true",
                "Only an explicitly diagnostic candidate may collect verify-only evidence")


def compare_ancestor(repository, base, head):
    if base == head:
        return True
    status = subprocess.check_output([
        "gh", "api", "repos/" + repository + "/compare/" + base + "..." + head,
        "--jq", ".status",
    ], text=True).strip()
    return status in {"identical", "ahead"}


def validate_origin(origin, receipt):
    require(isinstance(origin, dict) and set(origin) == {
        "repository", "workflow", "run", "attempt", "artifact", "zipSha256", "receipt", "head",
        "sourceArtifact", "evidenceArtifact"}, "Incomplete original artifact provenance")
    require(origin["repository"] == "tapstate/tapstate"
            and origin["workflow"] in {"nightly-feature-test.yml", "nightly-test.yml"}
            and re.fullmatch(r"[1-9]\d*", origin["run"])
            and type(origin["attempt"]) is int and origin["attempt"] > 0
            and re.fullmatch(r"[1-9]\d*", origin["artifact"])
            and re.fullmatch(r"[a-f0-9]{64}", origin["zipSha256"])
            and re.fullmatch(r"[a-f0-9]{40}", origin["head"]), "Invalid original producer identity")
    old = origin["receipt"]
    require(isinstance(old, dict) and set(old) == {"repo", "workflow", "run", "attempt", "artifact", "archive",
            "platforms", "runtime", "web", "version", "webFiles"} and old.get("repo") == origin["repository"]
            and all(old.get(key) == origin[key] for key in ("workflow", "run", "attempt", "artifact")),
            "Original receipt identity mismatch")
    require(all(re.fullmatch(r"[a-f0-9]{40}", old.get(key, "")) for key in ("runtime", "web"))
            and all(re.fullmatch(r"[a-f0-9]{64}", old.get(key, "")) for key in ("archive", "webFiles"))
            and re.fullmatch(r"\d+\.\d+\.\d+", old.get("version", ""))
            and isinstance(old.get("platforms"), dict) and set(old["platforms"]) == {"amd64", "arm64"}
            and all(re.fullmatch(r"sha256:[a-f0-9]{64}", value) for value in old["platforms"].values()),
            "Original receipt lacks exact candidate and dual-platform identities")
    require(all(receipt.get(key) == old.get(key) for key in (
        "artifact", "archive", "platforms", "runtime", "web", "version", "webFiles")),
        "Reverified artifact differs from the original receipt")
    for field, name in (("sourceArtifact", "nightly-source-" + str(origin["attempt"])),
                        ("evidenceArtifact", "packaged-web-browser-verify-only-nightly-" + str(origin["attempt"]))):
        item = origin[field]
        require(isinstance(item, dict) and set(item) == {"id", "name", "zipSha256"}
                and re.fullmatch(r"[1-9]\d*", item["id"]) and item["name"] == name
                and re.fullmatch(r"[a-f0-9]{64}", item["zipSha256"]), "Invalid original evidence artifact")
    require(len({origin["artifact"], origin["sourceArtifact"]["id"], origin["evidenceArtifact"]["id"]}) == 3,
            "Original image and source evidence must be distinct artifacts")


def select_contract(runtime_root, policy, mode, env, compare=compare_ancestor):
    require(policy.get("schemaVersion") == 1 and isinstance(policy.get("contracts"), dict),
            "Invalid browser compatibility policy")
    suite = env.get("SUITE", "release")
    verification_mode(suite, mode, env)
    contracts = policy["contracts"]
    current = contracts.get("op-current-v1", {})
    capability = current.get("runtimeCapability", {})
    path = runtime_root / capability.get("path", "")
    modern = bool(capability.get("marker")) and path.is_file() and capability["marker"] in path.read_text()
    contract = "op-current-v1" if modern else "op-" + ".".join(env.get("RELEASE_VERSION", "").split(".")[:2]) + "-v1"
    record = contracts.get(contract)
    require(isinstance(record, dict), "No supported browser contract for this candidate baseline")
    if not modern:
        require(record.get("releaseFamily") == ".".join(env.get("RELEASE_VERSION", "").split(".")[:2]),
                "Legacy candidate family does not match its browser contract")
        for field, repository, key in (("runtimeBaseline", "tapstate/tapstate", "SOURCE_SHA"),
                                       ("webBaseline", "tapstate/tapstate-web", "WEB_SHA")):
            baseline, head = record.get(field, ""), env.get(key, "")
            require(re.fullmatch(r"[a-f0-9]{40}", baseline) and re.fullmatch(r"[a-f0-9]{40}", head),
                    "Legacy baseline identity is incomplete")
            require(compare(repository, baseline, head), "Candidate does not descend from its supported browser baseline")
    if mode == "formal":
        require(record.get("activated") is True, "Browser compatibility contract has not been activated by verified evidence")
        evidence = record.get("evidence")
        require(isinstance(evidence, list) and evidence, "Activated browser contract lacks actual compatibility evidence")
        for item in evidence:
            require(isinstance(item, dict) and item.get("contract") == contract
                    and item.get("passed") is True and item.get("cleanup") == "complete",
                    "Browser compatibility evidence is incomplete")
            require(item.get("kind") in {"candidate-verify-only", "candidate-archive-reverify"}
                    and item.get("repository") == "tapstate/tapstate"
                    and item.get("workflow") in {"nightly-feature-test.yml", "nightly-test.yml"}
                    and item.get("executedSuite") == "nightly" and item.get("caseCount") == 3
                    and item.get("sourceChecksPassed") is True,
                    "Activation requires complete candidate verification rather than a local diagnostic")
            for field in ("run", "artifact"):
                require(re.fullmatch(r"[1-9]\d*", item.get(field, "")), "Invalid candidate evidence identity")
            require(type(item.get("attempt")) is int and item["attempt"] > 0,
                    "Invalid candidate evidence attempt")
            for field in ("runtime", "web", "verifier"):
                require(re.fullmatch(r"[a-f0-9]{40}", item.get(field, "")), "Invalid compatibility evidence source")
            require(re.fullmatch(r"[a-f0-9]{64}", item.get("archive", "")), "Invalid compatibility evidence archive")
            require(item.get("evidence") == "https://github.com/tapstate/tapstate/actions/runs/" + item["run"],
                    "Browser compatibility evidence needs its exact candidate run reference")
            if item["kind"] == "candidate-archive-reverify":
                require(item.get("workflow") == "nightly-feature-test.yml", "Unexpected reverification workflow")
                origin = item.get("origin")
                require(isinstance(origin, dict), "Reverification activation lacks its original artifact")
                validate_origin(origin, dict(origin["receipt"], **{key: item[key] for key in ("artifact", "archive", "runtime", "web")}))
                require(origin["run"] != item["run"], "Reverification must name a distinct original run")
            else:
                require("origin" not in item, "Original artifact evidence must retain its reverification kind")
    return {"contract": contract, "mode": mode, "activated": record.get("activated") is True,
            "suite": suite, "runtime": env.get("SOURCE_SHA"), "web": env.get("WEB_SHA"),
            "verifier": env.get("VERIFIER_SHA"), "run": env.get("GITHUB_RUN_ID"),
            "attempt": env.get("GITHUB_RUN_ATTEMPT")}


def create_receipt(archive, suite, env):
    workflow, attempt = identity(suite, env)
    for key in ("SOURCE_SHA", "WEB_SHA"):
        require(re.fullmatch(r"[a-f0-9]{40}", env.get(key, "")), "Invalid " + key)
    require(re.fullmatch(r"[a-f0-9]{64}", env.get("WEB_FILES_SHA256", "")), "Invalid Web file digest")
    require(re.fullmatch(r"[1-9]\d*", env.get("SERVER_ARTIFACT_ID", "")), "Invalid server artifact ID")
    require(re.fullmatch(r"\d+\.\d+\.\d+", env.get("RELEASE_VERSION", "")), "Invalid release version")
    digest = hashlib.sha256()
    with archive.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    receipt = {
        "repo": "tapstate/tapstate", "workflow": workflow, "run": env["GITHUB_RUN_ID"],
        "attempt": attempt, "artifact": env["SERVER_ARTIFACT_ID"], "archive": digest.hexdigest(),
        "platforms": {}, "runtime": env["SOURCE_SHA"], "web": env["WEB_SHA"],
        "version": env["RELEASE_VERSION"], "webFiles": env["WEB_FILES_SHA256"],
    }
    with tarfile.open(archive, "r:") as bundle:
        def regular(name):
            matches = [item for item in bundle.getmembers() if item.name == name]
            require(len(matches) == 1 and matches[0].isfile(), "Missing or duplicate OCI metadata")
            item = matches[0]
            require(0 < item.size <= 4 * 1024 * 1024, "OCI metadata exceeds its size bound")
            stream = bundle.extractfile(item)
            require(stream is not None, "Unreadable OCI metadata")
            return stream.read()

        def blob(descriptor):
            value = descriptor.get("digest", "")
            require(re.fullmatch(r"sha256:[a-f0-9]{64}", value), "Invalid OCI descriptor digest")
            payload = regular("blobs/sha256/" + value[7:])
            require("sha256:" + hashlib.sha256(payload).hexdigest() == value, "OCI metadata digest mismatch")
            require(descriptor.get("size") == len(payload), "OCI metadata size mismatch")
            return read_json(payload)

        roots = read_json(regular("index.json"))["manifests"]
        require(len(roots) == 1, "Expected one OCI root descriptor")
        for descriptor in blob(roots[0])["manifests"]:
            platform = descriptor.get("platform", {})
            arch = platform.get("architecture")
            if platform.get("os") != "linux" or arch not in ("amd64", "arm64"):
                continue
            require(arch not in receipt["platforms"], "Duplicate OCI platform")
            manifest = blob(descriptor)
            config = blob(manifest["config"])
            require(config.get("os") == "linux" and config.get("architecture") == arch,
                    "OCI configuration disagrees with its platform")
            labels = config["config"]["Labels"]
            expected = {
                "org.opencontainers.image.revision": receipt["runtime"],
                "org.opencontainers.image.version": receipt["version"],
                "io.tapstate.web.revision": receipt["web"],
                "io.tapstate.web.files.sha256": receipt["webFiles"],
                "io.tapstate.distribution": "onprem", "io.tapstate.web.profile": "onprem",
            }
            require(all(labels.get(key) == value for key, value in expected.items()),
                    "OCI configuration does not match the pinned release inputs")
            receipt["platforms"][arch] = descriptor["digest"]
    require(set(receipt["platforms"]) == {"amd64", "arm64"}, "Both native OCI platforms are required")
    return receipt


def verify_report(directory, receipt, suite, env):
    workflow, attempt = identity(suite, env)
    expected = {
        "repo": env["GITHUB_REPOSITORY"], "workflow": workflow,
        "run": env["GITHUB_RUN_ID"], "attempt": attempt,
        "artifact": env.get("SERVER_ARTIFACT_ID"), "runtime": env.get("SOURCE_SHA"),
        "web": env.get("WEB_SHA"), "version": env.get("RELEASE_VERSION"),
        "webFiles": env.get("WEB_FILES_SHA256"),
    }
    require(all(value is not None and receipt.get(key) == value for key, value in expected.items()),
            "Browser receipt does not match this producer's current inputs and run attempt")
    if "origin" in receipt:
        require(suite == "nightly" and env.get("VERIFICATION_MODE") == "verify-only"
                and env.get("DIAGNOSTIC_CANDIDATE") == "true" and workflow == "nightly-feature-test.yml"
                and env.get("GITHUB_EVENT_NAME") == "workflow_dispatch"
                and env.get("GITHUB_REF", "").startswith("refs/heads/ws/"),
                "Original artifacts cannot satisfy a formal or default-branch gate")
        validate_origin(receipt["origin"], receipt)
        require(receipt["origin"]["run"] != receipt["run"]
                and all(str(receipt["origin"].get(key)) == env.get(name) for key, name in (
                    ("run", "ORIGIN_RUN"), ("attempt", "ORIGIN_ATTEMPT"),
                    ("artifact", "ORIGIN_ARTIFACT"), ("zipSha256", "ORIGIN_ZIP_SHA256"))),
                "Original artifact differs from the current reverification request")
    else:
        require(not env.get("ORIGIN_RUN"), "Reverification report omitted its original artifact")
    reports = list(directory.glob("*/report.json"))
    require(len(reports) == 1, "Expected exactly one packaged browser report")
    report = read_json(reports[0].read_bytes())
    require(report.get("receipt") == receipt, "Browser report belongs to a different artifact")
    verifier = env.get("VERIFIER_SHA")
    require(isinstance(verifier, str) and re.fullmatch(r"[a-f0-9]{40}", verifier), "Invalid verifier source revision")
    require(report.get("revision") == verifier, "Browser runner revision differs from the pinned verifier source")
    require(report.get("suite") == suite, "Browser report suite mismatch")
    contract = env.get("COMPATIBILITY_CONTRACT")
    require(contract in {"op-current-v1", "op-0.9-v1", "op-0.10-v1"}
            and report.get("compatibilityContract") == contract, "Browser report compatibility contract mismatch")
    mode = env.get("VERIFICATION_MODE", "formal")
    verification_mode(suite, mode, env)
    require(report.get("diagnosticOnly") is False and report.get("formalAcceptance") is (mode == "formal"),
            "Diagnostic or mismatched browser acceptance mode cannot satisfy packaged verification")
    expected = ["positive", "interrupt", "positive"] if suite == "nightly" else ["positive"]
    require(report.get("scenarios") == expected, "Browser scenario plan mismatch")
    cases = report.get("cases", [])
    require(len(cases) == len(expected), "Browser scenario results are incomplete")
    require([item.get("scenario") for item in cases] == expected, "Browser scenarios were reordered or omitted")
    require(all(item.get("passed") is True and item.get("cleanup") == "complete" for item in cases),
            "A browser scenario failed or left resources behind")
    positive_runs = [item.get("runId") for item in cases if item.get("scenario") == "positive"]
    require(all(isinstance(run, str) and run for run in positive_runs)
            and len(set(positive_runs)) == len(positive_runs), "Positive scenarios need distinct actual runs")
    require(report.get("passed") is True and report.get("fullAcceptance") is True
            and report.get("cleanup") == "complete" and not report.get("failure"),
            "Packaged browser verification did not complete successfully")
    ci = report.get("ci", {})
    require(ci.get("repository") == receipt["repo"] and ci.get("run") == receipt["run"]
            and ci.get("attempt") == str(receipt["attempt"])
            and ci.get("workflow") == env.get("GITHUB_WORKFLOW"), "Browser report run identity mismatch")
    build = report.get("build", {})
    require(all(build.get(key) == receipt[field] for key, field in (
        ("runtime", "runtime"), ("web", "web"), ("version", "version"), ("webFiles", "webFiles"))),
        "Browser runtime inputs differ from the pinned artifact")
    require(build.get("arch") == "amd64", "Packaged browser verification requires native amd64")
    return {"suite": suite if mode == "formal" else "verify-only", "executedSuite": suite,
            "compatibilityContract": contract, "receipt": receipt, "runnerRevision": report["revision"],
            "scenarios": expected, "passed": True, "fullAcceptance": True,
            "formalAcceptance": mode == "formal", "cleanup": "complete"}


def verify_admission(admission, receipt, result, env):
    expected = {"contract": result["compatibilityContract"], "mode": env.get("VERIFICATION_MODE", "formal"),
                "suite": result["executedSuite"], "runtime": receipt["runtime"], "web": receipt["web"],
                "verifier": result["runnerRevision"], "run": receipt["run"], "attempt": str(receipt["attempt"])}
    require(all(admission.get(key) == value for key, value in expected.items()),
            "Compatibility admission belongs to a different candidate, verifier or run")
    require(not result["formalAcceptance"] or admission.get("activated") is True,
            "Inactive compatibility admission cannot pass formal acceptance")


def verify_source_results(paths, receipt, contract):
    require(len(paths) == 2, "Both source verification phases are required")
    phases = set()
    for path in paths:
        result = read_json(path.read_bytes())
        require(result.get("passed") is True and result.get("contract") == contract
                and result.get("sourceRevision") == receipt["web"], "Source verification identity or outcome mismatch")
        phase = result.get("phase")
        require(phase in {"checks", "browser"} and phase not in phases, "Source verification phases are incomplete")
        require(isinstance(result.get("checks"), list) and result["checks"], "Source verification has no executed checks")
        if phase == "checks":
            tests = result.get("unitTests", {})
            require(set(tests) == {"web", "cloud"}, "Both original application test inventories are required")
            for app, counts in tests.items():
                require(type(counts.get("discoveredFiles")) is int and counts["discoveredFiles"] > 0
                        and counts.get("executedFiles") == counts["discoveredFiles"]
                        and type(counts.get("passedTests")) is int and counts["passedTests"] > 0
                        and counts.get("knownConditionalSkips") in ({0, 1} if app == "web" else {0}),
                        "Original application test execution does not match its full inventory")
        phases.add(phase)
    require(phases == {"checks", "browser"}, "Both original source verification phases must complete")


def browser_cases(report):
    require(not report.get("errors"), "Browser discovery or execution reported errors")
    cases = {}

    def visit(suite):
        for spec in suite.get("specs", []):
            for test in spec.get("tests", []):
                key = (spec.get("id"), test.get("projectId"))
                require(isinstance(key[0], str) and key[0] and isinstance(key[1], str),
                        "Browser case identity is incomplete")
                require(key not in cases, "Duplicate browser case identity")
                cases[key] = test
        for child in suite.get("suites", []):
            visit(child)

    visit(report)
    return cases


def verify_smoke(discovery, execution):
    expected, actual = browser_cases(discovery), browser_cases(execution)
    require(expected and expected.keys() == actual.keys(), "Full browser execution inventory mismatch")
    for test in actual.values():
        results = test.get("results", [])
        require(test.get("expectedStatus") == "passed" and test.get("status") == "expected"
                and len(results) == 1 and results[0].get("status") == "passed",
                "Every full browser case must pass exactly once without skips or retries")
    return len(expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("receipt", "verify", "smoke", "contract"))
    parser.add_argument("--suite", required=True, choices=("nightly", "release"))
    parser.add_argument("--runtime-root", type=Path)
    parser.add_argument("--policy", type=Path)
    parser.add_argument("--mode", choices=("formal", "verify-only"), default="formal")
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--discovery", type=Path)
    parser.add_argument("--execution", type=Path)
    parser.add_argument("--reports", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--admission", type=Path)
    parser.add_argument("--source-checks", type=Path)
    parser.add_argument("--source-browser", type=Path)
    args = parser.parse_args()
    if args.command == "contract":
        require(args.runtime_root is not None and args.policy is not None and args.output is not None,
                "Runtime source, compatibility policy and output are required")
        env = dict(os.environ, SUITE=args.suite)
        result = select_contract(args.runtime_root, read_json(args.policy.read_bytes()), args.mode, env)
        args.output.write_text(json.dumps(result, indent=2) + "\n")
        if env.get("GITHUB_OUTPUT"):
            with Path(env["GITHUB_OUTPUT"]).open("a") as output:
                output.write("contract=" + result["contract"] + "\n")
        print("Selected " + result["contract"] + " in " + result["mode"] + " mode")
        return
    if args.command == "smoke":
        require(args.discovery is not None and args.execution is not None, "Discovery and execution are required")
        count = verify_smoke(read_json(args.discovery.read_bytes()), read_json(args.execution.read_bytes()))
        print("Verified " + str(count) + " complete frontend browser cases")
        return
    require(args.receipt is not None, "A receipt path is required")
    if args.command == "receipt":
        require(args.archive is not None, "An archive is required to create a receipt")
        result = create_receipt(args.archive, args.suite, os.environ)
        args.receipt.write_text(json.dumps(result, indent=2) + "\n")
        print("Bound packaged browser inputs to artifact " + result["artifact"])
    else:
        require(args.reports is not None and args.output is not None, "Reports and output are required")
        receipt = read_json(args.receipt.read_bytes())
        identity(args.suite, os.environ)
        result = verify_report(args.reports, receipt, args.suite, os.environ)
        require(args.admission is not None, "Compatibility admission evidence is required")
        verify_admission(read_json(args.admission.read_bytes()), receipt, result, os.environ)
        require(args.source_checks is not None and args.source_browser is not None,
                "Original source verification evidence is required")
        verify_source_results([args.source_checks, args.source_browser], receipt, result["compatibilityContract"])
        result["sourceChecksPassed"] = True
        if not result["formalAcceptance"]:
            result["activationEvidence"] = {
                "kind": "candidate-verify-only", "contract": result["compatibilityContract"],
                "repository": receipt["repo"], "workflow": receipt["workflow"],
                "run": receipt["run"], "attempt": receipt["attempt"], "artifact": receipt["artifact"],
                "runtime": receipt["runtime"], "web": receipt["web"], "verifier": result["runnerRevision"],
                "archive": receipt["archive"], "executedSuite": args.suite,
                "caseCount": len(result["scenarios"]), "passed": True, "cleanup": "complete",
                "sourceChecksPassed": True,
                "evidence": "https://github.com/tapstate/tapstate/actions/runs/" + receipt["run"],
            }
            if "origin" in receipt:
                result["activationEvidence"].update(kind="candidate-archive-reverify", origin=receipt["origin"])
        args.output.write_text(json.dumps(result, indent=2) + "\n")
        print("Verified complete " + args.suite + " browser evidence for " + receipt["runtime"])


if __name__ == "__main__":
    try:
        main()
    except (VerificationError, KeyError, TypeError, ValueError, OSError, tarfile.TarError, subprocess.SubprocessError) as error:
        print("Packaged browser verification failed: " + str(error), file=sys.stderr)
        sys.exit(1)
