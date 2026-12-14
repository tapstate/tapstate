#!/usr/bin/env python3
"""Consume an official Actions request on the protected host."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

from deployment import execute_deployment, private_json, verification_request
from executor import run
from github_request import RUNTIME, fetch
from plan import CATALOG_PATH, ContractError, read_json, require
from request import CONFIG_PATH
from store import Store


def verify_checkout(revision):
    root = Path(__file__).resolve().parents[2]
    def git(*arguments):
        return subprocess.check_output(
            ["git", "-C", str(root), *arguments], stderr=subprocess.DEVNULL, text=True, timeout=10,
        ).strip()

    require(git("rev-parse", "HEAD") == revision and
            not git("status", "--porcelain", "--untracked-files=all", "--", "e2e/product"),
            "unverified_executor_checkout")


def process(kind, request, store, root, configuration, deployment_configuration=None):
    require(configuration["driver_sha"] == request["driver_sha"], "wrong_executor_driver")
    if kind == "test":
        return {"test_report": run(store, request, configuration, root)}
    require(kind == "deployment" and deployment_configuration is not None, "missing_deployment_configuration")
    attempt = root / ("deploy-" + uuid4().hex)
    attempt.mkdir(mode=0o700)
    registry = read_json(CONFIG_PATH)
    deployed = execute_deployment(request, registry, deployment_configuration, store, attempt)
    result = {"deployment": deployed}
    if request["verify_after"]:
        test_plan = verification_request(request, deployed, read_json(CATALOG_PATH), registry)
        result["test_report"] = run(store, test_plan, configuration, root)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kind", required=True, choices=RUNTIME)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--store", required=True)
    parser.add_argument("--config", required=True, help="protected executor configuration")
    parser.add_argument("--deployment-config", help="protected adapter registration for the selected environment")
    parser.add_argument("--evidence-dir", type=Path, required=True)
    args = parser.parse_args()
    try:
        root = args.evidence_dir
        require(root.is_absolute() and root.is_dir() and not root.is_symlink() and
                root.stat().st_uid == os.geteuid() and not root.stat().st_mode & 0o077,
                "unsafe_execution_evidence_directory")
        configuration = private_json(args.config)
        deployment_configuration = private_json(args.deployment_config) if args.deployment_config else None
        verify_checkout(configuration["driver_sha"])
        result = process(args.kind, fetch(args.kind, args.run_id), Store(args.store), root, configuration,
                         deployment_configuration)
        print(json.dumps(result, indent=2, ensure_ascii=True))
    except ContractError as exc:
        print(f"Product E2E worker: {exc}", file=sys.stderr)
        return 2
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        print("Product E2E worker: protected request or environment unavailable", file=sys.stderr)
        return 2
    return 1 if "test_report" in result and not result["test_report"]["passed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
