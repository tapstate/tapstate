#!/usr/bin/env python3
"""Resolve a published OP Linux image without pulling or running it."""

import argparse
import hashlib
import json
import sys
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from plan import DIGEST, SHA, ContractError, matches, require, write_json


PACKAGE = "tapstate/tapstate"
RELEASE = r"v?[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?"
OCI_MEDIA = ",".join((
    "application/vnd.oci.image.index.v1+json", "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.docker.distribution.manifest.v2+json",
))
MAX_DOCUMENT = 4 * 1024 * 1024


def document(url, headers=None):
    with urlopen(Request(url, headers=headers or {}), timeout=25) as response:
        data = response.read(MAX_DOCUMENT + 1)
        require(len(data) <= MAX_DOCUMENT, "oversized_registry_document")
        digest = "sha256:" + hashlib.sha256(data).hexdigest()
        return json.loads(data), digest


def linux_manifest(index, architecture):
    platform = [entry for entry in index.get("manifests", []) if
                entry.get("platform", {}).get("os") == "linux" and
                entry.get("platform", {}).get("architecture") == architecture]
    require(len(platform) == 1, "missing_unique_op_platform")
    selected = platform[0].get("digest")
    require(matches("sha256:" + DIGEST, selected), "invalid_op_platform_digest")
    return selected


def resolve(version, expected_version, *, architecture="amd64", read=document):
    require(matches(RELEASE, version) and matches(SHA, expected_version), "invalid_op_release_ref")
    tag = version.removeprefix("v")
    query = urlencode({"service": "ghcr.io", "scope": f"repository:{PACKAGE}:pull"})
    token, _ = read(f"https://ghcr.io/token?{query}")
    require(isinstance(token.get("token"), str) and token["token"], "op_registry_access_unavailable")
    headers = {"Authorization": "Bearer " + token["token"], "Accept": OCI_MEDIA}
    url = f"https://ghcr.io/v2/{PACKAGE}"
    index, _ = read(f"{url}/manifests/{tag}", headers)
    digest = linux_manifest(index, architecture)
    manifest, actual_digest = read(f"{url}/manifests/{digest}", headers)
    require(actual_digest == digest, "op_manifest_digest_mismatch")
    config_digest = manifest.get("config", {}).get("digest")
    require(matches("sha256:" + DIGEST, config_digest), "invalid_op_configuration_digest")
    config, actual_config = read(f"{url}/blobs/{config_digest}", headers)
    require(actual_config == config_digest and config.get("os") == "linux" and
            config.get("architecture") == architecture, "op_image_platform_mismatch")
    labels = config.get("config", {}).get("Labels", {})
    backend = labels.get("org.opencontainers.image.revision")
    web = labels.get("io.tapstate.web.revision")
    require(backend == expected_version and matches(SHA, web), "op_image_revision_mismatch")
    label_version = labels.get("org.opencontainers.image.version")
    require(isinstance(label_version, str) and label_version.removeprefix("v") == tag,
            "op_image_version_mismatch")
    return {"product_version": backend, "image_digest": digest, "components": {"backend": backend, "web": web}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True)
    parser.add_argument("--expected-version", required=True)
    parser.add_argument("--architecture", default="amd64", choices=("amd64", "arm64"))
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    try:
        write_json(args.output, resolve(args.version, args.expected_version, architecture=args.architecture))
    except ContractError as exc:
        print(f"OP image preparation: {exc}", file=sys.stderr)
        return 2
    except (OSError, ValueError, AttributeError, KeyError, TypeError):
        print("OP image preparation: registry observation unavailable", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
