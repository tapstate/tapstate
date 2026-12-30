"""Fingerprint a verified connector cache record for prewarm readback."""

import hashlib
import json
import re
import sys

def receipt_digest(record):
    # Upstream appends a yyyyMMddHHmm build timestamp to the staged JAR filename.
    # Retain the connector and version so digests cannot be exchanged between JARs.
    jars = {
        re.sub(r"-[0-9]{12}(?=\.jar$)", "", filename): digest
        for filename, digest in record["jars"].items()
    }
    if len(jars) != len(record["jars"]):
        raise ValueError("Connector JAR names collide after removing build timestamps.")
    canonical = json.dumps({"key": record["key"], "jars": jars}, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(canonical).hexdigest()


if __name__ == "__main__":
    try:
        print(receipt_digest(json.load(sys.stdin)))
    except ValueError as error:
        sys.exit(str(error))
