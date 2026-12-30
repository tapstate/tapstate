"""Fingerprint a verified connector cache record for prewarm readback."""

import hashlib
import json
import re
import sys

record = json.load(sys.stdin)
# Upstream appends a yyyyMMddHHmm build timestamp to the staged JAR filename.
# Retain the connector and version so digests cannot be exchanged between JARs.
jars = {
    re.sub(r"-[0-9]{12}(?=\.jar$)", "", filename): digest
    for filename, digest in record["jars"].items()
}
if len(jars) != len(record["jars"]):
    sys.exit("Connector JAR names collide after removing build timestamps.")
record["jars"] = jars
canonical = json.dumps(record, sort_keys=True, separators=(",", ":")).encode()
print(hashlib.sha256(canonical).hexdigest())
