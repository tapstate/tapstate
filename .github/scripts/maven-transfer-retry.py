"""Recognize transient Central transfers and clear only their failed markers."""
from pathlib import Path
import re
import sys

if sys.argv[1] == "retryable":
    log = Path(sys.argv[2]).read_text(errors="replace")
    transient = re.search(
        r"^\[ERROR\].*from/to central \([^)]*\).*(Premature end of Content-Length|"
        r"Connection reset|Read timed out|Connect timed out|Remote host terminated|Unexpected end of file|"
        r"Connection closed|([Ss]tatus code|HTTP Status):[ \t]*(408|429|500|502|503|504)([^0-9]|$))",
        log,
        re.M,
    )
    sys.exit(0 if transient else 1)
if sys.argv[1] != "clear":
    sys.exit("Expected a Maven transfer retry or cleanup operation")
repository, log_path = map(Path, sys.argv[2:])
urls = {
    url.rstrip("/").replace(":", r"\:")
    for url in re.findall(
        r"^\[ERROR\].*from/to central \(([^)]+)\)",
        log_path.read_text(errors="replace"),
        re.M,
    )
}
if not urls or not repository.is_dir():
    sys.exit(0)

url_alt = "(?:" + "|".join(re.escape(u) for u in sorted(urls)) + ")"
artifact_key_re = re.compile(
    r"^(?:@default-[^=]+-)?" + url_alt + r"/?\.(?:lastUpdated|error)$"
)
metadata_key_re = re.compile(
    r"^(?:central\.)?maven-metadata-central\.xml(?:/@default-[^=]+-" + url_alt + r"/?)?\.(?:lastUpdated|error)$"
)

def strip_failed_entries(marker, key_re):
    lines = marker.read_text(errors="replace").splitlines(keepends=True)
    has_error = False
    for line in lines:
        if "=" not in line or line.lstrip().startswith("#"):
            continue
        key, _, value = line.partition("=")
        if key_re.match(key) and key.endswith(".error") and value.strip():
            has_error = True
            break
    if not has_error:
        return
    kept = []
    for line in lines:
        if "=" in line and not line.lstrip().startswith("#"):
            key, _, _ = line.partition("=")
            if key_re.match(key):
                continue
        kept.append(line)
    if any(line.strip() and not line.lstrip().startswith("#") for line in kept):
        marker.write_text("".join(kept))
    else:
        marker.unlink()

had_error = False
for pattern, key_re in (("*.lastUpdated", artifact_key_re), ("resolver-status.properties", metadata_key_re)):
    for marker in repository.rglob(pattern):
        try:
            strip_failed_entries(marker, key_re)
        except OSError as exc:
            print(f"Warning: could not update Maven marker {marker}: {exc}", file=sys.stderr)
            had_error = True

sys.exit(1 if had_error else 0)
