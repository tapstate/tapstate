"""Repository identities for Maven's public CI dependency inputs."""
from hashlib import sha1, sha256
import os
from pathlib import Path


PUBLIC_REPOSITORIES = {
    "central": "https://nexus.tapdata.net/repository/maven-central/",
    "nexus-releases": "https://nexus.tapdata.net/repository/maven-releases/",
    "nexus-snapshots": "https://nexus.tapdata.net/repository/maven-snapshots/",
}


def public_origins(*, include_legacy=False):
    # Maven 3.10 tracks the exact repository URL alongside its ID.
    origins = {f"{repo_id}-{sha1(url.encode('utf-8')).hexdigest()}": url
               for repo_id, url in PUBLIC_REPOSITORIES.items()}
    if include_legacy:
        origins.update(PUBLIC_REPOSITORIES)
    return origins


def verified_central_paths():
    expected = os.environ.get('TAPSTATE_CENTRAL_PATHS_SHA256')
    if not expected:
        return set()
    data = (Path(os.environ['RUNNER_TEMP']) / 'verified-central-paths').read_bytes()
    if sha256(data).hexdigest() != expected:
        raise ValueError('Verified Central list changed')
    return set(data.decode('ascii').splitlines())
