"""Repository identities for Maven's public CI dependency inputs."""
from hashlib import sha1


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
