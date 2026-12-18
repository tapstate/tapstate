"""Reuse one processed main analysis for the latest published version."""

import base64
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.error import URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class Sonar:
    def __init__(self, host, token, project="tapstate"):
        if not host or not token:
            raise ValueError("SonarQube configuration is missing.")
        self.url = host.rstrip("/") + "/api/"
        self.project = project
        self.auth = "Basic " + base64.b64encode((token + ":").encode()).decode()
        self.client = build_opener(NoRedirect())

    def call(self, path, post=False, **params):
        data = urlencode(params)
        req = Request(self.url + path + ("" if post else "?" + data),
                      data=data.encode() if post else None, headers={"Authorization": self.auth})
        with self.client.open(req, timeout=15) as response:
            return json.loads(response.read() or b"{}")

    def analyses(self):
        # Search returns processed analyses only. Always select main explicitly.
        page = 1
        while True:
            result = self.call("project_analyses/search", project=self.project, branch="main", p=page, ps=100)
            yield from result["analyses"]
            if page * 100 >= result["paging"]["total"]:
                break
            page += 1

    def resolve(self, sha, key=None):
        for analysis in self.analyses():
            if analysis.get("revision") != sha or (key and analysis["key"] != key):
                continue
            gate = self.call("qualitygates/project_status", analysisId=analysis["key"])
            if gate["projectStatus"]["status"] != "OK":
                raise ValueError(f"Quality Gate did not pass for {sha}.")
            return analysis
        raise ValueError(f"No matching processed main analysis for {sha} ({key or 'lookup'}).")

    def record(self, tag, sha, key):
        analysis = self.resolve(sha, key)
        version = tag[1:]
        event = version_event(analysis)
        if event and event["name"] != version:
            if event["name"] != "main-SNAPSHOT":
                raise ValueError("Refusing to rename a historical version.")
            self.call("project_analyses/update_event", post=True, event=event["key"], name=version)
        elif not event:
            self.call("project_analyses/create_event", post=True, analysis=key, category="VERSION", name=version)
        if not analysis.get("manualNewCodePeriodBaseline"):
            self.call("new_code_periods/set", post=True, project=self.project, branch="main",
                      type="SPECIFIC_ANALYSIS", value=key)
        # In 9.9 the project setting can still inherit PREVIOUS_VERSION.
        period = self.call("new_code_periods/show", project=self.project, branch="main")
        recorded = self.resolve(sha, key)
        if (period.get("branchKey") != "main" or period["type"] != "SPECIFIC_ANALYSIS"
                or period.get("value") != key or not recorded.get("manualNewCodePeriodBaseline")
                or recorded.get("projectVersion") != version or (version_event(recorded) or {}).get("name") != version):
            raise ValueError("SonarQube version or baseline readback failed.")


def version_event(analysis):
    return next((e for e in analysis["events"] if e["category"] == "VERSION"), None)


def github(path):
    env = {k: v for k, v in os.environ.items() if k != "SONAR_TOKEN"}
    return json.loads(subprocess.check_output(
        ["gh", "api", f"repos/{env['GITHUB_REPOSITORY']}/{path}"], env=env))


def report(message):
    print(message)
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as summary:
        print(message, file=summary)


def main(operation, tag, sha, key=""):
    if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", tag) or not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("Expected a formal version tag and exact commit SHA.")
    if operation in ("record", "retry"):
        host = urlsplit(os.environ.get("SONAR_HOST_URL", ""))
        if host.scheme != "https" and host.hostname not in ("localhost", "127.0.0.1", "::1"):
            raise ValueError("Release SonarQube administration requires HTTPS.")
        if github("releases/latest")["tag_name"] != tag:
            report(f"Skipped {tag}. It is no longer the latest release.")
            return
        if github(f"commits/{tag}")["sha"] != sha:
            raise ValueError("Published tag and requested revision differ.")
    sonar = Sonar(os.environ.get("SONAR_HOST_URL"), os.environ.get("SONAR_TOKEN"))
    if operation == "verify":
        if not key:
            raise ValueError("Missing the pinned SonarQube analysis.")
        sonar.resolve(sha, key)
        return
    if operation == "resolve":
        key = sonar.resolve(sha)["key"]
        with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
            print(f"analysis={key}", file=output)
        report(f"SonarQube main analysis {key} passed for {tag} at {sha}.")
        return
    if operation == "retry" and not key:
        key = sonar.resolve(sha)["key"]
    if operation not in ("record", "retry") or not key:
        raise ValueError("Missing the pinned SonarQube analysis.")
    sonar.record(tag, sha, key)
    report(f"Verified SonarQube {tag} at {sha} with SPECIFIC_ANALYSIS {key}.")


if __name__ == "__main__":
    try:
        main(*sys.argv[1:])
    except (ValueError, KeyError, URLError, TimeoutError, subprocess.CalledProcessError) as exc:
        if sys.argv[1] == "resolve" and os.environ.get("CHECK_MAIN_CI") == "false":
            report(f"::warning::No verified SonarQube analysis. Keeping the existing baseline. Retry after publication. {exc}")
        else:
            sys.exit(f"::error::SonarQube {sys.argv[1]} failed: {exc}")
