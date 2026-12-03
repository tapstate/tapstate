#!/usr/bin/env python3
"""Pair a successful Sonar processing task with a pinned fork analysis."""
from base64 import b64encode
import json
import os
from pathlib import Path
import re
import sys
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen


def sonar_api(path, **params):
    token = b64encode((os.environ["SONAR_TOKEN"] + ":").encode()).decode()
    url = f"{os.environ['SONAR_HOST_URL'].rstrip('/')}/{path}?{urlencode(params)}"
    request = Request(url, headers={"Authorization": f"Basic {token}"})
    with urlopen(request, timeout=15) as response:
        return json.load(response)


def analysis_date(api, pr):
    response = api("api/project_pull_requests/list", project="tapstate")
    return next((row.get("analysisDate") for row in response["pullRequests"]
                 if str(row["key"]) == pr), None)


def wait_for_analysis(api, task_id):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", task_id):
        raise ValueError("Invalid Sonar processing task ID")
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        task = api("api/ce/task", id=task_id)["task"]
        if task["status"] == "SUCCESS" and task.get("analysisId"):
            return task["analysisId"]
        if task["status"] not in {"PENDING", "IN_PROGRESS"}:
            raise ValueError(f"Sonar processing task ended with {task['status']}")
        time.sleep(2)
    raise ValueError("Timed out waiting for the Sonar processing task")


def record(api, directory, phase, pr, head):
    previous = directory / "fork-sonar-previous-date.json"
    if phase == "before":
        previous.write_text(json.dumps(analysis_date(api, pr)))
        return
    if phase != "after":
        raise ValueError("Expected the before or after phase")
    metadata = dict(line.split("=", 1) for line in
                    (directory / "fork-sonar-task.txt").read_text().splitlines() if "=" in line)
    task = metadata["ceTaskId"]
    analysis = wait_for_analysis(api, task)
    published = analysis_date(api, pr)
    if not published or published == json.loads(previous.read_text()):
        raise ValueError("Sonar did not publish a new analysis for this pull request")
    receipt = {"project": "tapstate", "pr": int(pr), "head": head, "task": task,
               "analysis": analysis, "analysis_date": published}
    (directory / "fork-sonar-receipt.json").write_text(json.dumps(receipt) + "\n")


if __name__ == "__main__":
    try:
        record(sonar_api, Path(sys.argv[2]), sys.argv[1], os.environ["PR"], os.environ["HEAD_SHA"])
    except (KeyError, OSError, ValueError) as error:
        sys.exit(f"Fork Sonar receipt failed: {error}")
