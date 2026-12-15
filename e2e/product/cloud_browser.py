"""Check a dedicated Cloud test account's browser login and Cluster handoff.

This prerequisite check never reports a Pipeline scenario as passed. The remote
browser and its trust store must be prepared by the environment owner.
"""

import argparse
from datetime import datetime, timezone
import ipaddress
import json
import os
import re
import stat
from urllib.parse import urlsplit

from scenario_errors import Blocked


class BrowserPrerequisiteUnavailable(Blocked):
    """A browser prerequisite could not be established without changing trust."""


def require(condition):
    if not condition:
        raise BrowserPrerequisiteUnavailable()


def private_profile(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd) as stream:
        info = os.fstat(stream.fileno())
        require(stat.S_ISREG(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o600
                and info.st_uid == os.geteuid() and info.st_size <= 131072)
        profile = json.load(stream)
    require(isinstance(profile, dict))
    return profile


def origin(value, *, allow_local_http=False):
    require(isinstance(value, str) and value.isascii() and not re.search(r"[\s\\]", value))
    try:
        parsed = urlsplit(value)
        require(parsed.hostname and parsed.username is None and parsed.password is None
                and parsed.path in ("", "/") and not parsed.query and not parsed.fragment)
        port = parsed.port
        require(port is None or port > 0)
    except ValueError:
        raise BrowserPrerequisiteUnavailable() from None
    try:
        local = ipaddress.ip_address(parsed.hostname).is_loopback
    except ValueError:
        local = parsed.hostname in ("localhost", "host.docker.internal")
    require(parsed.scheme == "https" or (allow_local_http and local and parsed.scheme == "http"))
    host = parsed.hostname
    if ":" in host:
        host = "[" + host + "]"
    default = 443 if parsed.scheme == "https" else 80
    return f"{parsed.scheme}://{host}" + (f":{port}" if port and port != default else "")


def settings(profile):
    require(profile.get("account_kind") == "test")
    fixture = "local_fixture" in profile
    require(not fixture or isinstance(profile["local_fixture"], dict))
    console = origin(profile["console_url"], allow_local_http=fixture)
    control = origin(profile.get("browser_control_plane_url", profile["console_url"]),
                     allow_local_http=fixture)
    api_cluster = origin(profile["api_url"])
    cluster = origin(profile.get("browser_url", profile["api_url"]))
    require(fixture or cluster == api_cluster)
    require(console != cluster and control != cluster)
    for field in ("organization_id", "cluster_id"):
        require(isinstance(profile.get(field), str) and re.fullmatch(r"[0-9a-f]{24}", profile[field]))
    if fixture:
        allowed = {"localhost", profile["cluster_id"] + ".dev.cloud.tapstate.com"}
        require(urlsplit(cluster).hostname in allowed and urlsplit(api_cluster).hostname in allowed)
    for field in ("email", "password", "cluster_name"):
        require(isinstance(profile.get(field), str) and 0 < len(profile[field]) <= 512)
    require(not re.search(r"[\r\n\x00]", profile["cluster_name"]))
    return console, control, cluster, "local_fixture" if fixture else "deployed_cloud"


def remote_driver(profile):
    """Connect only to the explicitly supplied controlled WebDriver endpoint."""
    from selenium import webdriver

    value = profile["webdriver_url"]
    parsed = urlsplit(value)
    require(parsed.path in ("", "/", "/wd/hub", "/wd/hub/"))
    base = origin(value.removesuffix(parsed.path) if parsed.path else value,
                  allow_local_http=True)
    options = webdriver.ChromeOptions()
    options.accept_insecure_certs = False
    options.add_argument("--headless=new")
    options.add_argument("--window-size=1440,1000")
    options.set_capability("goog:loggingPrefs", {"performance": "ALL"})
    driver = webdriver.Remote(command_executor=base + parsed.path.rstrip("/"), options=options)
    driver.set_page_load_timeout(45)
    driver.set_script_timeout(20)
    return driver


def current_origin(driver):
    parsed = urlsplit(driver.current_url)
    return origin(f"{parsed.scheme}://{parsed.netloc}") if parsed.scheme == "https" else origin(
        f"{parsed.scheme}://{parsed.netloc}", allow_local_http=True)


def handoff_landing(driver, console, cluster, *, cluster_list=False):
    endpoint = current_origin(driver)
    route = urlsplit(driver.current_url).path.rstrip("/")
    if endpoint == cluster and not route.startswith("/auth/exchange"):
        return "cluster"
    if endpoint == console and (route == "/clusters" if cluster_list else route != "/auth"):
        return "console"
    return False


def browser_read(driver, endpoint, path, kind, record):
    """Return only allowlisted identity fields, never response bodies or cookies."""
    require(kind in ("organizations", "clusters", "context", "sources"))
    result = driver.execute_async_script(
        """
        const endpoint = arguments[0], path = arguments[1], kind = arguments[2];
        const done = arguments[arguments.length - 1];
        fetch(endpoint + path, {credentials: 'include', redirect: 'error', cache: 'no-store',
                               headers: {'Accept': 'application/json'}})
          .then(async response => {
            const status = response.status;
            if (status !== 200) { done({status}); return; }
            const body = await response.json();
            if (kind === 'context') {
              done({status, organizationId: body.organizationId, clusterId: body.clusterId,
                    userEmail: body.userEmail});
            } else if (kind === 'sources') {
              done({status, valid: Array.isArray(body.items)});
            } else {
              const rows = body && body.data;
              done({status, valid: Array.isArray(rows),
                    rows: Array.isArray(rows) ? rows.map(row => ({id: row.id, name: row.name,
                      orgId: row.orgId, state: row.state})) : []});
            }
          }).catch(() => done({status: 0}));
        """, endpoint, path, kind)
    require(isinstance(result, dict) and type(result.get("status")) is int)
    record("protected_read", resource=kind, status=result["status"])
    return result


def collect_network(driver, allowed_origins, record):
    """Reduce browser network events to fixed route labels and numeric statuses."""
    labels = {"/v1/api/auth/login": "console_login", "/auth/exchange": "cluster_exchange"}
    seen = set()
    try:
        entries = driver.get_log("performance")
    except Exception:
        record("network_observation", available=False)
        return
    for entry in entries:
        try:
            event = json.loads(entry["message"])["message"]
            params = event.get("params", {})
            response = (params.get("response") if event.get("method") == "Network.responseReceived"
                        else params.get("redirectResponse"))
            if not isinstance(response, dict):
                continue
            parsed = urlsplit(response.get("url", ""))
            endpoint = origin(f"{parsed.scheme}://{parsed.netloc}", allow_local_http=True)
            label = labels.get(parsed.path)
            if label is None and re.fullmatch(r"/v1/api/clusters/[0-9a-f]{24}/resolve", parsed.path):
                label = "cluster_resolve"
            status = response.get("status")
            if endpoint in allowed_origins and label and type(status) in (int, float):
                seen.add((label, int(status)))
        except (KeyError, ValueError, TypeError, BrowserPrerequisiteUnavailable):
            continue
    for label, status in sorted(seen):
        record("network_response", route=label, status=status)


def login_and_enter(driver, profile, record, timeout=60):
    """Use real form submission and the selected Cluster's UI handoff."""
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support import expected_conditions as conditions
    from selenium.webdriver.support.ui import WebDriverWait

    console, control, cluster, scope = settings(profile)
    require(type(timeout) in (int, float) and 0 < timeout <= 120)
    wait = WebDriverWait(driver, timeout)
    record("browser_prerequisite_started", scope=scope, scenario_passed=False)
    driver.get(console + "/auth")
    require(current_origin(driver) == console)
    email = wait.until(conditions.visibility_of_element_located((By.ID, "auth-email")))
    password = wait.until(conditions.visibility_of_element_located((By.ID, "auth-password")))
    email.clear()
    email.send_keys(profile["email"])
    password.send_keys(profile["password"])
    submit = wait.until(conditions.element_to_be_clickable((By.CSS_SELECTOR, "form button[type='submit']")))
    submit.click()
    landing = wait.until(lambda browser: handoff_landing(browser, console, cluster))
    record("console_login", authenticated_landing=True)
    if landing == "console":
        driver.get(console + "/clusters")
        landing = wait.until(lambda browser: handoff_landing(browser, console, cluster, cluster_list=True))
    if landing == "console":
        organizations = browser_read(driver, control, "/v1/api/orgs", "organizations", record)
        require(organizations["status"] == 200 and organizations.get("valid")
                and organizations.get("rows") and organizations["rows"][0].get("id") == profile["organization_id"])
        clusters = browser_read(driver, control, "/v1/api/orgs/" + profile["organization_id"] + "/clusters",
                                "clusters", record)
        require(clusters["status"] == 200 and clusters.get("valid"))
        matches = [row for row in clusters["rows"] if row.get("id") == profile["cluster_id"]]
        require(len(matches) == 1 and matches[0].get("name") == profile["cluster_name"]
                and matches[0].get("orgId") == profile["organization_id"] and matches[0].get("state") == "READY")
        record("cluster_selection", organization_verified=True, cluster_verified=True)

        def cluster_button(browser):
            buttons = [button for button in browser.find_elements(By.CSS_SELECTOR, "table tbody tr td button")
                       if button.text.strip() == profile["cluster_name"] and button.is_displayed()]
            require(len(buttons) <= 1)
            return buttons[0] if len(buttons) == 1 and buttons[0].is_enabled() else False

        wait.until(cluster_button).click()
        wait.until(lambda browser: handoff_landing(browser, console, cluster) == "cluster")
    record("cluster_landing", expected_origin=True)
    context = browser_read(driver, cluster, "/api/cluster/context", "context", record)
    if context["status"] in (404, 405, 501):
        require(landing == "console")
        sources = browser_read(driver, cluster, "/api/sources", "sources", record)
        require(sources["status"] == 200 and sources.get("valid") is True)
        level = "landing_only_context_unavailable"
    else:
        require(context["status"] == 200 and context.get("organizationId") == profile["organization_id"]
                and context.get("clusterId") == profile["cluster_id"])
        email_value = context.get("userEmail")
        require(email_value is None or (isinstance(email_value, str)
                and email_value.casefold() == profile["email"].casefold()))
        level = "authenticated_context"
    collect_network(driver, {console, control, cluster}, record)
    result = dict(scope=scope, verification=level, scenario_passed=False)
    record("browser_prerequisite_finished", **result)
    return result


def execute(profile_path, evidence_path):
    profile = private_profile(profile_path)
    settings(profile)
    fd = os.open(evidence_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as stream:
        def record(stage, **fields):
            stream.write(json.dumps(dict(stage=stage, at=datetime.now(timezone.utc).isoformat(), **fields)) + "\n")
            stream.flush()
            os.fsync(stream.fileno())

        driver = None
        try:
            driver = remote_driver(profile)
            return login_and_enter(driver, profile, record)
        except Exception:
            record("browser_prerequisite_finished", verification="unavailable", scenario_passed=False)
            raise BrowserPrerequisiteUnavailable() from None
        finally:
            if driver is not None:
                try:
                    driver.quit()
                except Exception:
                    record("browser_session_cleanup", confirmed=False)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True, help="owner-only test account and browser connection profile")
    parser.add_argument("--evidence", required=True, help="fresh owner-only evidence JSONL file")
    args = parser.parse_args(argv)
    try:
        result = execute(args.profile, args.evidence)
    except Exception:
        print(json.dumps(dict(verification="unavailable", scenario_passed=False)))
        return 2
    print(json.dumps(result))
    return 0 if result["verification"] == "authenticated_context" else 2


if __name__ == "__main__":
    raise SystemExit(main())
