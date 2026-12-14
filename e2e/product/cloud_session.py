"""Authenticate a product check through the Cloud control plane and Cluster handoff."""

import hashlib
import http.client
from http.cookies import CookieError, SimpleCookie
import json
import re
import socket
import ssl
import threading
import time
from urllib.parse import quote, unquote, urlsplit

from scenario_errors import Blocked, Failed, ObservationUnavailable


class SessionUnavailable(Blocked):
    """The Cloud login, exchange or identity prerequisite could not be verified."""


def check(condition):
    if not condition:
        raise SessionUnavailable()


def origin(value):
    check(isinstance(value, str) and value.isascii() and not re.search(r"[\s\\]", value))
    try:
        parsed = urlsplit(value)
        check(parsed.scheme in {"http", "https"} and parsed.hostname and parsed.username is None
              and parsed.password is None and parsed.path in {"", "/"} and not parsed.query and not parsed.fragment)
        port = parsed.port
        check(port is None or port > 0)
    except ValueError:
        raise SessionUnavailable() from None
    host = parsed.hostname
    if ":" in host:
        host = "[" + host + "]"
    default = 443 if parsed.scheme == "https" else 80
    return f"{parsed.scheme}://{host}" + (f":{port}" if port and port != default else "")


class LoopbackHTTPS(http.client.HTTPSConnection):
    """Dial the fixture socket while TLS and HTTP still identify the original public host."""

    def connect(self):
        plain = socket.create_connection(("127.0.0.1", self.port), self.timeout)
        try:
            self.sock = self._context.wrap_socket(plain, server_hostname=self.host)
        except BaseException:
            plain.close()
            raise


class Transport:
    def __init__(self, fixture, control_origin, cluster_origin, cluster_id):
        self.loopback = False
        self.context = None
        control = urlsplit(control_origin)
        cluster = urlsplit(cluster_origin)
        check(cluster.scheme == "https")
        if fixture is None:
            check(control.scheme == "https")
            self.context = ssl.create_default_context()
        else:
            check(isinstance(fixture, dict) and control.scheme == "http" and control.hostname == "127.0.0.1")
            aliases = fixture.get("aliases")
            expected = cluster_id + ".dev.cloud.tapstate.com"
            check(isinstance(aliases, list) and all(isinstance(host, str) for host in aliases)
                  and set(aliases) <= {expected, "dev.cloud.tapstate.com"}
                  and (cluster.hostname == "localhost" or (cluster.hostname == expected and expected in aliases)))
            check(isinstance(fixture.get("ca_file"), str) and fixture["ca_file"])
            self.context = ssl.create_default_context(cafile=fixture["ca_file"])
            self.loopback = True

    def request(self, endpoint, method, path, payload=None, headers=None):
        parsed = urlsplit(endpoint)
        if parsed.scheme == "https":
            cls = LoopbackHTTPS if self.loopback else http.client.HTTPSConnection
            conn = cls(parsed.hostname, port=parsed.port, timeout=15, context=self.context)
        else:
            conn = http.client.HTTPConnection(parsed.hostname, port=parsed.port, timeout=15)
        request_headers = {"Accept": "application/json", "Origin": endpoint, **(headers or {})}
        body = None
        if payload is not None:
            request_headers["Content-Type"] = "application/json"
            body = json.dumps(payload).encode()
        try:
            conn.request(method, path, body=body, headers=request_headers)
            with conn.getresponse() as response:
                data = response.read(4 * 1024 * 1024 + 1)
                check(len(data) <= 4 * 1024 * 1024)
                return response.status, response.headers, data
        except (OSError, http.client.HTTPException):
            raise SessionUnavailable() from None
        finally:
            conn.close()


def session_cookie(headers, names, endpoint, path, *, cluster=False):
    host = urlsplit(endpoint).hostname
    values = []
    for field in headers.get_all("Set-Cookie", []):
        cookie = SimpleCookie()
        try:
            cookie.load(field)
        except CookieError:
            raise SessionUnavailable() from None
        for name in names:
            if name not in cookie:
                continue
            morsel = cookie[name]
            domain = morsel["domain"].lstrip(".").lower()
            cookie_path = morsel["path"] or "/"
            check(morsel["httponly"] and morsel.value and morsel["max-age"] != "0")
            check(not domain or host == domain or host.endswith("." + domain))
            check(cookie_path == "/" or path == cookie_path or path.startswith(cookie_path.rstrip("/") + "/"))
            if cluster:
                check(morsel["secure"] and not domain and morsel["path"] == "/")
            check(not morsel["secure"] or endpoint.startswith("https://"))
            values.append(name + "=" + morsel.coded_value)
    check(len(values) == 1)
    return values[0]


def json_body(data):
    try:
        return json.loads(data)
    except (ValueError, UnicodeError):
        raise SessionUnavailable() from None


# A server-issued code lives for 60 seconds. Keep its digest beyond that window
# across sessions in the same runner, including exchanges with uncertain delivery.
_recent_codes = {}
_code_lock = threading.Lock()


def claim_code(control, code):
    check(isinstance(code, str) and re.fullmatch(r"[a-zA-Z0-9_-]{1,512}", code))
    digest = hashlib.sha256((control + "\n" + code).encode()).digest()
    with _code_lock:
        now = time.monotonic()
        for expired in [key for key, until in _recent_codes.items() if until <= now]:
            del _recent_codes[expired]
        check(digest not in _recent_codes)
        _recent_codes[digest] = now + 120


class CloudSession:
    """Confine the Console cookie to resolve and the verified Cluster cookie to its API."""

    def __init__(self, profile):
        self.control = origin(profile["control_plane_url"])
        self.cluster = origin(profile["api_url"])
        check(self.cluster != self.control)
        self.org_id = profile["organization_id"]
        self.cluster_id = profile["cluster_id"]
        for value in (self.org_id, self.cluster_id):
            check(isinstance(value, str) and re.fullmatch("[0-9a-f]{24}", value))
        self.email = profile["email"]
        self.password = profile["password"]
        check(all(isinstance(value, str) and value for value in (self.email, self.password)))
        self.transport = Transport(profile.get("local_fixture"), self.control, self.cluster, self.cluster_id)
        self.cookie = None
        self.attempted = False

    @classmethod
    def from_profile(cls, profile):
        return cls(profile)

    def login(self, *, require_context=True):
        check(not self.attempted and type(require_context) is bool)
        self.attempted = True
        resolve = f"/v1/api/clusters/{self.cluster_id}/resolve?orgId={self.org_id}"
        status, headers, _ = self.transport.request(self.control, "POST", "/v1/api/auth/login",
                                                    {"email": self.email, "password": self.password})
        check(status == 200)
        console_cookie = session_cookie(headers, ("TAPSTATE_CLOUD_SESSION",), self.control, resolve)
        status, _, data = self.transport.request(self.control, "GET", resolve, headers={"Cookie": console_cookie})
        check(status == 200)
        envelope = json_body(data)
        handoff = envelope.get("data") if isinstance(envelope, dict) else None
        check(isinstance(handoff, dict) and handoff.get("success") is True
              and origin(handoff.get("baseUri")) == self.cluster)
        code = handoff.get("exchangeCode")
        claim_code(self.control, code)
        status, headers, _ = self.transport.request(self.cluster, "GET", "/auth/exchange?code=" + quote(code, safe=""))
        check(status == 302 and headers.get_all("Location") == ["/"]
              and "no-store" in {part.strip().lower() for field in headers.get_all("Cache-Control", [])
                                 for part in field.split(",")})
        cookie = session_cookie(headers, ("__Host-tapstate-cloud-session",), self.cluster, "/api/", cluster=True)
        route = "/api/cluster/context" if require_context else "/api/sources"
        status, _, data = self.transport.request(self.cluster, "GET", route, headers={"Cookie": cookie})
        check(status == 200)
        if require_context:
            identity = json_body(data)
            check(isinstance(identity, dict) and identity.get("organizationId") == self.org_id
                  and identity.get("clusterId") == self.cluster_id)
            email = identity.get("userEmail")
            check(email is None or (isinstance(email, str) and email.casefold() == self.email.casefold()))
            self.cookie = cookie
        else:
            sources = json_body(data)
            check(isinstance(sources, dict) and isinstance(sources.get("items"), list))

    def call(self, method, path, payload=None, *, match=None, status=200):
        check(self.cookie is not None and isinstance(path, str) and path.startswith("/api/")
              and not re.search(r"[\s\\#]", path))
        decoded = unquote(urlsplit(path).path)
        check(".." not in decoded.split("/") and "\\" not in decoded)
        headers = {"Cookie": self.cookie}
        if match is not None:
            check(isinstance(match, str) and re.fullmatch(r"[a-zA-Z0-9._-]+", match))
            headers["If-Match"] = '"' + match + '"'
        observed_status, _, data = self.transport.request(self.cluster, method, path, payload, headers)
        if observed_status != status:
            if method == "GET" and observed_status in (429, 502, 503, 504):
                raise ObservationUnavailable(observed_status)
            if observed_status in (401, 403, 407, 429, 502, 503, 504):
                raise SessionUnavailable()
            raise Failed()
        return json_body(data)
