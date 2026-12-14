"""Offline protocol and transport tests for Cloud login."""

from email.message import Message
import json
import ssl
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from cloud_session import CloudSession, LoopbackHTTPS, SessionUnavailable, Transport
from scenario_errors import Failed, ObservationUnavailable


ORG = "a" * 24
CLUSTER = "b" * 24
CP = "https://console.example.test"
RUNTIME = "https://cluster.example.test"
PROFILE = {"control_plane_url": CP, "api_url": RUNTIME, "organization_id": ORG, "cluster_id": CLUSTER,
           "email": "test@example.test", "password": "private-fixture"}
CONSOLE_COOKIE = "TAPSTATE_CLOUD_SESSION=control"
RUNTIME_COOKIE = "__Host-tapstate-cloud-session=cluster"


def reply(status, body=None, **headers):
    message = Message()
    for name, value in headers.items():
        message[name] = value
    return status, message, json.dumps(body).encode()


class Product:
    def __init__(self):
        self.requests = []
        self.code = uuid4().hex
        self.target = RUNTIME
        self.exchange_status = 302
        self.redirect = "/"
        self.cache_control = "no-store"
        self.cookie = RUNTIME_COOKIE + "; Path=/; HttpOnly; Secure"
        self.identity = {"organizationId": ORG, "clusterId": CLUSTER, "userEmail": PROFILE["email"]}

    def request(self, endpoint, method, path, payload=None, headers=None):
        self.requests.append((endpoint, method, path, payload, headers))
        if path == "/v1/api/auth/login":
            return reply(200, {}, **{"Set-Cookie": CONSOLE_COOKIE + "; HttpOnly; Path=/"})
        if path.startswith("/v1/api/clusters/"):
            return reply(200, {"data": {"success": True, "baseUri": self.target, "exchangeCode": self.code}})
        if path.startswith("/auth/exchange?"):
            return reply(self.exchange_status, {}, Location=self.redirect,
                         **{"Set-Cookie": self.cookie, "Cache-Control": self.cache_control})
        if path == "/api/sources":
            return reply(200, {"items": []})
        if path == "/api/cluster/context":
            return reply(200, self.identity)
        return reply(200, {"ok": True})


class SessionTest(unittest.TestCase):
    def setUp(self):
        self.product = Product()
        self.session = self.client(self.product)

    def client(self, product):
        client = CloudSession.from_profile(PROFILE)
        client.transport = product
        return client

    def test_login_checks_origin_and_server_context_before_business_access(self):
        self.session.login()
        self.assertEqual(self.session.call("POST", "/api/pipelines/lease:start", match="a" * 64), {"ok": True})
        login, resolve, exchange, context, start = self.product.requests
        self.assertEqual(login, (CP, "POST", "/v1/api/auth/login",
                                 {"email": PROFILE["email"], "password": PROFILE["password"]}, None))
        self.assertEqual(resolve, (CP, "GET", f"/v1/api/clusters/{CLUSTER}/resolve?orgId={ORG}",
                                   None, {"Cookie": CONSOLE_COOKIE}))
        self.assertEqual(exchange, (RUNTIME, "GET", "/auth/exchange?code=" + self.product.code, None, None))
        self.assertEqual(context, (RUNTIME, "GET", "/api/cluster/context", None, {"Cookie": RUNTIME_COOKIE}))
        self.assertEqual(start[-1], {"Cookie": RUNTIME_COOKIE, "If-Match": '"' + "a" * 64 + '"'})
        for path in ("//other.test/api/sources", "/v1/api/clusters", "/api/../auth/logout",
                     "/api/%2e%2e/auth/logout"):
            with self.subTest(path=path), self.assertRaises(SessionUnavailable):
                self.session.call("POST", path)

    def test_resolve_cannot_forward_code_to_another_origin(self):
        self.product.target = "https://unrelated.example.test"
        with self.assertRaises(SessionUnavailable):
            self.session.login()
        self.assertEqual(len(self.product.requests), 2)

    def test_exchanged_session_must_match_both_ids_and_user_if_supplied(self):
        for field in ("organizationId", "clusterId", "userEmail"):
            product = Product()
            product.identity[field] = "mismatch"
            session = self.client(product)
            with self.subTest(field=field), self.assertRaises(SessionUnavailable):
                session.login()
            with self.assertRaises(SessionUnavailable):
                session.call("GET", "/api/sources")

    def test_failed_exchange_is_not_replayed_in_a_new_session(self):
        self.product.exchange_status = 504
        with self.assertRaises(SessionUnavailable):
            self.session.login()
        with self.assertRaises(SessionUnavailable):
            self.session.login()
        with self.assertRaises(SessionUnavailable):
            self.client(self.product).login()
        self.assertEqual(sum("/auth/exchange?" in request[2] for request in self.product.requests), 1)

    def test_no_redirect_follow_or_unscoped_cookie(self):
        for field, value in (("redirect", "//elsewhere.test/"), ("cache_control", "public"),
                             ("cookie", RUNTIME_COOKIE + "; Path=/; Secure"),
                             ("cookie", RUNTIME_COOKIE + "; Path=/; HttpOnly"),
                             ("cookie", RUNTIME_COOKIE + "; Path=/; HttpOnly; Secure; Domain=.example.test")):
            product = Product()
            setattr(product, field, value)
            with self.subTest(field=field, value=value), self.assertRaises(SessionUnavailable):
                self.client(product).login()
            self.assertEqual(len(product.requests), 3)

    def test_unavailable_reads_and_failed_business_responses_remain_distinct(self):
        self.session.login()
        self.product.request = Mock(return_value=reply(503))
        with self.assertRaises(ObservationUnavailable) as error:
            self.session.call("GET", "/api/pipelines/p/status")
        self.assertEqual(error.exception.status, 503)
        with self.assertRaises(SessionUnavailable):
            self.session.call("POST", "/api/sources")
        self.product.request.return_value = reply(401)
        with self.assertRaises(SessionUnavailable):
            self.session.call("GET", "/api/pipelines/p/status")
        self.product.request.return_value = reply(409)
        with self.assertRaises(Failed):
            self.session.call("POST", "/api/sources")
        self.product.request.return_value = (200, Message(), b"<html>login</html>")
        with self.assertRaises(SessionUnavailable):
            self.session.call("GET", "/api/pipelines/p/status")

    def test_legacy_login_only_probe_cannot_call_a_business_api(self):
        self.session.login(require_context=False)
        self.assertEqual(self.product.requests[-1][2], "/api/sources")
        with self.assertRaises(SessionUnavailable):
            self.session.call("POST", "/api/sources")

    def test_local_dns_only_changes_socket_address_with_tls_hostname_verification(self):
        alias = CLUSTER + ".dev.cloud.tapstate.com"
        endpoint = "https://" + alias + ":12443"
        fixture = {"aliases": [alias], "ca_file": "/private/fixture/ca.pem"}
        context = Mock()
        with patch("cloud_session.ssl.create_default_context", return_value=context) as trusted:
            transport = Transport(fixture, "http://127.0.0.1:12300", endpoint, CLUSTER)
            trusted.assert_called_once_with(cafile=fixture["ca_file"])
        with patch("cloud_session.LoopbackHTTPS") as connection:
            response = connection.return_value.getresponse.return_value.__enter__.return_value
            response.read.return_value = b"{}"
            transport.request(endpoint, "GET", "/api/cluster/context")
            connection.assert_called_once_with(alias, port=12443, timeout=15, context=context)
            self.assertEqual(connection.return_value.request.call_args.kwargs["headers"]["Origin"], endpoint)
        # The real transport uses this alias for SNI, certificate verification and the HTTP Host.
        verified = ssl.create_default_context()
        self.assertTrue(verified.check_hostname)
        self.assertEqual(verified.verify_mode, ssl.CERT_REQUIRED)
        connection = LoopbackHTTPS(alias, port=12443, timeout=15, context=verified)
        with patch("cloud_session.socket.create_connection") as dial, patch.object(verified, "wrap_socket") as wrap:
            connection.connect()
            dial.assert_called_once_with(("127.0.0.1", 12443), 15)
            wrap.assert_called_once_with(dial.return_value, server_hostname=alias)

    def test_plain_http_and_unowned_local_topology_are_rejected_before_login(self):
        with self.assertRaises(SessionUnavailable):
            CloudSession.from_profile({**PROFILE, "control_plane_url": "http://127.0.0.1:12300"})
        with self.assertRaises(SessionUnavailable):
            CloudSession.from_profile({**PROFILE, "control_plane_url": "http://127.0.0.1:12300",
                                       "local_fixture": {"aliases": ["cluster.example.test"], "ca_file": "/x"}})


if __name__ == "__main__":
    unittest.main()
