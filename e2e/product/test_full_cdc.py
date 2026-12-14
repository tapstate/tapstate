"""Offline checks for the deployed full-load and CDC runner."""

import io
import json
import unittest
from urllib.request import BaseHandler, build_opener

from full_cdc import Api, Blocked, Failed, Fixtures, Names, READY, SNAPSHOT, execution_instance, run


NAMES = Names("e2e_0123456789abcdef")
DIGEST = "b" * 64
PROFILE = {"username": "fixture-user", "password": "fixture-secret",
           "mysql_control": {"database": "fixture"}, "mongo_control_uri": "mongodb://fixture/mongo"}


class Response(io.BytesIO):
    def __init__(self, request, status, data):
        super().__init__(json.dumps(data).encode())
        self.status = self.code = status
        self.msg = "response"
        self.url = request.full_url

    def info(self):
        return {}


class ProductWire(BaseHandler):
    """A URL handler exercises JSON serialization and authorization without sockets."""
    handler_order = 100

    def __init__(self):
        self.path = "/api/pipelines/" + NAMES.pipeline
        self.started = False
        self.fail_before_running = False
        self.unavailable_reads = 0
        self.run_id = "first"
        self.sources = []

    def http_open(self, request):
        path = request.selector
        verb = request.get_method()
        body = json.loads(request.data) if request.data is not None else None
        status = 200
        if (verb, path) == ("POST", "/auth/login"):
            assert body == {"username": PROFILE["username"], "password": PROFILE["password"]}
            assert not request.get_header("Authorization")
            result = {"token": "a-session"}
        else:
            assert request.get_header("Authorization") == "Bearer a-session"
            if (verb, path) == ("POST", "/api/sources"):
                self.sources.append(body)
                status, result = 201, {"id": body["id"], "connector": body["connector"]}
            elif (verb, path) == ("POST", "/api/sources/" + NAMES.source + ":discover-schema"):
                result = {"tables": [{"name": NAMES.table, "primaryKey": ["id"],
                                      "fields": [{"name": "id"}, {"name": "amount_cents"}]}]}
            elif (verb, path) == ("POST", self.path + "/draft"):
                nodes = body["graph"]["nodes"]
                assert [node["sourceId"] for node in nodes] == [NAMES.source, NAMES.target]
                assert all(node["table"] == NAMES.table for node in nodes)
                assert nodes[-1]["config"]["onFullLoad"] == "fail"
                status, result = 201, {"pipelineId": NAMES.pipeline, "revision": 1}
            elif (verb, path) == ("POST", self.path + "/draft:publish"):
                assert body == {"revision": 1}
                result = {"pipelineId": NAMES.pipeline, "revision": 1, "artifactHash": DIGEST, "published": True}
            elif (verb, path) == ("POST", self.path + ":start"):
                assert not self.started and request.get_header("If-match") == '"' + DIGEST + '"'
                assert body is None
                self.started = True
                result = {"pipelineId": NAMES.pipeline, "revision": DIGEST, "targetState": "RUNNING"}
            elif (verb, path) == ("GET", self.path + "/status"):
                result = {"pipelineId": NAMES.pipeline, "state": "RUNNING"}
                if self.unavailable_reads:
                    self.unavailable_reads -= 1
                    return Response(request, 503, {"code": "unavailable"})
                if self.fail_before_running:
                    result = {"pipelineId": NAMES.pipeline, "state": "FAILED", "failure": {"code": "TS0440008"}}
            elif (verb, path) == ("GET", self.path + "/run-progress"):
                result = {"availability": "UNAVAILABLE"}
                if self.started:
                    milestones = ["CONNECTORS_READY"] if self.fail_before_running else READY
                    result = {"availability": "AVAILABLE", "runId": self.run_id,
                              "milestones": [{"stage": stage} for stage in milestones]}
            else:
                raise AssertionError("Unexpected route")
        return Response(request, status, result)


class DatabasePair:
    def __init__(self, wire, miss_update=False):
        self.wire = wire
        self.mysql = {}
        self.mongo = {}
        self.changes = []
        self.miss_update = miss_update

    def prepare(self):
        self.mysql = dict(SNAPSHOT)

    def change(self, op):
        self.changes.append(op)
        if op == "delete":
            del self.mysql[103]
            del self.mongo[103]
        else:
            self.mysql[103] = 300 if op == "insert" else 330
            if not (op == "update" and self.miss_update):
                self.mongo[103] = self.mysql[103]

    def source_rows(self):
        return sorted(self.mysql.items())

    def target_rows(self):
        if self.wire.started and not self.changes:
            self.mongo = dict(self.mysql)
        return sorted(self.mongo.items())


class FullCdcTest(unittest.TestCase):
    def setUp(self):
        self.wire = ProductWire()
        self.api = Api("http://127.0.0.1")
        self.api.opener = build_opener(self.wire)
        self.pair = DatabasePair(self.wire)
        self.events = []

    def exercise(self, observe=None):
        def record(stage, **fields):
            self.events.append((stage, fields))
            if observe:
                observe(stage)

        run(self.api, self.pair, PROFILE, NAMES, record, timeout=0)

    def test_local_cloud_is_separate_from_formal_receipt_identity(self):
        self.assertEqual("pipeline.full-cdc/op", execution_instance("op", {}))
        self.assertEqual("pipeline.full-cdc/cloud", execution_instance("cloud", {}))
        self.assertEqual("pipeline.full-cdc/cloud-local", execution_instance("cloud", {"local_fixture": {}}))
        with self.assertRaises(Blocked):
            execution_instance("op", {"local_fixture": {}})

    def test_complete_wire_and_all_four_independent_reads(self):
        self.exercise()
        self.assertEqual(self.pair.changes, ["insert", "update", "delete"])
        witnessed = [(stage, fields["rows"]) for stage, fields in self.events if "rows" in fields]
        self.assertEqual(witnessed, [("snapshot_observed", SNAPSHOT), ("insert_observed", SNAPSHOT + [(103, 300)]),
                                     ("update_observed", SNAPSHOT + [(103, 330)]), ("delete_observed", SNAPSHOT)])
        self.assertEqual(self.wire.sources[0]["tables"], [{"type": "literal", "name": NAMES.table}])
        self.assertEqual(self.wire.sources[1]["connector"], "mongodb")
        self.assertNotIn(PROFILE["password"], str(self.events))

    def test_missed_update_preserves_first_failure_without_delete_or_replay(self):
        self.pair.miss_update = True
        with self.assertRaises(Failed):
            self.exercise()
        self.assertEqual(self.pair.changes, ["insert", "update"])
        self.assertEqual(self.pair.mongo[103], 300)
        self.assertEqual(self.events[-1][1]["matched_keys_and_values"], [101, 102])

    def test_replacement_run_cannot_claim_correct_target(self):
        def replace(stage):
            if stage == "insert_committed":
                self.wire.run_id = "replacement"
        with self.assertRaises(Failed):
            self.exercise(replace)
        self.assertEqual(self.pair.changes, ["insert"])

    def test_transient_read_recovers_without_replaying_source_update(self):
        wire = ProductWire()
        api = Api("http://127.0.0.1")
        api.opener = build_opener(wire)

        class BriefOutage(DatabasePair):
            def change(self, op):
                super().change(op)
                if op == "update":
                    self.wire.unavailable_reads = 1

        database = BriefOutage(wire)
        observations = []

        def record(stage, **fields):
            observations.append((stage, fields))

        run(api, database, PROFILE, NAMES, record, timeout=3)
        self.assertEqual(["insert", "update", "delete"], database.changes)
        self.assertIn(("observation_unavailable", {"http_status": 503}), observations)
        self.assertEqual("completed", observations[-1][0])

    def test_failed_status_never_looks_like_a_readiness_timeout(self):
        wire = ProductWire()
        wire.fail_before_running = True
        api = Api("http://127.0.0.1")
        api.opener = build_opener(wire)
        database = DatabasePair(wire)
        observations = []

        def record(stage, **fields):
            observations.append((stage, fields))

        with self.assertRaises(Failed):
            run(api, database, PROFILE, NAMES, record, timeout=0)
        self.assertIn(("pipeline_failed", {"code": "TS0440008"}), observations)
        self.assertEqual([], database.changes)

    def test_occupied_target_prevents_start(self):
        self.pair.mongo[104] = 99
        with self.assertRaises(Blocked):
            self.exercise()
        self.assertFalse(self.wire.started)
        self.assertEqual(self.pair.mongo, {104: 99})

    def test_real_observer_rejects_coercion_and_retains_duplicates(self):
        class Collection(list):
            def find(self, *args):
                return self

            def limit(self, limit):
                return self[:limit]

        rows = Collection([{"id": 101, "amount_cents": 100}])
        fixture = Fixtures(None, rows, NAMES, (int,))
        for value in ("100", 100.0, True, None):
            rows[0]["amount_cents"] = value
            self.assertIsNone(fixture.target_rows())
        rows[:] = [{"id": 101, "amount_cents": 100}] * 2
        self.assertEqual(fixture.target_rows(), [(101, 100)] * 2)


if __name__ == "__main__":
    unittest.main()
