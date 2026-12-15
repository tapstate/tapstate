"""Run the full-load and CDC scenario against a registered deployment."""

import argparse
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import ipaddress
import json
import os
import re
import stat
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import build_opener, HTTPRedirectHandler, Request

from scenario_errors import Blocked, Failed, ObservationUnavailable


PRIVATE_INSTANCE = "pipeline.full-cdc/op"
CLOUD_INSTANCE = "pipeline.full-cdc/cloud"
LOCAL_CLOUD_INSTANCE = "pipeline.full-cdc/cloud-local"
SNAPSHOT = [(101, 100), (102, 200)]
OPERATIONS = (
    ("insert", SNAPSHOT + [(103, 300)]),
    ("update", SNAPSHOT + [(103, 330)]),
    ("delete", SNAPSHOT),
)
READY = {"ENGINE_RUNNING", "INITIAL_LOAD_COMPLETED", "CDC_READY"}


def require(condition, error=Failed):
    if not condition:
        raise error()


@dataclass(frozen=True)
class Names:
    namespace: str

    def __post_init__(self):
        require(re.fullmatch(r"e2e_[a-f0-9]{16,32}", self.namespace), Blocked)

    @property
    def source(self):
        return self.namespace + "_src"

    @property
    def target(self):
        return self.namespace + "_dst"

    @property
    def pipeline(self):
        return self.namespace + "_pipe"

    @property
    def table(self):
        return self.namespace + "_orders"


def private_input(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd) as stream:
        info = os.fstat(stream.fileno())
        require(stat.S_ISREG(info.st_mode) and not info.st_mode & 0o077
                and info.st_uid == os.geteuid(), Blocked)
        return json.load(stream)


class Journal:
    """Append and sync each observation to a fresh, protected investigation file."""

    def __init__(self, stream):
        self.stream = stream

    def __call__(self, stage, **fields):
        event = dict(stage=stage, at=datetime.now(timezone.utc).isoformat(), **fields)
        self.stream.write(json.dumps(event, allow_nan=False) + "\n")
        self.stream.flush()
        os.fsync(self.stream.fileno())


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Api:
    def __init__(self, url):
        parsed = urlsplit(url)
        try:
            local = ipaddress.ip_address(parsed.hostname).is_loopback
        except ValueError:
            local = parsed.hostname == "localhost"
        require(parsed.hostname and not parsed.username and not parsed.password
                and not parsed.query and not parsed.fragment
                and (parsed.scheme == "https" or (local and parsed.scheme == "http")), Blocked)
        self.url = url.rstrip("/")
        self.opener = build_opener(NoRedirect())
        self.token = None

    def call(self, method, path, payload=None, *, match=None, status=200):
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        if match is not None:
            headers["If-Match"] = '"' + match + '"'
        data = None if payload is None else json.dumps(payload).encode()
        request = Request(self.url + path, data=data, headers=headers, method=method)
        try:
            with self.opener.open(request, timeout=15) as response:
                require(response.status == status)
                return json.load(response)
        except HTTPError as exc:
            exc.close()
            if method == "GET" and exc.code in (429, 502, 503, 504):
                raise ObservationUnavailable(exc.code) from exc
            if exc.code in (401, 403, 407, 429, 502, 503, 504):
                raise Blocked() from exc
            raise Failed() from exc


class Fixtures:
    def __init__(self, mysql, collection, names, int_types):
        self.mysql = mysql
        self.collection = collection
        self.names = names
        self.int_types = int_types

    def prepare(self):
        require(self.collection.find_one({}, {"_id": 1}) is None, Blocked)
        # CREATE without IF NOT EXISTS refuses an old, possibly retained source.
        with self.mysql.cursor() as cursor:
            cursor.execute(f"CREATE TABLE `{self.names.table}` "
                           "(id INT NOT NULL PRIMARY KEY, amount_cents INT NOT NULL) ENGINE=InnoDB")
            cursor.execute(f"INSERT INTO `{self.names.table}` (id,amount_cents) VALUES (%s,%s),(%s,%s)",
                           (101, 100, 102, 200))
            require(cursor.rowcount == 2, Blocked)

    def change(self, operation):
        table = f"`{self.names.table}`"
        statements = {
            "insert": (f"INSERT INTO {table} (id,amount_cents) VALUES (%s,%s)", (103, 300)),
            "update": (f"UPDATE {table} SET amount_cents=%s WHERE id=%s AND amount_cents=%s", (330, 103, 300)),
            "delete": (f"DELETE FROM {table} WHERE id=%s AND amount_cents=%s", (103, 330)),
        }
        with self.mysql.cursor() as cursor:
            cursor.execute(*statements[operation])
            require(cursor.rowcount == 1, Blocked)

    def source_rows(self):
        with self.mysql.cursor() as cursor:
            cursor.execute(f"SELECT id,amount_cents FROM `{self.names.table}` ORDER BY id LIMIT 4")
            return list(cursor.fetchall())

    def target_rows(self):
        values = []
        # A fourth row disproves every expected state and bounds diagnostic reads.
        for doc in self.collection.find({}, {"_id": 0, "id": 1, "amount_cents": 1}).limit(4):
            row = (doc.get("id"), doc.get("amount_cents"))
            if not all(type(value) in self.int_types for value in row):
                return None
            values.append(row)
        return sorted(values)


@contextmanager
def connect(profile, names):
    import pymysql
    import pymongo
    from bson.int64 import Int64

    source = profile["mysql_fixture"]
    require(source["database"] == profile["mysql_control"]["database"], Blocked)
    uri = urlsplit(profile["mongo_control_uri"])
    with ExitStack() as stack:
        mysql = stack.enter_context(pymysql.connect(**source, autocommit=True, connect_timeout=10,
                                                    read_timeout=15, write_timeout=15))
        mongo = stack.enter_context(pymongo.MongoClient(profile["mongo_observer_uri"], timeoutMS=15000))
        db = mongo.get_default_database()
        require(uri.scheme in ("mongodb", "mongodb+srv") and uri.path == "/" + db.name, Blocked)
        yield Fixtures(mysql, db.get_collection(names.table, read_preference=pymongo.ReadPreference.PRIMARY),
                       names, (int, Int64))


def register(api, profile, names, target_connector):
    resources = [
        {"id": names.source, "connector": "mysql", "config": profile["mysql_control"], "mode": "cdc",
         "tables": [{"type": "literal", "name": names.table}]},
        {"id": names.target, "connector": target_connector, "config": {"uri": profile["mongo_control_uri"]}},
    ]
    for resource in resources:
        created = api.call("POST", "/api/sources", resource, status=201)
        require(created.get("id") == resource["id"] and created.get("connector") == resource["connector"])
    schema = api.call("POST", "/api/sources/" + names.source + ":discover-schema")
    tables = [table for table in schema["tables"] if table["name"] == names.table]
    require(len(tables) == 1 and tables[0]["primaryKey"] == ["id"]
            and {f["name"] for f in tables[0]["fields"]} == {"id", "amount_cents"})


def publish(api, names, route):
    nodes = [
        {"id": "input", "type": "source", "sourceId": names.source, "table": names.table},
        {"id": "output", "type": "target", "sourceId": names.target, "table": names.table,
         "config": {"onFullLoad": "fail", "writeMode": "upsert"}},
    ]
    graph = {"nodes": nodes, "edges": [{"id": "sync", "source": "input", "target": "output"}],
             "viewport": {"x": 0, "y": 0, "zoom": 1}}
    draft = api.call("POST", route + "/draft", {"pipelineId": names.pipeline, "mode": "dag", "graph": graph},
                     status=201)
    require(draft.get("pipelineId") == names.pipeline and draft.get("revision") == 1)
    result = api.call("POST", route + "/draft:publish", {"revision": 1})
    digest = result.get("artifactHash")
    require(result.get("pipelineId") == names.pipeline and result.get("revision") == 1
            and result.get("published") is True and isinstance(digest, str)
            and re.fullmatch("[0-9a-f]{64}", digest))
    return digest


def wait_for(observe, timeout, error):
    deadline = time.monotonic() + timeout
    while True:
        if observe():
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise error()
        time.sleep(min(1, remaining))


def run(api, fixture, profile, names, record, timeout=90):
    record("login")
    token = api.call("POST", "/auth/login", {"username": profile["username"], "password": profile["password"]})["token"]
    require(isinstance(token, str) and token, Blocked)
    api.token = token
    run_business(api, fixture, profile, names, record, "mongodb", timeout)


def run_business(api, fixture, profile, names, record, target_connector, timeout=90):
    route = "/api/pipelines/" + names.pipeline
    progress_route = route + "/run-progress"
    record("prepare")
    fixture.prepare()
    require(fixture.source_rows() == SNAPSHOT, Blocked)
    record("register")
    register(api, profile, names, target_connector)
    record("publish")
    digest = publish(api, names, route)
    require(api.call("GET", progress_route).get("availability") == "UNAVAILABLE", Blocked)
    require(fixture.target_rows() == [], Blocked)
    record("start_requested", revision=digest)
    started = api.call("POST", route + ":start", match=digest)
    require(started.get("pipelineId") == names.pipeline and started.get("revision") == digest
            and started.get("targetState") == "RUNNING")
    run_id = None

    def running():
        nonlocal run_id
        try:
            report = api.call("GET", progress_route)
            status = api.call("GET", route + "/status")
        except ObservationUnavailable as exc:
            record("observation_unavailable", http_status=exc.status)
            return False
        require(status.get("pipelineId") == names.pipeline, Blocked)
        if status.get("state") == "FAILED" or status.get("observedState") == "FAILED":
            failure = status.get("failure") or {}
            code = failure.get("code")
            record("pipeline_failed", code=code if isinstance(code, str) and re.fullmatch(r"TS[0-9]{7}", code) else None)
            raise Failed()
        if report["availability"] == "UNAVAILABLE":
            return False
        require(report["availability"] == "AVAILABLE" and isinstance(report.get("runId"), str)
                and report["runId"], Blocked)
        if run_id is None:
            run_id = report["runId"]
            record("run_observed", run_id=run_id)
        require(report["runId"] == run_id)
        milestones = {item["stage"] for item in report["milestones"]}
        require(not report.get("failedStage") and "RUN_COMPLETED" not in milestones)
        return READY <= milestones

    record("readiness")
    wait_for(running, timeout, Blocked)

    def reconcile(stage, expected):
        record(stage + "_target_wait")
        last = {}

        def matches():
            if not running():
                last.clear()
                return False
            rows = fixture.target_rows()
            last["integer_rows"] = rows is not None
            last["rows_seen_up_to_four"] = None if rows is None else len(rows)
            last["matched_keys_and_values"] = [] if rows is None else [key for key, cents in expected
                                                                     if rows.count((key, cents)) == 1]
            if rows != expected:
                return False
            if running():
                return True
            last.clear()
            return False

        try:
            wait_for(matches, timeout, TimeoutError)
        except TimeoutError:
            record(stage + "_last_observation", **last)
            require(last, Blocked)
            raise Failed()
        record(stage + "_observed", rows=expected)

    reconcile("snapshot", SNAPSHOT)
    for operation, expected in OPERATIONS:
        wait_for(running, timeout, Blocked)
        record(operation + "_requested")
        fixture.change(operation)
        require(fixture.source_rows() == expected, Blocked)
        record(operation + "_committed")
        reconcile(operation, expected)
    record("completed", revision=digest, run_id=run_id)


def execution_profile(edition, profile):
    if edition == "op":
        require("local_fixture" not in profile, Blocked)
        return "op"
    require(edition == "cloud", Blocked)
    if "local_fixture" in profile:
        require(isinstance(profile["local_fixture"], dict), Blocked)
        return "cloud-local"
    return "cloud"


def execution_instance(edition, profile):
    return "pipeline.full-cdc/" + execution_profile(edition, profile)


def execute(profile_path, lease_path, evidence_path, edition="op"):
    profile = private_input(profile_path)
    lease = private_input(lease_path)
    instance_id = execution_instance(edition, profile)
    require(lease["instance_id"] == instance_id and isinstance(lease["request_key"], str)
            and lease["request_key"] and all(re.fullmatch("[a-f0-9]{64}", lease[key])
                                           for key in ("plan_sha256", "deployment_sha256")), Blocked)
    names = Names(lease["namespace"])
    fd = os.open(evidence_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as stream:
        record = Journal(stream)
        record("registered", instance_id=instance_id, request_key=lease["request_key"], namespace=names.namespace,
               plan_sha256=lease["plan_sha256"], deployment_sha256=lease["deployment_sha256"])
        try:
            with connect(profile, names) as fixture:
                if edition == "cloud":
                    from cloud_session import CloudSession

                    session = CloudSession.from_profile(profile)
                    record("login")
                    session.login()
                    record("cloud_session_verified")
                    connector = "mongodb" if instance_id == LOCAL_CLOUD_INSTANCE else "mongodb-atlas"
                    run_business(session, fixture, profile, names, record, connector)
                else:
                    run(Api(profile["api_url"]), fixture, profile, names, record)
        except Exception as exc:
            fields = {"status": "failed" if isinstance(exc, Failed) else "blocked"}
            if isinstance(exc.__cause__, HTTPError):
                fields["http_status"] = exc.__cause__.code
            record("interrupted", **fields)
            raise
    return instance_id


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--edition", choices=("op", "cloud"), default="op")
    parser.add_argument("--profile", required=True, help="protected connection profile JSON file")
    parser.add_argument("--lease-context", required=True, help="protected registered execution context JSON file")
    parser.add_argument("--evidence", required=True, help="new private investigation journal path")
    args = parser.parse_args()
    result = {}
    try:
        instance_id = execute(args.profile, args.lease_context, args.evidence, args.edition)
        if instance_id == LOCAL_CLOUD_INSTANCE:
            result["scope"] = "local_fixture"
        status = "passed"
    except Failed:
        status = "failed"
    except Exception:
        status = "blocked"
    print(json.dumps({"status": status, **result}))
    return {"passed": 0, "failed": 1, "blocked": 2}[status]


if __name__ == "__main__":
    raise SystemExit(main())
