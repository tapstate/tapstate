"""Durable request and environment ownership on the protected executor host."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import sqlite3
import stat
from uuid import uuid4

from plan import DIGEST, ENVIRONMENT, matches, require

SCHEMA = """
CREATE TABLE IF NOT EXISTS requests (
    request_key TEXT PRIMARY KEY,
    payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS attempts (
    environment TEXT NOT NULL,
    request_key TEXT NOT NULL,
    purpose TEXT NOT NULL,
    token TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL CHECK(status IN ('active', 'retained', 'complete')),
    PRIMARY KEY (environment, request_key, purpose)
);
CREATE UNIQUE INDEX IF NOT EXISTS current_environment_holder
    ON attempts(environment) WHERE status IN ('active', 'retained');
CREATE TABLE IF NOT EXISTS deployments (
    environment TEXT PRIMARY KEY,
    payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS installed_history (
    environment TEXT NOT NULL,
    request_key TEXT NOT NULL,
    installed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    payload TEXT NOT NULL,
    PRIMARY KEY (environment, request_key)
);
CREATE TABLE IF NOT EXISTS results (
    request_key TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY (request_key, instance_id)
);
CREATE TABLE IF NOT EXISTS recoveries (
    token TEXT PRIMARY KEY,
    receipt_sha256 TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dispositions (
    token TEXT PRIMARY KEY,
    receipt_sha256 TEXT NOT NULL
);
"""


def payload(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


class Store:
    """Share one protected database across all deployments and tests for its targets."""

    def __init__(self, path):
        self.path = Path(path).absolute()
        parent = self.path.parent.stat()
        require(parent.st_uid == os.geteuid() and not stat.S_IMODE(parent.st_mode) & 0o077,
                "unsafe_executor_state_directory")
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            info = os.fstat(fd)
            require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and
                    not stat.S_IMODE(info.st_mode) & 0o077, "unsafe_executor_state_file")
        finally:
            os.close(fd)
        with self.connection() as db:
            db.executescript(SCHEMA)

    @contextmanager
    def connection(self, write=False):
        db = sqlite3.connect(self.path, timeout=15, isolation_level=None)
        try:
            db.row_factory = sqlite3.Row
            if write:
                db.execute("BEGIN IMMEDIATE")
            with db:
                yield db
        finally:
            db.close()

    def freeze(self, request):
        key = request["request_key"]
        with self.connection(write=True) as db:
            db.execute("INSERT OR IGNORE INTO requests VALUES (?, ?)", (key, payload(request)))
            first = json.loads(db.execute("SELECT payload FROM requests WHERE request_key = ?", (key,)).fetchone()[0])
            if request["trigger"] != "daily":
                require(first == request, "request_identity_reused")
            return first

    def request(self, request_key):
        with self.connection() as db:
            row = db.execute("SELECT payload FROM requests WHERE request_key = ?", (request_key,)).fetchone()
        return json.loads(row[0]) if row else None

    def begin(self, environment, request_key, purpose):
        require(matches(ENVIRONMENT, environment), "invalid_environment_id")
        require(purpose in ("test", "deployment"), "invalid_execution_purpose")
        token = uuid4().hex
        with self.connection(write=True) as db:
            if db.execute(
                "SELECT 1 FROM attempts WHERE environment = ? AND request_key = ? AND purpose = ?",
                (environment, request_key, purpose),
            ).fetchone():
                return None
            require(db.execute(
                "SELECT 1 FROM attempts WHERE environment = ? AND status IN ('active', 'retained')",
                (environment,),
            ).fetchone() is None, "environment_leased")
            db.execute("INSERT INTO attempts VALUES (?, ?, ?, ?, 'active')",
                       (environment, request_key, purpose, token))
        return token

    @staticmethod
    def owner(db, environment, token, status, purpose=None):
        current = db.execute(
            "SELECT * FROM attempts WHERE environment = ? AND token = ? AND status = ?",
            (environment, token, status),
        ).fetchone()
        require(current is not None and (purpose is None or current["purpose"] == purpose), "stale_environment_holder")
        return current

    @staticmethod
    def update(db, token, status):
        db.execute("UPDATE attempts SET status = ? WHERE token = ?", (status, token))

    def deployment(self, environment):
        with self.connection() as db:
            row = db.execute("SELECT payload FROM deployments WHERE environment = ?", (environment,)).fetchone()
        return json.loads(row[0]) if row else None

    def installed(self, environment, request_key):
        with self.connection() as db:
            row = db.execute(
                "SELECT payload FROM installed_history WHERE environment = ? AND request_key = ?",
                (environment, request_key),
            ).fetchone()
        return json.loads(row[0]) if row else None

    def install(self, environment, token, record):
        from request import deployment_identity

        deployment_identity(record)
        require(record["environment"] == environment, "wrong_deployment_environment")
        with self.connection(write=True) as db:
            owner = self.owner(db, environment, token, "active", "deployment")
            body = payload(record)
            db.execute("INSERT INTO installed_history (environment, request_key, payload) VALUES (?, ?, ?)",
                       (environment, owner["request_key"], body))
            db.execute("INSERT OR REPLACE INTO deployments VALUES (?, ?)", (environment, body))
            self.update(db, token, "complete")

    def hold(self, environment, token):
        with self.connection(write=True) as db:
            self.owner(db, environment, token, "active")
            self.update(db, token, "retained")

    def abandon_preparation(self, environment, token):
        """Close a deployment that failed before the first install action."""
        with self.connection(write=True) as db:
            self.owner(db, environment, token, "active", "deployment")
            self.update(db, token, "complete")

    def record(self, environment, token, result):
        with self.connection(write=True) as db:
            owner = self.owner(db, environment, token, "active", "test")
            db.execute("INSERT INTO results VALUES (?, ?, ?)",
                       (owner["request_key"], result["instance_id"], payload(result)))

    def finish(self, environment, token, retain=False):
        with self.connection(write=True) as db:
            self.owner(db, environment, token, "active", "test")
            self.update(db, token, "retained" if retain else "complete")

    def results(self, request_key):
        with self.connection() as db:
            return {
                row["instance_id"]: json.loads(row["payload"])
                for row in db.execute("SELECT * FROM results WHERE request_key = ?", (request_key,))
            }

    def holder(self, environment):
        with self.connection() as db:
            row = db.execute(
                "SELECT * FROM attempts WHERE environment = ? AND status IN ('active', 'retained')",
                (environment,),
            ).fetchone()
        return dict(row) if row else None

    def recover(self, environment, token, request_key, receipt_sha256):
        """Record that the original operator has confirmed a lost holder stopped."""
        require(matches(DIGEST, receipt_sha256), "invalid_recovery_receipt")
        with self.connection(write=True) as db:
            current = self.owner(db, environment, token, "active")
            require(current["request_key"] == request_key, "recovery_request_mismatch")
            db.execute("INSERT INTO recoveries VALUES (?, ?)", (token, receipt_sha256))
            self.update(db, token, "retained")

    def disposition(self, environment, token, receipt_sha256):
        """Release ownership after an authorized operator verifies resource disposition."""
        require(matches(DIGEST, receipt_sha256), "invalid_disposition_receipt")
        with self.connection(write=True) as db:
            self.owner(db, environment, token, "retained")
            db.execute("INSERT INTO dispositions VALUES (?, ?)", (token, receipt_sha256))
            self.update(db, token, "complete")
