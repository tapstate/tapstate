#!/usr/bin/env python3
"""Read one test pipeline's durable OP configuration intent."""

import argparse
import json
import re
import sys

from full_cdc import private_input, require
from scenario_errors import Blocked


def observe(profile, pipeline):
    require(bool(re.fullmatch(r"e2e_[0-9a-f]{16,32}_pipe", pipeline)), Blocked)
    uri = profile.get("configuration_observer_uri")
    database = profile.get("configuration_database")
    require(isinstance(uri, str) and uri.startswith(("mongodb://", "mongodb+srv://")), Blocked)
    require(isinstance(database, str) and re.fullmatch(r"[a-zA-Z0-9_-]{1,63}", database), Blocked)

    from pymongo import MongoClient, ReadPreference
    from pymongo.read_concern import ReadConcern

    with MongoClient(uri, serverSelectionTimeoutMS=5000, connectTimeoutMS=5000, socketTimeoutMS=5000) as mongo:
        intents = mongo[database]["pipeline_intents"].with_options(
            read_preference=ReadPreference.PRIMARY, read_concern=ReadConcern("majority"),
        )
        row = intents.find_one({"_id": pipeline}, {"_id": 1}, max_time_ms=5000)
    return {"pipeline_id": pipeline, "present": row is not None}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--configuration", required=True)
    parser.add_argument("pipeline")
    args = parser.parse_args()
    try:
        result = observe(private_input(args.configuration), args.pipeline)
    except Exception:
        print("OP product E2E: configuration intent observation unavailable", file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
