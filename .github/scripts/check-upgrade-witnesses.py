#!/usr/bin/env python3
"""Require evidence that every upgrade witness executed and passed."""
import os
from pathlib import Path
import sys
from xml.etree import ElementTree

REQUIRED_METHODS = {
    "UpgradeFromPublishedImageIT": {
        "aStoreTheReleasedBuildWroteBecomesWhatAFreshInstallOfThisBuildWouldHave",
        "aRealLegacyStoreIsRefusedWithoutBeingChanged",
    },
    "OldBinaryRefusesNewStoreIT": {
        "aBinaryFromTheReleaseLineWillNotOpenAStoreThisBuildHasMigrated",
    },
}


def main(report_dir, classes):
    missing_classes = REQUIRED_METHODS.keys() - classes
    if missing_classes:
        raise ValueError(f"required upgrade classes were not selected: {sorted(missing_classes)}")
    for name in sorted(classes):
        qualified = f"io.tapstate.e2e.{name}"
        report = ElementTree.parse(report_dir / f"TEST-{qualified}.xml").getroot()
        cases = report.findall("testcase")
        names = [case.get("name") for case in cases]
        if not cases or len(names) != len(set(names)) or len(cases) != int(report.get("tests", "0")):
            raise ValueError(f"{name}: expected a distinct execution for each reported method")
        missing = REQUIRED_METHODS.get(name, set()) - set(names)
        if missing:
            raise ValueError(f"{name}: required methods did not execute: {sorted(missing)}")
        if any(int(report.get(outcome, "-1")) != 0 for outcome in ("skipped", "errors", "failures")):
            raise ValueError(f"{name}: execution had skips, errors or failures")
        for case in cases:
            if case.get("classname") != qualified or any(case.find(outcome) is not None
                                                         for outcome in ("skipped", "error", "failure")):
                raise ValueError(f"{name}: invalid execution evidence for {case.get('name')}")
            print(f"{qualified}#{case.get('name')}: passed ({case.get('time')} s)")
        print(f"{name}: {len(cases)} passed, 0 skipped")


if __name__ == "__main__":
    try:
        main(Path(sys.argv[1]), set(os.environ.get("WITNESSES", "").split(",")) - {""})
    except (OSError, ValueError, ElementTree.ParseError) as error:
        sys.exit(str(error))
