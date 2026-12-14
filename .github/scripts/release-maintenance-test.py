"""Exercise maintenance selection with repository and release API fixtures."""

import os
from pathlib import Path
import runpy
import subprocess
import unittest
from unittest.mock import patch

RESOLVE = runpy.run_path(str(Path(__file__).with_name("release-maintenance.py")))["resolve"]
TAPSTATE = "tapstate/tapstate"
WEB = "tapstate/tapstate-web"
SKILLS = "tapstate/tapstate-skills"
BASE = "v0.9.1"
BRANCH = "maintenance%2F0.9"
COMMITS = {TAPSTATE: ("a" * 40, "b" * 40), WEB: ("c" * 40, "d" * 40),
           SKILLS: ("e" * 40, "f" * 40)}


def release(tag):
    return {"tag_name": tag, "published_at": "2026-12-01", "draft": False, "prerelease": False}


class MaintenanceSelectionTest(unittest.TestCase):
    def setUp(self):
        self.responses = {
            (TAPSTATE, "releases?per_page=100"): [[release("v0.10.0")], [release(BASE), release("v0.9.0")]],
        }
        for repo, (base, head) in COMMITS.items():
            self.responses.update({
                (repo, f"releases/tags/{BASE}"): release(BASE),
                (repo, f"commits/refs%2Ftags%2F{BASE}"): {"sha": base},
                (repo, f"branches/{BRANCH}"): {"protected": True, "commit": {"sha": head}},
                (repo, f"compare/{base}...{head}"): {"status": "ahead"},
                (repo, f"contents/.github/CODEOWNERS?ref={head}"): {"size": 19},
                (repo, f"rules/branches/{BRANCH}"): [
                    {"type": kind} for kind in ("creation", "deletion", "non_fast_forward", "required_status_checks")
                ] + [{"type": "pull_request", "parameters": {
                    "required_approving_review_count": 1,
                    "require_code_owner_review": True,
                }}],
            })
        self.checks = []

        def api(repo, route, token, **_):
            self.assertEqual(token, "main-token" if repo == TAPSTATE else "satellite-token")
            return self.responses[(repo, route)]

        def check(args, env, **_):
            self.checks.append((env["GITHUB_REPOSITORY"], args))
            self.assertIn("--exact-sha", args)

        patches = (
            patch.dict(RESOLVE.__globals__, {"api": api}),
            patch.dict(os.environ, {"GITHUB_REPOSITORY": TAPSTATE, "GH_TOKEN": "main-token",
                                    "RELEASE_SATELLITE_TOKEN": "satellite-token"}),
            patch.object(subprocess, "run", side_effect=check),
        )
        for item in patches:
            item.start()
            self.addCleanup(item.stop)

    def test_coordinated_patch_uses_web_branch_and_skills_base_tag(self):
        self.responses[(SKILLS, f"branches/{BRANCH}")] = None
        version, sources = RESOLVE(BASE)
        self.assertEqual(version, "0.9.2")
        self.assertEqual(sources, {
            "source": (TAPSTATE, "maintenance/0.9", COMMITS[TAPSTATE][1]),
            "web": (WEB, "maintenance/0.9", COMMITS[WEB][1]),
            "skills": (SKILLS, BASE, COMMITS[SKILLS][0]),
        })
        self.assertEqual({repo for repo, _ in self.checks}, {TAPSTATE, WEB})

    def test_skills_branch_can_ship_with_web_pinned_to_its_tag(self):
        self.responses[(WEB, f"branches/{BRANCH}")] = None
        _, sources = RESOLVE(BASE)
        self.assertEqual(sources["web"][1:], (BASE, COMMITS[WEB][0]))
        self.assertEqual(sources["skills"][1:], ("maintenance/0.9", COMMITS[SKILLS][1]))

    def test_missing_tapstate_branch_is_refused(self):
        self.responses[(TAPSTATE, f"branches/{BRANCH}")] = None
        with self.assertRaisesRegex(ValueError, "missing maintenance branch maintenance/0.9"):
            RESOLVE(BASE)

    def test_unprotected_web_branch_is_refused_instead_of_falling_back(self):
        self.responses[(WEB, f"branches/{BRANCH}")]["protected"] = False
        with self.assertRaisesRegex(ValueError, "tapstate-web: maintenance/0.9 is unprotected"):
            RESOLVE(BASE)

    def test_required_owner_review_needs_a_codeowners_file_on_the_candidate(self):
        head = COMMITS[WEB][1]
        for directory in (".github/", "", "docs/"):
            self.responses[(WEB, f"contents/{directory}CODEOWNERS?ref={head}")] = None
        with self.assertRaisesRegex(ValueError, "tapstate-web: maintenance/0.9 has no CODEOWNERS"):
            RESOLVE(BASE)

    def test_missing_companion_published_baseline_is_refused(self):
        self.responses[(SKILLS, f"releases/tags/{BASE}")]["draft"] = True
        with self.assertRaisesRegex(ValueError, "tapstate-skills: v0.9.1 is not a published release"):
            RESOLVE(BASE)

    def test_stale_baseline_is_refused(self):
        with self.assertRaisesRegex(ValueError, "v0.9.0 is stale; use v0.9.1"):
            RESOLVE("v0.9.0")

    def test_current_minor_patch_uses_the_same_maintenance_checks(self):
        self.responses[(TAPSTATE, "releases?per_page=100")] = [[release(BASE), release("v0.9.0")]]
        version, sources = RESOLVE(BASE)
        self.assertEqual(version, "0.9.2")
        self.assertEqual(sources["source"][1:], ("maintenance/0.9", COMMITS[TAPSTATE][1]))
        self.assertEqual({repo for repo, _ in self.checks}, {TAPSTATE, WEB, SKILLS})

    def test_previous_major_and_unsupported_baseline_are_refused(self):
        self.responses[(TAPSTATE, "releases?per_page=100")].append([release("v1.0.0")])
        with self.assertRaisesRegex(ValueError, "current major"):
            RESOLVE(BASE)
        with self.assertRaisesRegex(ValueError, "at or above v0.9.0"):
            RESOLVE("v0.8.0")

    def test_branch_from_a_different_baseline_is_refused(self):
        base, head = COMMITS[WEB]
        self.responses[(WEB, f"compare/{base}...{head}")]["status"] = "diverged"
        with self.assertRaisesRegex(ValueError, "does not descend from v0.9.1"):
            RESOLVE(BASE)


if __name__ == "__main__":
    unittest.main()
