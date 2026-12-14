"""Check exact denial and read-only start-intent observer evidence."""

from copy import deepcopy
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scenario_errors import Blocked, Failed
from target_protection import observe_intent, observer_settings, refused


PIPELINE = 'e2e_0123456789abcdef_pipe'
TARGET = 'e2e_0123456789abcdef_dst'
TABLE = 'e2e_0123456789abcdef_orders'
DIGEST = 'a' * 64


def evidence():
    return [
        {'route': 'publish', 'status': 200, 'pipelineId': PIPELINE,
         'published': True, 'artifactHash': DIGEST},
        {'route': 'start', 'status': 409, 'code': 'TS0280007', 'findings': [
            {'key': 'target-not-empty/' + TARGET + '/' + TABLE,
             'behavior': 'BLOCK', 'actions': 0, 'rows': 2},
        ]},
    ]


class TargetProtectionEvidenceTest(unittest.TestCase):
    def test_denial_names_exact_nonempty_destination(self):
        self.assertEqual(DIGEST, refused(evidence(), PIPELINE, TARGET, TABLE))
        for field, value in [('key', 'target-not-empty/another/' + TABLE), ('behavior', 'ASK'),
                             ('actions', 1), ('rows', 1)]:
            with self.subTest(field=field):
                changed = deepcopy(evidence())
                changed[1]['findings'][0][field] = value
                with self.assertRaises(Failed):
                    refused(changed, PIPELINE, TARGET, TABLE)

    def test_http_status_and_diagnostic_identity_must_both_match(self):
        for field, value in [('status', 200), ('code', 'TS0280008')]:
            changed = evidence()
            changed[1][field] = value
            with self.assertRaises(Failed):
                refused(changed, PIPELINE, TARGET, TABLE)
        with self.assertRaises(Blocked):
            refused(evidence() + evidence()[1:], PIPELINE, TARGET, TABLE)

    @patch('target_protection.subprocess.run')
    def test_empty_control_calibrates_the_intent_observer(self, run):
        for present in (True, False):
            run.return_value = subprocess.CompletedProcess(
                [], 0, json.dumps({'pipeline_id': PIPELINE, 'present': present}).encode(), b'',
            )
            if present:
                observe_intent(['/trusted/read-intent'], PIPELINE, expected=True)
            else:
                with self.assertRaises(Failed):
                    observe_intent(['/trusted/read-intent'], PIPELINE, expected=True)

    @patch('target_protection.subprocess.run')
    def test_observer_must_identify_the_pipeline_and_report_a_real_boolean(self, run):
        for value, error in [({'pipeline_id': PIPELINE, 'present': False}, None),
                             ({'pipeline_id': 'another', 'present': False}, Blocked),
                             ({'pipeline_id': PIPELINE, 'present': 'false'}, Blocked),
                             ({'pipeline_id': PIPELINE, 'present': True}, Failed),
                             ({'pipeline_id': PIPELINE, 'present': False, 'extra': 'data'}, Blocked)]:
            with self.subTest(value=value):
                run.return_value = subprocess.CompletedProcess([], 0, json.dumps(value).encode(), b'')
                if error:
                    with self.assertRaises(error):
                        observe_intent(['/trusted/read-intent'], PIPELINE)
                else:
                    observe_intent(['/trusted/read-intent'], PIPELINE)
        self.assertEqual(['/trusted/read-intent', PIPELINE], run.call_args.args[0])
        self.assertNotIn('shell', run.call_args.kwargs)

    def test_observer_cannot_be_a_relative_or_mutable_executable(self):
        with self.assertRaises(Blocked):
            observer_settings({'start_intent_observer': ['relative-command']})
        with tempfile.TemporaryDirectory() as folder:
            executable = Path(folder) / 'observe'
            executable.write_text('#!/bin/sh\nexit 0\n')
            executable.chmod(0o755)
            self.assertEqual([str(executable)], observer_settings({'start_intent_observer': [str(executable)]}))
            executable.chmod(0o777)
            with self.assertRaises(Blocked):
                observer_settings({'start_intent_observer': [str(executable)]})
            link = Path(folder) / 'linked'
            link.symlink_to(executable)
            with self.assertRaises(Blocked):
                observer_settings({'start_intent_observer': [str(link)]})


if __name__ == '__main__':
    unittest.main()
