import json
import os
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import matrix_fixture
import matrix_report


class FixtureTest(unittest.TestCase):
    def test_transfer_binds_effective_policy_and_confirms_layout(self):
        policy = 'ef' * 32 + '.clock.50'
        old = [{'group_id': i, 'leader_store_id': i} for i in (1, 2, 3)]
        new = [dict(g, leader_store_id=4-g['group_id']) for g in old]
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, clear=True), \
                patch.object(matrix_fixture.time, 'sleep'), patch.object(matrix_fixture.subprocess, 'run') as run:
            root = Path(tmp)
            (root / 'matrix-policy.json').write_text(json.dumps(dict(peer_policy=policy)))

            def reply(*args, **kwargs):
                payload = next(responses)
                return SimpleNamespace(returncode=0, stdout=json.dumps(payload))

            responses = iter([dict(groups=old), {}, {}, dict(groups=new)])
            run.side_effect = reply
            matrix_fixture.place(root, root, '3,2,1', [{}])
            moves = [args[0][0] for args in run.call_args_list if '-d' in args[0][0]]
            self.assertEqual(len(moves), 2)
            for move in moves:
                self.assertIn('Hitch-Messaging-Policy: ' + policy, move)
            self.assertEqual(json.loads((root / 'matched-leaders.json').read_text())['verified'],
                             {'1': 3, '2': 2, '3': 1})
            os.environ['HITCH_MATRIX_CLOCK_UNCERTAINTY_US'] = '10'
            with self.assertRaisesRegex(ValueError, 'clock override'):
                matrix_fixture.place(root, root, '3,2,1', [{}])

    def test_retry_advice_is_not_a_dispatch(self):
        events = {'store_rpc/apply': dict(outcomes={'retry': 2}),
                  'store_rpc/prewrite_primary': dict(outcomes={'transaction_conflict': 1, 'ok': 1})}
        item = dict(workload=dict(sdk_events=events), counters=[], gauges=[])
        old = matrix_report.stage_counts(item)
        self.assertIsNone(old['transaction_retries'])
        self.assertIsNone(old['store_rpc_retries'])
        item['workload']['sdk_retry_events_observed'] = True
        events['transaction_retry/2pc'] = dict(outcomes={'conflict': 1})
        counts = matrix_report.stage_counts(item)
        self.assertEqual((counts['retry_advice'], counts['transaction_retries'], counts['store_rpc_retries']),
                         (2, 1, 0))
        events['store_rpc_retry/get'] = dict(outcomes={'ok': 1, 'not_leader': 2})
        self.assertEqual(matrix_report.stage_counts(item)['store_rpc_retries'], 3)

    def test_attribute_prewrite_rejections(self):
        def counter(metric, n, **labels):
            return dict(labels=dict(job='hitch-store', __name__='hitch_store_' + metric, **labels), delta=n)
        rows = [counter('rpc_requests_total', 3, operation='prewrite', outcome='resource_exhausted'),
                counter('write_backlog_rejected_total', 7)]
        item = dict(workload={}, counters=rows, gauges=[])
        self.assertEqual(matrix_report.stage_counts(item)['prewrite_rejections'], {'unattributed': 3})
        rows.append(counter('prewrite_rejected_total', 2, role='primary', reason='latch'))
        with self.assertRaisesRegex(ValueError, 'inconsistent Prewrite'):
            matrix_report.stage_counts(item)
        rows.append(counter('prewrite_rejected_total', 1, role='secondary', reason='backlog'))
        self.assertEqual(matrix_report.stage_counts(item)['prewrite_rejections'],
                         {'primary/latch': 2, 'secondary/backlog': 1})
