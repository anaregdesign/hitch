import json
from pathlib import Path
import tempfile
import unittest

import analyze


class ExternalTargetsTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.results = Path(directory.name)
        self.stores = [f'store{i}.lab:8443' for i in range(1, 5)]
        (self.results / 'targets.json').write_text(json.dumps({'hitch-store': self.stores}))
        self.window = {
            'path': 'direct', 'profile': 'reservation-2pc', 'repetition': 1,
            'started_unix_ms': 10000, 'ended_unix_ms': 20000,
            'offered': 1, 'attempted': 1, 'skipped_busy': 0, 'skipped_late': 0,
            'operations': {'reservation_2pc': {'offered': 1, 'attempted': 1, 'successful': 1,
                                              'outcomes': {'ok': 1}}},
            'sdk_events': {'apply/2pc': {'outcomes': {'ok': 1}}},
            'mix_percent': [{'operation': 'reservation_2pc'}],
        }

    def samples(self, fourth_up=True, fourth_intents=0):
        result = []
        for store in self.stores:
            for name in ('up', 'scrape_duration_seconds', 'hitch_store_unresolved_intents'):
                values = []
                for stamp in range(8, 24):
                    if name == 'up':
                        value = 0 if store == self.stores[-1] and not fourth_up and stamp == 15 else 1
                    elif name == 'scrape_duration_seconds':
                        value = 0.1
                    else:
                        value = fourth_intents if store == self.stores[-1] else 0
                    values.append([stamp, str(value)])
                result.append({'metric': {'job': 'hitch-store', 'instance': store, '__name__': name},
                               'values': values})
        return {'result': result}

    def test_outage_on_relocation_destination_invalidates_window(self):
        with self.assertRaisesRegex(ValueError, 'Invalid Prometheus windows'):
            analyze.summarize(self.results, [self.window], self.samples(fourth_up=False), 0.01, 0)
        invalid = json.loads((self.results / 'invalid-windows.json').read_text())
        self.assertIn(self.stores[-1], invalid[0]['error'])

    def test_drain_is_not_confirmed_if_relocation_destination_has_intents(self):
        analyze.summarize(self.results, [self.window], self.samples(fourth_intents=1), 0.01, 0)
        windows = json.loads((self.results / 'windows.json').read_text())
        self.assertEqual(len(windows[0]['scrapes']), 4)
        self.assertIsNone(windows[0]['intent_drain']['confirmed_zero_seconds'])

    def test_receipt_readback_does_not_count_as_passive_intent_drain(self):
        data = self.samples()
        for series in data['result']:
            if series['metric']['__name__'] == 'hitch_store_unresolved_intents':
                for sample in series['values']:
                    if sample[0] in (21, 22):
                        sample[1] = '1'
                series['values'].append([24, '0'])
            elif series['metric']['__name__'] == 'up':
                series['values'].append([24, '1'])
            else:
                series['values'].append([24, '0.1'])
        log = self.results / 'workloads.log'
        log.write_text(f'{analyze.WINDOW_MARKER}{json.dumps(self.window)}\n'
                       f'{analyze.READBACK_MARKER}{{"started_unix_ms":23500}}\n')
        windows, readback_ms = analyze.read_workload_log(log)
        analyze.summarize(self.results, windows, data, 0.01, 0, readback_ms=readback_ms)
        drain = json.loads((self.results / 'windows.json').read_text())[0]['intent_drain']
        self.assertEqual(drain['observed_after_workload_seconds'], 3)
        self.assertIsNone(drain['confirmed_zero_seconds'])


class CrudSummaryTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.results = Path(directory.name)
        self.stores = [f'store-{i}:8443' for i in range(1, 4)]

    def _base_samples(self, end_stamp=45):
        result = []
        for store in self.stores:
            for name in ('up', 'scrape_duration_seconds', 'hitch_store_unresolved_intents'):
                values = []
                for stamp in range(8, end_stamp):
                    val = 1 if name == 'up' else (0.05 if name == 'scrape_duration_seconds' else 0)
                    values.append([stamp, str(val)])
                result.append({'metric': {'job': 'hitch-store', 'instance': store, '__name__': name},
                               'values': values})
        # Add histogram counters on store-1 to verify stage extraction.
        stage_series = [
            ({'__name__': 'hitch_store_raft_proposal_duration_seconds_sum', 'group': 'catalog', 'phase': 'commit'}, 0.25),
            ({'__name__': 'hitch_store_raft_proposal_duration_seconds_count', 'group': 'catalog', 'phase': 'commit'}, 100),
            ({'__name__': 'hitch_store_raft_proposal_duration_seconds_bucket', 'group': 'catalog', 'phase': 'commit', 'le': '+Inf'}, 100),
            ({'__name__': 'hitch_store_tarp_commit_duration_seconds_sum', 'group': 'data', 'database': 'journal',
              'phase': 'data_sync', 'path': 'append', 'outcome': 'committed'}, 0.40),
            ({'__name__': 'hitch_store_tarp_commit_duration_seconds_count', 'group': 'data', 'database': 'journal',
              'phase': 'data_sync', 'path': 'append', 'outcome': 'committed'}, 200),
            ({'__name__': 'hitch_store_tarp_commit_duration_seconds_bucket', 'group': 'data', 'database': 'journal',
              'phase': 'data_sync', 'path': 'append', 'outcome': 'committed', 'le': '+Inf'}, 200),
            ({'__name__': 'hitch_store_read_fence_duration_seconds_sum', 'operation': 'get', 'outcome': 'ok'}, 0.02),
            ({'__name__': 'hitch_store_read_fence_duration_seconds_count', 'operation': 'get', 'outcome': 'ok'}, 50),
            ({'__name__': 'hitch_store_read_fence_duration_seconds_bucket', 'operation': 'get', 'outcome': 'ok', 'le': '+Inf'}, 50),
        ]
        for extra_labels, final_val in stage_series:
            values = [[stamp, '0' if stamp < 12 else str(final_val)] for stamp in range(8, end_stamp)]
            metric = {'job': 'hitch-store', 'instance': 'store-1:8443', **extra_labels}
            result.append({'metric': metric, 'values': values})
        return {'result': result}

    def test_crud_summary_separates_condition_failed_from_conflict_and_errors(self):
        w1 = {
            'path': 'direct', 'suite': 'crud', 'crud_category': 'create', 'commit_mode': '1pc',
            'profile': 'create-if-absent-hot-8', 'repetition': 1, 'workers': 8,
            'requested_duration_ms': 5000, 'elapsed_ms': 5002.0,
            'started_unix_ms': 10000, 'ended_unix_ms': 15000,
            'offered': 200, 'attempted': 200, 'skipped_busy': 0, 'skipped_late': 0,
            'operations': {
                'create_if_absent_hot_1pc': {
                    'offered': 200, 'attempted': 200, 'successful': 80,
                    'records': 80, 'logical_value_bytes': 81920,
                    'outcomes': {
                        'ok': 80,
                        'condition_failed': 90,
                        'transaction_conflict': 20,
                        'resource_exhausted': 3,
                        'unavailable': 2,
                        'deadline_exceeded': 4,
                        'unknown_commit': 1,
                    },
                    'successful_latency_ms': {'p50': 2.0, 'p95': 4.0, 'p99': 6.0, 'mean': 2.5},
                    'all_latency_ms': {'p50': 2.2, 'p95': 4.5, 'p99': 7.0, 'mean': 2.8},
                },
            },
            'sdk_events': {'apply/1pc': {'outcomes': {'ok': 80, 'condition_failed': 90}}},
            'mix_percent': [{'operation': 'create_if_absent_hot_1pc', 'percent': 100}],
        }
        w2 = {
            'path': 'direct', 'suite': 'crud', 'crud_category': 'create', 'commit_mode': '2pc',
            'profile': 'create-2pc-8', 'repetition': 1, 'workers': 8,
            'requested_duration_ms': 5000, 'elapsed_ms': 5001.0,
            'started_unix_ms': 20000, 'ended_unix_ms': 25000,
            'offered': 100, 'attempted': 100, 'skipped_busy': 0, 'skipped_late': 0,
            'operations': {
                'create_2pc': {
                    'offered': 100, 'attempted': 100, 'successful': 100,
                    'records': 200, 'logical_value_bytes': 204800,
                    'outcomes': {'ok': 100},
                    'successful_latency_ms': {'p50': 5.0, 'p95': 9.0, 'p99': 12.0, 'mean': 5.5},
                    'all_latency_ms': {'p50': 5.0, 'p95': 9.0, 'p99': 12.0, 'mean': 5.5},
                },
            },
            'sdk_events': {'apply/2pc': {'outcomes': {'ok': 100}}},
            'mix_percent': [{'operation': 'create_2pc', 'percent': 100}],
        }
        log = self.results / 'workloads.log'
        log.write_text(
            f'{analyze.CONFIG_MARKER}{json.dumps({"path": "direct", "duration_ms": 5000, "quiet_ms": 3000, "repetitions": 1})}\n'
            f'{analyze.WINDOW_MARKER}{json.dumps(w1)}\n'
            f'{analyze.WINDOW_MARKER}{json.dumps(w2)}\n'
            f'{analyze.LAYOUT_MARKER}{json.dumps({"changed": False})}\n'
        )
        analyze.summarize(self.results, [w1, w2], self._base_samples(), 0.01, 0)

        summary_file = self.results / 'crud-summary.json'
        md_file = self.results / 'crud-summary.md'
        self.assertTrue(summary_file.exists())
        self.assertTrue(md_file.exists())

        summary = json.loads(summary_file.read_text())
        self.assertEqual(summary['profile_count'], 2)
        hot = summary['profiles'][0]
        self.assertEqual(hot['counts']['ack'], 80)
        self.assertEqual(hot['counts']['condition_failed'], 90)
        self.assertEqual(hot['counts']['normal_completed'], 170)
        self.assertEqual(hot['counts']['conflict'], 20)
        self.assertEqual(hot['counts']['busy'], 5)
        self.assertEqual(hot['counts']['timeout'], 4)
        self.assertEqual(hot['counts']['unknown'], 1)
        self.assertEqual(hot['counts']['other_error'], 0)
        self.assertAlmostEqual(hot['throughput']['ack_ops_s'], 16.0)
        self.assertAlmostEqual(hot['throughput']['completed_ops_s'], 34.0)
        self.assertAlmostEqual(hot['rates_pct']['ack_rate_pct'], 40.0)
        self.assertAlmostEqual(hot['rates_pct']['normal_rpc_rate_pct'], 85.0)
        self.assertAlmostEqual(hot['ack_latency_ms']['mean'], 2.5)
        self.assertAlmostEqual(hot['prometheus_stages']['catalog_tso_commit']['mean_ms'], 2.5)
        self.assertAlmostEqual(hot['prometheus_stages']['store_wal_data_sync']['journal_mean_ms'], 2.0)
        self.assertAlmostEqual(hot['prometheus_stages']['read_fence']['mean_ms'], 0.4)

        # Verify _2pc intent_drain is computed on CRUD 2PC profiles.
        windows = json.loads((self.results / 'windows.json').read_text())
        self.assertIn('intent_drain', windows[1])

        # Verify gateway vs direct comparison builder and replica->store leader helper.
        gw_summary = json.loads(json.dumps(summary))
        gw_summary['path'] = 'gateway'
        comp = analyze.build_crud_comparison(gw_summary, summary)
        self.assertEqual(len(comp['profiles']), 2)
        self.assertAlmostEqual(comp['profiles'][0]['direct_to_gateway_ack_ops_ratio'], 1.0)
        md = analyze.render_crud_comparison_markdown(comp)
        self.assertIn('`create-if-absent-hot-8`', md)

        route = {
            'leaderReplicaId': '8',
            'replicas': [
                {'replicaId': '7', 'store': {'storeId': '1'}},
                {'replicaId': '8', 'store': {'storeId': '2'}},
                {'replicaId': '9', 'store': {'storeId': '3'}},
            ],
        }
        self.assertEqual(analyze._leader_store_from_route(route), 2)


if __name__ == '__main__':
    unittest.main()
