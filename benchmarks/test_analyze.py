import json
from pathlib import Path
import tempfile
import unittest
import unittest.mock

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

    def test_prior_window_restart_lazy_counter_init_does_not_false_trigger_reset(self):
        w1 = dict(self.window, profile='fault-window', started_unix_ms=10000, ended_unix_ms=15000)
        w2 = dict(self.window, profile='post-recovery-window', started_unix_ms=20000, ended_unix_ms=25000)
        data = self.samples(fourth_up=False)
        for series in data['result']:
            for stamp in range(24, 28):
                val = '1' if series['metric']['__name__'] == 'up' else ('0.1' if series['metric']['__name__'] == 'scrape_duration_seconds' else '0')
                series['values'].append([stamp, val])
        # Counter had value 5 before outage at stamp 15, was absent at w2 baseline (stamp 19),
        # and lazily initialized at stamp 21 with value 1 -> 2.
        data['result'].append({
            'metric': {'job': 'hitch-store', 'instance': self.stores[-1],
                       '__name__': 'hitch_store_raft_ready_persist_duration_seconds_count', 'group': 'catalog'},
            'values': [[10, '5'], [14, '5'], [21, '1'], [25, '2'], [26, '2']],
        })
        data['result'].append({
            'metric': {'job': 'hitch-store', 'instance': self.stores[-1],
                       '__name__': 'hitch_store_raft_ready_persist_duration_seconds_bucket', 'group': 'catalog', 'le': '+Inf'},
            'values': [[10, '5'], [14, '5'], [21, '1'], [25, '2'], [26, '2']],
        })
        analyze.summarize(self.results, [w1, w2], data, 0.01, 0, allow_partial=True)
        windows = json.loads((self.results / 'windows.json').read_text())
        self.assertEqual(len(windows), 1)
        self.assertEqual(windows[0]['workload']['profile'], 'post-recovery-window')
        deltas = [row['delta'] for row in windows[0]['counters']
                  if row['labels']['__name__'] == 'hitch_store_raft_ready_persist_duration_seconds_count']
        self.assertEqual(deltas, [2.0])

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

    def test_inspect_leader_layout_joint_balance(self):
        lower_route = {
            'target': {'shardId': '2'},
            'leaderReplicaId': '2',
            'replicas': [
                {'replicaId': '1', 'store': {'storeId': '1'}},
                {'replicaId': '2', 'store': {'storeId': '2'}},
                {'replicaId': '3', 'store': {'storeId': '3'}},
            ],
        }
        upper_route = {
            'target': {'shardId': '3'},
            'leaderReplicaId': '3',
            'replicas': [
                {'replicaId': '1', 'store': {'storeId': '1'}},
                {'replicaId': '2', 'store': {'storeId': '2'}},
                {'replicaId': '3', 'store': {'storeId': '3'}},
            ],
        }

        def make_runner(leaders_per_store, upper_leader_replica):
            upper = dict(upper_route, leaderReplicaId=str(upper_leader_replica))

            def fake_run(cmd, **_kwargs):
                url = cmd[-1]
                res = unittest.mock.Mock()
                if url.endswith('/metrics'):
                    port = int(url.split(':')[-1].split('/')[0])
                    idx = port - 18440
                    res.returncode = 0
                    res.stdout = (
                        f'hitch_store_raft_local_leaders {leaders_per_store[idx]}\n'
                        'hitch_store_raft_elections_observed_total 1\n'
                        'hitch_store_raft_leader_losses_total 0\n'
                    )
                    return res
                if url.endswith('/LookupShard'):
                    if 'localhost:18441' not in url:
                        res.returncode = 1
                        res.stdout = ''
                        return res
                    res.returncode = 0
                    payload = lower_route if any('ZGVmYXVsdAAk' in arg for arg in cmd) else upper
                    res.stdout = json.dumps({'route': payload})
                    return res
                res.returncode = 1
                res.stdout = ''
                return res

            return fake_run

        with unittest.mock.patch.object(analyze.subprocess, 'run', side_effect=make_runner({1: 1, 2: 1, 3: 1}, 3)):
            balanced = analyze.inspect_leader_layout(self.results)
        self.assertTrue(balanced['data_shards_balanced'])
        self.assertTrue(balanced['all_three_groups_distinct'])
        self.assertTrue(balanced['joint_leaders_balanced'])
        self.assertEqual(balanced['local_leaders_by_store'], {'store-1': 1, 'store-2': 1, 'store-3': 1})

        # Data shards balanced on stores 1 & 2 (2/1/0 total) is NOT jointly balanced!
        lower_on_1 = dict(lower_route, leaderReplicaId='1')
        with unittest.mock.patch.object(
            analyze.subprocess, 'run',
            side_effect=lambda cmd, **kw: (
                unittest.mock.Mock(returncode=0, stdout=json.dumps({'route': lower_on_1 if any('ZGVmYXVsdAAk' in arg for arg in cmd) else dict(upper_route, leaderReplicaId='2')}))
                if cmd[-1].endswith('/LookupShard') and 'localhost:18441' in cmd[-1]
                else make_runner({1: 2, 2: 1, 3: 0}, 2)(cmd, **kw)
            ),
        ):
            skewed = analyze.inspect_leader_layout(self.results)
        self.assertTrue(skewed['data_shards_balanced'])
        self.assertFalse(skewed['joint_leaders_balanced'])

    def test_mixed_and_openloop_crud_summary_and_uncertain_commit_accounting(self):
        mixed_measured = {
            'workload': {
                'path': 'gateway',
                'suite': 'crud-mixed',
                'crud_category': 'mixed',
                'commit_mode': '2pc',
                'profile': 'mixed-80r-20w-2pc-8',
                'repetition': 1,
                'workers': 8,
                'scan_limit': 16,
                'put_value_bytes': 1024,
                'requested_duration_ms': 5000,
                'elapsed_ms': 5004.0,
                'offered': 1000,
                'attempted': 1000,
                'skipped_busy': 0,
                'skipped_late': 0,
                'successful_latency_ms': {'p50': 1.5, 'p95': 9.0, 'p99': 14.0, 'mean': 3.2},
                'all_latency_ms': {'p50': 1.5, 'p95': 9.0, 'p99': 14.0, 'mean': 3.2},
                'operations': {
                    'read_hit': {
                        'offered': 650, 'attempted': 650, 'successful': 650, 'successful_per_sec': 130.0,
                        'records': 650, 'logical_value_bytes': 665600, 'outcomes': {'ok': 650},
                        'successful_latency_ms': {'p50': 0.9, 'p95': 1.8, 'p99': 2.5, 'mean': 1.0},
                    },
                    'read_scan': {
                        'offered': 150, 'attempted': 150, 'successful': 150, 'successful_per_sec': 30.0,
                        'records': 2400, 'logical_value_bytes': 2457600, 'outcomes': {'ok': 150},
                        'successful_latency_ms': {'p50': 1.6, 'p95': 3.0, 'p99': 4.1, 'mean': 1.8},
                    },
                    'update_2pc': {
                        'offered': 200, 'attempted': 200, 'successful': 200, 'successful_per_sec': 40.0,
                        'records': 400, 'logical_value_bytes': 409600, 'outcomes': {'ok': 200},
                        'successful_latency_ms': {'p50': 9.2, 'p95': 13.5, 'p99': 16.0, 'mean': 10.1},
                    },
                },
            },
            'counters': [],
            'gauges': [],
        }
        openloop_measured = {
            'workload': {
                'path': 'gateway',
                'suite': 'crud-openloop',
                'crud_category': 'openloop',
                'commit_mode': '1pc',
                'profile': 'openloop-1pc-overload-2x',
                'repetition': 1,
                'workers': 64,
                'offer_rate': 2400,
                'put_value_bytes': 1024,
                'requested_duration_ms': 5000,
                'elapsed_ms': 5120.0,
                'offered': 12000,
                'attempted': 5200,
                'skipped_busy': 6780,
                'skipped_late': 20,
                'successful_latency_ms': {'p50': 42.0, 'p95': 85.0, 'p99': 110.0, 'mean': 48.0},
                'all_latency_ms': {'p50': 43.0, 'p95': 90.0, 'p99': 140.0, 'mean': 50.0},
                'operations': {
                    'update_1pc': {
                        'offered': 12000, 'attempted': 5200, 'successful': 5190, 'successful_per_sec': 1038.0,
                        'records': 5190, 'logical_value_bytes': 5314560,
                        'outcomes': {'ok': 5190, 'deadline_exceeded': 6, 'unknown_commit': 4},
                        'successful_latency_ms': {'p50': 42.0, 'p95': 85.0, 'p99': 110.0, 'mean': 48.0},
                    },
                },
            },
            'counters': [],
            'gauges': [],
        }
        # Uncertain commit outcomes allow gateway ok count up to successful + uncertain, but no higher.
        analyze.check_commit_paths(
            openloop_measured['workload'],
            [{'labels': {'__name__': 'hitch_gateway_apply_total', 'mode': '1pc', 'outcome': 'ok'}, 'delta': 5195}],
        )
        with self.assertRaises(ValueError):
            analyze.check_commit_paths(
                openloop_measured['workload'],
                [{'labels': {'__name__': 'hitch_gateway_apply_total', 'mode': '1pc', 'outcome': 'ok'}, 'delta': 5201}],
            )

        (self.results / 'workloads.log').write_text(
            'HITCH_WORKLOAD_CONFIG {"suite":"crud-openloop","path":"gateway","duration_ms":5000,"quiet_ms":3000,"repetitions":1,"offer_rate":0}\n'
        )
        (self.results / 'leader-layout.json').write_text(json.dumps({
            'rebalanced_before_prometheus': True,
            'joint_leaders_balanced': True,
            'simulated_latency': {'network_rtt': '2ms', 'wal_sync_delay': '1ms'},
            'before': {'catalog_leader_store': 1, 'lower_shard_leader_store': 2, 'upper_shard_leader_store': 3},
            'after': {'catalog_leader_store': 1, 'lower_shard_leader_store': 2, 'upper_shard_leader_store': 3},
        }))
        summary = analyze.build_crud_summary(self.results, measured_windows=[mixed_measured, openloop_measured])
        self.assertEqual(summary['suite'], 'crud-openloop')
        self.assertEqual(summary['profile_count'], 2)
        mixed_profile = summary['profiles'][0]
        self.assertEqual(mixed_profile['ack_latency_ms']['p99'], 14.0)
        self.assertIn('operation_breakdown', mixed_profile)
        self.assertEqual(set(mixed_profile['operation_breakdown'].keys()), {'read_hit', 'read_scan', 'update_2pc'})
        openloop_profile = summary['profiles'][1]
        self.assertEqual(openloop_profile['offer_rate'], 2400)
        self.assertEqual(openloop_profile['counts']['skipped_busy'], 6780)
        md = analyze.render_crud_markdown(summary)
        self.assertIn('Offer ops/s', md)
        self.assertIn('SkipBusy', md)
        self.assertIn('network_rtt=2ms', md)

    def test_six_store_layout_register_stores_and_scaleout_summary(self):
        balance_payload = {
            'voter_stores': [1, 2, 3, 4, 5, 6],
            'data_shards_balanced': True,
            'joint_leaders_balanced': True,
            'groups': [
                {'group_id': 1, 'is_catalog': True, 'leader_store_id': 1},
                {'group_id': 2, 'is_catalog': False, 'leader_store_id': 2},
                {'group_id': 3, 'is_catalog': False, 'leader_store_id': 3},
                {'group_id': 4, 'is_catalog': False, 'leader_store_id': 4},
                {'group_id': 5, 'is_catalog': False, 'leader_store_id': 5},
                {'group_id': 6, 'is_catalog': False, 'leader_store_id': 6},
            ],
            'stores': [{'store_id': idx, 'total_leaders': 1} for idx in range(1, 7)],
        }
        route_lower = {
            'target': {'shardId': '6', 'clusterIncarnation': 'MDEyMzQ1Njc4OWFiY2RlZg=='},
            'leaderReplicaId': '0',
            'replicas': [{'replicaId': '18', 'store': {'storeId': '6'}}],
        }
        route_upper = {
            'target': {'shardId': '3', 'clusterIncarnation': 'MDEyMzQ1Njc4OWFiY2RlZg=='},
            'leaderReplicaId': '3',
            'replicas': [{'replicaId': '3', 'store': {'storeId': '3'}}],
        }

        def fake_six_store_run(cmd, **_kwargs):
            url = cmd[-1]
            res = unittest.mock.Mock(returncode=0, stdout='')
            if url.endswith('/metrics'):
                res.stdout = (
                    'hitch_store_raft_local_leaders 1\n'
                    'hitch_store_raft_elections_observed_total 2\n'
                    'hitch_store_raft_leader_losses_total 0\n'
                )
                return res
            if url.endswith('/LookupShard'):
                if 'localhost:18441' not in url:
                    res.returncode = 1
                    return res
                payload = route_upper if any('ZGVmYXVsdACk' in arg for arg in cmd) else route_lower
                res.stdout = json.dumps({'route': payload})
                return res
            if url.endswith('/operator/topology/balance-leaders'):
                res.stdout = json.dumps(balance_payload)
                return res
            if url.endswith('/SubmitTopologyChange'):
                res.stdout = json.dumps({'operation': {'state': 'TOPOLOGY_CHANGE_STATE_SUCCEEDED'}})
                return res
            res.returncode = 1
            return res

        with unittest.mock.patch.object(analyze.subprocess, 'run', side_effect=fake_six_store_run):
            six_layout = analyze.inspect_leader_layout(
                self.results, ports=(18441, 18442, 18443, 18444, 18445, 18446),
            )
            reg = analyze.register_stores(self.results, (4, 5, 6))
        self.assertTrue(six_layout['joint_leaders_balanced'])
        self.assertEqual(six_layout['lower_shard_leader_store'], 6)
        self.assertEqual(six_layout['upper_shard_leader_store'], 3)
        self.assertEqual(six_layout['data_shard_count'], 5)
        self.assertEqual(len(six_layout['local_leaders_by_store']), 6)
        self.assertEqual([item['store_id'] for item in reg['registered']], [4, 5, 6])

        scaleout_window = {
            'workload': {
                'path': 'direct',
                'suite': 'scaleout',
                'commit_mode': '1pc',
                'profile': 'scaleout-write-1pc',
                'repetition': 1,
                'workers': 24,
                'put_value_bytes': 1024,
                'requested_duration_ms': 10000,
                'elapsed_ms': 10002.0,
                'offered': 4000,
                'attempted': 4000,
                'skipped_busy': 0,
                'skipped_late': 0,
                'successful_latency_ms': {'p50': 2.0, 'p95': 4.0, 'p99': 6.0, 'mean': 2.3},
                'all_latency_ms': {'p50': 2.0, 'p95': 4.0, 'p99': 6.0, 'mean': 2.3},
                'operations': {
                    'scaleout_write_1pc': {
                        'offered': 4000, 'attempted': 4000, 'successful': 4000, 'successful_per_sec': 400.0,
                        'records': 4000, 'logical_value_bytes': 4096000, 'outcomes': {'ok': 4000},
                        'successful_latency_ms': {'p50': 2.0, 'p95': 4.0, 'p99': 6.0, 'mean': 2.3},
                    },
                },
                'slices': [
                    {'slice_index': 0, 'offset_start_ms': 0, 'offset_end_ms': 5000, 'attempted': 2000, 'successful': 2000},
                ],
            },
            'counters': [
                {
                    'labels': {
                        '__name__': 'hitch_store_tarp_commit_duration_seconds_count',
                        'instance': 'store-4:8443', 'phase': 'data_sync', 'outcome': 'committed',
                    },
                    'delta': 120,
                },
                {
                    'labels': {
                        '__name__': 'hitch_store_tarp_commit_duration_seconds_sum',
                        'instance': 'store-4:8443', 'phase': 'data_sync', 'outcome': 'committed',
                    },
                    'delta': 0.18,
                },
            ],
            'gauges': [],
        }
        (self.results / 'workloads.log').write_text(
            'HITCH_WORKLOAD_CONFIG {"suite":"scaleout","path":"direct","duration_ms":10000,"quiet_ms":3000,"repetitions":1,"offer_rate":0}\n'
            'HITCH_SCALEOUT_VERIFICATION {"intact_ordered_scan":true,"acked_1pc_total":4000,"acked_1pc_verified":4000,"lost_acked_1pc":0,"partial_2pc_commits":0}\n'
        )
        scaleout_summary = analyze.build_crud_summary(self.results, measured_windows=[scaleout_window])
        self.assertTrue(scaleout_summary['scaleout_verification']['intact_ordered_scan'])
        self.assertEqual(scaleout_summary['windows'][0]['slices'][0]['successful'], 2000)
        by_store = scaleout_summary['profiles'][0]['prometheus_stages']['store_wal_data_sync']['by_store']
        self.assertEqual(by_store['store-4:8443']['syncs_per_sec'], 12.0)


if __name__ == '__main__':
    unittest.main()
