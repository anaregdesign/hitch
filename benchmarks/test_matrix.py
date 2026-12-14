import itertools
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import matrix
import matrix_fixture
import matrix_report as report


class PlanTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.ledger = Path(tmp.name) / 'exposure'

    def test_retire_even_on_partial_exposure(self):
        with self.assertRaises(ValueError):
            matrix.generate('holdout', 1, self.ledger)
        regression = matrix.generate('regression', 2, self.ledger)
        with self.assertRaises(FileExistsError):
            matrix.generate('holdout', 2, self.ledger)
        holdout = matrix.generate('holdout', 7, self.ledger)
        self.assertTrue(set(map(matrix.shape, holdout)).isdisjoint(map(matrix.shape, regression)))
        with self.assertRaises(FileExistsError):
            matrix.generate('holdout', 7, self.ledger)
        copied = dict(holdout[0], name='matrix-renamed', seed=999, cold=False, groups=2)
        with patch.object(matrix, 'sample', return_value=copied):
            with self.assertRaisesRegex(ValueError, 'already exposed'):
                matrix.generate('holdout', 99, self.ledger, 1)
        with self.assertRaises(FileExistsError):
            matrix.generate('holdout', 99, self.ledger, 1)
        self.assertEqual(matrix.generate('regression', 2, self.ledger), regression)

    def test_pairwise(self):
        rows = matrix.generate('pairwise', 122, self.ledger)
        covered = set()
        for r in rows:
            point = (r['workers'], (r['keys'], r['shards']), r['mutation'], r['distribution'],
                     r['value_bytes'], r['read_percent'], r['offer_rate'])
            self.assertFalse(r['keys'] == 1 and r['mutation'] == 'mixed')
            covered.update(matrix.pairs(point))
        needed = set()
        for point in itertools.product(*matrix.AXES):
            if not (point[1][0] == 1 and point[2] == 'mixed'):
                needed.update(itertools.combinations(enumerate(point), 2))
        self.assertEqual(needed, covered)
        self.assertLess(len(rows), 128)

    def test_bootstrap_bounds_and_ledger(self):
        plan = matrix.fanout()
        raw = matrix_fixture.bootstrap(plan)
        self.assertEqual(len(raw['services']), 3)
        for service in raw['services'].values():
            self.assertEqual(service['environment']['HITCH_STORE_SPLITS'],
                             'default:20,default:40,default:60,default:80,default:a0,default:c0,default:e0')
        with self.assertRaises(ValueError):
            matrix_fixture.bootstrap(plan + matrix.controls())
        self.assertEqual(matrix.shape(matrix.controls()[0]),
                         matrix.shape(dict(matrix.controls()[0], groups=2)))
        self.assertNotEqual(*map(matrix.shape, matrix.sessions()))


class EvidenceTest(unittest.TestCase):
    def test_missing_leader_and_election(self):
        stores = {f'store-{i}': 1 for i in range(1, 4)}
        observation = dict(local_leaders_by_store=stores, elections_by_store=stores,
                           leader_losses_by_store=stores, catalog_leader_store=3,
                           lower_shard_id=2, lower_shard_leader_store=1,
                           upper_shard_id=3, upper_shard_leader_store=2)
        evidence = dict(before=observation, after=observation, leaders_unchanged_during_run=True)
        self.assertEqual(report.placement(evidence, 2), [3, 1, 2])
        for changes in [dict(elections_by_store={}), dict(catalog_leader_store=None),
                        dict(leader_losses_by_store={**stores, 'store-1': 2})]:
            with self.assertRaises(ValueError):
                report.placement(dict(evidence, after=dict(observation, **changes)), 2)
        with self.assertRaises(ValueError):
            report.placement(evidence, 4)

    def test_reject_incomplete_or_duplicate_pairs(self):
        with self.assertRaises(ValueError):
            report.compare([], [], 1, 0)
        with self.assertRaisesRegex(ValueError, 'planned trial'):
            report.compare(matrix.controls(), [(Path('a'), Path('b'))], 1, 2)
        with patch.object(report, 'read_arm', return_value=({}, [])):
            with self.assertRaisesRegex(ValueError, 'capture reused'):
                report.compare(matrix.controls(), [(Path('a'), Path('a'))], 1, 1)
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / 'driver-exit-status.txt').write_text('1')
            with self.assertRaisesRegex(ValueError, 'driver'):
                report.read_arm(root, [], 1)

    def test_tail_check(self):
        sample = dict(offered=100, attempted=100, successes=100, unexpected=0, planned_rate=100,
                      success_ms=dict(p99=1))
        same = dict(sample, success_ms=dict(p99=1.05))
        high = dict(sample, success_ms=dict(p99=1.050001))
        self.assertEqual(report.assess(sample, same), 'clear')
        self.assertEqual(report.assess(sample, high), 'investigate')
        skipped = dict(sample, offered=104)
        self.assertEqual(report.assess(skipped, skipped), 'skipped')
        for invalid in [skipped, dict(sample, unexpected=1), dict(sample, successes=0),
                        dict(sample, planned_rate=0)]:
            self.assertEqual(report.assess(invalid, sample), 'unmatched')

    def test_mixed_regression_survives_total(self):
        def mixed(p99):
            return dict(offered=100, attempted=100, successes=100, unexpected=0, planned_rate=100,
                        success_ms=dict(p99=8),
                        operations={'matrix_get': dict(offered=90, attempted=90, successful=90,
                                                       successful_latency_ms=dict(p99=8)),
                                    'matrix_put_2pc': dict(offered=10, attempted=10, successful=10,
                                                           successful_latency_ms=dict(p99=p99))})
        self.assertEqual(report.assess(mixed(9), mixed(18)), 'clear')
        self.assertEqual(report.operation_tails(mixed(9), mixed(18)),
                         {'matrix_get': 'clear', 'matrix_put_2pc': 'investigate'})

    def test_reject_only_is_never_an_ack(self):
        row = matrix.case('guard', mutation='reject')
        op = 'matrix_reject_2pc'
        w = dict(suite='matrix', profile=row['name'], matrix=row, path='direct', workers=8,
                 mix_percent=[dict(operation=op, percent=100)], repetition=1,
                 started_unix_ms=501, requested_duration_ms=1000, elapsed_ms=1001, attempted=1, offered=1,
                 skipped_late=0, skipped_busy=0, limited_workers=0, all_latency_ms={'p99': 1},
                 operations={op: dict(attempted=1, successful=0, offered=1, outcomes={'condition_failed': 1})},
                 sdk_events={'apply/2pc': dict(outcomes={'condition_failed': 1})})
        data = dict(workload=w, counters=[], gauges=[], commit_path_counts={'2pc': {'condition_failed': 1}})
        result = report.summarize(data, row, 1)
        self.assertEqual((result['unexpected'], result['write_acks']), (0, 0))
        for change in [dict(skipped_busy=-1, skipped_late=1), dict(mix_percent=[]),
                       dict(matrix=dict(row, seed=99))]:
            with self.assertRaises(ValueError):
                report.summarize(dict(data, workload=dict(w, **change)), row, 1)
