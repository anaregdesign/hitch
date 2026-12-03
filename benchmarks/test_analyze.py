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
