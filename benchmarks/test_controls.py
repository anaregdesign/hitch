"""Ensure the ablations track the source without touching the checkout."""

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

import controls


class ControlTests(unittest.TestCase):
    def test_builds_one_mechanism_at_a_time(self):
        source = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as tmp:
            for mode, edits in controls.EDITS.items():
                out = Path(tmp) / mode
                controls.generate(source, out, mode, Path('/candidate'), Path('/control'))
                replace = json.loads((out / 'overlay.json').read_text())['Replace']
                self.assertEqual(replace, {f'/candidate/{p}': f'/control/{p}' for p in edits})
                meta = json.loads((out / 'control.json').read_text())
                self.assertEqual(meta['disabled'], mode)
                for p in edits:
                    old, new = (source / p).read_bytes(), (out / p).read_bytes()
                    self.assertNotEqual(old, new)
                    self.assertEqual(meta['sha256'][p], {
                        'original': hashlib.sha256(old).hexdigest(),
                        'replacement': hashlib.sha256(new).hexdigest(),
                    })
                with self.assertRaises(FileExistsError):
                    controls.generate(source, out, mode)

    def test_ambiguous_or_missing_source_fails_before_writing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path, edits = next(iter(controls.EDITS['replication'].items()))
            source = root / path
            source.parent.mkdir(parents=True)
            for count in (0, 2):
                source.write_text(edits[0][0] * count)
                with self.assertRaises(ValueError):
                    controls.generate(root, root / 'out', 'replication')
                self.assertFalse((root / 'out').exists())
