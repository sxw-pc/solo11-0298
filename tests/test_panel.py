import tempfile
import unittest
from pathlib import Path

from epoch_fence.__main__ import open_engine
from epoch_fence.engine import Refused
from epoch_fence.panel import Panel
from tests.test_engine import fixture


class PanelTests(unittest.TestCase):
    def test_independent_panel_refreshes_from_committed_image(self):
        with tempfile.TemporaryDirectory() as root, open_engine(':memory:') as journal:
            panel_path = Path(root) / 'panel.sqlite'
            for event in fixture('demo'):
                journal.apply(event)
            commits = journal.snapshot()['committed_frames']
            self.assertGreaterEqual(len(commits), 2)
            first = Panel(panel_path).deploy(journal, 'kiln', 1)
            second = Panel(panel_path).deploy(journal, 'kiln', 2)
            self.assertNotEqual(first['head'], second['head'])
            self.assertEqual(2, Panel(panel_path).read('kiln')['index'])
            with self.assertRaises(Refused):
                Panel(panel_path).deploy(journal, 'kiln', 1)
            with self.assertRaises(Refused):
                Panel(panel_path).deploy(journal, 'kiln', 99)
            self.assertEqual(second, Panel(panel_path).deploy(journal, 'kiln', 2))
