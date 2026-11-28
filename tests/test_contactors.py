import tempfile
import unittest
from pathlib import Path

from epoch_fence.contactors import ContactorBank
from epoch_fence.engine import Refused


class ContactorBankTests(unittest.TestCase):
    def test_independent_durable_steps_and_interlocks(self):
        with tempfile.TemporaryDirectory() as parent:
            file = Path(parent) / 'bank.sqlite'
            bank = ContactorBank(file)
            original = bank.read()
            with self.assertRaises(Refused):
                bank.command('conflict', 'on', original, contactor='alternate')
            with self.assertRaises(Refused):
                bank.command('outage', 'off', original, contactor='primary')
            self.assertEqual(original, bank.read())
            step = bank.command('bridge', 'on', original, contactor='bridge')
            restarted = ContactorBank(file)
            self.assertEqual(step, restarted.command('bridge', 'on', original, contactor='bridge'))
            self.assertEqual({'service': True, 'on': ['bridge', 'primary']}, restarted.read())
            with self.assertRaises(Refused):
                restarted.command('stale', 'off', original, contactor='primary')
            self.assertEqual(['bridge'], restarted.command('cut', 'off', step['after'], contactor='primary')['after']['on'])
