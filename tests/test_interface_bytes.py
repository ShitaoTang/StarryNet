from unittest import TestCase

from starrynet.sn_orchestrator import _interface_bytes


class InterfaceBytes(TestCase):
    def test_counters_keep_direction_and_large_values(self):
        lines = [
            'Inter-|   Receive              | Transmit',
            ' face |bytes packets ...',
            ' SH1O1S2: 4294967300 3 0 0 0 0 0 0 1200 4 0 0 0 0 0 0',
            '      lo: 5 1 0 0 0 0 0 0 5 1 0 0 0 0 0 0',
        ]
        self.assertEqual(_interface_bytes(lines), {
            'SH1O1S2': {'rx_bytes': 4294967300, 'tx_bytes': 1200},
            'lo': {'rx_bytes': 5, 'tx_bytes': 5},
        })

    def test_fail_on_incomplete_read(self):
        with self.assertRaises((IndexError, ValueError)):
            _interface_bytes([' SH1O1S1: 8173 2 0 0 0'])
