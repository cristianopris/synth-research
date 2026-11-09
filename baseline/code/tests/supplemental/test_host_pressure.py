import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location(
    'host_pressure', Path(__file__).resolve().parents[2] / 'scripts/summarize-host-pressure.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class HostPressureEvidence(unittest.TestCase):
    def test_counter_changes_missing_evidence_and_reset(self):
        def sample(second, swapouts=10):
            return {'at': f'1977-01-31T05:47:{second:02d}+00:00',
                    'swap_usage': {'exit_code': 0}, 'memory_pressure': {'exit_code': 0},
                    'vm_stat': {'exit_code': 0, 'stdout': f'Swapins: 2.\nSwapouts: {swapouts}.\n'}}
        window = {'measurement_started_at': '1977-01-31T05:47:05.100000000Z',
                  'measurement_ended_at': '1977-01-31T05:47:14.999999999Z'}
        rows = [sample(second) for second in (0, 5, 10, 15, 20)]
        self.assertIs(module.summarize(rows, window)['host_swapping_observed'], False)
        rows[3] = sample(15, 12)
        self.assertEqual(module.summarize(rows, window)['host_swap_page_deltas']['Swapouts'], 2)
        self.assertIs(module.summarize(rows, window)['host_swapping_observed'], True)
        rows[2]['vm_stat']['exit_code'] = 1
        self.assertIsNone(module.summarize(rows, window)['host_swapping_observed'])
        rows[2] = sample(10, 1)
        self.assertIsNone(module.summarize(rows, window)['host_swapping_observed'])
        self.assertFalse(module.summarize(rows[:3], window)['available'])


if __name__ == '__main__':
    unittest.main()
