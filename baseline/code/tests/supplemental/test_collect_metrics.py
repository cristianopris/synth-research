import importlib.util
import pathlib
import unittest
spec = importlib.util.spec_from_file_location('collector', pathlib.Path(__file__).parents[2]/'scripts/collect-supplemental-metrics.py')
m = importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
class ParserTests(unittest.TestCase):
    def test_proc_race_and_units(self):
        stat='1 (postgres) S '+' '.join(['0']*18+['123']+['0']*4)
        text='PID 1\n'+stat+'\nName:\tpostgres\nVmRSS: 10 kB\nVmHWM: 20 kB\nEND\n'
        self.assertEqual(m.parse_proc(text)['sampled_sum_rss_bytes'],10240)
        self.assertIsNone(m.parse_proc(text.replace('10 kB','10 MB'))['sampled_sum_rss_bytes'])
        self.assertIsNone(m.parse_proc('PID 99\nEND\n')['sampled_sum_rss_bytes'])
        self.assertFalse(m.parse_proc('')['available'])
    def test_statistics_missing_reset_and_decrease(self):
        def snap(n, reset='a'):
            return {'available':True,'snapshot':{'postmaster_started_at':'p','database':{'oid':1,'stats_reset':reset},'checkpointer':{'stats_reset':'a','num_timed':n},'bgwriter':{'stats_reset':'a','buffers_clean':n},'vacuum':[]}}
        self.assertEqual(m.stats_delta(snap(1),snap(4))['deltas']['checkpointer']['num_timed'],3)
        self.assertFalse(m.stats_delta(snap(4),snap(1))['available'])
        self.assertFalse(m.stats_delta(snap(1),snap(4,'b'))['available'])
        self.assertFalse(m.stats_delta({'available':False},snap(4))['available'])
if __name__ == '__main__':unittest.main()
