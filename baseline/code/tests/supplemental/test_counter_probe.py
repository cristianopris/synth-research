import importlib.util
import pathlib
import tempfile
import unittest
ROOT=pathlib.Path(__file__).parents[2]
spec=importlib.util.spec_from_file_location('probe',ROOT/'scripts/probe-counter-contention.py')
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
class CounterContractTests(unittest.TestCase):
    def test_matches_real_ddl_and_increment_version_contract(self):
        ddl=m.definition(ROOT)
        self.assertIn('CHECK(n>=0)',ddl)
        self.assertIn('PRIMARY KEY(source_bucket,post_author_id,post_id)',ddl)
        self.assertIn('n=local_like_parts.n+1,version=local_like_parts.version+1',m.UPSERT)
    def test_summary_unknown_and_observed_counts(self):
        unknown=m.phase_summary([], 'p', None)
        self.assertIsNone(unknown['peak_observed_active_writer_concurrency'])
        self.assertIsNone(unknown['lock_wait_sample_count'])
        self.assertIsNone(unknown['latency_ms']['p95'])
        records=[{'phase':'p','available':False,'sample_elapsed_seconds':1},
                 {'phase':'p','available':True,'sample_elapsed_seconds':2,'sessions':[{'application_name':'counter_x_writer1','state':'active','wait_event_type':'Lock','blockers':[8]}]},
                 {'phase':'p','committed':True,'client_round_trip_ms':10}]
        result=m.phase_summary(records,'p',{'duration_seconds':1})
        self.assertEqual(result['unavailable_samples'],1)
        self.assertEqual(result['peak_observed_active_writer_concurrency'],1)
        self.assertEqual(result['lock_wait_sample_count'],1)
        self.assertEqual(result['blocked_writer_sample_count'],1)
        self.assertEqual(result['latency_ms']['p95'],10)
        self.assertEqual(result['actual_sample_intervals_seconds'],[1])
    def test_mutation_drift_refuses_probe(self):
        with tempfile.TemporaryDirectory() as d:
            root=pathlib.Path(d);(root/'migrations').mkdir()
            for filename in ('001_schema.sql','002_mutations.sql'):
                text=(ROOT/'migrations'/filename).read_text()
                if filename=='002_mutations.sql':text=text.replace('version=local_like_parts.version+1','version=local_like_parts.version+2')
                (root/'migrations'/filename).write_text(text)
            with self.assertRaises(ValueError):m.definition(root)
if __name__=='__main__':unittest.main()
