import importlib.util
import pathlib
import unittest
spec=importlib.util.spec_from_file_location('correction',pathlib.Path(__file__).parents[2]/'scripts/correct-candidate-amplification.py')
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
class CorrectionTests(unittest.TestCase):
    def test_same_successful_feed_cohort(self):
        def row(op,status,c,items,at=35,error=None):return dict(request=dict(op=op,at=at,key=str(id(items))),status=status,error=error,response=dict(candidates_examined=c,items=items))
        rows=[row('home',200,8,[1,2,3,4]),row('continuation',200,4,[1,2]),row('timeline',200,None,list(range(100))),row('home',503,None,None),row('home',200,999,[1],at=1)]
        value=m.metric(iter(rows),30,60)
        self.assertEqual(value['examined'],12);self.assertEqual(value['returned'],6)
        self.assertEqual(value['candidates_per_returned_item'],2)
        self.assertEqual(value['excluded_failed_home_feed_attempts'],1)
        rows.append(row('home',200,None,[]))
        self.assertIsNone(m.metric(iter(rows),30,60)['examined'])
    def test_missing_and_duplicate_history_refuse_complete_override(self):
        row={'request':{'op':'home','at':35,'key':'k'},'status':200,'error':None,'response':{'candidates_examined':1,'items':[1]}}
        endpoints={'home':{'offered':2,'errors':0},'continuation':{'offered':0,'errors':0}}
        with self.assertRaises(ValueError):m.metric(iter([row]),30,60,endpoints)
        with self.assertRaises(ValueError):m.metric(iter([row,row]),30,60)
        endpoints['home']['offered']=1
        result=m.metric(iter([row]),30,60,endpoints,{'k':row['request']})
        self.assertTrue(result['benchmark_coverage_verified']);self.assertTrue(result['trace_coverage_verified'])
        with self.assertRaises(ValueError):m.metric(iter([row]),30,60,endpoints,{'other':row['request']})
    def test_unknown_arrival_refuses_override(self):
        with self.assertRaises(ValueError):m.metric(iter([{'request':{'op':'home'},'status':200}]),30,60)
if __name__=='__main__':unittest.main()
