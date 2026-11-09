"""Offline tests of series.py: the goal judgement and the load ladder stopping at the first
multiplier that misses a goal.  python3 -I -m unittest discover -s tests"""
import importlib.util
import json
import os
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
spec = importlib.util.spec_from_file_location("series", os.path.join(ROOT, "series.py"))
series = importlib.util.module_from_spec(spec)
spec.loader.exec_module(series)


def write_run(d, p95, errors=0.0, violations=0, stalled=0.0, within=True):
    os.makedirs(d, exist_ok=True)
    ep = {op: {"p95_ms": p95} for op in series.READS}
    json.dump({"summary": {"endpoints": ep, "post_ok_p95_ms": 2.0, "system_error_rate": errors, "degraded_rate": 0.0,
                           "generator": {"stalled_fraction": stalled}}}, open(os.path.join(d, "run-load.json"), "w"))
    json.dump({"violations_total": violations}, open(os.path.join(d, "check-load.json"), "w"))
    json.dump({"steps": {"load": {"budget": {"within": within}}}}, open(os.path.join(d, "facts.json"), "w"))


class Goals(unittest.TestCase):
    def test_judgement(self):
        with tempfile.TemporaryDirectory() as tmp:
            write_run(tmp, 0.4)
            g = series.goals(tmp)
            self.assertTrue(g["met"] and g["valid"])
            write_run(tmp, 1.2)
            self.assertFalse(series.goals(tmp)["met"])
            write_run(tmp, 0.4, errors=0.006)
            self.assertFalse(series.goals(tmp)["met"])
            write_run(tmp, 0.4, violations=1)
            self.assertFalse(series.goals(tmp)["met"])
            write_run(tmp, 0.4, stalled=0.2)
            self.assertFalse(series.goals(tmp)["valid"])
            self.assertFalse(series.goals(os.path.join(tmp, "missing"))["met"])


class LoadLadder(unittest.TestCase):
    def test_stops_at_first_miss(self):
        with tempfile.TemporaryDirectory() as tmp:
            series.REPORTS = tmp
            src = os.path.join(tmp, "src")
            os.makedirs(src)
            for f in ("export-manifest.json", "prelude.jsonl", "prelude-summary.json"):
                open(os.path.join(src, f), "w").write("{}")
            calls = []

            def run_py(args):
                calls.append(args)
                d = os.path.join(tmp, args[args.index("--resume") + 1])
                n = int(args[args.index("--env") + 1].split("=")[1])
                m = float(args[args.index("--mult") + 1])
                write_run(d, 0.5 if m <= 4 * n else 3.0)  # capacity grows with n
                return 0
            series.run_py = run_py
            sys.argv = ["series.py", "load", "--nodes", "3,6", "--mults", "8,12,16,24", "--env", "NODES={n}", "--export-from", src]
            series.main()
            out = [f for f in os.listdir(tmp) if f.endswith("-series-load.json")][0]
            s = json.load(open(os.path.join(tmp, out)))
            self.assertEqual(s["highest_met"], {"3": 12.0, "6": 24.0})
            self.assertEqual([p["mult"] for p in s["points"] if p["nodes"] == 3], [8.0, 12.0, 16.0])
            self.assertTrue(all("--only" in c and "migrate,load,check-load,report" in c for c in calls))


if __name__ == "__main__":
    unittest.main()
