"""Offline tests of run.py's logic (no Docker): fault scheduling and restore, fault-window
analysis, budget accounting and report rendering.  python3 -I -m unittest discover -s tests"""
import importlib.util
import json
import os
import sys
import tempfile
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
spec = importlib.util.spec_from_file_location("run", os.path.join(ROOT, "run.py"))
run = importlib.util.module_from_spec(spec)
spec.loader.exec_module(run)


def make_run(tmp, target="agent", mult=8):
    r = object.__new__(run.Run)
    r.t = dict(run.TARGETS[target], network="net", serving=["a", "b", "c", "d"])
    r.s5 = run.TARGETS["stage5"]
    r.target, r.mult, r.data, r.compose_env = target, mult, 1, {}
    r.id, r.dir = "test", tmp
    r.log = open(os.devnull, "w")
    r.started = time.time()
    r.facts = {"id": "test", "steps": {}}
    import random
    r.rng = random.Random(7)
    return r


def history_line(sch, op, outcome, latency):
    return json.dumps({"k": "trace", "sch": sch, "e": sch + latency, "o": outcome, "t": {"op": op}})


class FaultWindows(unittest.TestCase):
    def test_windows_and_goal(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = make_run(tmp)
            t0 = 1_000_000.0  # seconds
            with open(os.path.join(tmp, "t0-faults"), "w") as f:
                f.write(f"{t0}\n")
            warm, measure = 10, 60
            m0 = (t0 + warm) * 1000
            # 100 actions per second for 60 s; reads 0.3 ms.
            fault_at = t0 + warm + 20  # seconds
            lines = []
            for i in range(6000):
                sch = m0 + i * 10
                in_first = fault_at * 1000 <= sch < fault_at * 1000 + 1000
                lines.append(history_line(sch, "home", "unavailable" if in_first and i % 2 else "ok", 0.3))
            with open(os.path.join(tmp, "history-faults.jsonl"), "w") as f:
                f.write("\n".join(lines) + "\n")
            events = [{"victim": "b", "kind": "kill", "at": fault_at, "restored_at": fault_at + 8, "restored_by": "coordinator (start)", "left_down": False}]
            a = r.fault_windows(events, warm, measure)
            w = a["windows"][0]
            self.assertEqual(w["first_second"]["actions"], 100)
            self.assertEqual(w["first_second"]["system_errors"], 50)
            self.assertEqual(w["down"]["system_errors"], 0)
            self.assertAlmostEqual(w["down"]["seconds"], 7.0)
            self.assertEqual(w["after"]["read_p95_ms"], 0.3)
            self.assertTrue(a["meets"])
            self.assertEqual(a["outside_first_seconds"]["system_errors"], 0)

            # Errors persisting after the first second fail the goal.
            lines = [history_line(m0 + i * 10, "direct", "unavailable" if fault_at * 1000 <= m0 + i * 10 < fault_at * 1000 + 3000 else "ok", 0.3) for i in range(6000)]
            with open(os.path.join(tmp, "history-faults.jsonl"), "w") as f:
                f.write("\n".join(lines) + "\n")
            a = r.fault_windows(events, warm, measure)
            self.assertFalse(a["meets"])
            self.assertEqual(a["windows_over_error_goal"], ["b:kill"])


class Faults(unittest.TestCase):
    def test_schedule_restores_and_leaves_last_down(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = make_run(tmp)
            calls, state = [], {n: "running" for n in ["a", "b", "c", "d"]}
            run.FAULT_FIRST_S, run.FAULT_EVERY_S, run.FAULT_DOWN_S, run.FAULT_TAIL_S = 0.2, 0.3, 0.1, 0.3

            def docker(*args, timeout=60):
                calls.append(args)
                name = args[-1].replace("synth-public-e2-i02-", "").replace("-1", "") if args else ""
                if args[0] == "inspect":
                    if "Mounts" in args[2]:
                        return 0, f"vol-{name} "
                    s = state.get(name, "running")
                    return 0, {"running": "true false", "paused": "true true", "dead": "false false"}[s]
                if args[0] == "kill":
                    state[name] = "dead"
                elif args[0] == "pause":
                    state[name] = "paused"
                elif args[0] in ("unpause", "start"):
                    state[name] = "running"
                return 0, ""
            r.docker = docker
            r.same_export = lambda: None

            def load_run(label, args, limit, measure_window=None):
                with open(os.path.join(tmp, "t0-faults"), "w") as f:
                    f.write(f"{time.time() - 10 + 0.05}\n")  # measurement starts now (warm 10 s)
                time.sleep(2.0)
                with open(os.path.join(tmp, "history-faults.jsonl"), "w") as f:
                    f.write("")
                return 0, {}
            r.load_run = load_run
            r.supervise = lambda argv, limit, **kw: 0
            r.fault_windows = lambda events, warm, measure: {"meets": True, "windows": []}
            res = r.faults()
            data = json.load(open(os.path.join(tmp, "faults.json")))
            ev = data["events"]
            self.assertEqual(len(ev), 5)
            self.assertEqual(sorted(e["victim"] for e in ev[:4]), ["a", "b", "c", "d"])
            self.assertEqual({e["kind"] for e in ev[:3]}, {"kill", "pause", "wipe"})
            self.assertTrue(ev[4]["left_down"])
            for e in ev[:4]:
                self.assertIn("restored_by", e)
            wipe = [e for e in ev if e["kind"] == "wipe"][0]
            self.assertEqual(wipe["volumes"], [f"vol-{wipe['victim']}"])
            self.assertTrue(any(c[0] == "run" and "find /v -mindepth 1 -delete" in c for c in calls))
            # The part left down is reported down at the end, then started again.
            self.assertEqual(res["analysis"]["down_at_end"], [ev[4]["victim"]])
            self.assertEqual(res["status"], "ok")
            events_file = json.load(open(os.path.join(tmp, "fault-events.json")))
            self.assertTrue(all("at_ms" in e for e in events_file))


class Budget(unittest.TestCase):
    def test_quota_period_and_unlimited(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = make_run(tmp)
            limits = {"a": "0 41250 100000 553648128", "b": "412500000 0 0 553648128", "c": "0 4125 10000 553648128", "d": "0 -1 0 0"}
            r.docker = lambda *a, timeout=60: (0, limits[a[-1].replace("synth-public-e2-i02-", "").replace("-1", "")])
            b = r.budget()
            self.assertAlmostEqual(b["serving_cpus"], 1.2375, places=3)
            self.assertEqual(b["unlimited"], ["d"])
            self.assertFalse(b["within"])


class Report(unittest.TestCase):
    def test_renders_with_faults(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = make_run(tmp)
            json.dump({"summary": {"endpoints": {"home": {"p95_ms": 0.31, "p99_ms": 0.5, "offered": 10}}, "generator": {"stall_threshold_ms": 2, "stalled_seconds": 1, "seconds": 120, "stalled_fraction": 1 / 120}}},
                      open(os.path.join(tmp, "run-load.json"), "w"))
            json.dump({"events": [{}], "analysis": {"meets": True, "outside_first_seconds": {"actions": 10, "system_errors": 0, "error_rate": 0.0},
                                                   "windows": [{"victim": "a", "kind": "kill", "first_second": {"actions": 5, "system_errors": 1}, "down": {"error_rate": 0.0, "read_p95_ms": 0.4}}]}},
                      open(os.path.join(tmp, "faults.json"), "w"))
            r.report()
            text = open(os.path.join(tmp, "report.md")).read()
            self.assertIn("First feed page, p95 | ≤ 1 ms | 0.310 ms", text)
            self.assertIn("## Rolling faults", text)
            self.assertIn("| a | kill | 1/5 |", text)
            self.assertIn("Generator stalls", text)


if __name__ == "__main__":
    unittest.main()
