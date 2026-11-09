#!/usr/bin/env python3
"""The two scaling series of FUNCTIONAL-SPEC.md section 6, as sequences of run.py runs.
Coordinator-only.

    python3 -I series.py load --nodes 3,6,12 --mults 8,12,16,24 --env 'NODES={n}' --env 'CPUS={cpus}' --env MEM=528 --cpus 0.4125
    python3 -I series.py data --points 1:3,2:6,4:12 --mult 8 --env 'NODES={n}' --env 'CPUS={cpus}' --env MEM=528 --cpus 0.4125

load: one export at 1x data; for each deployment size, runs at rising multipliers, each on a
      freshly migrated stack, stopping at the first multiplier that misses a goal. The result
      per size is the highest multiplier at which every goal held.
data: for each (data scale, deployment size), a fresh export at that scale (stage 5 reseeded
      with laptop-v4-xK) and one run at the given multiplier.

--env templates take {n} (deployment size) and {cpus} (the per-node slice); they become the
environment of the agent's compose commands; for the agent target run.py writes the compose file
with the agent's scripts/gen-compose.sh under that environment (kept in the run directory).
"""
import argparse
import datetime
import json
import os
import shutil
import subprocess
import sys

ROOT = os.path.dirname(os.path.abspath(__file__))
REPORTS = os.path.join(ROOT, "reports")
READS = ("home", "continuation", "direct", "timeline")


def goals(run_dir):
    """Every section 6 goal a load run can be judged on by itself, plus the run's validity."""
    j = lambda name: json.load(open(os.path.join(run_dir, name))) if os.path.exists(os.path.join(run_dir, name)) else {}
    run, check, facts = j("run-load.json"), j("check-load.json"), j("facts.json")
    s = run.get("summary") or {}
    ep = s.get("endpoints") or {}
    gen = s.get("generator") or {}
    budget = ((facts.get("steps") or {}).get("load") or {}).get("budget") or {}
    out = {f"read_p95_{op}": (ep.get(op, {}).get("p95_ms"), (ep.get(op, {}).get("p95_ms") or 9e9) <= 1.0) for op in READS}
    out["post_p95"] = (s.get("post_ok_p95_ms"), (s.get("post_ok_p95_ms") or 9e9) <= 100)
    out["errors"] = (s.get("system_error_rate"), (s.get("system_error_rate") if s.get("system_error_rate") is not None else 1) < 0.005)
    out["degraded"] = (s.get("degraded_rate"), (s.get("degraded_rate") if s.get("degraded_rate") is not None else 1) < 0.005)
    out["violations"] = (check.get("violations_total"), check.get("violations_total") == 0)
    met = all(v[1] for v in out.values())
    valid = {"generator_stalled_fraction": gen.get("stalled_fraction"), "budget_within": budget.get("within")}
    return {"met": met, "goals": out, "validity": valid,
            "valid": (gen.get("stalled_fraction") is not None and gen["stalled_fraction"] <= 0.05) and budget.get("within") is True}


def run_py(args):
    print("$ run.py " + " ".join(args), flush=True)
    return subprocess.run([sys.executable, "-I", os.path.join(ROOT, "run.py"), *args]).returncode


def last_run():
    """The directory of the most recent run.py run (run.py records it)."""
    try:
        return os.path.join(REPORTS, open(os.path.join(REPORTS, ".last-run")).read().strip())
    except OSError:
        return None


def stage5_up():
    # Stage 5's source snapshot (same default and override as run.py).
    stage5_dir = os.environ.get("SYNTH_STAGE5_DIR", os.path.join(ROOT, "../../experiments/experiment-01/iteration-05/code"))
    subprocess.run(["make", "-C", os.path.abspath(stage5_dir), "up"], check=False)


def envs(templates, n, cpus):
    out = []
    for t in templates:
        out += ["--env", t.format(n=n, cpus=cpus)]
    return out


def share_export(src, label):
    d = os.path.join(REPORTS, datetime.datetime.now().strftime("%Y%m%d-%H%M%S") + f"-{label}")
    os.makedirs(d)
    for f in ("export-manifest.json", "prelude.jsonl", "prelude-summary.json"):
        shutil.copy(os.path.join(src, f), d)
    return d


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("series", choices=["load", "data"])
    ap.add_argument("--nodes", default="3,6,12")
    ap.add_argument("--mults", default="8,12,16,24")
    ap.add_argument("--points", default="1:3,2:6,4:12")
    ap.add_argument("--mult", type=float, default=8)
    ap.add_argument("--cpus", default="0.4125")
    ap.add_argument("--env", action="append", default=[])
    ap.add_argument("--export-from", help="an existing run directory whose export (still in the volume) to use for the load series")
    a = ap.parse_args()
    stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    summary = {"series": a.series, "started": stamp, "cpus_per_node": a.cpus, "env_templates": a.env, "points": []}
    out = os.path.join(REPORTS, f"{stamp}-series-{a.series}.json")

    def save():
        with open(out, "w") as f:
            json.dump(summary, f, indent=1)

    if a.series == "load":
        nodes = [int(x) for x in a.nodes.split(",")]
        mults = [float(x) for x in a.mults.split(",")]
        src = a.export_from
        if not src:
            # One export for the whole series.
            stage5_up()
            if run_py(["agent", "--mult", f"{mults[0]:g}", "--only", "preflight,reseed,driver,export,handover"]) != 0:
                sys.exit("export failed")
            src = last_run()
        summary["export_from"] = src
        for n in nodes:
            best = None
            for m in mults:
                d = share_export(src, f"agent-{m:g}x-series-n{n}")
                run_py(["agent", "--mult", f"{m:g}", "--resume", os.path.basename(d), "--only", "migrate,load,check-load,report", *envs(a.env, n, a.cpus)])
                g = goals(d)
                summary["points"].append({"nodes": n, "mult": m, "dir": os.path.basename(d), **g})
                save()
                print(f"== n={n} {m:g}x: goals {'met' if g['met'] else 'missed'}, valid {g['valid']}", flush=True)
                if not g["met"]:
                    break
                best = m
            summary.setdefault("highest_met", {})[str(n)] = best
            save()
    else:
        for point in a.points.split(","):
            k, n = (int(x) for x in point.split(":"))
            stage5_up()
            code = run_py(["agent", "--mult", f"{a.mult:g}", "--data", str(k), "--only", "preflight,reseed,driver,export,handover,migrate,load,check-load,report",
                           *envs(a.env, n, a.cpus)])
            d = last_run()
            g = goals(d) if d else {"met": False, "reason": f"run.py exited {code}"}
            summary["points"].append({"data": k, "nodes": n, "mult": a.mult, "dir": os.path.basename(d or ""), **g})
            save()
            print(f"== data {k}x n={n}: goals {'met' if g['met'] else 'missed'}", flush=True)
    save()
    print(f"series summary: {out}")


if __name__ == "__main__":
    main()
