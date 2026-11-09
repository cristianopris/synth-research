#!/usr/bin/env python3
"""The harness's own latency floor: the load generator against null drivers, with no system
behind them. Coordinator-only.

    python3 -I floor.py [--measure 30] [--only CONFIG[,CONFIG]] [--mults 4,8]

Configurations (name: generator, then what answers). Arrivals are Poisson unless marked fixed.
  old-direct-fixed      the iteration 1 generator (image synth-public-verify:iter1); a null driver
  direct                the generator with a precise dispatch thread; a null driver
  spin-direct           the generator busy-polling (--spin 1); a null driver
  spin-direct-spin      the generator busy-polling; a busy-polling null driver: the floor of any system
  spin-direct-spin-fixed  as spin-direct-spin, fixed-interval arrivals (stage 5's schedule)
  spin-hop              the generator busy-polling; a pass-through null driver in front of a null engine
  spin-hop-spin         as spin-hop, driver and engine busy-polling
  spin-work             as spin-hop, the engine spending 100 µs of CPU per request, no CPU limit
  spin-work-quota       as spin-work, the engine limited to 0.35 CPU (a CPU quota, as the budget uses)
"""
import argparse
import datetime
import json
import os
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
IMAGE = "synth-public-verify:latest"
NET = "synth-public-floor"
FORWARD = ["--forward", "http://engine:7701"]
POISSON = ["--arrivals", "poisson"]
SPIN = ["--spin", "1"] + POISSON
ENGINE = ["--port", "7701"]
WORK = ENGINE + ["--work-us", "100"]
# name: (generator image, generator args, driver args, engine args or None, engine cpus or None, multipliers)
CONFIGS = {
    "old-direct-fixed": ("synth-public-verify:iter1", [], [], None, None, [8]),
    "direct": (IMAGE, POISSON, [], None, None, [4, 24]),
    "spin-direct": (IMAGE, SPIN, [], None, None, [4, 8, 24]),
    "spin-direct-spin": (IMAGE, SPIN, ["--spin"], None, None, [4, 8, 24]),
    "spin-direct-spin-fixed": (IMAGE, ["--spin", "1"], ["--spin"], None, None, [24]),
    "spin-hop": (IMAGE, SPIN, FORWARD, ENGINE, None, [4, 24]),
    "spin-hop-spin": (IMAGE, SPIN, FORWARD + ["--spin"], ENGINE + ["--spin"], None, [4, 24]),
    "spin-work": (IMAGE, SPIN, FORWARD, WORK, None, [8]),
    "spin-work-quota": (IMAGE, SPIN, FORWARD, WORK, "0.35", [8]),
}
READS = ["home", "continuation", "direct", "timeline"]


def docker(*args, timeout=60):
    p = subprocess.run(["docker", *args], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=timeout)
    return p.returncode, p.stdout


def cpu_stat(name):
    code, out = docker("exec", name, "cat", "/sys/fs/cgroup/cpu.stat")
    return {k: int(v) for k, v in (l.split() for l in out.splitlines() if len(l.split()) == 2)} if code == 0 else {}


def stop():
    for n in ("synth-public-floor-load", "synth-public-floor-driver", "synth-public-floor-engine"):
        docker("rm", "-f", n)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--measure", type=float, default=30)
    ap.add_argument("--only")
    ap.add_argument("--mults")
    ap.add_argument("--gen-cpus", default="2")
    a = ap.parse_args()
    names = a.only.split(",") if a.only else list(CONFIGS)
    out = os.path.join(ROOT, "reports", datetime.datetime.now().strftime("%Y%m%d-%H%M%S") + "-floor")
    os.makedirs(out)
    code, ps = docker("ps", "--format", "{{.Names}}")
    if ps.strip():
        sys.exit("other containers are running; the floor needs an idle VM:\n" + ps)
    docker("network", "create", NET)
    rows = []
    try:
        for name in names:
            gen_image, gen_args, driver_args, engine_args, engine_cpus, mults = CONFIGS[name]
            if a.mults:
                mults = [float(x) for x in a.mults.split(",")]
            stop()
            if engine_args is not None:
                argv = ["run", "-d", "--name", "synth-public-floor-engine", "--network", NET, "--network-alias", "engine", "--memory", "1g"]
                argv += ["--cpus", engine_cpus] if engine_cpus else []
                code, msg = docker(*argv, IMAGE, "null", *engine_args)
                assert code == 0, msg
            code, msg = docker("run", "-d", "--name", "synth-public-floor-driver", "--network", NET, "--network-alias", "driver",
                               "--cpus", "1.0", "--memory", "1g", IMAGE, "null", *driver_args)
            assert code == 0, msg
            for m in mults:
                label = f"{name}-{m:g}x"
                before = cpu_stat("synth-public-floor-engine") if engine_args is not None else {}
                dbefore = cpu_stat("synth-public-floor-driver")
                t = time.time()
                argv = ["docker", "run", "--rm", "--name", "synth-public-floor-load", "--network", NET, "--cpus", a.gen_cpus, "--memory", "3g",
                        "-e", "DRIVER_URL=http://driver:7700", "-v", "synth-public-export:/export:ro", "-v", f"{out}:/out", gen_image,
                        "load", "--label", label, "--mult", f"{m:g}", "--warm", "10", "--measure", f"{a.measure:g}", "--drain", "2",
                        "--no-extras", "--no-quiet", *gen_args]
                print(f"== {label}", flush=True)
                p = subprocess.run(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=240 + a.measure)
                print("\n".join("   " + l for l in p.stdout.splitlines() if not l.startswith("live ")), flush=True)
                after = cpu_stat("synth-public-floor-engine") if engine_args is not None else {}
                dafter = cpu_stat("synth-public-floor-driver")
                path = os.path.join(out, f"run-{label}.json")
                if p.returncode != 0 or not os.path.exists(path):
                    rows.append({"label": label, "error": p.stdout[-2000:]})
                    continue
                run = json.load(open(path))
                s = run["summary"]
                row = {"label": label, "config": name, "mult": m, "seconds": round(time.time() - t),
                       "actions": s["actions"], "system_errors": s["system_errors"],
                       "schedule_lag_ms": s["schedule_lag_ms"], "generator_cpu": run.get("generator_cpu"),
                       "reads": {op: {k: s["endpoints"][op].get(k) for k in ("offered", "p50_ms", "p95_ms", "p99_ms", "p999_ms", "max_ms")} for op in READS},
                       "post": {k: s["endpoints"]["post"].get(k) for k in ("offered", "p50_ms", "p99_ms", "max_ms")}}
                if dbefore and dafter:
                    row["driver_cores"] = round((dafter["usage_usec"] - dbefore["usage_usec"]) / 1e6 / (time.time() - t), 3)
                if before and after:
                    row["engine"] = {"cores": round((after["usage_usec"] - before["usage_usec"]) / 1e6 / (time.time() - t), 3),
                                     "periods": after.get("nr_periods", 0) - before.get("nr_periods", 0),
                                     "throttled_periods": after.get("nr_throttled", 0) - before.get("nr_throttled", 0),
                                     "throttled_ms": (after.get("throttled_usec", 0) - before.get("throttled_usec", 0)) / 1000}
                rows.append(row)
                json.dump(rows, open(os.path.join(out, "floor.json"), "w"), indent=1)
    finally:
        stop()
        docker("network", "rm", NET)
    json.dump(rows, open(os.path.join(out, "floor.json"), "w"), indent=1)
    fmt = lambda x: "-" if x is None else f"{x:.3f}"
    lines = ["| run | read | n | p50 | p95 | p99 | p99.9 | max |", "|---|---|---:|---:|---:|---:|---:|---:|"]
    for r in rows:
        if "error" in r:
            lines.append(f"| {r['label']} | error | | | | | | |")
            continue
        for op in READS:
            e = r["reads"][op]
            lines.append(f"| {r['label']} | {op} | {e['offered']} | {fmt(e['p50_ms'])} | {fmt(e['p95_ms'])} | {fmt(e['p99_ms'])} | {fmt(e['p999_ms'])} | {fmt(e['max_ms'])} |")
    lines += ["", "| run | schedule lag p50 / p99 / max (ms) | generator cores | driver cores | engine cores | engine throttled periods |", "|---|---|---:|---:|---:|---:|"]
    for r in rows:
        if "error" in r:
            continue
        lag, g, e = r["schedule_lag_ms"], r.get("generator_cpu") or {}, r.get("engine") or {}
        cores = (g.get("usage_s") or 0) / max(r["seconds"], 1)
        lines.append(f"| {r['label']} | {fmt(lag['p50'])} / {fmt(lag['p99'])} / {fmt(lag['max'])} | {cores:.2f} | {r.get('driver_cores', '-')} | {e.get('cores', '-')} | "
                     f"{e.get('throttled_periods', '-')} of {e.get('periods', '-')} |")
    open(os.path.join(out, "floor.md"), "w").write("\n".join(lines) + "\n")
    print("\n".join(lines))
    print(f"\nreport: {out}")


if __name__ == "__main__":
    main()
