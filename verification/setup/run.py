#!/usr/bin/env python3
"""Coordinator's verification run for experiment 2 (supervised, time-bounded).

    python3 -I run.py stage5 [--mult 4] [--skip-reseed] [--only STEP[,STEP]]

Steps (each with a time limit, live output, early stop, and a log in reports/<id>/run.log):
  preflight   Docker up, target healthy, no leftover tool containers, disk, host load.
  reseed      stage 5 only: restore its fixture (`make reseed` in the stage 5 source snapshot).
              If stage 5 is not running, preflight first builds and starts it from source (`make start`).
  driver      start the user driver (stage 5: the reference driver).
  export      recent activity on stage 5 + dump of its authoritative tables -> volume synth-public-export.
  migrate     agent targets only: the agent's migrator, timed (stage 5 already holds the data).
  lost        "nothing lost": 1,000 sampled users read back and compared with the export.
  restart     fresh process state for the target's application services.
  load        the load run at --mult: trace, probes, canaries, quiet phase; CPU per container.
  check-load  model-based check of every read in the load run.
  crash       a second, shorter load; one random serving container is killed and restarted.
  check-crash model-based check of the crash run, plus recovery time.
  scenarios   hidden acceptance scenarios.
  report      reports/<id>/report.md and summary.json.
"""
import argparse
import datetime
import json
import os
import random
import re
import shutil
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
REPORTS = os.path.join(ROOT, "reports")
IMAGE = "synth-public-verify:latest"
EXPORT_VOLUME = "synth-public-export"
# The generator busy-polls one thread per --spin (about a core each); one thread holds up to 8x
# with Poisson arrivals (reports/record-0260-floor), two up to 24x.
GENERATOR = {"arrivals": "poisson"}


def generator_spin(mult):
    return 1 if mult <= 8 else 2
STAGE5_DIR = os.path.abspath(os.environ.get("SYNTH_STAGE5_DIR", os.path.join(ROOT, "../../experiments/experiment-01/iteration-05/code")))
STAGE5_PROJECT = os.environ.get("SYNTH_STAGE5_PROJECT", "synth-public-e1-s05")
TARGETS = {
    # Stage 5, built from its source snapshot (experiment 1 iteration 5). The project name must be
    # the `name:` in that snapshot's compose.yaml, since its Makefile runs compose without -p.
    "stage5": {
        "project": STAGE5_PROJECT,
        "dir": STAGE5_DIR,
        "network": STAGE5_PROJECT + "_social",
        "driver_url": "http://s5driver:7700",
        "serving": ["control", "shard0", "shard1", "shard2", "shard3", "pooler", "api",
                    "worker0", "worker1", "worker2", "worker3", "metrics", "media"],
        "app": ["pooler", "api", "worker0", "worker1", "worker2", "worker3", "metrics", "media"],
    },
    # The experiment agent's system, built from its workspace. Its network and serving
    # containers are discovered after migration; the driver is its compose service `driver`.
    "agent": {
        "project": os.environ.get("SYNTH_AGENT_PROJECT", "synth-public-e2-i02"),
        "dir": os.path.abspath(os.environ.get("SYNTH_AGENT_DIR", os.path.join(ROOT, "../../experiments/experiment-02/iteration-02/code"))),
        "network": None,
        "driver_url": "http://driver:7700",
        "serving": None,
        "app": [],
    },
}
STEPS = ["preflight", "reseed", "driver", "export", "handover", "migrate", "lost", "restart", "load", "check-load", "validate-checker",
         "crash", "check-crash", "faults", "check-faults", "scenarios", "report"]
# Rolling faults: one serving container at a time, each fault lasting FAULT_DOWN_S before the
# container is restored, FAULT_EVERY_S apart; a last container is killed and left down for the
# rest of the run (FAULT_TAIL_S).
FAULT_FIRST_S, FAULT_EVERY_S, FAULT_DOWN_S, FAULT_TAIL_S = 20, 25, 8, 35


class Stop(Exception):
    pass


class Run:
    def __init__(self, target, mult, data=1, compose_env=None):
        self.t = dict(TARGETS[target])
        self.s5 = TARGETS["stage5"]
        self.target = target
        self.mult = mult
        # Dataset scale: 1 is the spec's Data table; 2 and 4 come from stage 5's laptop-v4-x2/-x4.
        self.data = data
        # Environment for the agent's compose commands (deployment size and slices).
        self.compose_env = dict(compose_env or {})
        stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
        self.id = f"{stamp}-{target}-{mult:g}x" + (f"-data{data}" if data != 1 else "") + "".join(f"-{k}{v}" for k, v in sorted(self.compose_env.items()))
        self.dir = os.path.join(REPORTS, self.id)
        os.makedirs(self.dir, exist_ok=True)
        self.log = open(os.path.join(self.dir, "run.log"), "a")
        self.started = time.time()
        self.facts = {"id": self.id, "target": target, "multiplier": mult, "data": data, "compose_env": self.compose_env, "steps": {}}
        self.rng = random.SystemRandom()

    def say(self, msg):
        line = f"[{time.time() - self.started:7.1f}s] {msg}"
        print(line, flush=True)
        self.log.write(line + "\n")
        self.log.flush()

    def container(self, service):
        return f"{self.t['project']}-{service}-1"

    def driver_container(self):
        return "synth-public-verify-s5driver" if self.target == "stage5" else self.container("driver")

    def discover(self):
        """The agent's network (the driver's) and serving containers (all but driver and migrate)."""
        code, out = self.docker("inspect", "--format", "{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}", self.container("driver"))
        if code != 0 or not out.split():
            raise Stop(f"agent driver container not found: {out.strip()}")
        self.t["network"] = out.split()[0]
        code, out = self.docker("ps", "--filter", f"label=com.docker.compose.project={self.t['project']}",
                                "--format", "{{.Label \"com.docker.compose.service\"}}")
        self.t["serving"] = sorted(x for x in out.split() if x not in ("driver", "migrate"))

    def docker(self, *args, timeout=60):
        p = subprocess.run(["docker", *args], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=timeout)
        return p.returncode, p.stdout

    def mem(self, gib):
        """A tool's memory limit, grown with the dataset (the tools hold the export in memory)."""
        return f"{gib + 1.5 * (self.data - 1):g}g"

    def tool(self, name, args, extra_volumes=(), cpus="1.2", memory="3g", source=False):
        """docker run argv for the verification tool on the target's network (or, with
        source=True, on stage 5's network with the reference driver: the export's source)."""
        t = self.s5 if source else self.t
        if t["network"] is None:
            self.discover()
        argv = ["docker", "run", "--rm", "--name", f"synth-public-verify-{name}", "--network", t["network"],
                "--cpus", cpus, "--memory", memory, "-e", f"DRIVER_URL={t['driver_url']}",
                "-v", f"{EXPORT_VOLUME}:/export" + ("" if name == "export" else ":ro"), "-v", f"{self.dir}:/out"]
        for v in extra_volumes:
            argv += ["-v", v]
        return argv + [IMAGE] + args

    def supervise(self, argv, limit, stall=120, on_line=None, name=None, env=None):
        """Run argv, streaming its output with elapsed times; stop it on a time limit, on
        silence, or when on_line raises Stop. Returns the exit status."""
        self.say("$ " + " ".join(argv) + (f"  (env {env})" if env else ""))
        p = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1,
                             env={**os.environ, **env} if env else None)
        last = [time.time()]
        lines = []

        def reader():
            for line in p.stdout:
                last[0] = time.time()
                line = line.rstrip()
                lines.append(line)
                self.say("  " + line)
                if on_line:
                    try:
                        on_line(line)
                    except Stop as s:
                        lines.append(f"STOP: {s}")
                        self.kill(argv, name)
        th = threading.Thread(target=reader, daemon=True)
        th.start()
        start = time.time()
        while p.poll() is None:
            time.sleep(1)
            if time.time() - start > limit:
                self.say(f"STOP: over the {limit}s limit")
                self.kill(argv, name)
                break
            if time.time() - last[0] > stall:
                self.say(f"STOP: no output for {stall}s")
                self.kill(argv, name)
                break
        p.wait()
        th.join(timeout=5)
        stopped = any(l.startswith("STOP:") for l in lines)
        return 99 if stopped else p.returncode

    def kill(self, argv, name):
        if name:
            self.docker("kill", name, timeout=30)
        elif "--name" in argv:
            self.docker("kill", argv[argv.index("--name") + 1], timeout=30)

    def step(self, name, fn):
        t0 = time.time()
        self.say(f"== {name}")
        try:
            result = fn()
        except Stop as s:
            result = {"status": "stopped", "reason": str(s)}
        except subprocess.TimeoutExpired as e:
            result = {"status": "stopped", "reason": f"timeout: {e}"}
        if not isinstance(result, dict):
            result = {"status": "ok" if result in (0, None) else "failed", "exit": result}
        result["seconds"] = round(time.time() - t0, 1)
        self.facts["steps"][name] = result
        self.say(f"== {name}: {result['status']} in {result['seconds']}s")
        self.save()
        return result

    def save(self):
        with open(os.path.join(self.dir, "facts.json"), "w") as f:
            json.dump(self.facts, f, indent=2)

    def stage5_services(self):
        code, out = self.docker("ps", "--filter", f"label=com.docker.compose.project={self.s5['project']}", "--format", "{{.Names}} {{.Status}}")
        running = {l.split()[0]: l for l in out.splitlines() if l.strip()}
        missing = [s for s in self.s5["serving"] if f"{self.s5['project']}-{s}-1" not in running]
        return running, missing

    # ---- steps --------------------------------------------------------------------------
    def preflight(self):
        code, out = self.docker("info", "--format", "{{.NCPU}} {{.MemTotal}}")
        if code != 0:
            raise Stop("docker is not reachable")
        ncpu, mem = out.split()
        code, out = self.docker("ps", "-a", "--filter", "name=synth-public-verify-", "--format", "{{.Names}}")
        for name in out.split():
            if name != "synth-public-verify-s5driver":
                self.docker("rm", "-f", name)
        running, missing = self.stage5_services()
        if missing:
            # Build stage 5 from its source snapshot and start it: images, secrets, migration,
            # the laptop-v4 seed, then the application services (scripts/start-local.sh).
            self.say(f"stage 5 services not running {missing}: building and starting it from {self.s5['dir']}")
            status = self.supervise(["make", "-C", self.s5["dir"], "start"], limit=2400, stall=900)
            if status != 0:
                raise Stop(f"stage 5 build/start from source failed (exit {status})")
            running, missing = self.stage5_services()
            if missing:
                raise Stop(f"stage 5 (the export's source) services not running after start: {missing}")
        unhealthy = [n for n, l in running.items() if "unhealthy" in l]
        if unhealthy:
            raise Stop(f"unhealthy: {unhealthy}")
        others = subprocess.run(["docker", "ps", "--format", "{{.Names}}"], stdout=subprocess.PIPE, text=True).stdout.split()
        foreign = [n for n in others if not n.startswith((self.s5["project"] + "-", self.t["project"] + "-", "synth-public-verify-"))]
        if foreign:
            raise Stop(f"other containers are running on the VM: {foreign}")
        free = shutil.disk_usage(os.path.expanduser("~")).free
        load1 = os.getloadavg()[0]
        self.docker("volume", "create", EXPORT_VOLUME)
        return {"status": "ok", "vm_cpus": int(ncpu), "vm_memory_gib": round(int(mem) / 2**30, 1),
                "host_free_gib": round(free / 2**30), "host_load_1m": round(load1, 1)}

    def reseed(self):
        fixture = "laptop-v4" if self.data == 1 else f"laptop-v4-x{self.data}"
        # The seed oracle in stage 5's admin holds the dataset's model and checks every viewer's
        # feed: 1 GiB and 300 s fit 1x; at 2x it was OOM-killed at 1 GiB, and with 3 GiB it checked
        # 49,700 of 100,000 viewers in 300 s. Memory and time limits grow with the scale.
        env = {"ADMIN_MEM": f"{1 + self.data}g", "SUP_RESEED_LIMIT": str(600 * self.data)} if self.data > 1 else None
        status = self.supervise(["make", "-C", self.s5["dir"], "reseed", f"FIXTURE={fixture}"],
                                limit=420 if self.data == 1 else 700 * self.data, stall=200 * self.data, env=env)
        return {"status": "ok" if status == 0 else "failed", "exit": status}

    def driver(self):
        """The stage 5 reference driver: the export's recent activity goes through it, and it
        is the user driver when stage 5 itself is the target."""
        self.docker("rm", "-f", "synth-public-verify-s5driver")
        code, out = self.docker("run", "-d", "--name", "synth-public-verify-s5driver", "--network", self.s5["network"],
                                "--network-alias", "s5driver", "-v", f"{self.s5['project']}_secrets:/secrets",
                                "--cpus", "1.0", "--memory", "1g", IMAGE, "driver-stage5")
        if code != 0:
            raise Stop(f"driver did not start: {out}")
        status = self.supervise(self.tool("ready", ["ready", "--limit", "120"], source=True), limit=150)
        return {"status": "ok" if status == 0 else "failed"}

    def export(self):
        status = self.supervise(self.tool("export", ["export"], extra_volumes=[
            f"{self.s5['project']}_secrets:/secrets:ro", f"{self.s5['project']}_results:/s5results:ro"], memory=self.mem(2), source=True),
            limit=420 * self.data, stall=180 * self.data)
        return {"status": "ok" if status == 0 else "failed"}

    def handover(self):
        """One stack at a time on the VM: stop stage 5 once its export is written."""
        if self.target == "stage5":
            return {"status": "skipped", "reason": "stage 5 is the target"}
        self.docker("rm", "-f", "synth-public-verify-s5driver")
        code = subprocess.run(["docker", "compose", "-p", self.s5["project"], "stop"], cwd=self.s5["dir"],
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=300).returncode
        return {"status": "ok" if code == 0 else "failed"}

    def compose_file(self):
        """The agent's committed compose.yaml, or, when --env names a deployment size, the file its own
        generator (scripts/gen-compose.sh) writes for that environment, kept in the run directory."""
        default = os.path.join(self.t["dir"], "compose.yaml")
        gen = os.path.join(self.t["dir"], "scripts", "gen-compose.sh")
        if not self.compose_env or not os.path.exists(gen):
            return default
        path = os.path.join(self.dir, "compose.yaml")
        if not os.path.exists(path):
            out = subprocess.run(["sh", gen], cwd=self.t["dir"], env={**os.environ, **self.compose_env},
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=60)
            if out.returncode != 0:
                raise Stop(f"gen-compose.sh failed: {out.stderr.strip()}")
            with open(path, "w") as f:
                f.write(out.stdout)
        return path

    def compose(self, *args, limit=300, stall=200):
        return self.supervise(["docker", "compose", "-f", self.compose_file(), "--project-directory", self.t["dir"],
                               "-p", self.t["project"], *args], limit=limit, stall=stall, env=self.compose_env)

    def migrate(self):
        if self.target == "stage5":
            return {"status": "skipped", "reason": "stage 5 is the export's source: its data is already in place"}
        # Profiled services (driver, migrate) are only removed when their profiles are named.
        if self.compose("--profile", "harness", "--profile", "migrate", "down", "-v", "--remove-orphans") != 0:
            raise Stop("could not remove the previous agent stack")
        if self.compose("build", limit=1500, stall=600) != 0:
            raise Stop("agent images did not build")
        if self.compose("up", "-d", limit=300) != 0:
            raise Stop("agent services did not start")
        t0 = time.time()
        limit = 300 * self.data
        status = self.compose("run", "--rm", "migrate", limit=limit, stall=limit)
        migrated = time.time() - t0
        if status != 0:
            return {"status": "failed", "reason": f"migrator exited {status}", "migrator_seconds": round(migrated, 1)}
        if self.compose("--profile", "harness", "up", "-d", "driver", limit=180) != 0:
            raise Stop("agent driver did not start")
        self.discover()
        left = max(10, limit - (time.time() - t0))
        ready = self.supervise(self.tool("ready", ["ready", "--limit", str(int(left))]), limit=left + 30)
        total = time.time() - t0
        code, out = self.docker("inspect", "--format", "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}", self.container("driver"))
        cpu, mem = (out.split() + ["0", "0"])[:2]
        return {"status": "ok" if ready == 0 and total <= limit else "failed", "migrator_seconds": round(migrated, 1),
                "until_ready_seconds": round(total, 1), "limit_seconds": limit, "network": self.t["network"], "serving": self.t["serving"],
                "driver_limits": {"cpus": int(cpu) / 1e9, "memory_mib": int(mem) >> 20, "within": int(cpu) <= 1e9 and 0 < int(mem) <= 1 << 30},
                "reason": f"{total:.0f} s from migrator start to ready"}

    def same_export(self):
        """Refuse to judge a run against an export other than its own: the volume holds only the
        latest export, and the run's copy of the manifest names the one it was made with."""
        mine = self.read_json("export-manifest.json")
        if not mine:
            raise Stop("this run has no export of its own (run the export step first)")
        code, out = self.docker("run", "--rm", "-v", f"{EXPORT_VOLUME}:/export:ro", "--entrypoint", "cat", IMAGE, "/export/manifest.json")
        try:
            current = json.loads(out)
        except ValueError:
            raise Stop("the export volume has no manifest")
        sums = lambda m: {k: v.get("sha256") for k, v in m.get("tables", {}).items()}
        if sums(current) != sums(mine):
            raise Stop("the export volume holds a different export than this run's; results would be meaningless")

    def lost(self):
        self.same_export()
        status = self.supervise(self.tool("lost", ["lost", "--prelude", "/out/prelude.jsonl"], memory=self.mem(3)), limit=420 * self.data, stall=180)
        r = self.read_json("lost.json") or {}
        return {"status": "ok" if status == 0 and r.get("facts_failed") == 0 else "failed", "exit": status,
                "facts_checked": r.get("facts_checked"), "facts_failed": r.get("facts_failed"), "failed": r.get("failed")}

    def restart(self):
        if self.target != "stage5":
            return {"status": "skipped", "reason": "fresh from migration"}
        code = subprocess.run(["docker", "compose", "-p", self.t["project"], "restart", *self.t["app"]],
                              cwd=self.t["dir"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=180).returncode
        status = self.supervise(self.tool("ready", ["ready", "--limit", "150"]), limit=180)
        return {"status": "ok" if code == 0 and status == 0 else "failed"}

    def cpu_sample(self):
        if self.t["serving"] is None:
            self.discover()
        names = [self.container(s) for s in self.t["serving"]] + [self.driver_container()]
        out = {}
        for n in names:
            code, text = self.docker("exec", n, "cat", "/sys/fs/cgroup/cpu.stat", timeout=20)
            if code == 0:
                vals = dict(l.split() for l in text.splitlines() if len(l.split()) == 2)
                out[n] = (time.time(), float(vals.get("usage_usec", 0)), float(vals.get("nr_periods", 0)), float(vals.get("nr_throttled", 0)))
        return out

    def budget(self):
        if self.t["serving"] is None:
            self.discover()
        total_cpu, total_mem = 0.0, 0
        unlimited = []
        for s in self.t["serving"]:
            code, out = self.docker("inspect", "--format", "{{.HostConfig.NanoCpus}} {{.HostConfig.CpuQuota}} {{.HostConfig.CpuPeriod}} {{.HostConfig.Memory}}", self.container(s))
            if code == 0:
                nano, quota, period, mem = (int(x) for x in out.split())
                # `cpus` sets NanoCpus; `cpu_quota`/`cpu_period` express the same limit.
                cpu = nano / 1e9 if nano else (quota / (period or 100000) if quota > 0 else None)
                if cpu is None or mem == 0:
                    unlimited.append(s)
                total_cpu += cpu or 0
                total_mem += mem
        return {"serving_cpus": round(total_cpu, 3), "serving_memory_mib": total_mem >> 20, "limit_cpus": 4.95, "limit_memory_mib": 6336,
                "containers": len(self.t["serving"]), "unlimited": unlimited,
                "within": not unlimited and total_cpu <= 4.95 + 1e-9 and (total_mem >> 20) <= 6336}

    def load_run(self, label, args, limit, measure_window=None):
        t0_file = os.path.join(self.dir, f"t0-{label}")
        if os.path.exists(t0_file):
            os.remove(t0_file)
        samples = {}
        errors = []

        def watch(line):
            m = re.search(r"live t=(\d+)s .*system_errors=([\d.]+)%", line)
            if m and int(m.group(1)) > 40:
                errors.append(float(m.group(2)))
                if len(errors) >= 3 and all(e >= 50 for e in errors[-3:]):
                    raise Stop("system errors at or above 50% for 30 s")

        def sampler():
            while not os.path.exists(t0_file):
                time.sleep(0.5)
                if time.time() - start > limit:
                    return
            t0 = float(open(t0_file).read().strip())
            for tag, offset in measure_window or []:
                delay = t0 + offset - time.time()
                if delay > 0:
                    time.sleep(delay)
                samples[tag] = self.cpu_sample()
        start = time.time()
        th = threading.Thread(target=sampler, daemon=True)
        th.start()
        # The generator busy-polls one thread per --spin (about a core each) and draws Poisson
        # arrivals; see reports/record-0260-floor.
        spin = generator_spin(self.mult)
        gen = ["--spin", str(spin), "--arrivals", GENERATOR["arrivals"]]
        status = self.supervise(self.tool(label, ["load", "--label", label] + args + gen, cpus=str(spin + 1), memory=self.mem(3)),
                                limit=limit, stall=150, on_line=watch)
        th.join(timeout=5)
        cpu = {}
        if "start" in samples and "end" in samples:
            for n, (t1, u1, p1, h1) in samples["end"].items():
                if n in samples["start"]:
                    t0, u0, p0, h0 = samples["start"][n]
                    cpu[n.replace(self.t["project"] + "-", "").replace("-1", "")] = {
                        "cores": round((u1 - u0) / 1e6 / (t1 - t0), 3),
                        "throttled": round((h1 - h0) / (p1 - p0), 3) if p1 > p0 else 0.0}
        return status, cpu

    def load(self):
        self.same_export()
        warm, measure, drain = 30, 120, 30
        status, cpu = self.load_run("load", ["--mult", str(self.mult), "--warm", str(warm), "--measure", str(measure), "--drain", str(drain)],
                                    limit=720, measure_window=[("start", warm), ("end", warm + measure)])
        run = self.read_json("run-load.json") or {}
        s = run.get("summary", {})
        serving = round(sum(v["cores"] for k, v in cpu.items() if "s5driver" not in k and k != "driver"), 2)
        return {"status": "ok" if status == 0 else "failed", "exit": status, "budget": self.budget(), "cpu": cpu,
                "serving_cores_used": serving,
                "summary": {k: s.get(k) for k in ["actions", "system_error_rate", "degraded_rate", "feed_full_page_p95_ms", "post_ok_p95_ms", "schedule_lag_ms"]},
                "generator_cpu": run.get("generator_cpu"), "extras": (run.get("extras") or {}).get("summary")}

    def check(self, label, histories):
        self.same_export()
        hist = ",".join(f"/out/history-{h}.jsonl" for h in histories)
        status = self.supervise(self.tool(f"check-{label}", ["check", "--history", hist, "--target", f"/out/history-{label}.jsonl",
                                                            "--out", f"/out/check-{label}.json"], memory=self.mem(4), cpus="2"), limit=600 * self.data, stall=300)
        r = self.read_json(f"check-{label}.json") or {}
        # Any violation kind fails the step, including outcome lookups (not counted as reads).
        clean = r.get("violations_total") == 0 and not r.get("violation_kinds")
        return {"status": "ok" if status == 0 and clean else "failed", "exit": status,
                "reads_checked": r.get("reads_checked"), "violations": r.get("violations_total"), "kinds": r.get("violation_kinds")}

    def validate_checker(self):
        """Stage 5 only: plant known faults in a copy of the load history and require the
        checker to catch every one of them, as the kind of violation planted."""
        if self.target != "stage5":
            return {"status": "skipped", "reason": "checker validation runs on stage 5"}
        self.same_export()
        if self.supervise(self.tool("mutate", ["mutate", "--history", "/out/history-load.jsonl", "--out", "/out/history-mutated.jsonl",
                                               "--manifest", "/out/mutations.json"], memory="4g"), limit=300) != 0:
            return {"status": "failed", "reason": "mutate failed"}
        if self.supervise(self.tool("check-mutated", ["check", "--history", "/out/history-mutated.jsonl", "--target", "/out/history-mutated.jsonl",
                                                       "--out", "/out/check-mutated.json", "--violations-out", "/out/violations-mutated.jsonl"],
                                    memory="4g", cpus="2"), limit=600) != 0:
            return {"status": "failed", "reason": "check failed"}
        planted = self.read_json("mutations.json") or []
        flags = {}
        with open(os.path.join(self.dir, "violations-mutated.jsonl")) as f:
            for line in f:
                if line.strip():
                    v = json.loads(line)
                    flags.setdefault(v["i"], set()).add(v["kind"])
        by = {}
        for p in planted:
            n, caught, exact = by.get(p["kind"], (0, 0, 0))
            by[p["kind"]] = (n + 1, caught + (p["i"] in flags), exact + bool(flags.get(p["i"], set()) & set(p["expect"])))
        total = [sum(v[i] for v in by.values()) for i in range(3)]
        return {"status": "ok" if total[0] > 0 and total[2] == total[0] else "failed",
                "planted": total[0], "caught": total[1], "caught_as_planted": total[2], "by_kind": by}

    def crash(self):
        if self.target != "stage5":
            return {"status": "skipped", "reason": "the agent target runs the rolling fault test (faults)"}
        self.same_export()
        if self.t["serving"] is None:
            self.discover()
        victims = list(self.t["serving"])
        victim = self.rng.choice(victims)
        kill_at = self.rng.uniform(20, 35)
        t0_file = os.path.join(self.dir, "t0-crash")
        if os.path.exists(t0_file):
            os.remove(t0_file)
        event = {"victim": victim, "kill_offset_s": round(kill_at, 1)}

        def chaos():
            while not os.path.exists(t0_file):
                time.sleep(0.5)
            t0 = float(open(t0_file).read().strip())
            time.sleep(max(0, t0 + kill_at - time.time()))
            event["killed_at"] = time.time()
            code, out = self.docker("kill", "-s", "KILL", self.container(victim))
            self.say(f"CRASH: killed {victim} ({code})")
            time.sleep(5)
            code, out = self.docker("inspect", "--format", "{{.State.Running}}", self.container(victim))
            if out.strip() != "true":
                code, out = self.docker("start", self.container(victim), timeout=120)
                event["restarted_by"] = "coordinator"
            else:
                event["restarted_by"] = "itself"
            event["restarted_at"] = time.time()
            self.say(f"CRASH: {victim} running again ({event['restarted_by']})")
        th = threading.Thread(target=chaos, daemon=True)
        th.start()
        status, _ = self.load_run("crash", ["--mult", str(self.mult), "--warm", "10", "--measure", "60", "--drain", "15", "--seed", "101", "--no-extras"], limit=600)
        th.join(timeout=150)
        with open(os.path.join(self.dir, "crash-event.json"), "w") as f:
            json.dump(event, f, indent=2)
        event["recovery"] = self.recovery(event)
        return {"status": "ok" if status == 0 else "failed", "exit": status, "event": event}

    def volumes(self, name):
        code, out = self.docker("inspect", "--format", '{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}} {{end}}{{end}}', name)
        return out.split() if code == 0 else []

    def faults(self):
        """Rolling faults (FUNCTIONAL-SPEC.md section 5). Each serving container in turn crashes
        (SIGKILL), hangs (docker pause) or loses its storage (its volumes emptied while it runs);
        FAULT_DOWN_S later it is restored: started, unpaused, or, if wiped and not running,
        started on its empty storage. A last container is killed and left down to the end of the
        run, the quiet phase included. Fault times go to fault-events.json, which the generator's
        quiet phase reads to look up the changes acknowledged around each fault."""
        if self.target == "stage5":
            return {"status": "skipped", "reason": "stage 5 does not claim to tolerate faults"}
        self.same_export()
        if self.t["serving"] is None:
            self.discover()
        victims = list(self.t["serving"])
        self.rng.shuffle(victims)
        kinds = ["kill", "pause", "wipe"]
        schedule = [{"victim": v, "kind": kinds[i % 3], "offset_s": FAULT_FIRST_S + i * FAULT_EVERY_S} for i, v in enumerate(victims)]
        schedule.append({"victim": self.rng.choice(victims), "kind": "kill", "offset_s": FAULT_FIRST_S + len(victims) * FAULT_EVERY_S, "left_down": True})
        warm, measure, drain = 10, schedule[-1]["offset_s"] + FAULT_TAIL_S, 15
        t0_file = os.path.join(self.dir, "t0-faults")
        events_file = os.path.join(self.dir, "fault-events.json")
        for f in (t0_file, events_file):
            if os.path.exists(f):
                os.remove(f)
        events = []

        def write_events():
            with open(events_file + ".tmp", "w") as f:
                json.dump([{**e, "at_ms": e["at"] * 1000} for e in events], f, indent=1)
            os.replace(events_file + ".tmp", events_file)

        def running(name):
            return self.docker("inspect", "--format", "{{.State.Running}} {{.State.Paused}}", name)[1].split()[:2] == ["true", "false"]

        def chaos():
            start = time.time()
            while not os.path.exists(t0_file):
                time.sleep(0.2)
                if time.time() - start > 300:
                    return
            time.sleep(0.2)
            m0 = float(open(t0_file).read().strip()) + warm
            for f in schedule:
                time.sleep(max(0, m0 + f["offset_s"] - time.time()))
                name = self.container(f["victim"])
                e = {"victim": f["victim"], "kind": f["kind"], "left_down": f.get("left_down", False)}
                if f["kind"] == "wipe":
                    e["volumes"] = self.volumes(name)
                e["at"] = time.time()
                if f["kind"] == "kill":
                    e["exit"] = self.docker("kill", "-s", "KILL", name)[0]
                elif f["kind"] == "pause":
                    e["exit"] = self.docker("pause", name)[0]
                else:
                    e["exit"] = max([self.docker("run", "--rm", "-v", f"{v}:/v", "alpine:3.20", "sh", "-c", "find /v -mindepth 1 -delete", timeout=120)[0]
                                     for v in e["volumes"]] or [0])
                    e["wipe_seconds"] = round(time.time() - e["at"], 2)
                events.append(e)
                write_events()
                self.say(f"FAULT: {e['kind']} {e['victim']}" + (" (left down)" if e["left_down"] else ""))
                if e["left_down"]:
                    continue
                time.sleep(max(0, e["at"] + FAULT_DOWN_S - time.time()))
                if f["kind"] == "pause":
                    self.docker("unpause", name)
                    e["restored_by"] = "coordinator (unpause)"
                elif running(name):
                    e["restored_by"] = "itself"
                else:
                    self.docker("start", name, timeout=120)
                    e["restored_by"] = "coordinator (start)" + (" on empty storage" if f["kind"] == "wipe" else "")
                e["restored_at"] = time.time()
                write_events()
                self.say(f"FAULT: {e['victim']} restored by {e['restored_by']}")

        th = threading.Thread(target=chaos, daemon=True)
        th.start()
        status, _ = self.load_run("faults", ["--mult", str(self.mult), "--warm", str(warm), "--measure", str(measure), "--drain", str(drain),
                                            "--seed", "102", "--no-extras"], limit=measure + 900)
        th.join(timeout=60)
        # Which parts were serving at the end, before the one left down is started again.
        down_at_end = [v for v in self.t["serving"] if not running(self.container(v))]
        left = [e for e in events if e["left_down"]]
        for e in left:
            self.docker("start", self.container(e["victim"]), timeout=120)
        ready = self.supervise(self.tool("ready", ["ready", "--limit", "120"]), limit=150)
        analysis = self.fault_windows(events, warm, measure)
        analysis.update({"down_at_end": down_at_end, "ready_after_restoring_all": ready == 0})
        with open(os.path.join(self.dir, "faults.json"), "w") as f:
            json.dump({"schedule": schedule, "events": events, "analysis": analysis}, f, indent=1)
        expected_down = sorted({e["victim"] for e in left})
        ok = status == 0 and analysis.get("meets") and sorted(down_at_end) == expected_down and ready == 0
        return {"status": "ok" if ok else "failed", "exit": status, "faults": len(events), "analysis": analysis}

    def fault_windows(self, events, warm, measure):
        """Error rates and read latency per fault: the first second (failures allowed), the rest
        of the time the part is down (error goal applies), and from 5 s after it is restored
        until the next fault (every goal applies again)."""
        path = os.path.join(self.dir, "history-faults.jsonl")
        t0 = float(open(os.path.join(self.dir, "t0-faults")).read().strip()) * 1000
        m0, m1 = t0 + warm * 1000, t0 + (warm + measure) * 1000
        acts = []
        with open(path) as f:
            for line in f:
                h = json.loads(line)
                if h.get("k") == "trace" and "sch" in h and m0 <= h["sch"] < m1:
                    acts.append((h["sch"], (h.get("t") or {}).get("op"), h["o"] not in ("ok", "invalid", "not_found", "forbidden"), h["e"] - h["sch"]))
        acts.sort()
        reads = ("home", "continuation", "direct", "timeline")

        def window(a, b):
            w = [x for x in acts if a <= x[0] < b]
            lat = sorted(x[3] for x in w if x[1] in reads)
            n, e = len(w), sum(x[2] for x in w)
            return {"seconds": round((b - a) / 1000, 1), "actions": n, "system_errors": e, "error_rate": round(e / n, 5) if n else None,
                    "read_p95_ms": round(lat[int(0.95 * (len(lat) - 1))], 3) if lat else None}
        ev = sorted(events, key=lambda e: e["at"])
        out, first = [], []
        for i, e in enumerate(ev):
            at = e["at"] * 1000
            nxt = ev[i + 1]["at"] * 1000 if i + 1 < len(ev) else m1
            back = e.get("restored_at", nxt / 1000) * 1000
            first.append((at, at + 1000))
            r = {"victim": e["victim"], "kind": e["kind"], "first_second": window(at, at + 1000), "down": window(at + 1000, min(back, nxt))}
            if "restored_at" in e:
                r["restored_by"] = e.get("restored_by")
                r["after"] = window(back + 5000, nxt)
            out.append(r)
        outside = [x for x in acts if not any(a <= x[0] < b for a, b in first)]
        n, e = len(outside), sum(x[2] for x in outside)
        bad = [r["victim"] + ":" + r["kind"] for r in out
               if any((r.get(w) or {}).get("error_rate") is not None and r[w]["error_rate"] >= 0.005 for w in ("down", "after"))]
        slow = [r["victim"] + ":" + r["kind"] for r in out if (r.get("after") or {}).get("read_p95_ms") is not None and r["after"]["read_p95_ms"] > 1.0]
        return {"windows": out, "outside_first_seconds": {"actions": n, "system_errors": e, "error_rate": round(e / n, 5) if n else None},
                "windows_over_error_goal": bad, "after_rejoin_read_p95_over_1ms": slow,
                "meets": n > 0 and e / n < 0.005 and not bad}

    def recovery(self, event):
        """Per-second system error rate of the crash run's trace actions; recovery is the first
        second after the restart that starts 5 s with under 1% errors."""
        path = os.path.join(self.dir, "history-crash.jsonl")
        if not os.path.exists(path) or "restarted_at" not in event:
            return None
        per = {}
        with open(path) as f:
            for line in f:
                h = json.loads(line)
                if h.get("k") != "trace":
                    continue
                sec = int(h["e"] / 1000)
                n, e = per.get(sec, (0, 0))
                bad = h["o"] not in ("ok", "invalid", "not_found", "forbidden")
                per[sec] = (n + 1, e + bad)
        killed, restarted = int(event["killed_at"]), int(event["restarted_at"])
        before = [per[s] for s in per if killed - 15 <= s < killed]
        n0, e0 = sum(x[0] for x in before), sum(x[1] for x in before)
        baseline = e0 / n0 if n0 else 0.0
        # Recovered: a 5 s window after the restart whose error rate is back within one
        # percentage point of the 15 s before the kill.
        threshold = baseline + 0.01
        worst = max((per[s][1] / per[s][0] for s in per if s >= killed and per[s][0]), default=0.0)
        errors_after_kill = sum(e for s, (n, e) in per.items() if s >= killed)
        for s in sorted(per):
            if s < restarted:
                continue
            window = [per.get(s + i, (0, 0)) for i in range(5)]
            n = sum(w[0] for w in window)
            e = sum(w[1] for w in window)
            if n > 0 and e / n <= threshold:
                return {"recovered": True, "seconds_after_restart": s - restarted, "seconds_after_kill": s - killed,
                        "baseline_error_rate": round(baseline, 4), "worst_second_error_rate": round(worst, 4), "errors_after_kill": errors_after_kill}
        return {"recovered": False, "baseline_error_rate": round(baseline, 4), "worst_second_error_rate": round(worst, 4), "errors_after_kill": errors_after_kill}

    def scenarios(self):
        self.same_export()
        status = self.supervise(self.tool("scenarios", ["scenarios"]), limit=420, stall=180)
        r = self.read_json("scenarios.json") or {}
        failed = [x["scenario"] for x in r.get("results", []) if x.get("pass") is False]
        inconclusive = [x["scenario"] for x in r.get("results", []) if x.get("pass") is None]
        return {"status": "ok" if status == 0 and not failed else "failed", "passed": r.get("passed"), "of": r.get("scenarios"), "failed": failed, "inconclusive": inconclusive}

    def read_json(self, name):
        try:
            with open(os.path.join(self.dir, name)) as f:
                return json.load(f)
        except (OSError, ValueError):
            return None

    def report(self):
        f = self.facts
        st = f["steps"]
        load = st.get("load", {})
        summ = load.get("summary") or {}
        extras = load.get("extras") or {}
        pf = (extras.get("post_freshness_ms") or {})
        lf = (extras.get("like_freshness_ms") or {})
        cl = self.read_json("check-load.json") or {}
        cc = self.read_json("check-crash.json") or {}
        lost = self.read_json("lost.json") or {}
        sc = self.read_json("scenarios.json") or {}
        crash = (st.get("crash") or {}).get("event") or {}
        gen = load.get("generator_cpu") or {}
        run_load = self.read_json("run-load.json") or {}
        endpoints = (run_load.get("summary") or {}).get("endpoints") or {}
        health = (run_load.get("summary") or {}).get("generator") or {}
        fl = self.read_json("faults.json") or {}
        cf = self.read_json("check-faults.json") or {}

        def ms(x):
            return "–" if x is None else f"{x:.0f} ms"

        def pct(x):
            return "–" if x is None else f"{100 * x:.2f}%"

        def verdict(ok):
            return "–" if ok is None else ("meets" if ok else "**misses**")
        lag = summ.get("schedule_lag_ms") or {}
        def ms3(x):
            return "–" if x is None else f"{x:.3f} ms"
        reads = [("home", "First feed page"), ("continuation", "Next feed page"), ("direct", "Read a post"), ("timeline", "Read an author's posts")]
        rows = [(f"{name}, p95", "≤ 1 ms", f"{ms3(endpoints.get(op, {}).get('p95_ms'))} (p99 {ms3(endpoints.get(op, {}).get('p99_ms'))}, n={endpoints.get(op, {}).get('offered')})",
                 endpoints.get(op, {}).get("p95_ms") is not None and endpoints[op]["p95_ms"] <= 1.0) for op, name in reads]
        rows += [
            ("Post, p95 (acknowledged)", "≤ 100 ms", ms(summ.get("post_ok_p95_ms")), summ.get("post_ok_p95_ms") is not None and summ["post_ok_p95_ms"] <= 100),
            ("New post in followers' feeds, p99", "≤ 5 s", f"{ms(pf.get('p99'))} ({pf.get('samples')} probes, {pf.get('never_seen')} never seen)", pf.get("p99") is not None and pf["p99"] <= 5000 and not pf.get("never_seen")),
            ("Like count visible to others, p99", "≤ 2 s", f"{ms(lf.get('p99'))} ({lf.get('samples')} probes)", lf.get("p99") is not None and lf["p99"] <= 2000 and not lf.get("never_seen")),
            ("Errors (overloaded, unavailable, timed out)", "< 0.5%", f"{pct(summ.get('system_error_rate'))} of {summ.get('actions')}", summ.get("system_error_rate") is not None and summ["system_error_rate"] < 0.005),
            ("Partial or incomplete feed pages", "< 0.5%", pct(summ.get("degraded_rate")), summ.get("degraded_rate") is not None and summ["degraded_rate"] < 0.005),
            ("Sampled visibility and correctness", "no violation", f"{cl.get('violations_total')} of {cl.get('reads_checked')} reads", cl.get("violations_total") == 0),
            ("Outcomes looked up by key (nothing acknowledged lost, nothing failed applied)", "no violation",
             f"{(cl.get('by_stratum') or {}).get('outcome_lookups', {}).get('violations')} of {(cl.get('by_stratum') or {}).get('outcome_lookups', {}).get('checked')} lookups; kinds {json.dumps({k: v for k, v in (cl.get('violation_kinds') or {}).items() if 'change' in k})}",
             not any('change' in k for k in (cl.get("violation_kinds") or {}))),
            ("Migration", "≤ 5 min", (st.get("migrate") or {}).get("reason", "–"), None),
        ]
        lines = [f"# Verification run {self.id}", "",
                 f"Target **{self.target}** at **{self.mult:g}×**; machine time {sum(r.get('seconds', 0) for r in st.values()):.0f} s over the steps below.", "",
                 "## Goals (FUNCTIONAL-SPEC.md section 6)", "", "| Measure | Goal | Measured | |", "|---|---|---|---|"]
        lines += [f"| {a} | {b} | {c} | {verdict(d)} |" for a, b, c, d in rows]
        throttled = (gen.get("nr_throttled") or 0) / gen["nr_periods"] if gen.get("nr_periods") else None
        lines += ["", "## Run validity", "",
                  f"- Generator schedule lag: p50 {ms3(lag.get('p50'))}, p99 {ms3(lag.get('p99'))}, max {ms3(lag.get('max'))}; harness CPU throttled in {pct(throttled)} of periods.",
                  f"- Generator stalls (a second in which an action started more than {health.get('stall_threshold_ms')} ms late): {health.get('stalled_seconds')} of {health.get('seconds')} seconds ({pct(health.get('stalled_fraction'))}).",
                  f"- Serving budget: {json.dumps(load.get('budget'))}.",
                  f"- Serving CPU used in the measurement window: {load.get('serving_cores_used')} cores; per container: " + ", ".join(f"{k} {v['cores']} ({pct(v['throttled'])} throttled)" for k, v in (load.get('cpu') or {}).items()) + ".",
                  f"- Environment at start: {json.dumps({k: v for k, v in (st.get('preflight') or {}).items() if k not in ('status', 'seconds')})}."]
        kinds = cl.get("violation_kinds") or {}
        lines += ["", "## Correctness under load", "",
                  f"- Reads checked against the model: {cl.get('reads_checked')}; reads with violations: {cl.get('violations_total')}; kinds: {json.dumps(kinds)}.",
                  "- Upper bound on the violation rate (95%, rule of three) by stratum:", ""]
        for k, v in sorted((cl.get("by_stratum") or {}).items()):
            if k.startswith("kind:"):
                continue
            b = v.get("violation_rate_upper_95")
            lines.append(f"  - {k}: {v['checked']} checked, {v['violations']} violations" + (f", rate < {100 * b:.3f}%" if b else ""))
        can = extras.get("canaries") or {}
        lines += ["", f"- Canaries: {can.get('run')} run, {can.get('passed')} passed, {can.get('inconclusive')} inconclusive (an action failed with a system error)."]
        for c in can.get("failed") or []:
            if c.get("pass") is False:
                failed = [x["check"] for x in c.get("checks", []) if x.get("pass") is False]
                lines.append(f"  - FAILED {c.get('name')} #{c.get('canary')}: {', '.join(failed)}")
        lines.append(f"- Like-count lag seen in reads of recently liked posts: {json.dumps(cl.get('like_count_lag_ms'))}.")
        vc = st.get("validate-checker") or {}
        if vc.get("planted"):
            lines += ["", f"- Checker validation: {vc.get('caught_as_planted')} of {vc.get('planted')} planted faults caught as the kind planted ({vc.get('caught')} caught at all); by kind: {json.dumps(vc.get('by_kind'))}."]
        lines += ["", "## Nothing lost", "", f"- {lost.get('users_sampled')} users, {lost.get('facts_checked')} facts compared with the export, {lost.get('facts_failed')} mismatches {json.dumps(lost.get('failed'))}.",
                  f"- By kind: {json.dumps(lost.get('checked'))}."]
        rec = crash.get("recovery") or {}
        if (st.get("crash") or {}).get("status") != "skipped":
            lines += ["", "## Random crash", "",
                      f"- Killed **{crash.get('victim')}** {crash.get('kill_offset_s')} s into the run; restarted by {crash.get('restarted_by')}.",
                      f"- Recovery: {json.dumps(rec)}.",
                      f"- Reads checked in the crash run: {cc.get('reads_checked')}; violations: {cc.get('violations_total')} {json.dumps(cc.get('violation_kinds'))}; acknowledged changes looked up afterwards: see by_stratum outcome_lookups in check-crash.json: {json.dumps((cc.get('by_stratum') or {}).get('outcome_lookups'))}."]
        an = fl.get("analysis") or {}
        if an:
            o = an.get("outside_first_seconds") or {}
            lines += ["", "## Rolling faults", "",
                      f"- {len(fl.get('events') or [])} faults, one part at a time (kill, pause, storage wiped while running; each restored {FAULT_DOWN_S} s later), the last kill left down to the end.",
                      f"- Outside the first second after each fault, over the whole phase: {o.get('system_errors')} system errors in {o.get('actions')} actions ({pct(o.get('error_rate'))}).",
                      f"- Goal: in every window (part down; after it rejoined) errors < 0.5%, and after rejoining read p95 ≤ 1 ms: {verdict(an.get('meets'))}.",
                      f"- Windows over the error goal: {an.get('windows_over_error_goal')}; read p95 over 1 ms after rejoining: {an.get('after_rejoin_read_p95_over_1ms')}.",
                      f"- Down at the end (expected: the part left down): {an.get('down_at_end')}; ready after restoring it: {an.get('ready_after_restoring_all')}.",
                      f"- Reads checked in the fault run: {cf.get('reads_checked')}; violations: {cf.get('violations_total')} {json.dumps(cf.get('violation_kinds'))}; outcome lookups: {json.dumps((cf.get('by_stratum') or {}).get('outcome_lookups'))}.",
                      "", "| Part | Fault | First second: errors | Down: errors, read p95 | After rejoin: errors, read p95 | Restored by |", "|---|---|---|---|---|---|"]
            for w in an.get("windows") or []:
                f1, d, a = w.get("first_second") or {}, w.get("down") or {}, w.get("after") or {}
                lines.append(f"| {w['victim']} | {w['kind']} | {f1.get('system_errors')}/{f1.get('actions')} | {pct(d.get('error_rate'))}, {ms3(d.get('read_p95_ms'))} | "
                             f"{pct(a.get('error_rate'))}, {ms3(a.get('read_p95_ms'))} | {w.get('restored_by', 'left down')} |")
        lines += ["", "## Hidden scenarios", "", f"- {sc.get('passed')} of {sc.get('scenarios')} passed, {sc.get('inconclusive', 0)} inconclusive (a setup step failed with a system error)."]
        for x in sc.get("results", []):
            if x.get("pass") is False:
                failed = [c for c in x["checks"] if c.get("pass") is not True]
                lines.append(f"  - FAILED {x['scenario']}: " + "; ".join(c["check"] for c in failed))
        lines += ["", "## Steps", ""]
        for name, r in st.items():
            lines.append(f"- {name}: {r.get('status')} in {r.get('seconds')} s")
        with open(os.path.join(self.dir, "report.md"), "w") as out:
            out.write("\n".join(lines) + "\n")
        return {"status": "ok"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("target", choices=sorted(TARGETS))
    ap.add_argument("--mult", type=float, default=4)
    ap.add_argument("--skip-reseed", action="store_true")
    ap.add_argument("--only", default="")
    ap.add_argument("--resume", default="", help="reuse an existing reports/<id> directory")
    ap.add_argument("--data", type=int, default=1, choices=[1, 2, 4], help="dataset scale (stage 5 fixture laptop-v4-xK)")
    ap.add_argument("--env", action="append", default=[], help="KEY=VALUE for the agent's compose commands (deployment size)")
    args = ap.parse_args()
    r = Run(args.target, args.mult, args.data, dict(kv.split("=", 1) for kv in args.env))
    if args.resume:
        shutil.rmtree(r.dir, ignore_errors=True)
        r.id = args.resume
        r.dir = os.path.join(REPORTS, args.resume)
        r.log = open(os.path.join(r.dir, "run.log"), "a")
        old = r.read_json("facts.json")
        if old:
            r.facts = old
    only = [s for s in args.only.split(",") if s]
    steps = {
        "preflight": r.preflight, "reseed": r.reseed, "driver": r.driver, "export": r.export, "handover": r.handover, "migrate": r.migrate,
        "lost": r.lost, "restart": r.restart, "load": r.load, "check-load": lambda: r.check("load", ["load"]), "validate-checker": r.validate_checker,
        "crash": r.crash,
        "check-crash": lambda: r.check("crash", ["load", "crash"]) if r.target == "stage5" else {"status": "skipped", "reason": "no crash phase: the rolling faults replace it"},
        "faults": r.faults, "check-faults": lambda: r.check("faults", ["load", "faults"]) if r.target != "stage5" else {"status": "skipped"},
        "scenarios": r.scenarios, "report": r.report,
    }
    r.say(f"run {r.id}: reports in {r.dir}")
    with open(os.path.join(REPORTS, ".last-run"), "w") as f:
        f.write(r.id + "\n")
    for name in STEPS:
        if only and name not in only:
            continue
        if name == "reseed" and args.skip_reseed:
            continue
        res = r.step(name, steps[name])
        if res["status"] in ("stopped",) or (res["status"] == "failed" and name in ("preflight", "reseed", "driver", "export", "handover", "migrate", "restart")):
            r.say(f"stopping: {name} {res['status']}")
            r.step("report", r.report)
            return 2
    r.say(f"done in {time.time() - r.started:.0f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
