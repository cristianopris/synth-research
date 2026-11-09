#!/usr/bin/env python3
"""Supervised benchmark steps.

Every bench step (preflight, probe, run, reseed, resume, acceptance) runs under this
supervisor. It
  - checks the environment first and refuses to start a step that cannot succeed
    (WAL archiving broken, pg_wal ballooning, low disk, a leftover bench container);
  - streams the step's output with elapsed-time stamps to the terminal and to
    results/runs/<id>/supervisor.log, so the step can be tailed while it runs;
  - during a run's trace, samples the request history the bench writes as it goes and
    prints the live error rate and latency every 10 s;
  - stops the step early when it is going to fail or time out: a phase over its time
    limit, no output or no completed requests for too long, a statement stuck on a
    shard, a service that exits, restarts or is OOM-killed, or (at 1x) a live error rate
    that already rules out the 0.5% goal;
  - after stopping, kills the bench container, cancels its leftover database
    statements, saves service logs and says how to recover (normally `make reseed`);
  - after a completed run, keeps the run's result files and logs in results/runs/<id>/,
    prints a one-screen summary, appends a row to results/runs/index.tsv and lifts the
    admission fence (`admin resume`).

It never changes what is measured: the bench command, profile, multiplier, trace and
oracle are exactly what `bench run` does on its own.
"""
import argparse
import datetime
import gzip
import json
import os
import queue
import re
import shutil
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUNS = os.path.join(ROOT, "results", "runs")
DBS = ["control", "shard0", "shard1", "shard2", "shard3"]
WORKERS = ["worker0", "worker1", "worker2", "worker3"]
SERVING = DBS + ["pooler", "api"] + WORKERS + ["metrics", "media"]
LOG_SERVICES = ["api"] + WORKERS + DBS + ["pooler"]
# (warm, measure, drain) seconds per bench profile.
PROFILES = {"laptop-v4-quick": (30, 120, 30), "smoke": (30, 60, 30), "laptop-v4": (120, 300, 60), "laptop": (120, 300, 60)}
ERROR_PATTERNS = {
    "panic": r"panicked at|\bpanic\b",
    "fatal": r"\bFATAL\b|\bPANIC\b",
    "error": r"\bERROR\b|\bError\b",
    "deadlock": r"deadlock",
    "serialization": r"could not serialize",
    "moved": r"\bMOVED\b",
    "connection_refused": r"connection refused|Connection refused",
    "out_of_memory": r"out of memory|OOM",
    "timeout": r"timeout|timed out",
    "archive_failed": r"archive command failed",
}
# Known-benign lines, counted separately so real errors stand out.
EXPECTED_PATTERNS = {
    "fenced_overloaded": r"ERROR:\s+OVERLOADED",
    "cleanup_terminated": r"terminating connection due to administrator command",
    "autovacuum_cancelled": r"canceling autovacuum task",
}
PG_WAL_LIMIT = 4 << 30
DISK_FREE_MIN = 30 << 30


def env_float(name, default):
    value = os.environ.get(name)
    return float(value) if value not in (None, "") else default


def compose(*args, timeout=60, check=False):
    """Run `docker compose <args>` in the package; return (status, combined output)."""
    try:
        p = subprocess.run(["docker", "compose", *args], cwd=ROOT, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        if check:
            raise
        return 124, "timed out"
    if check and p.returncode != 0:
        raise RuntimeError(f"docker compose {' '.join(args)} failed: {p.stdout.strip()}")
    return p.returncode, p.stdout


def psql(db, sql, timeout=20):
    status, out = compose("exec", "-T", db, "psql", "-U", "postgres", "-d", "social", "-tAX",
                          "-v", "ON_ERROR_STOP=1", "-c", sql, timeout=timeout)
    return status, out.strip()


def container_ids(services):
    _, out = compose("ps", "-aq", *services, timeout=30)
    return [line for line in out.split() if re.fullmatch(r"[0-9a-f]{12,64}", line)]


def container_states():
    ids = container_ids(SERVING)
    if not ids:
        return {}
    p = subprocess.run(["docker", "inspect", "-f",
                        "{{index .Config.Labels \"com.docker.compose.service\"}}|{{.RestartCount}}|{{.State.Status}}|{{.State.OOMKilled}}",
                        *ids], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=30)
    states = {}
    for line in p.stdout.splitlines():
        parts = line.split("|")
        if len(parts) == 4:
            states[parts[0]] = {"restarts": int(parts[1]), "status": parts[2], "oom": parts[3] == "true"}
    return states


def project_name():
    _, out = compose("config", "--format", "json", timeout=30)
    try:
        return json.loads(out)["name"]
    except (ValueError, KeyError):
        return os.path.basename(ROOT)


class Stop(Exception):
    """Raised inside the supervision loop to stop the step early."""


class Supervisor:
    def __init__(self, kind, label):
        self.kind = kind
        self.started = time.time()
        self.started_utc = datetime.datetime.now(datetime.timezone.utc)
        stamp = self.started_utc.strftime("%Y%m%dT%H%M%SZ")
        self.id = f"{stamp}-{label}"
        self.dir = os.path.join(RUNS, self.id)
        os.makedirs(self.dir, exist_ok=True)
        latest = os.path.join(RUNS, "latest")
        try:
            if os.path.islink(latest) or os.path.exists(latest):
                os.remove(latest)
            os.symlink(self.id, latest)
        except OSError:
            pass
        self.log = open(os.path.join(self.dir, "supervisor.log"), "a", buffering=1)
        self.raw = open(os.path.join(self.dir, "raw.log"), "a", buffering=1)
        self.last_progress = 0.0
        self.outcome = {"id": self.id, "kind": kind, "started_at": self.started_utc.isoformat(), "status": "running"}
        self.name_prefix = f"sup-{os.getpid()}"

    def say(self, message):
        line = f"[{time.time() - self.started:6.0f}s] {message}"
        print(line, flush=True)
        self.log.write(line + "\n")

    def finish(self, status, reason=None, extra=None):
        self.outcome.update({"status": status, "reason": reason,
                             "elapsed_seconds": round(time.time() - self.started, 1)})
        if extra:
            self.outcome.update(extra)
        with open(os.path.join(self.dir, "outcome.json"), "w") as f:
            json.dump(self.outcome, f, indent=1)
        self.say(f"{self.kind} {status}" + (f": {reason}" if reason else "") + f" (see results/runs/{self.id}/)")

    # ---------------------------------------------------------------- environment
    def environment_checks(self, strict=True):
        """Fast checks for failure modes that make a step pointless. Returns problems."""
        problems, notes = [], []
        try:
            load = os.getloadavg()[0]
            notes.append(f"host load {load:.2f}")
            if load > env_float("SUP_MAX_HOST_LOAD", 3.0):
                notes.append("WARNING: host is busy (the Docker VM counts too); latencies may be inflated")
            self.outcome["host_load_1m"] = load
        except OSError:
            pass
        leftovers = subprocess.run(["docker", "ps", "--filter", f"label=com.docker.compose.project={project_name()}",
                                    "--filter", "label=com.docker.compose.oneoff=True", "--format", "{{.Names}}"],
                                   stdout=subprocess.PIPE, text=True, timeout=30).stdout.split()
        if leftovers:
            problems.append(f"one-off containers still running: {' '.join(leftovers)} "
                            f"(another bench step is running, or a stopped one left them: docker kill <name>)")
        states = container_states()
        down = [s for s in SERVING if states.get(s, {}).get("status") != "running"]
        if down:
            problems.append(f"services not running: {' '.join(down)} (make up)")
        for db in DBS:
            if db in down:
                continue
            status, out = psql(db, "SELECT coalesce(last_failed_time > coalesce(last_archived_time,'-infinity'),false),"
                                   "failed_count,(SELECT coalesce(sum(size),0) FROM pg_ls_waldir()) FROM pg_stat_archiver")
            if status != 0:
                problems.append(f"{db}: cannot query ({out[-200:]})")
                continue
            failing, failed, wal = out.split("|")
            if failing == "t":
                problems.append(f"{db}: WAL archiving is failing ({failed} failures); check /archive ownership")
            if int(wal) > PG_WAL_LIMIT:
                problems.append(f"{db}: pg_wal holds {int(wal) >> 20} MiB (limit {PG_WAL_LIMIT >> 20}); WAL is not being recycled")
        if "shard0" not in down:
            status, out = compose("exec", "-T", "shard0", "df", "-Pk", "/var/lib/postgresql", timeout=20)
            try:
                free = int(out.splitlines()[-1].split()[3]) * 1024
                notes.append(f"VM disk free {free >> 30} GiB")
                if free < DISK_FREE_MIN:
                    problems.append(f"Docker VM disk has only {free >> 30} GiB free")
            except (IndexError, ValueError):
                pass
        speed = self.cpu_speed() if self.kind in ("run", "probe") else None
        if speed:
            notes.append(f"VM CPU speed {speed:.0f} MB/s sha256 per CPU-second")
            ref = env_float("SUP_CPU_REFERENCE", 0)
            if ref and speed < 0.85 * ref:
                notes.append(f"WARNING: VM CPU is {100 * (1 - speed / ref):.0f}% slower than the reference "
                             f"{ref:.0f} (host contention: vCPUs on efficiency cores); measurements are not comparable")
        self.say("environment: " + "; ".join(notes) if notes else "environment checked")
        for p in problems:
            self.say(f"environment problem: {p}")
        if problems and strict:
            self.finish("refused", "; ".join(problems))
            sys.exit(2)
        return problems

    def cpu_speed(self):
        """Work done per CPU-second inside the VM (sha256 MB/s, divided by CPU time, so the
        cgroup quota does not matter). It drops when host load pushes the VM's vCPUs onto
        efficiency cores, which lowers every capped service's real capacity."""
        status, out = compose("run", "--rm", "--no-deps", "-T", "--name", f"{self.name_prefix}-cpu", "--entrypoint", "sh",
                              "admin", "-c", "openssl speed -seconds 1 -bytes 16384 sha256 2>/dev/null | tail -1", timeout=60)
        m = re.search(r"sha256\s+([0-9.]+)k", out)
        if not m:
            return None
        speed = float(m.group(1)) / 1000
        self.outcome["vm_cpu_sha256_mbps"] = round(speed)
        return speed

    def fresh_services(self):
        """Restart the application services so a run starts from the same process state,
        as it starts from the same data: a previous overloaded run can leave the API near
        its memory limit (retained TLS/connection memory), and the next run then collapses."""
        if os.environ.get("SUP_RESTART", "1") == "0":
            self.say("service restart skipped (SUP_RESTART=0)")
            return
        before = self.api_memory()
        app = ["pooler", "api"] + WORKERS + ["metrics", "media"]
        compose("restart", *app, timeout=120, check=True)
        deadline = time.time() + 120
        while time.time() < deadline:
            status, _ = compose("run", "--rm", "--no-deps", "-T", "--name", f"{self.name_prefix}-ready", "admin",
                                "verify-ready", timeout=60)
            if status == 0:
                break
            time.sleep(2)
        else:
            self.finish("refused", "services did not become ready within 120 s after restart")
            sys.exit(2)
        self.say(f"restarted {', '.join(app)} (api memory before {before} MiB, after {self.api_memory()} MiB)")

    def api_memory(self):
        status, out = compose("exec", "-T", "api", "cat", "/sys/fs/cgroup/memory.current", timeout=20)
        return int(out.strip()) >> 20 if status == 0 and out.strip().isdigit() else None

    def prune_archives(self):
        """Archived WAL from earlier datasets is never replayed; keep the volumes small."""
        if os.environ.get("SUP_PRUNE", "1") == "0":
            self.say("archive pruning skipped (SUP_PRUNE=0)")
            return
        freed = 0
        for db in DBS:
            status, out = compose("exec", "-T", db, "sh", "-c",
                                  "du -sk /archive | cut -f1; find /archive -maxdepth 1 -type f -mmin +2 -delete; du -sk /archive | cut -f1",
                                  timeout=120)
            nums = [int(x) for x in out.split() if x.isdigit()]
            if status == 0 and len(nums) == 2:
                freed += (nums[0] - nums[1]) * 1024
        self.say(f"pruned archived WAL of earlier datasets: {freed >> 20} MiB")

    # ---------------------------------------------------------------- stopping
    def cancel_statements(self):
        """Cancel statements left running by a killed bench/admin client (role postgres)."""
        sql = ("SELECT count(*) FROM (SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE usename='postgres' "
               "AND backend_type='client backend' AND pid<>pg_backend_pid() AND state<>'idle') s")
        for db in DBS:
            psql(db, sql)
        time.sleep(3)
        sql = ("SELECT count(*) FROM (SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename='postgres' "
               "AND backend_type='client backend' AND pid<>pg_backend_pid() AND state<>'idle' "
               "AND query_start < now()-interval '3 seconds') s")
        for db in DBS:
            status, out = psql(db, sql)
            if status == 0 and out not in ("", "0"):
                self.say(f"{db}: terminated {out} leftover statement(s)")

    def kill_containers(self):
        names = subprocess.run(["docker", "ps", "-a", "--filter", f"name={self.name_prefix}", "--format", "{{.Names}}"],
                               stdout=subprocess.PIPE, text=True, timeout=30).stdout.split()
        for name in names:
            subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=60)

    def save_logs(self):
        """Service logs since the step started, gzipped, plus a count of error lines."""
        since = self.started_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
        logs = os.path.join(self.dir, "logs")
        os.makedirs(logs, exist_ok=True)
        counts = {}
        for service in LOG_SERVICES:
            _, out = compose("logs", "--no-color", "--since", since, service, timeout=120)
            with gzip.open(os.path.join(logs, f"{service}.log.gz"), "wt") as f:
                f.write(out)
            found, benign = {}, {}
            for line in out.splitlines():
                known = next((k for k, pattern in EXPECTED_PATTERNS.items() if re.search(pattern, line)), None)
                if known:
                    benign[known] = benign.get(known, 0) + 1
                    continue
                for kind, pattern in ERROR_PATTERNS.items():
                    if re.search(pattern, line):
                        found[kind] = found.get(kind, 0) + 1
            if found:
                counts[service] = found
            if benign:
                self.outcome.setdefault("log_expected_lines", {})[service] = benign
        states = container_states()
        with open(os.path.join(logs, "containers.json"), "w") as f:
            json.dump(states, f, indent=1)
        self.outcome["log_error_lines"] = counts
        if counts:
            self.say("log lines matching error patterns: " + "; ".join(
                f"{s} " + ",".join(f"{k}={v}" for k, v in c.items()) for s, c in counts.items()))
        else:
            self.say("logs: no error-pattern lines")
        return counts

    def live_cpu(self):
        """One line of per-service CPU (cores) from docker stats, for the live tail."""
        ids = container_ids(SERVING)
        p = subprocess.run(["docker", "stats", "--no-stream", "--format",
                            "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}", *ids], stdout=subprocess.PIPE, text=True, timeout=30)
        parts = []
        for line in p.stdout.splitlines():
            try:
                name, cpu, mem = line.split("|")
                m = re.search(r"-(\w+)-\d+$", name)
                used, _, limit = mem.partition(" / ")
                parts.append(f"{m.group(1) if m else name} {float(cpu.rstrip('%')) / 100:.2f}c {used.replace('iB', '')}/{limit.replace('iB', '')}")
            except ValueError:
                pass
        if parts:
            self.say("live cpu (cores) and memory: " + ", ".join(parts))

    def dataset_state_hint(self):
        status, out = psql("control", "SELECT configuration FROM dataset_config WHERE singleton")
        try:
            config = json.loads(out)
        except ValueError:
            return "check `make status` and `make logs`"
        if config.get("seed_incomplete"):
            return "dataset is an incomplete seed: run `make reseed`"
        if config.get("admission_fenced") or config.get("workers_paused"):
            return "admission is fenced: run `make reseed` (always safe) or `make resume` (only after a completed run)"
        return "dataset is open; `make preflight` to confirm"

    # ---------------------------------------------------------------- supervised process
    def supervise(self, args, total_limit, stall_limit, phases=None, monitor=None, on_tick=None):
        """Run a command, stream its output, enforce limits. Returns its exit status."""
        cmd = ["docker", "compose", *args]
        self.say("$ " + " ".join(cmd))
        proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        lines = queue.Queue()

        def reader():
            for line in proc.stdout:
                lines.put(line.rstrip("\n"))
            lines.put(None)

        threading.Thread(target=reader, daemon=True).start()
        began = time.time()
        last_output = began
        last_tick = 0.0
        done = False
        try:
            while not done:
                try:
                    line = lines.get(timeout=1)
                except queue.Empty:
                    line = ""
                if line is None:
                    done = True
                elif line:
                    last_output = time.time()
                    self.raw.write(f"[{last_output - self.started:6.0f}s] {line}\n")
                    progress = line.startswith("oracle progress")
                    if progress and last_output - self.last_progress < 10:
                        pass  # every line is in raw.log; the console gets one every 10 s
                    elif not line.startswith(" Container "):
                        if progress:
                            self.last_progress = last_output
                            m = re.search(r'"checked_viewers":(\d+)', line)
                            line = f"oracle progress: {m.group(1) if m else '?'} viewers checked, pass so far: {'true' in line.split('pass_so_far')[-1][:8]}"
                        self.say(line[:400] + (" …" if len(line) > 400 else ""))
                    if phases:
                        phases.observe(line)
                now = time.time()
                if now - began > total_limit:
                    raise Stop(f"step exceeded its {total_limit:.0f}s limit")
                quiet_ok = phases.quiet_allowed() if phases else False
                if not quiet_ok and now - last_output > stall_limit:
                    raise Stop(f"no output for {now - last_output:.0f}s (limit {stall_limit:.0f}s)")
                if phases:
                    phases.enforce()
                if now - last_tick >= 10:
                    last_tick = now
                    if on_tick:
                        on_tick()
            proc.wait(timeout=30)
            return proc.returncode
        except Stop as stop:
            self.say(f"STOPPING EARLY: {stop}")
            self.kill_containers()
            try:
                proc.terminate()
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill()
            if monitor:
                monitor.stop()
            self.cancel_statements()
            raise


class Phases:
    """Tracks bench run phases from its `phase <name>: Ns` lines and enforces per-phase limits."""
    ORDER = ["reseed", "trace", "oracle", "history"]

    def __init__(self, sup, limits, on_enter=None):
        self.sup = sup
        self.limits = limits
        self.on_enter = on_enter or (lambda phase: None)
        self.index = 0
        self.entered = time.time()
        self.seconds = {}

    @property
    def current(self):
        return self.ORDER[self.index] if self.index < len(self.ORDER) else "finishing"

    def observe(self, line):
        m = re.match(r"phase (\w+): (\d+)s", line)
        if m and m.group(1) in self.ORDER:
            self.seconds[m.group(1)] = int(m.group(2))
            self.index = self.ORDER.index(m.group(1)) + 1
            self.entered = time.time()
            self.sup.say(f"--- entering {self.current} (limit {self.limits.get(self.current, 0):.0f}s)")
            self.on_enter(self.current)

    def quiet_allowed(self):
        # The trace prints nothing; its liveness comes from the request history instead.
        return self.current == "trace"

    def enforce(self):
        limit = self.limits.get(self.current)
        if limit and time.time() - self.entered > limit:
            raise Stop(f"phase {self.current} exceeded its {limit:.0f}s limit")


class TraceMonitor:
    """Samples the history file the bench appends to during the trace (one JSON line per
    completed request) from a small helper container, every 10 s."""
    PATTERN = re.compile(r'"phase":"(\w+)","schedule_delay_ms":([-0-9.eE+]+),"latency_ms":([-0-9.eE+]+),"status":(\d+)')
    # The bench appends ~25 MB/s of history at 2x. Its page cache is charged to the bench
    # container, whose 1 GiB cap it fills in under a minute; the reclaim stall then freezes
    # the load generator for ~2 s and it fires the overdue requests in one burst (stage 5,
    # 2x run [run reference]). Writing the file back and dropping its cache every 10 s, from here,
    # keeps the generator out of reclaim without touching the bench or the measured services.
    SCRIPT = r'''f="$1"; while :; do sleep 10
if [ -f "$f" ]; then echo "SAMPLE_BEGIN $(stat -c %s "$f")"
tail -c 24000000 "$f" | sed 1d | grep -oE '"phase":"[a-z]+","schedule_delay_ms":[-0-9.eE+]+,"latency_ms":[-0-9.eE+]+,"status":[0-9]+'
echo SAMPLE_END
dd if=/dev/null of="$f" oflag=nocache conv=notrunc,fdatasync count=0 2>/dev/null
else echo SAMPLE_NOFILE; fi; done'''

    def __init__(self, sup, history_file, multiplier, warm, measure):
        self.sup = sup
        self.file = history_file
        self.multiplier = multiplier
        self.warm, self.measure = warm, measure
        self.samples = []
        self.proc = None
        self.lock = threading.Lock()
        self.started = None
        self.bad_streak = 0
        self.stall_streak = 0
        self.last_size = None
        self.reason = None

    def start(self):
        self.started = time.time()
        name = f"{self.sup.name_prefix}-monitor"
        cmd = ["docker", "compose", "run", "--rm", "--no-deps", "-T", "--name", name, "--entrypoint", "sh",
               "admin", "-c", self.SCRIPT, "sh", self.file]
        self.proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, bufsize=1)
        threading.Thread(target=self._read, daemon=True).start()

    def stop(self):
        if self.proc and self.proc.poll() is None:
            subprocess.run(["docker", "rm", "-f", f"{self.sup.name_prefix}-monitor"], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, timeout=60)
            self.proc.terminate()

    def _read(self):
        rows, size = [], None
        for line in self.proc.stdout:
            line = line.strip()
            if line.startswith("SAMPLE_BEGIN"):
                rows, size = [], int(line.split()[1])
            elif line == "SAMPLE_END":
                self._evaluate(size, rows)
            elif line == "SAMPLE_NOFILE":
                self._evaluate(None, [])
            else:
                m = self.PATTERN.search(line)
                if m:
                    rows.append((m.group(1), float(m.group(3)), int(m.group(4))))

    def _evaluate(self, size, rows):
        elapsed = time.time() - self.started
        n = len(rows)
        errors = sum(1 for _, _, s in rows if s == 0 or s == 429 or s >= 500)
        rate = errors / n if n else 0.0
        lat = sorted(l for _, l, _ in rows)
        p = (lambda q: lat[min(len(lat) - 1, int(q * (len(lat) - 1) + 0.5))]) if lat else (lambda q: float("nan"))
        statuses = {}
        for _, _, s in rows:
            statuses[s] = statuses.get(s, 0) + 1
        phase = rows[-1][0] if rows else "-"
        grew = None if size is None or self.last_size is None else size - self.last_size
        self.last_size = size if size is not None else self.last_size
        sample = {"t": round(elapsed), "phase": phase, "window": n, "error_rate": rate,
                  "p50_ms": p(0.5), "p95_ms": p(0.95), "statuses": statuses, "bytes": size}
        with self.lock:
            self.samples.append(sample)
        self.sup.say(f"live {phase:<7} window {n:5d} req  errors {100 * rate:5.1f}%  p50 {sample['p50_ms']:7.1f} ms  "
                     f"p95 {sample['p95_ms']:7.1f} ms  statuses {json.dumps(statuses, sort_keys=True)}")
        trace_active = elapsed < self.warm + self.measure
        # Liveness: the history must keep growing while requests are being offered.
        if trace_active and elapsed > 25:
            self.stall_streak = self.stall_streak + 1 if (grew is not None and grew <= 0) or size is None else 0
            if self.stall_streak >= 2:
                self.reason = "no completed requests for 20 s during the trace"
        # Error rate: a broken system at any multiplier; at 1x, a run that already misses the goal.
        abort_rate = env_float("SUP_ABORT_ERROR_RATE", 0.8 if self.multiplier > 1 else 0.5)
        stop_rate = env_float("SUP_STOP_ERROR_RATE", 0.05 if self.multiplier == 1 else 1.01)
        if n >= 50 and elapsed > 20 and (rate >= abort_rate or (phase == "measure" and rate >= stop_rate)):
            self.bad_streak += 1
        else:
            self.bad_streak = 0
        if self.bad_streak >= 3 and not self.reason:
            self.reason = (f"live error rate {100 * rate:.1f}% for 30 s "
                           f"({'system failing' if rate >= abort_rate else 'the 0.5% error goal is already out of reach'})")

    def check(self):
        if self.reason:
            raise Stop(self.reason)


# -------------------------------------------------------------------- steps
def bench_env(args):
    return ["-e", f"ORACLE_SAMPLE_VIEWERS={args.oracle_viewers}", "-e", "ORACLE_SAMPLE_SEED=42", "-e", "ALLOW_NONSTANDARD_VM"]


def step_checks(args):
    sup = Supervisor("checks", "checks")
    problems = sup.environment_checks(strict=False)
    sup.finish("problems" if problems else "ok", "; ".join(problems) or None)
    return 1 if problems else 0


def step_preflight(args):
    sup = Supervisor("preflight", f"preflight-{args.profile}")
    sup.environment_checks()
    status = sup.supervise(["run", "--rm", "--no-deps", "--name", f"{sup.name_prefix}-bench", *bench_env(args),
                            "bench", "preflight", "--profile", args.profile], total_limit=90, stall_limit=60)
    sup.finish("ok" if status == 0 else "failed", None if status == 0 else f"exit {status}")
    return status


def copy_results(sup, names):
    api = container_ids(["api"])
    if not api:
        sup.say("api container not found; results not copied (make results)")
        return
    for name in names:
        dest = os.path.join(sup.dir, name)
        p = subprocess.run(["docker", "cp", f"{api[0]}:/results/{name}", dest], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, timeout=120)
        if p.returncode == 0 and os.path.getsize(dest) > (1 << 20):
            with open(dest, "rb") as src, gzip.open(dest + ".gz", "wb") as dst:
                shutil.copyfileobj(src, dst)
            os.remove(dest)


def step_probe(args):
    sup = Supervisor("probe", f"probe-m{args.multiplier:g}")
    sup.environment_checks()
    try:
        status = sup.supervise(["run", "--rm", "--no-deps", "--name", f"{sup.name_prefix}-bench", *bench_env(args),
                                "bench", "probe", "--profile", args.profile, "--multiplier", f"{args.multiplier:g}",
                                "--seconds", f"{args.seconds:g}"],
                               total_limit=args.seconds + env_float("SUP_PROBE_SLACK", 90), stall_limit=args.seconds + 45)
    except Stop as stop:
        sup.save_logs()
        sup.finish("stopped", str(stop), {"hint": sup.dataset_state_hint()})
        return 3
    copy_results(sup, ["probe-summary.json", "benchmark-probe-0.json", "services-probe-0.jsonl"])
    sup.save_logs()
    sup.finish("ok" if status == 0 else "failed", None if status == 0 else f"exit {status}")
    return status


def step_reseed(args, sup=None):
    sup = sup or Supervisor("reseed", f"reseed-{args.fixture}")
    sup.environment_checks()
    sup.prune_archives()
    try:
        status = sup.supervise(["run", "--rm", "--no-deps", "--name", f"{sup.name_prefix}-admin", "admin",
                                "reset-seed", "--fixture", args.fixture, "--drain-only"],
                               total_limit=env_float("SUP_RESEED_LIMIT", 300), stall_limit=150,
                               on_tick=lambda: stuck_statement_check(sup, 150))
    except Stop as stop:
        sup.save_logs()
        sup.finish("stopped", str(stop), {"hint": sup.dataset_state_hint()})
        return 3
    sup.finish("ok" if status == 0 else "failed", None if status == 0 else f"exit {status}; {sup.dataset_state_hint()}")
    return status


def resume(sup):
    """Lift the fence a completed run leaves behind. Returns (status, reason)."""
    try:
        status = sup.supervise(["run", "--rm", "--no-deps", "--name", f"{sup.name_prefix}-resume", "admin", "resume"],
                               total_limit=env_float("SUP_RESUME_LIMIT", 180), stall_limit=120)
    except Stop as stop:
        return 3, f"resume stopped: {stop}; run `make reseed`"
    return status, None if status == 0 else f"resume exited {status}; run `make reseed`"


def step_resume(args):
    sup = Supervisor("resume", "resume")
    status, reason = resume(sup)
    sup.finish("ok" if status == 0 else "failed", reason)
    return status


def step_acceptance(args):
    sup = Supervisor("acceptance", "acceptance")
    sup.environment_checks()
    deadline = time.time() + env_float("SUP_ACCEPTANCE_LIMIT", 240)
    results = {}
    for suite in ["api-acceptance", "paging-acceptance", "api-contract-acceptance"]:
        try:
            status = sup.supervise(["run", "--rm", "--no-deps", "--name", f"{sup.name_prefix}-{suite}", "bench", suite],
                                   total_limit=max(1, deadline - time.time()), stall_limit=150)
        except Stop as stop:
            results[suite] = f"stopped: {stop}"
            break
        results[suite] = "pass" if status == 0 else f"fail (exit {status})"
        if status != 0:
            break
    sup.save_logs()
    ok = all(v == "pass" for v in results.values()) and len(results) == 3
    sup.finish("ok" if ok else "failed", None if ok else json.dumps(results),
               {"suites": results, "note": "the suites change the dataset; the next `make run` reseeds"})
    return 0 if ok else 1


def stuck_statement_check(sup, limit):
    for db in DBS[1:]:
        status, out = psql(db, "SELECT coalesce(extract(epoch FROM max(now()-query_start))::int,0), "
                               "left(max(query) FILTER (WHERE now()-query_start>interval '1 second'),120) "
                               "FROM pg_stat_activity WHERE state='active' AND usename='postgres' "
                               "AND backend_type='client backend' AND pid<>pg_backend_pid()", timeout=15)
        if status == 0 and out:
            seconds, _, query = out.partition("|")
            if seconds.isdigit() and int(seconds) > limit:
                raise Stop(f"{db}: one statement has been running {seconds}s: {query}")


def step_run(args):
    warm, measure, drain = PROFILES[args.profile]
    m = args.multiplier
    sup = Supervisor("run", f"run-{args.profile}-m{m:g}")
    sup.outcome.update({"profile": args.profile, "multiplier": m})
    sup.environment_checks()
    sup.fresh_services()
    sup.prune_archives()
    limits = {"reseed": env_float("SUP_RESEED_LIMIT", 240), "trace": warm + measure + drain + 60,
              "oracle": env_float("SUP_ORACLE_LIMIT", 180), "history": 90 + 60 * m, "finishing": 60}
    total = env_float("SUP_RUN_LIMIT", 540 if m <= 1 else 720)
    monitor = TraceMonitor(sup, f"/results/history-{args.profile}-0.jsonl", m, warm, measure)

    def entered(phase):
        if phase == "trace":
            monitor.start()
        elif monitor.proc:
            monitor.stop()

    phases = Phases(sup, limits, on_enter=entered)
    # The bench prints nothing until the reseed phase ends; the trace starts right after.
    phases_ticks = {"n": 0}

    def tick():
        phases_ticks["n"] += 1
        if phases.current == "reseed" and phases_ticks["n"] % 2 == 0:
            stuck_statement_check(sup, 150)
        if phases.current == "trace":
            monitor.check()
            if phases_ticks["n"] % 3 == 1:
                sup.live_cpu()
        if phases_ticks["n"] % 3 == 0:
            for service, state in container_states().items():
                base = sup.outcome.setdefault("containers_at_start", {}).get(service)
                if base and (state["restarts"] > base["restarts"] or state["status"] != "running" or state["oom"]):
                    raise Stop(f"service {service} is {state['status']} (restarts {state['restarts']}, oom {state['oom']})")

    sup.outcome["containers_at_start"] = container_states()
    sup.outcome["phase_limits"] = limits
    sup.outcome["total_limit"] = total
    try:
        status = sup.supervise(["run", "--rm", "--no-deps", "--name", f"{sup.name_prefix}-bench", *bench_env(args),
                                "bench", "run", "--profile", args.profile, "--multiplier", f"{m:g}"],
                               total_limit=total, stall_limit=150, phases=phases, monitor=monitor, on_tick=tick)
    except Stop as stop:
        monitor.stop()
        sup.save_logs()
        sup.finish("stopped", str(stop), {"phase": phases.current, "phase_seconds": phases.seconds,
                                          "live_samples": monitor.samples, "hint": sup.dataset_state_hint()})
        append_index(sup, None)
        return 3
    monitor.stop()
    p = args.profile
    copy_results(sup, [f"{k}-{p}-0.json" for k in ["benchmark", "gates", "oracle", "history-oracle", "live-history",
                                                   "phases", "fixture", "freshness"]]
                 + [f"summary-{p}.json", f"services-{p}-0.jsonl"])
    sup.save_logs()
    sup.outcome.update({"phase_seconds": phases.seconds, "live_samples": monitor.samples})
    if status != 0:
        sup.finish("failed", f"bench exited {status}; {sup.dataset_state_hint()}")
        append_index(sup, None)
        return status
    summary = summarize(sup)
    append_index(sup, summary)
    if args.no_resume:
        sup.finish("completed", "admission left fenced (--no-resume)", {"summary": summary})
        return 0
    sup.say("lifting the admission fence the run leaves behind (admin resume)")
    status, reason = resume(sup)
    sup.finish("completed" if status == 0 else "completed-fenced", reason, {"summary": summary})
    return status


def load(sup, name):
    path = os.path.join(sup.dir, name)
    try:
        if os.path.exists(path):
            with open(path) as f:
                return json.load(f)
        with gzip.open(path + ".gz", "rt") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def summarize(sup):
    p = sup.outcome["profile"]
    b = load(sup, f"benchmark-{p}-0.json") or {}
    g = load(sup, f"gates-{p}-0.json") or {}
    gates = g.get("gates", {})
    ends = b.get("endpoints", {})
    offered = sum(e.get("offered", 0) for e in ends.values())
    errors = sum(e.get("errors", 0) for e in ends.values())
    positive = [(s.get("shard"), st.get("stage"), st.get("least_squares_backlog_per_second"), st.get("peak"))
                for s in g.get("backlog", []) for st in s.get("stages", []) if not st.get("nonpositive_growth")]

    def obs(key):
        v = gates.get(key, {})
        return {"observed": v.get("observed"), "limit": v.get("limit"), "pass": v.get("pass")}

    verdicts = {}
    for name in ["oracle", "history-oracle", "live-history"]:
        d = load(sup, f"{name}-{p}-0.json") or {}
        verdicts[name] = d.get("pass")
    s = {
        "trace_hash": b.get("trace_hash"), "multiplier": b.get("multiplier"),
        "requests": offered, "errors": errors, "error_rate": obs("error_rate"),
        "partial_feed_rate": obs("partial_feed_rate"), "full_feed_p95_ms": obs("full_feed_p95_ms"),
        "post_create_p95_ms": obs("post_create_p95_ms"), "push_final_recipient_p99_ms": obs("push_final_recipient_p99_ms"),
        "counter_p99_ms": obs("counter_p99_ms"), "bounded_backlog": gates.get("bounded_backlog", {}).get("pass"),
        "positive_backlog_slopes": positive, "verdicts": verdicts,
        "endpoints": {op: {k: e.get(k) for k in ["offered", "errors", "p50_ms", "p95_ms", "status_counts"]} for op, e in ends.items()},
    }
    fmt = lambda v: "-" if v is None else (f"{v:.4f}" if isinstance(v, float) and v < 1 else (f"{v:.1f}" if isinstance(v, float) else str(v)))
    sup.say("=" * 78)
    sup.say(f"run {sup.id}  trace {str(s['trace_hash'])[:12]}…  multiplier {s['multiplier']}")
    sup.say(f"errors {errors}/{offered}  " + "  ".join(
        f"{k} {fmt(s[k]['observed'])} [{'pass' if s[k]['pass'] else 'FAIL'}]" for k in
        ["error_rate", "partial_feed_rate", "full_feed_p95_ms", "post_create_p95_ms",
         "push_final_recipient_p99_ms", "counter_p99_ms"]))
    sup.say(f"bounded backlog {'pass' if s['bounded_backlog'] else 'FAIL'}: {len(positive)} positive slope(s)"
            + (f", max {max(x[2] or 0 for x in positive):.4f}/s, max peak {max(x[3] or 0 for x in positive):.0f}" if positive else ""))
    sup.say("oracle " + ", ".join(f"{k} {'pass' if v else 'FAIL'}" for k, v in verdicts.items()))
    sup.say("phases " + json.dumps(sup.outcome.get("phase_seconds", {})))
    for op, e in sorted(s["endpoints"].items()):
        sup.say(f"  {op:<13}{e['offered'] or 0:>7}{e['errors'] or 0:>7}  p50 {fmt(e['p50_ms']):>8}  p95 {fmt(e['p95_ms']):>8}  {json.dumps(e['status_counts'])}")
    sup.say("=" * 78)
    with open(os.path.join(sup.dir, "summary.json"), "w") as f:
        json.dump(s, f, indent=1)
    return s


def append_index(sup, s):
    path = os.path.join(RUNS, "index.tsv")
    new = not os.path.exists(path)
    with open(path, "a") as f:
        if new:
            f.write("id\tstatus\tmultiplier\ttrace_hash\terror_rate\tfeed_p95_ms\tpost_p95_ms\tpush_p99_ms\tcounter_p99_ms\tbacklog\toracle\thost_load\tvm_cpu_mbps\tnote\n")
        if s:
            row = [sup.id, "completed", s["multiplier"], (s["trace_hash"] or "")[:12],
                   s["error_rate"]["observed"], s["full_feed_p95_ms"]["observed"], s["post_create_p95_ms"]["observed"],
                   s["push_final_recipient_p99_ms"]["observed"], s["counter_p99_ms"]["observed"],
                   "pass" if s["bounded_backlog"] else f"fail({len(s['positive_backlog_slopes'])})",
                   "pass" if all(s["verdicts"].values()) else "FAIL",
                   sup.outcome.get("host_load_1m"), sup.outcome.get("vm_cpu_sha256_mbps"), ""]
        else:
            row = [sup.id, sup.outcome.get("status", "stopped"), sup.outcome.get("multiplier", ""), "", "", "", "", "", "", "", "",
                   sup.outcome.get("host_load_1m"), sup.outcome.get("vm_cpu_sha256_mbps"), str(sup.outcome.get("reason", ""))[:200]]
        f.write("\t".join("" if v is None else str(v) for v in row) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="step", required=True)
    for name in ["checks", "preflight", "probe", "run", "reseed", "resume", "acceptance"]:
        p = sub.add_parser(name)
        p.add_argument("--profile", default="laptop-v4-quick")
        p.add_argument("--fixture", default="laptop-v4")
        p.add_argument("--multiplier", type=float, default=1.0)
        p.add_argument("--seconds", type=float, default=30.0)
        p.add_argument("--oracle-viewers", default="300")
        p.add_argument("--no-resume", action="store_true")
    args = parser.parse_args()
    if args.step in ("probe", "run") and args.profile not in PROFILES:
        parser.error(f"unknown profile {args.profile}")
    steps = {"checks": step_checks, "preflight": step_preflight, "probe": step_probe, "run": step_run,
             "reseed": step_reseed, "resume": step_resume, "acceptance": step_acceptance}
    sys.exit(steps[args.step](args))


if __name__ == "__main__":
    main()
