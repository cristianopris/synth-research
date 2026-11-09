#!/usr/bin/env python3
"""Isolated-project monitor recovery; critical latch is injected, disk is not filled."""
import datetime
import json
import os
from pathlib import Path
import signal
import subprocess
import time

docker = os.environ["DOCKER"]
project = os.environ["TEST_PROJECT"]
monitor = int(os.environ["HOST_MONITOR_PID"])
folder = Path(os.environ.get("HOST_STORAGE_DIR", "/tmp/synth-social-host-input"))
result = Path(os.environ.get("RESULT_DIR", "exports/storage-monitor-next"))
result.mkdir(parents=True, exist_ok=True)

def dc(*args):
    return subprocess.check_output([docker, "compose", "-p", project, *args], text=True).strip()

def query(service, sql):
    return dc("exec", "-T", service, "psql", "-X", "-U", "postgres", "-d", "social", "-v", "ON_ERROR_STOP=1", "-Atc", sql)

def wait(sql, service="shard0"):
    end = time.monotonic() + 30
    while time.monotonic() < end:
        if query(service, sql) == "t":
            return
        time.sleep(.5)
    raise AssertionError(sql)

def rejected():
    assert query("shard0", "SELECT NOT admission_fenced FROM feed_state") == "t"
    query("shard0", """DO $$ DECLARE a uuid; ep bigint; k uuid:=uuidv7(); before_row jsonb; response jsonb; old record;
    BEGIN
      SELECT u.id,f.epoch,to_jsonb(u) INTO a,ep,before_row FROM users u JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(u.id) AND f.state='ACTIVE' WHERE u.state='ACTIVE' LIMIT 1;
      response:=api_mutate(a,ep,'profile',k,'{"display_name":"must-not-write-storage"}');
      IF response->>'status' IS DISTINCT FROM '429' THEN RAISE EXCEPTION 'new mutation not rejected: %',response; END IF;
      IF (SELECT to_jsonb(u) FROM users u WHERE id=a) IS DISTINCT FROM before_row OR EXISTS(SELECT 1 FROM request_results WHERE request_key=k) THEN RAISE EXCEPTION 'rejected storage mutation changed authority'; END IF;
      SELECT r.*,f.epoch INTO old FROM request_results r JOIN bucket_fences f ON f.namespace=r.owner_namespace AND f.bucket=r.owner_bucket AND f.state='ACTIVE' WHERE r.operation='profile' AND r.response->'body' ? 'display_name' LIMIT 1;
      IF NOT FOUND THEN RAISE EXCEPTION 'committed retry fixture missing'; END IF;
      IF api_mutate(old.actor_id,old.epoch,'profile',old.request_key,jsonb_build_object('display_name',old.response->'body'->>'display_name')) IS DISTINCT FROM old.response THEN RAISE EXCEPTION 'committed retry changed while storage fenced'; END IF;
    END $$;""")

for service in ["control", "shard0", "shard1", "shard2", "shard3"]:
    container = dc("ps", "-q", service)
    label = subprocess.check_output([docker, "inspect", "--format", '{{index .Config.Labels "com.docker.compose.project"}}', container], text=True).strip()
    assert label == project
command = subprocess.check_output(["ps", "-p", str(monitor), "-o", "command="], text=True)
assert "watch-host-storage.sh" in command
assert query("control", "SELECT count(*) FROM maintenance_runs WHERE state<>'DONE'") == "0"
assert query("shard0", "SELECT NOT admission_fenced AND NOT storage_overloaded FROM feed_state") == "t"
checks = []
paused = False
metrics_stopped = False
saved = None
try:
    os.kill(monitor, signal.SIGSTOP)
    paused = True
    wait("SELECT storage_overloaded FROM feed_state")
    assert query("control", "SELECT configuration->>'storage_reason' FROM dataset_config") == "HOST_MEASUREMENT_STALE"
    rejected()
    checks.append("stale-host-rejects-new-preserves-committed-retry")
    print(checks[-1], flush=True)
    saved = (folder / "storage.json").read_bytes()
    (folder / "storage.json").unlink()
    wait("SELECT configuration->>'storage_reason'='HOST_MEASUREMENT_MISSING' FROM dataset_config", "control")
    rejected()
    checks.append("missing-host-rejects-new-preserves-committed-retry")
    (folder / "storage.json").write_bytes(saved)
    saved = None
    os.kill(monitor, signal.SIGCONT)
    paused = False
    wait("SELECT NOT storage_overloaded FROM feed_state")
    checks.append("fresh-host-recovers-storage-admission")
    print(checks[-1], flush=True)
    dc("stop", "metrics")
    metrics_stopped = True
    wait("SELECT checked_at<clock_timestamp()-interval '11 seconds' FROM storage_health")
    rejected()
    checks.append("stopped-monitor-local-ttl-rejects-new-preserves-retry")
    dc("up", "-d", "--no-deps", "metrics")
    metrics_stopped = False
    wait("SELECT NOT storage_overloaded AND EXISTS(SELECT 1 FROM storage_health WHERE checked_at>clock_timestamp()-interval '3 seconds') FROM feed_state")
    print(checks[-1], flush=True)
    query("control", "UPDATE dataset_config SET configuration=configuration||'{\"admission_fenced\":true,\"workers_paused\":true,\"storage_recovery_required\":true}'::jsonb")
    for shard in range(4):
        query(f"shard{shard}", "UPDATE feed_state SET admission_fenced=true")
    wait("SELECT storage_overloaded FROM feed_state")
    dc("run", "--rm", "--no-deps", "admin", "storage-resume")
    assert query("control", "SELECT (configuration->>'admission_fenced')::bool AND (configuration->>'workers_paused')::bool AND NOT (configuration->>'storage_recovery_required')::bool AND NOT (configuration->>'storage_nonessential_paused')::bool FROM dataset_config") == "t"
    for shard in range(4):
        assert query(f"shard{shard}", "SELECT admission_fenced AND NOT storage_overloaded FROM feed_state") == "t"
    query("control", "UPDATE dataset_config SET configuration=jsonb_set(configuration,'{workers_paused}','false')")
    checks.append("operator-storage-resume-preserves-independent-manual-fences")
    (result / "proof.json").write_text(json.dumps({"pass": True, "checked_at": datetime.datetime.now(datetime.timezone.utc).isoformat(), "checks": checks, "scope": "Real host-file loss/staleness, stopped monitor TTL and operator recovery; critical latch injected, thresholds separately unit-tested; admission left fenced"}, indent=2)+"\n")
    print("storage monitor recovery PASS", flush=True)
finally:
    if saved is not None:
        (folder / "storage.json").write_bytes(saved)
    if paused:
        os.kill(monitor, signal.SIGCONT)
    if metrics_stopped:
        dc("up", "-d", "--no-deps", "metrics")
