#!/usr/bin/env python3
"""Read-only macOS host pressure evidence, separate from container workload."""
import argparse
import datetime
import json
from pathlib import Path
import subprocess
import time

parser = argparse.ArgumentParser()
parser.add_argument("--output", required=True)
args = parser.parse_args()
path = Path(args.output)
path.parent.mkdir(parents=True, exist_ok=True)
print(f"Recording read-only host pressure every 5 seconds to {path}", flush=True)
try:
    with path.open("a") as output:
        while True:
            started = time.monotonic()
            record = {"at": datetime.datetime.now(datetime.timezone.utc).isoformat(), "nominal_interval_seconds": 5}
            for name, command in [
                ("swap_usage", ["sysctl", "vm.swapusage"]),
                ("vm_stat", ["vm_stat"]),
                ("memory_pressure", ["memory_pressure", "-Q"]),
            ]:
                try:
                    result = subprocess.run(command, capture_output=True, text=True, timeout=3)
                    record[name] = {"exit_code": result.returncode, "stdout": result.stdout, "stderr": result.stderr}
                except (OSError, subprocess.TimeoutExpired) as error:
                    record[name] = {"unavailable": str(error)}
            record["collection_seconds"] = time.monotonic() - started
            output.write(json.dumps(record) + "\n")
            output.flush()
            time.sleep(max(0, 5 - (time.monotonic() - started)))
except KeyboardInterrupt:
    print("Host pressure recording stopped; samples retained.", flush=True)
