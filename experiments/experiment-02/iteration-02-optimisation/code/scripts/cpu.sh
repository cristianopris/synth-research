#!/bin/sh
# Per-process CPU of the cells over an interval, from /proc inside the containers, plus the cgroup's CFS throttling.
#   scripts/cpu.sh SECONDS [cell ...]      (default: every cell of the compose project; names as in compose: cell1a)
# Prints, per cell, the cores used by each PostgreSQL process kind (cell serving, cell writer (all N), cell agent,
# walsender, walreceiver, startup, checkpointer, ...), the total, and the share of CFS periods that were throttled
# with the cores lost to throttling. Run it while a load runs (make bench) to see where a cell's CPU goes.
# The postgres image has sh, awk, tr, cut but no ps and no python: the sampling runs in the container, the
# arithmetic on the host.
set -eu
cd "$(dirname "$0")/.."
SECS=${1:-10}
[ $# -gt 0 ] && shift
P=synth-public-e2-opt
if [ $# -eq 0 ]; then set -- $(docker compose -p $P ps --format '{{.Service}}' | grep -E '^cell' | sort); fi
TMP=$(mktemp -d "${TMPDIR:-/tmp}/cpu.XXXXXX")
trap 'rm -rf "$TMP"' EXIT
snap() { # snap CELL OUTFILE : "pid<TAB>utime+stime ticks<TAB>title" lines and one "cgroup<TAB>periods<TAB>throttled<TAB>throttled_usec" line
  docker exec "$P-$1-1" sh -c '
    for d in /proc/[0-9]*; do
      p=${d#/proc/}
      s=$(cat "$d/stat" 2>/dev/null) || continue
      t=$(tr "\0" " " < "$d/cmdline" 2>/dev/null | cut -c1-60)
      ut=$(echo "$s" | awk "{print \$14+\$15}")
      printf "%s\t%s\t%s\n" "$p" "$ut" "$t"
    done
    awk "/^nr_periods/ {a=\$2} /^nr_throttled/ {b=\$2} /^throttled_usec/ {c=\$2} END {printf \"cgroup\t%s\t%s\t%s\n\", a, b, c}" /sys/fs/cgroup/cpu.stat 2>/dev/null
  ' > "$2" 2>/dev/null
}
for c in "$@"; do snap "$c" "$TMP/$c.a" & done; wait
sleep "$SECS"
for c in "$@"; do snap "$c" "$TMP/$c.b" & done; wait
for c in "$@"; do
  python3 -I - "$c" "$SECS" "$TMP/$c.a" "$TMP/$c.b" <<'EOF'
import re, sys
cell, secs, fa, fb = sys.argv[1], float(sys.argv[2]), sys.argv[3], sys.argv[4]
def load(f):
    procs, cg = {}, None
    for line in open(f, errors="replace"):
        x = line.rstrip("\n").split("\t")
        if x[0] == "cgroup":
            cg = [int(v or 0) for v in x[1:4]] if len(x) >= 4 else None
        elif len(x) >= 3 and x[1].isdigit():
            procs[x[0]] = (int(x[1]), x[2].strip())
    return procs, cg
a, ca = load(fa)
b, cb = load(fb)
use, cnt = {}, {}
for pid, (t, title) in b.items():
    d = t - a[pid][0] if pid in a else t
    k = re.sub(r"^postgres: ", "", title)
    k = re.sub(r"^postgres -D .*", "postmaster", k)
    k = re.sub(r"^walsender .*", "walsender", k)
    k = re.sub(r"^walreceiver.*", "walreceiver", k)
    k = re.sub(r"^startup .*", "startup (recovery)", k)
    k = re.sub(r"cell writer \d+", "cell writer", k)
    k = re.sub(r"io worker \d+", "io worker", k)
    k = k.strip()
    if not title or k.startswith("sh -c") or k.startswith("sleep") or k.startswith("tail"):
        continue
    use[k] = use.get(k, 0.0) + d / 100.0 / secs
    cnt[k] = cnt.get(k, 0) + 1
tot = sum(use.values())
line = ""
if ca and cb:
    per, thr, us = cb[0] - ca[0], cb[1] - ca[1], cb[2] - ca[2]
    line = "cgroup: %d periods, %d throttled (%.1f%%), %.3f cores lost to throttling" % (per, thr, 100.0 * thr / per if per else 0.0, us / 1e6 / secs)
print("== %s (%g s)  total %.3f cores   %s" % (cell, secs, tot, line))
for k, v in sorted(use.items(), key=lambda kv: -kv[1]):
    if v >= 0.0005:
        print("   %-34s %6.3f%s" % (k, v, ("   (%d processes)" % cnt[k]) if cnt[k] > 1 else ""))
EOF
done
