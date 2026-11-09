#!/bin/sh
printf 'Content-Type: text/plain\r\n\r\n'
for field in cpu.stat cpu.max memory.current memory.peak memory.max memory.events io.stat; do
 printf '\n[%s]\n' "$field"
 cat "/sys/fs/cgroup/$field" 2>/dev/null || true
done
