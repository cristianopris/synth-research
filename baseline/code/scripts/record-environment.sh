#!/bin/sh
# Host facts only; every application/database/evaluation operation stays in containers.
set -eu
cd "$(dirname "$0")/.."
DOCKER=${DOCKER:-docker}
output=${1:-exports/environment}
mkdir -p "$output"
{
 date -u '+recorded_at=%Y-%m-%dT%H:%M:%SZ'
 uname -m
 sw_vers
 sysctl -n machdep.cpu.brand_string hw.logicalcpu hw.memsize
 df -k .
 sysctl vm.swapusage
 memory_pressure -Q
 printf 'declared_vm_backend=%s\n' "${VM_BACKEND:-unknown; record Docker Desktop setting before capacity acceptance}"
} > "$output/host.txt"
"$DOCKER" version --format '{{json .}}' > "$output/docker-version.json"
"$DOCKER" compose version > "$output/compose-version.txt"
"$DOCKER" info --format '{"architecture":{{json .Architecture}},"os":{{json .OSType}},"cpus":{{.NCPU}},"memory_bytes":{{.MemTotal}},"kernel":{{json .KernelVersion}},"operating_system":{{json .OperatingSystem}},"cgroup_version":{{json .CgroupVersion}},"server_version":{{json .ServerVersion}}}' > "$output/docker-vm.json"
"$DOCKER" compose config > "$output/compose-effective.yaml"
"$DOCKER" compose images --format json > "$output/service-images.json"
for cid in $("$DOCKER" compose ps -aq); do
 "$DOCKER" inspect --format '{"name":{{json .Name}},"image":{{json .Image}},"cpu_nanos":{{.HostConfig.NanoCpus}},"memory_bytes":{{.HostConfig.Memory}},"shm_bytes":{{.HostConfig.ShmSize}},"restart_policy":{{json .HostConfig.RestartPolicy.Name}}}' "$cid"
done > "$output/effective-container-caps.jsonl"
