#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
mkdir -p results/preflight
log=$(mktemp results/preflight/host-XXXXXXXX.log)
exec > >(tee "$log") 2>&1
date -Is
uname -sr
cat /etc/os-release
lscpu
free -b
docker context show
docker compose version
root=$(docker info --format '{{.DockerRootDir}}')
docker info --format 'engine={{.ServerVersion}} cgroup={{.CgroupVersion}} driver={{.Driver}}'
echo "Docker data root: $root"
df -B1 --output=source,fstype,size,used,avail,target -- "$root"
findmnt -T "$root"
if [[ -d /var/lib/containerd ]]; then
  df -B1 --output=source,fstype,size,used,avail,target -- /var/lib/containerd
fi
