#!/bin/bash
# Start the DAOS test container and the DAOS system inside it.
#
#   ci/daos/up.sh <image>
#
# Environment (all optional):
#   DAOS_CT_NAME        container name (rust-daos-ci)
#   DAOS_CT_WORK        host directory for the file bdev and the logs
#                       ($RUNNER_TEMP/daos-ct on CI, else target/daos-ct)
#   DAOS_CT_HOST_PREP   1: raise the host's 2 MiB hugepages and set
#                       transparent hugepages to never when needed, and
#                       let a crashed process leave a core file in the
#                       container for test.sh (CI sets it). The values it
#                       replaces go to $work/host-state and down.sh puts
#                       them back. Otherwise the script only checks the
#                       pages and stops with a message.
#   DAOS_POOL, DAOS_CONT: passed to start.sh
#
# The container has a network of its own on the default bridge of Docker. A
# host interface can be one that DAOS refuses: on some GitHub runners eth0 is a
# Hyper-V adapter without the physical device DAOS looks for behind it.

set -euo pipefail

image=${1:?usage: ci/daos/up.sh <image>}
name=${DAOS_CT_NAME:-rust-daos-ci}
repo=$(cd "$(dirname "$0")/../.." && pwd)
work=${DAOS_CT_WORK:-${RUNNER_TEMP:-$repo/target}/daos-ct}
need_hugepages=1536

log() { printf '%s up.sh: %s\n' "$(date +%T)" "$*"; }

as_root() {
    if [ "$(id -u)" -eq 0 ]; then "$@"; else sudo "$@"; fi
}

free_hugepages() { awk '/^HugePages_Free:/ {print $2}' /proc/meminfo; }

# save_host_state <key> <value>: remember a host setting before changing it,
# for down.sh. A key already saved by an earlier up.sh (without down.sh in
# between) keeps its first value, which is the one from before any change.
state=$work/host-state
save_host_state() {
    mkdir -p "$work"
    if ! grep -q "^$1=" "$state" 2>/dev/null; then
        echo "$1=$2" >>"$state"
    fi
}

# Hugepages come from the host's pool even though the container mounts its
# own hugetlbfs.
free=$(free_hugepages)
if [ "$free" -lt "$need_hugepages" ]; then
    if [ "${DAOS_CT_HOST_PREP:-0}" != 1 ]; then
        log "$free free 2 MiB hugepages, DAOS needs $need_hugepages; set DAOS_CT_HOST_PREP=1 or raise vm.nr_hugepages"
        exit 1
    fi
    total=$(cat /proc/sys/vm/nr_hugepages)
    want=$((total + need_hugepages - free))
    save_host_state nr_hugepages "$total"
    log "raising vm.nr_hugepages from $total to $want (down.sh restores $total)"
    echo "$want" | as_root tee /proc/sys/vm/nr_hugepages >/dev/null
    free=$(free_hugepages)
    if [ "$free" -lt "$need_hugepages" ]; then
        log "only $free hugepages free after raising vm.nr_hugepages"
        exit 1
    fi
fi
log "$free free 2 MiB hugepages"

# DAOS 2.8 refuses to start while transparent hugepages are enabled.
thp=/sys/kernel/mm/transparent_hugepage/enabled
if [ -r "$thp" ] && ! grep -q '\[never\]' "$thp"; then
    mode=$(sed 's/.*\[\([a-z]*\)\].*/\1/' "$thp")
    if [ "${DAOS_CT_HOST_PREP:-0}" != 1 ]; then
        log "transparent hugepages are '$mode'; DAOS 2.8 needs 'never'. Set DAOS_CT_HOST_PREP=1 or run: echo never | sudo tee $thp"
        exit 1
    fi
    save_host_state thp "$mode"
    log "setting transparent hugepages from $mode to never (down.sh restores $mode)"
    echo never | as_root tee "$thp" >/dev/null
fi
log "transparent hugepages: $(cat "$thp" 2>/dev/null || echo unknown)"

# NVMe controllers on the host: the server's SPDK setup would otherwise try
# to bind every unmounted one to a user-space driver.
exclude=""
for dev in /sys/bus/pci/devices/*; do
    [ -r "$dev/class" ] || continue
    if [ "$(cat "$dev/class")" = 0x010802 ]; then
        exclude="$exclude ${dev##*/}"
    fi
done
exclude=${exclude# }
[ -z "$exclude" ] || log "excluding NVMe controllers: $exclude"

# The kernel takes the pattern from the host and the directory from the
# container of the process. test.sh reads the files and their names.
cores=/var/cores
if [ "${DAOS_CT_HOST_PREP:-0}" = 1 ]; then
    save_host_state core_pattern "$(cat /proc/sys/kernel/core_pattern)"
    echo "$cores/core.%p.%E" | as_root tee /proc/sys/kernel/core_pattern >/dev/null
fi

mkdir -p "$work/logs" "$work/bdev"
docker rm -f "$name" >/dev/null 2>&1 || true
# Few ports for outgoing connections, so that new processes soon get those of
# ended ones: a process that leaves replies of the servers behind when it ends
# then makes a later case fail. The setting is one of the container's network.
docker run -d --name "$name" --init --privileged \
    --sysctl net.ipv4.ip_local_port_range="40000 41999" \
    --ulimit memlock=-1:-1 --ulimit core=-1:-1 \
    -e DAOS_BDEV_EXCLUDE="$exclude" \
    -e DAOS_POOL -e DAOS_CONT \
    -v "$repo:/src:ro" \
    -v "$work/logs:/var/log/daos" \
    -v "$work/bdev:/var/lib/daos-bdev" \
    "$image" sleep infinity >/dev/null
docker exec "$name" mkdir -p "$cores"
log "container $name started from $image"

docker exec "$name" /src/ci/daos/start.sh
