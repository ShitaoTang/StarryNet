#!/usr/bin/env bash
set -euo pipefail
# Run inside a fresh systemd scope with Delegate=yes.
group="/sys/fs/cgroup$(sed -n 's/^0:://p' /proc/self/cgroup)"
[[ $group == */starrynet-example-*.scope ]] || { echo 'Use the systemd-run command in README.md' >&2; exit 1; }
mkdir "$group/controller"
echo "$$" > "$group/controller/cgroup.procs"
echo '+cpu +cpuset +io +memory +pids' > "$group/cgroup.subtree_control"
export SN_CGROUP="$group"
exec unshare --net --pid --fork --mount --propagation private --mount-proc --kill-child bash -ec '
    mount -t tmpfs tmpfs /run
    mount -t tmpfs tmpfs /tmp
    ip link set lo up
    ip address add 192.0.2.1/32 dev lo
    exec "$@"
' bash "$1" "$(dirname "$(realpath "$0")")/run.py" "${@:2}"
