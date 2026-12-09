#!/bin/bash
# Hold an experiment bridge and its point-to-point VXLAN ports until stopped.
set -eu
bridge=$1
local_ip=$2
shift 2
ports=()
cleanup() {
    for port in "${ports[@]}"; do ip link del dev "$port" || :; done
    ip link del dev "$bridge" || :
}
ip link add name "$bridge" type bridge
trap cleanup EXIT
trap 'exit 0' TERM INT
ip link set dev "$bridge" up
for pair in "$@"; do
    vni=${pair%%=*}
    remote=${pair#*=}
    port="vx${vni}"
    dev=$(ip -j route get "$remote" from "$local_ip" | python3 -c 'import json,sys; print(json.load(sys.stdin)[0]["dev"])')
    ip link add name "$port" type vxlan id "$vni" dev "$dev" local "$local_ip" remote "$remote" dstport 4789
    ports+=("$port")
    ip link set dev "$port" master "$bridge"
    ip link set dev "$port" up
done
systemd-notify --ready
while sleep 30; do :; done
