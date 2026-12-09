"""Start a K3s Agent inside an existing StarryNet satellite."""

from ipaddress import IPv4Address
import json
from pathlib import PurePosixPath
import re
from urllib.parse import urlsplit

from .pod_network import cni_config


# Node.run_in_cgroup has already made this mount namespace private. Mounting
# sysfs hides the initial cgroup mount, so remount the delegated view afterward.
_AGENT_SETUP = r"""
phase=sysfs
trap 'status=$?; if [ "$status" -ne 0 ]; then printf "Agent setup failed at %s (exit %s)\n" "$phase" "$status" >&2; fi' EXIT
mount -t sysfs -o ro,nosuid,nodev,noexec sysfs /sys
phase=cgroup
mount -t cgroup2 -o nosuid,nodev,noexec cgroup2 /sys/fs/cgroup
IFS= read -r membership < /proc/self/cgroup
test "$membership" = '0::/runtime'

phase=private_run_dev_tmp
mount -t tmpfs -o mode=0755,nosuid tmpfs /run
mount -t tmpfs -o mode=0755,nosuid tmpfs /dev
mount -t tmpfs -o mode=1777,nosuid,nodev tmpfs /tmp
mkdir -p /dev/pts /dev/shm
phase=devpts
mount -t devpts -o newinstance,ptmxmode=0666,mode=0620 devpts /dev/pts
ln -s pts/ptmx /dev/ptmx
ln -s /proc/self/fd /dev/fd
phase=devices
mknod -m 666 /dev/null c 1 3
mknod -m 666 /dev/zero c 1 5
mknod -m 666 /dev/full c 1 7
mknod -m 666 /dev/random c 1 8
mknod -m 666 /dev/urandom c 1 9
mknod -m 666 /dev/tty c 5 0
mount -t tmpfs -o mode=1777,nosuid,nodev tmpfs /dev/shm

# Match the K3s rootless fallback without exposing the host kernel log.
phase=kmsg
touch /dev/kmsg
mount --bind /dev/null /dev/kmsg
phase=cni
if [ -n "$2" ]; then
    # Resolve /opt inside the satellite even when its lower root has a symlink.
    cni_target=$(readlink -m /opt/cni/bin)
    mkdir -p "$cni_target"
    mount --bind "$2" "$cni_target"
    mount -o remount,bind,ro "$cni_target"
fi
if [ -n "$1" ]; then
    mkdir -p /etc/cni/net.d
    mount -t tmpfs -o mode=0755,nosuid,nodev tmpfs /etc/cni/net.d
    printf '%s\n' "$1" > /etc/cni/net.d/10-starrynet.conflist
fi
shift 2
unset INVOCATION_ID NOTIFY_SOCKET
umask 022
phase=exec
exec setpriv --bounding-set=-sys_module "$@"
"""


def _satellite_path(value, field):
    path = PurePosixPath(value)
    if path.anchor != "/" or path == PurePosixPath("/") or ".." in path.parts:
        raise ValueError(f"{field} must be an absolute path inside the satellite")
    if path.parts[1] in {"dev", "proc", "run", "sys", "tmp"}:
        raise ValueError(f"{field} must be outside the satellite's temporary mounts")
    return str(path)


def validate_server(server):
    endpoint = urlsplit(server)
    if (endpoint.scheme != "https" or not endpoint.hostname or endpoint.username is not None
            or endpoint.path not in {"", "/"} or endpoint.query or endpoint.fragment):
        raise ValueError("server must be an HTTPS origin without credentials")
    _ = endpoint.port  # Reject invalid ports before starting a process.


def start_agent(satellite, *, cgroup, server, node_name, node_ip,
                binary="/usr/local/bin/k3s", token_file="/etc/rancher/k3s/join-token",
                data_dir="/var/lib/rancher/k3s", pod_cidr=None, cni_bin_dir=None, snapshotter="native", **process_options):
    """Start a K3s Agent in a satellite and return its process handle.

    Requires a reachable Server, a delegated cgroup, and a prepared satellite
    root. With pod_cidr, disable Flannel and prepare CNI plugins and Pod routes.
    """
    validate_server(server)
    if snapshotter not in ("native", "overlayfs"):
        raise ValueError("unsupported containerd snapshotter")
    labels = node_name.split(".")
    if len(node_name) > 253 or any(
        not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
        for label in labels
    ):
        raise ValueError("node_name must be a lowercase DNS subdomain")
    node_ip = str(IPv4Address(node_ip))
    binary = _satellite_path(binary, "binary")
    token_file = _satellite_path(token_file, "token_file")
    data_dir = _satellite_path(data_dir, "data_dir")

    network = "" if pod_cidr is None else json.dumps(cni_config(pod_cidr))
    plugins = "" if cni_bin_dir is None else _satellite_path(cni_bin_dir, "cni_bin_dir")
    command = (
        "sh", "-ec", _AGENT_SETUP, "starrynet-k3s-agent", network, plugins,
        binary, "agent", "--config", "/dev/null",
        "--server", server, "--token-file", token_file,
        "--node-name", node_name, "--node-ip", node_ip,
        "--data-dir", data_dir, "--snapshotter", snapshotter,
        "--disable-default-registry-endpoint",
        "--kubelet-arg", "cgroup-driver=cgroupfs",
        "--kubelet-arg", "fail-swap-on=false",
        "--kubelet-arg", f"root-dir={data_dir}/kubelet",
    )
    return satellite.run_in_cgroup(command, cgroup, **process_options)
