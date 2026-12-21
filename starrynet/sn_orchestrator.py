#!/usr/bin/python3
import os
import errno
import subprocess
import ctypes
import ipaddress
import socket
import fcntl
import struct
from typing import Dict, List
from enum import Enum
from functools import partial
from pathlib import Path
# from line_profiler import LineProfiler

try:
    import pyctr
    import pynetlink
except ModuleNotFoundError as exc:
    raise RuntimeError(
        "StarryNet C extensions are not installed. "
        "Reinstall the package or rebuild the extensions before running."
    ) from exc

# FIXME
NETNS_DIR = '/run/netns'

_libc = ctypes.CDLL(None, use_errno=True)

def _switch_netns(node_pid: int):
    CLONE_NEWNET = 0x40000000
    pid_fd = os.open(f'/proc/{node_pid}/ns/net', os.O_RDONLY)
    try:
        if _libc.setns(pid_fd, CLONE_NEWNET) != 0:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error))
    finally:
        os.close(pid_fd)

def _interface_bytes(lines):
    counters = {}
    for line in lines:
        name, sep, fields = line.rpartition(':')
        if sep:
            fields = fields.split()
            counters[name.strip()] = {'rx_bytes': int(fields[0]), 'tx_bytes': int(fields[8])}
    return counters


def _sysctl(param: str, value: str, check: bool = True, *, restore=None):
    path = Path('/proc/sys') / param.replace('.', '/')
    try:
        if restore is not None:
            previous = path.read_text().strip()
            if previous == value:
                return
        path.write_text(value)
        if restore is not None:
            restore[path] = (previous, value)
    except (FileNotFoundError, PermissionError):
        if check:
            raise

class NetInterface:
    def __init__(self, if_idx: int, ipv4: ipaddress.IPv4Interface = None, ipv6: ipaddress.IPv6Interface = None):
        self.if_idx = if_idx
        self.ipv4 = ipv4
        self.ipv6 = ipv6

class NodeStatus(Enum):
    UP = 1
    DOWN = 2

class Node:
    """Node object representing a network node in the orchestrator"""
    
    def __init__(self, name: str, node_dir: str, node_id: int = 0, *,
                 lower_dir: str = "/"):
        self.name = name
        self.node_id = node_id
        self.pid = pyctr.container_run(node_dir, name, lower_dir)
        self.status = NodeStatus.UP
        netns_link = f'{NETNS_DIR}/{name}'
        if os.path.islink(netns_link):
            os.unlink(netns_link)
        subprocess.check_call(('ln', '-s', f'/proc/{self.pid}/ns/net', netns_link))
        _switch_netns(self.pid)
        self.socket_fd = pynetlink.init_socket(self.pid)

        self.idle_links: List[NetInterface] = list()
        self.peer2link: Dict[str, NetInterface] = dict()
        
        # Initialize loopback addresses
        self._init_loopback()
    
    def __lt__(self, other):
        return self.pid < other.pid

    def _init_loopback(self):

        _switch_netns(self.pid)
        pynetlink.if_up('lo', self.socket_fd)
        _sysctl('net.mpls.conf.lo.input', '1', check=False)
        # Enable forwarding so multi-hop (transit) routing works.
        _sysctl('net.ipv4.ip_forward', '1', check=False)
        _sysctl('net.ipv6.conf.all.forwarding', '1', check=False)

        addr4 = ipaddress.IPv4Interface(
            f"16.{(self.node_id >> 8) & 0xFF}.{self.node_id & 0xFF}.1/32")
        addr6 = ipaddress.IPv6Interface(
            f"2000::{self.node_id:04x}/128"
        )
        lo_link = NetInterface(1, addr4, addr6)

        pynetlink.modify_addr(True, 'lo', addr4.packed, addr4.network.prefixlen, self.socket_fd)
        pynetlink.modify_addr(True, 'lo', addr6.packed, addr6.network.prefixlen, self.socket_fd)
        pynetlink.if_up('lo', self.socket_fd)

        self.peer2link['lo'] = lo_link

    def __del__(self):
        self.close()

    def close(self, namespace_pids=None):
        if getattr(self, '_closed', False):
            return
        self._closed = True
        # Close the netlink socket first, on its own, so a later failure can
        # never skip it (otherwise fds leak across runs -> EMFILE).
        try:
            if getattr(self, 'socket_fd', -1) >= 0:
                pynetlink.close_socket(self.socket_fd)
                self.socket_fd = -1
        except Exception:
            pass
        try:
            # Kill every process living in this node's netns (e.g. bird).
            # Otherwise the netns — and the vxlan interfaces (VNI) inside it
            # outlives the container and poisons later runs.
            try:
                if namespace_pids is None:
                    ns = os.readlink(f'/proc/{self.pid}/ns/net')
                    host_ns = os.readlink('/proc/1/ns/net')
                    namespace_pids = []
                    if ns != host_ns:
                        for entry in os.listdir('/proc'):
                            if not entry.isdigit():
                                continue
                            try:
                                if os.readlink(f'/proc/{entry}/ns/net') == ns:
                                    namespace_pids.append(int(entry))
                            except OSError:
                                pass
                for pid in namespace_pids:
                    try:
                        os.kill(pid, 9)
                    except OSError:
                        pass
            except OSError:
                pass
            try:
                os.kill(self.pid, 9)
            except OSError:
                pass
            netns_link = f'{NETNS_DIR}/{self.name}'
            if os.path.islink(netns_link):
                os.remove(netns_link)
        except:
            pass  # Ignore errors during cleanup
    
    def run_command(self, command, *args, **kwargs):
        """Run a command inside the node's network namespace"""
        return subprocess.Popen(
            ('nsenter', '-m', '-u', '-i', '-n', '-p', '-t', str(self.pid), *command),
            *args, **kwargs
        )

    def _root_command(self, command):
        pid = str(self.pid)
        root = f'/proc/{pid}/root'
        return ('nsenter', '-t', pid, '-m', '-u', '-i', '-n', '-p',
                f'--root={root}', f'--wd={root}', '--', *command)

    def run_in_root(self, command, *args, **kwargs):
        """Launch a process in the satellite namespaces with its root and cwd."""
        return subprocess.Popen(self._root_command(command), *args, **kwargs)

    def run_in_cgroup(self, command, cgroup, *args, **kwargs):
        """Launch with a private cgroup view rooted at an empty delegated cgroup.

        The caller owns this cgroup, sets its resource limits and removes it
        after the runtime and its children have exited. The satellite root
        must provide sh, unshare, mount and mkdir.
        """
        root = Path('/sys/fs/cgroup')
        cgroup = Path(cgroup).resolve(strict=True)
        if cgroup == root or not cgroup.is_relative_to(root):
            raise ValueError('expected a delegated child of /sys/fs/cgroup')

        if (cgroup / 'cgroup.type').read_text().strip() != 'domain':
            raise ValueError('expected a domain cgroup')
        if ('populated 0' not in (cgroup / 'cgroup.events').read_text().splitlines()
                or (cgroup / 'cgroup.subtree_control').read_text().split()
                or any(entry.is_dir() for entry in cgroup.iterdir())):
            raise ValueError('expected an empty cgroup with no enabled subtree controllers')

        controllers = ('cpu', 'cpuset', 'io', 'memory', 'pids')
        available = set((cgroup / 'cgroup.controllers').read_text().split())
        missing = set(controllers) - available
        if missing:
            raise ValueError('missing delegated cgroup controllers: ' + ', '.join(sorted(missing)))

        # Anchor the cgroup namespace at the satellite budget. Move into a
        # leaf before enabling controllers on the now-empty budget cgroup.
        worker_launch = """
cgroup=$1; controllers=$2; shift 2
mkdir -- "$cgroup/runtime"
printf '%s\n' "$$" > "$cgroup/cgroup.procs"
exec unshare --cgroup sh -ec '
    cgroup=$1; controllers=$2; shift 2
    printf "%s\n" "$$" > "$cgroup/runtime/cgroup.procs"
    printf "%s\n" "$controllers" > "$cgroup/cgroup.subtree_control"
    exec "$@"
' sh "$cgroup" "$controllers" "$@"
"""
        # Mount the writable view only in the runtime's mount namespace.
        satellite_launch = """
IFS= read -r membership < /proc/self/cgroup
test "$membership" = "0::/runtime"
mkdir -p /sys/fs/cgroup
mount -t cgroup2 -o nosuid,nodev,noexec cgroup2 /sys/fs/cgroup
exec "$@"
"""
        entry = self._root_command((
            'unshare', '--mount', '--propagation', 'private',
            'sh', '-ec', satellite_launch, 'sh', *command,
        ))
        enabled = ' '.join('+' + controller for controller in controllers)
        return subprocess.Popen(
            ('sh', '-ec', worker_launch, 'sh', str(cgroup), enabled, *entry),
            *args, **kwargs,
        )

    def register_if(self, if_name: str, if_idx: int):
        self.peer2link[if_name] = NetInterface(if_idx = if_idx)

    def init_if(self, if_name: str, addr: str, addr6: str, delay: str, bw: str, loss: str):
        addr = ipaddress.IPv4Interface(addr)
        addr6 = ipaddress.IPv6Interface(addr6)
        _switch_netns(self.pid)
        pynetlink.modify_addr(True, if_name, addr.packed, addr.network.prefixlen, self.socket_fd)
        pynetlink.modify_addr(True, if_name, addr6.packed, addr6.network.prefixlen, self.socket_fd)
        pynetlink.traffic_control(if_name, delay, bw, loss, self.socket_fd)
        if self.status == NodeStatus.DOWN:
            pynetlink.if_down(if_name, self.socket_fd)
        else:
            pynetlink.if_up(if_name, self.socket_fd)
        link = self.peer2link.get(if_name)
        if link is not None:
            link.ipv4 = addr
            link.ipv6 = addr6

        _sysctl(f'net.mpls.conf.{if_name}.input', '1', check=False)

    def update_if(self, if_name: str, delay: str, bw: str, loss: str):
        _switch_netns(self.pid)
        pynetlink.traffic_control(if_name, delay, bw, loss, self.socket_fd)

    def modify_routes(self, routes: List):
        _switch_netns(self.pid)
        pynetlink.modify_routes(routes, self.socket_fd)

    def del_if(self, ifname: str):
        _switch_netns(self.pid)
        pynetlink.del_link(ifname, self.socket_fd)
        self.peer2link.pop(ifname, None)

class OrchestratorContext:
    """Context object to maintain state for orchestrator"""
    
    def __init__(self, workdir):
        self.vxlan_base = int(os.environ.get('STARRYNET_VXLAN_BASE', '0'))
        if not 0 <= self.vxlan_base <= 0xFF0000:
            raise ValueError("VXLAN base must leave room for 65536 link IDs")
        self.workdir = workdir

        self._main_net_sock_fd = pynetlink.init_socket()

        self.nodes: Dict[str, Node] = {}
        self.host_sysctls = {}
        self.damage_lst: List[Node] = []

    def __del__(self):
        try:
            os.close(self._main_net_sock_fd)
        except:
            pass

    def clean(self):
        _switch_netns(1)
        ns_pids = {}
        for entry in os.listdir('/proc'):
            if not entry.isdigit():
                continue
            try:
                ns = os.readlink(f'/proc/{entry}/ns/net')
                ns_pids.setdefault(ns, []).append(int(entry))
            except OSError:
                pass
        host_ns = os.readlink('/proc/1/ns/net')
        failures = []
        for node in self.nodes.values():
            try:
                ns = os.readlink(f'/proc/{node.pid}/ns/net')
            except OSError:
                ns = None
            if ns == host_ns:
                raise RuntimeError(f'Refusing to clean node {node.name} in host netns')
            # A lingering network namespace can keep the host VXLAN ID busy
            # after its processes exit. Release links to remote peers explicitly.
            remote = [peer for peer in node.peer2link if peer != 'lo' and peer not in self.nodes]
            if ns and remote:
                try:
                    for peer in remote:
                        try:
                            node.del_if(peer)
                        except (OSError, RuntimeError) as error:
                            failures.append(f'{node.name} -> {peer}: {error}')
                finally:
                    _switch_netns(1)
            node.close(ns_pids.get(ns, []))
        
        self.nodes.clear()
        self.damage_lst.clear()

        # Leave settings changed by another administrator during the run alone.
        for path, (previous, installed) in reversed(self.host_sysctls.items()):
            if path.read_text().strip() == installed:
                path.write_text(previous)
        self.host_sysctls.clear()
        if failures:
            raise RuntimeError(f'Failed to release VXLAN links: {failures}')

    def inspect_network(self):
        result = {}
        try:
            for name, node in self.nodes.items():
                _switch_netns(node.pid)
                interfaces = {}
                counters = _interface_bytes(Path(f'/proc/{node.pid}/net/dev').read_text().splitlines())
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                    for idx, ifname in socket.if_nameindex():
                        request = struct.pack('256s', ifname.encode())
                        try:
                            flags = struct.unpack_from('H', fcntl.ioctl(sock, 0x8913, request), 16)[0]
                        except OSError as exc:
                            # A transient Pod interface can disappear between the two snapshots.
                            if exc.errno == errno.ENODEV and ifname not in node.peer2link:
                                continue
                            raise
                        interfaces[ifname] = {'index': idx, 'up': bool(flags & 1), **counters.get(ifname, {})}
                result[name] = {'state': node.status.name, 'interfaces': interfaces,
                                'registered_peers': list(node.peer2link)}
        finally:
            _switch_netns(1)
        return result

    def init_nodes(self, base_dir, node_configs):
        """
        Initialize nodes with unique loopback addresses
        
        Args:
            base_dir: Base directory for node overlays
            node_configs: Dict mapping node names to their global unique IDs
                         e.g., {'node1': 1, 'node2': 5, 'node3': 10}
        """
        # clean() returns to the host network namespace before changing its settings.
        self.clean()
        host_sysctl = partial(_sysctl, restore=self.host_sysctls)
        # Linux exposes these global thresholds only in the initial network namespace.
        if os.path.exists('/proc/sys/net/ipv4/neigh/default/gc_thresh1'):
            host_sysctl('net.ipv4.neigh.default.gc_thresh1', '4096')
            host_sysctl('net.ipv4.neigh.default.gc_thresh2', '8192')
            host_sysctl('net.ipv4.neigh.default.gc_thresh3', '16384')
        host_sysctl('net.ipv4.fib_multipath_hash_policy', '1')
        host_sysctl('net.ipv4.conf.all.rp_filter', '0')
        host_sysctl('net.ipv6.neigh.default.gc_thresh1', '4096', check=False)
        host_sysctl('net.ipv6.neigh.default.gc_thresh2', '8192', check=False)
        host_sysctl('net.ipv6.neigh.default.gc_thresh3', '16384', check=False)
        host_sysctl('net.ipv6.fib_multipath_hash_policy', '1', check=False)
        host_sysctl('net.mpls.platform_labels', '10000', check=False)

        os.makedirs(NETNS_DIR, exist_ok=True)
        
        for node_name, node_id in node_configs.items():
            node_dir = f"{base_dir}/overlay/{node_name}"
            os.makedirs(node_dir, exist_ok=True)
            self.nodes[node_name] = Node(node_name, node_dir, node_id=node_id)
            
        _switch_netns(1)  # leave the daemon back in the host netns
        return {
            name: (node.peer2link['lo'].ipv4.compressed, node.peer2link['lo'].ipv6.compressed)
            for name, node in self.nodes.items()
        }

    def add_link_intra_machine(self,
            name1: str, name2: str,
            src_ifidx:int, src_addr4: str, src_addr6: str,
            dst_ifidx:int, dst_addr4: str, dst_addr6,
            delay: str, bw: str, loss: str
        ):
        node1 = self.nodes.get(name1)
        node2 = self.nodes.get(name2)
        if node1 is None or node2 is None:
            return

        try:
            pynetlink.add_link_veth(node1.pid, src_ifidx, name2, node2.pid, dst_ifidx, name1, self._main_net_sock_fd)
        except RuntimeError as error:
            # A VXLAN or CNI device may already own a planned interface index.
            # EEXIST 17 File exists
            if not str(error).endswith("(17)"):
                raise RuntimeError(f"add_veth {name1}<->{name2}: {error}") from error
            pynetlink.add_link_veth(node1.pid, 0, name2, node2.pid, 0, name1, self._main_net_sock_fd)
            _switch_netns(node1.pid)
            src_ifidx = socket.if_nametoindex(name2)
            _switch_netns(node2.pid)
            dst_ifidx = socket.if_nametoindex(name1)
        node1.register_if(name2, src_ifidx)
        node2.register_if(name1, dst_ifidx)
        node1.init_if(name2, src_addr4, src_addr6, delay, bw, loss)
        node2.init_if(name1, dst_addr4, dst_addr6, delay, bw, loss)

    def add_link_inter_machine(self,
            name1: str, name2: str,
            remote_ip: str, addr4: str, addr6: str,
            delay: str, bw: str, loss: str
        ):
        node1 = self.nodes.get(name1)
        if node1 is None:
            return

        # VXLAN id (VNI) is recovered from the link IPv4 address 10.<hi>.<lo>.x,
        # so both ends of the same link compute an identical id.
        octets = ipaddress.IPv4Interface(addr4).ip.packed
        vxlan_id = self.vxlan_base + ((octets[1] << 8) | octets[2])
        try:
            pynetlink.add_link_vxlan(
                node1.pid, name2,
                vxlan_id, ipaddress.ip_address(remote_ip).packed,
                self._main_net_sock_fd
            )
        except Exception as e:
            raise RuntimeError(f"add_vxlan node={name1} peer={name2} vni={vxlan_id} remote={remote_ip}: {e}")
        _switch_netns(node1.pid)
        node1.register_if(name2, socket.if_nametoindex(name2))
        node1.init_if(name2, addr4, addr6, delay, bw, loss)

    def init_route_daemons(self, conf_path: str, nodes: str):
        conf_path = os.path.abspath(conf_path)
        ctl_path = os.path.join(os.path.dirname(conf_path), 'bird.ctl')
        if nodes == 'all':
            nodes_lst = self.nodes.keys()
        else:
            nodes_lst = nodes.split(',')

        for node_name in nodes_lst:
            node = self.nodes.get(node_name)
            if node is None:
                continue
            proc = node.run_command(('bird', '-c', conf_path, '-s', ctl_path))
            if proc.wait() != 0:
                raise RuntimeError(f'BIRD failed to start on {node_name}')

    def set_static_route(self, src: str, dst: str, next_hop: str):
        src_node = self.nodes.get(src)
        dst_node = self.nodes.get(dst)
        next_hop_node = self.nodes.get(next_hop)
        if src_node is None or dst_node is None or next_hop_node is None:
            return

        dst_network = dst_node.peer2link['lo'].ipv4.network
        via_addr = next_hop_node.peer2link[src].ipv4.ip.packed
        src_node.modify_routes([
            (True, dst_network.network_address.packed, dst_network.prefixlen, next_hop, via_addr)
        ])

    def get_ping_command(self, src: str, dst_addr: str, extra_args: List[str] = []):
        # dst_addr is the destination's lo IP, resolved by the master, so that a
        # cross-machine target (not present in this worker's node table) works too.
        src_node = self.nodes.get(src)
        if src_node is None:
            return None
        # Keep the four-packet default only when the caller did not set a count/deadline.
        bounded = any(arg in ('-c', '-w') or arg.startswith(('-c', '-w'))
                      for arg in extra_args)
        defaults = [] if bounded else ['-c', '4']
        if not any(arg.startswith('-I') for arg in extra_args):
            # Endpoint-only routing requires replies to return to the node's
            # advertised loopback, rather than an outgoing link's address.
            defaults.extend(['-I', str(src_node.peer2link['lo'].ipv4.ip)])
        return src_node, ('ping', '-i', '0.2', *defaults, *extra_args, dst_addr)

    def get_iperf_commands(self, src: str, dst: str, src_args: List[str] = [], dst_args: List[str] = []):
        src_node = self.nodes.get(src)
        dst_node = self.nodes.get(dst)
        if src_node is None or dst_node is None:
            return None

        dst_addr = dst_node.peer2link['lo'].ipv4.ip.compressed
        src_addr = src_node.peer2link['lo'].ipv4.ip.compressed
        bind_args = [] if any(arg.startswith('-B') for arg in src_args) else ['-B', src_addr]
        return (
            (dst_node, ('iperf3', '-s', '-1', *dst_args)),
            (src_node, ('iperf3', '-c', dst_addr, *bind_args, *src_args)),
        )

    def get_exec_command(self, node_name: str, cmd: str):
        node = self.nodes.get(node_name)
        if node is None:
            return None
        return node, ('sh', '-lc', cmd)

    def netlink(self, routes):
        for name, nlmsg in routes:
            node = self.nodes.get(name)
            if node is None:
                print('warning: ', name, 'not exists, netlink skipped')
                continue

            pynetlink.netlink_request(node.pid, nlmsg)

    def check_route(self, node_name: str):
        node = self.nodes.get(node_name)
        if node is None:
            return ''

        return subprocess.check_output(
            ('nsenter', '-n', '-t', str(node.pid), 'ip', 'route'),
            text=True
        )

    def damage(self, random_list: List[str]):
        for node_name in random_list:
            node = self.nodes.get(node_name)
            if node is None:
                raise ValueError(f"Node {node_name} not found")
            if node.status == NodeStatus.DOWN:
                continue
            node.status = NodeStatus.DOWN
            
            _switch_netns(node.pid)
            for ifname, link in node.peer2link.items():
                if link.if_idx == 1:
                    continue
                pynetlink.if_down(ifname, node.socket_fd)

            self.damage_lst.append(node)

    def recover(self):
        if not self.damage_lst:
            return
        
        for node in self.damage_lst:
            _switch_netns(node.pid)
            
            for ifname, link in node.peer2link.items():
                if link.if_idx == 1:
                    continue
                pynetlink.if_up(ifname, node.socket_fd)
            node.status = NodeStatus.UP

        self.damage_lst.clear()

    def update_if(self, node_name: str, ifname: str, delay: str, bw: str, loss: str):
        node = self.nodes.get(node_name)
        if node is None:
            return

        node.update_if(ifname, delay, bw, loss)

    def del_if(self, node_name: str, ifname: str):
        node = self.nodes.get(node_name)
        if node is None:
            return

        node.del_if(ifname)
