from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from ipaddress import IPv4Address
import re
import subprocess


def ground_routes(links, station, addresses):
    """Build a shortest-path tree for traffic to and from the station."""
    if len(links[station]) > 1:
        raise ValueError("ground routing needs at most one active GSL")
    routes = {name: {} for name in addresses}
    parent = {station: None}
    pending = deque([station])
    while pending:
        node = pending.popleft()
        for peer, local in sorted(links[node].items()):
            if peer in parent or peer not in addresses:
                continue
            remote = links[peer].get(node)
            if not remote or local.network != remote.network or local.ip == remote.ip:
                continue
            pending.append(peer)
            parent[peer] = node
            routes[peer][addresses[station]] = (node, str(local.ip))
            child = peer
            while (ancestor := parent[child]) is not None:
                routes[ancestor][addresses[peer]] = (child, str(links[child][ancestor].ip))
                child = ancestor
    return routes


class GroundNetwork:
    def __init__(self, station, addresses):
        self.station = station
        self.addresses = {n: str(IPv4Address(ip)) for n, ip in addresses.items()}
        if station not in addresses or len(set(self.addresses.values())) != len(addresses):
            raise ValueError("provide distinct station and satellite addresses")
        self.applied = None

    def bootstrap(self, sn, management):
        """Use a temporary bridge until the first ground route sync."""
        if self.applied is not None:
            raise ValueError("cannot bootstrap an active ground network")
        batches = {}
        for name, ip in self.addresses.items():
            worker = sn.nodes[name].worker
            batches.setdefault(worker, {})[name] = dict(ip=ip, routes={}, management=management)
        self._apply(batches)

    def _apply(self, batches):
        if batches:
            with ThreadPoolExecutor(max_workers=len(batches)) as pool:
                jobs = [pool.submit(w.update_ground_routes, self.addresses[self.station], batch)
                        for w, batch in batches.items()]
                for job in jobs:
                    job.result()

    def sync(self, sn, changes=None):
        previous, station = self.applied, self.station
        touched = {n for op in ('add', 'del') for a, b, *_ in (changes or {}).get(op, ()) for n in (a, b)}
        if previous is not None and changes is not None and not touched:
            return
        self.applied = None
        t = sn._topology_index(sn._active_topology_time)
        online = set(sn.undamaged_lst) | {station}
        links = {
            name: {other: edge.addr4 for other, edge in sn.nodes[name].links_t[t].items()
                   if name in online and other in online}
            for name in self.addresses
        }
        plan = ground_routes(links, station, self.addresses)
        batches = {}
        for name, routes in plan.items():
            if previous is not None and name not in touched and previous[name] == routes:
                continue
            worker = sn.nodes[name].worker
            batches.setdefault(worker, {})[name] = dict(ip=self.addresses[name], routes=routes)
        self._apply(batches)
        self.applied = plan
        print(f"Ground link t={sn._active_topology_time}s: {station} -> "
              f"{next(iter(links[station]), 'offline')}, reachable={len(plan[station])}", flush=True)


def configure_ground_routes(node, ip, routes, management=None):
    source = str(IPv4Address(ip))
    if management is not None:
        from .k3s_worker import attach_management

        if routes or hasattr(node, 'ground_ip'):
            raise ValueError('management is only available during ground bootstrap')
        with ExitStack() as cleanup:
            attach_management(node, source, management['server'], management, cleanup)
            node.ground_management = cleanup.pop_all()
        node.ground_ip = source
        return

    temporary = getattr(node, 'ground_management', None)
    if getattr(node, 'ground_ip', source) != source:
        raise ValueError('ground endpoint address changed')
    commands = []
    if temporary or not hasattr(node, 'ground_ip'):
        commands.extend(['link add sn-node type dummy', 'link set sn-node up',
                         f'address add {source}/32 dev sn-node'])
    commands.append('route flush proto 243')
    for dst, (peer, via) in routes.items():
        link = node.peer2link.get(peer)
        gateway = IPv4Address(via)
        if (peer == 'lo' or not re.fullmatch('[a-zA-Z0-9_.-]+', peer) or not link or not link.ipv4
                or gateway not in link.ipv4.network or gateway == link.ipv4.ip):
            raise ValueError(f'invalid ground next hop {peer!r}')
        commands.append(f'route replace {IPv4Address(dst)}/32 via {gateway} dev {peer} '
                        f'src {source} proto 243 mtu 1450')
    result = subprocess.run(('nsenter', '-n', '-t', str(node.pid), '--', 'ip', '-4', '-batch', '-'),
                            input='\n'.join(commands) + '\n', capture_output=True, text=True, timeout=15)
    if result.returncode:
        raise RuntimeError(f'{node.name} ground routes: {result.stderr[:500]}')
    node.ground_ip = source
    if temporary:
        temporary.close()
        del node.ground_management
