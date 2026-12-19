"""Control-plane deployment for existing StarryNet satellites."""

from concurrent.futures import ThreadPoolExecutor
from ipaddress import IPv4Address
import json
import subprocess
import time

from .k3s import validate_server
from .k3s_images import validate_runtime
from .sn_synchronizer import NodeType


def deploy_agents(starrynet, *, server, cluster_cidr, agents, workers, kubeconfig,
                  kubectl=("kubectl",), ready_timeout=180, api_server=None,
                  register_first=(), on_registered=None, batch_size=4, on_pending=None):
    """Wait for each registration wave before handing its Ready UIDs to the caller.

    The caller can stop early Agents between waves. Only the remaining Agents
    must be Ready together. Without register_first, all must be Ready together.
    """
    early = set(register_first)
    if early - agents.keys() or (early and not callable(on_registered)):
        raise ValueError("early registration requires known Agents and a callback")
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError("batch_size must be a positive integer")
    validate_server(server)
    if api_server is not None:
        validate_server(api_server)
    if not agents or ready_timeout <= 0:
        raise ValueError("provide at least one Agent and a positive Ready timeout")
    if starrynet._active_topology_time is None:
        raise RuntimeError("create StarryNet nodes and links before deploying Agents")

    by_worker = {} # by_worker[worker_id]["SHxOxSx"]
    addresses = {}
    used_ips = set()
    pod_cidrs = {}
    for name, config in agents.items():
        node = starrynet.nodes.get(name)
        if node is None or node.node_type != NodeType.SAT or node.worker is None:
            raise ValueError(f"not an initialized satellite: {name}")
        if set(config) - {'pod_cidr', 'node_ip', 'cpu_max', 'memory_max', 'management', 'snapshotter', 'offline_images'}:
            raise ValueError(f"unknown Agent configuration for {name}")
        validate_runtime(config.get('snapshotter', 'native'), config.get('offline_images', {}))
        ip = str(IPv4Address(config['node_ip']))
        if ip in used_ips or name.lower() in addresses:
            raise ValueError(f"duplicate Kubernetes node name or address: {name}")
        used_ips.add(ip)
        for field in ('cpu_max', 'memory_max'):
            value = config.get(field)
            if value is not None and (type(value) is not int or value <= 0):
                raise ValueError(f"{name}: {field} must be a positive integer")
        pod_cidrs[name] = str(config['pod_cidr'])
        addresses[name.lower()] = ip
        index = starrynet.worker_lst.index(node.worker)
        by_worker.setdefault(index, {})[name] = {**config, 'node_ip': ip, 'pod_cidr': pod_cidrs[name]}

    staged = {}
    for index in by_worker:
        config = workers.get(index, {})
        if set(config) != {'assets_dir', 'cgroup_parent'}:
            raise ValueError(f"Worker {index} needs assets_dir and cgroup_parent")
        staged[index] = {field: str(value) for field, value in config.items()}

    def read_nodes(timeout):
        args = (*kubectl, '--kubeconfig', str(kubeconfig), '--server', api_server or server,
                '--request-timeout=5s', 'get', 'nodes', '-o', 'json')
        result = subprocess.run(args, check=True, capture_output=True, text=True, timeout=timeout)
        return json.loads(result.stdout)['items']

    read_nodes(8)
    starrynet.enable_pod_routing(cluster_cidr=cluster_cidr, pod_cidrs=pod_cidrs)
    logs = {}
    registered = {}

    def launch(batch, active=()):
        errors = []
        with ThreadPoolExecutor(max_workers=len(batch)) as pool:
            jobs = {}
            for index, group in batch.items():
                options = staged[index]
                if early:
                    options = dict(options, manifest=by_worker[index])
                jobs[index] = pool.submit(starrynet.worker_lst[index].start_k3s_agents,
                                          server=server, satellites=group, **options)
            for index, job in jobs.items():
                try:
                    result = job.result()
                    logs.update(result['started'])
                    errors.extend(result['errors'])
                    if not result['errors'] and result['started'].keys() != batch[index].keys():
                        errors.append({'worker': index, 'error': 'incomplete Agent acknowledgement'})
                except Exception as error:
                    errors.append({'worker': index, 'error': str(error)})
        if errors:
            raise RuntimeError(f"Agent startup failed: {errors}\nStarted Agent logs: {logs}")
        expected = {n.lower() for group in batch.values() for n in group}
        expected.update(active)
        ready = _wait_ready(read_nodes, addresses, expected, registered, ready_timeout, on_pending)
        registered.update(ready)
        return ready

    def waves(names):
        pending = {i: [n for n in group if n in names] for i, group in by_worker.items()}
        for offset in range(0, max(map(len, pending.values())), batch_size):
            yield {i: {n: by_worker[i][n] for n in group[offset:offset + batch_size]}
                   for i, group in pending.items() if offset < len(group)}

    if early:
        for batch in waves(early):
            on_registered(launch(batch))
        # Initial placement needs every remaining Agent Ready at the same time.
        active = {}
        for batch in waves(agents.keys() - early):
            active = launch(batch, active)
    else:
        launch(by_worker)
    return {'ready': registered, 'logs': logs}


def _wait_ready(read_nodes, addresses, expected, registered, ready_timeout, on_pending=None):
    next_check = time.monotonic() + 10
    identities = dict(registered)
    deadline = time.monotonic() + ready_timeout
    ready = {}
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            records = read_nodes(min(8, remaining))
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            pass
        else:
            ready = {}
            seen = set()
            for node in records:
                meta = node['metadata']
                name = meta['name']
                if name not in addresses:
                    continue
                if name in seen or not meta.get('uid') or meta.get('deletionTimestamp'):
                    raise RuntimeError(f"Invalid Agent identity: {name}")
                seen.add(name)
                if identities.setdefault(name, meta['uid']) != meta['uid']:
                    raise RuntimeError(f"Agent replaced between batches: {name}")
                if name not in expected:
                    continue
                status = node['status']
                if any(
                    entry['type'] == 'InternalIP' and entry['address'] == addresses[name]
                    for entry in status.get('addresses', [])
                ) and any(
                    condition['type'] == 'Ready' and condition['status'] == 'True'
                    for condition in status.get('conditions', [])
                ):
                    ready[name] = meta['uid']
            if registered.keys() - seen:
                raise RuntimeError("previously registered Agent disappeared")
            if ready.keys() == expected:
                return ready
            if on_pending and time.monotonic() >= next_check:
                on_pending(expected - ready.keys())
                next_check = time.monotonic() + 10
        time.sleep(min(1, max(0, deadline - time.monotonic())))
    raise TimeoutError(f"Nodes not Ready: {sorted(expected - ready.keys())}")
