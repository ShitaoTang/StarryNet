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
                  kubectl=("kubectl",), ready_timeout=180, api_server=None):
    """Start configured satellite Agents and wait for matching Ready nodes."""
    validate_server(server)
    if api_server is not None:
        validate_server(api_server)
    if not agents or ready_timeout <= 0:
        raise ValueError("provide at least one Agent and a positive Ready timeout")
    if starrynet._active_topology_time is None:
        raise RuntimeError("create StarryNet nodes and links before deploying Agents")

    by_worker = {} # by_worker[worker_id]["SHxOxSx"]
    addresses = {}
    pod_cidrs = {}
    for name, config in agents.items():
        node = starrynet.nodes.get(name)
        if node is None or node.node_type != NodeType.SAT or node.worker is None:
            raise ValueError(f"not an initialized satellite: {name}")
        if set(config) - {'pod_cidr', 'node_ip', 'cpu_max', 'memory_max', 'management', 'snapshotter', 'offline_images'}:
            raise ValueError(f"unknown Agent configuration for {name}")
        validate_runtime(config.get('snapshotter', 'native'), config.get('offline_images', {}))
        ip = str(IPv4Address(config['node_ip']))
        if ip in addresses.values() or name.lower() in addresses:
            raise ValueError(f"duplicate Kubernetes node name or address: {name}")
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
    errors = []
    with ThreadPoolExecutor(max_workers=len(by_worker)) as pool:
        futures = {
            index: pool.submit(starrynet.worker_lst[index].start_k3s_agents,
                               server=server, satellites=batch, **staged[index])
            for index, batch in by_worker.items()
        }
        for index, future in futures.items():
            try:
                result = future.result()
                logs.update(result['started'])
                errors.extend(result['errors'])
                if not result['errors'] and set(result['started']) != set(by_worker[index]):
                    errors.append({'worker': index, 'error': 'incomplete Agent acknowledgement'})
            except Exception as error:
                errors.append({'worker': index, 'error': str(error)})
    if errors:
        raise RuntimeError(f"Agent startup failed: {errors}\nStarted Agent logs: {logs}")

    deadline = time.monotonic() + ready_timeout
    ready = {}
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            records = read_nodes(min(8, remaining))
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            pass
        else:
            ready = {}
            for node in records:
                name = node['metadata']['name']
                if name not in addresses:
                    continue

                status = node['status']
                if any(
                    entry['type'] == 'InternalIP' and entry['address'] == addresses[name]
                    for entry in status.get('addresses', [])
                ) and any(
                    condition['type'] == 'Ready' and condition['status'] == 'True'
                    for condition in status.get('conditions', [])
                ):
                    ready[name] = node['metadata']['uid']

            if ready.keys() == addresses.keys():
                return {'ready': ready, 'logs': logs}

        time.sleep(min(1, max(0, deadline - time.monotonic())))
    raise TimeoutError(f"Nodes not Ready: {sorted(addresses.keys() - ready.keys())}; Agent logs: {logs}")
