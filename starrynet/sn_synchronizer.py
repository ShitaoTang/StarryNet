#!/usr/bin/python
# -*- coding: UTF-8 -*-
"""
StarryNet: empowering researchers to evaluate futuristic integrated space and terrestrial networks.
author: Zeqi Lai (zeqilai@tsinghua.edu.cn) and Yangtao Deng (dengyt21@mails.tsinghua.edu.cn)
"""
import time
import threading
import math
import os
import glob
import random
import ipaddress
import heapq
from concurrent.futures import ThreadPoolExecutor
from enum import Enum
from collections import defaultdict
from typing import List, Tuple, Dict, Any
from dataclasses import dataclass, field
from .sn_observer import *
from .sn_utils import *
from .sn_daemon_client import SSHDaemonClient

EXTRA_LINK_DELAY = 1  # ms, for extra nodes connected to GS

class NodeType(Enum):
    SAT = 1
    GS = 2
    EXTRA = 3

@dataclass
class LinkInfo:
    dst: str
    addr4: ipaddress.IPv4Interface
    addr6: ipaddress.IPv6Interface
    if_id: int = None

@dataclass
class NodeInfo:
    name: str
    node_type: NodeType = NodeType.SAT
    cbf_t: List[Tuple[float, float, float]] = field(default_factory=list)
    links_t: List[Dict[str, LinkInfo]] = field(default_factory=list)
    ifidx_next: int = 100
    addr4: ipaddress.IPv4Address = None
    addr6: ipaddress.IPv6Address = None
    worker: SSHDaemonClient = None

@dataclass
class EventRecord:
    event_id: str
    time: int
    event_type: str
    params: Dict[str, Any] = field(default_factory=dict)
    result_mode: str = 'none'
    status: str = 'queuing'
    created_at: float = field(default_factory=time.time)
    triggered_at: float = None
    finished_at: float = None
    result: Any = None
    error: str = None
    task_refs: List[Dict[str, Any]] = field(default_factory=list)

    def __lt__(self, other):
        return (self.time, self.created_at, self.event_id) < (
            other.time, other.created_at, other.event_id
        )

class StarryNet():

    def __init__(self, configuration_file_path, GS_lat_long, GS_links = None, extra_nodes_links = None, *, placement=None):
        # Initialize constellation information.
        sn_args = sn_load_file(configuration_file_path)
        self.shell_lst = sn_args.shell_lst
        self.gs_lat_long = GS_lat_long
        self.link_style = sn_args.link_style
        self.link_policy = sn_args.link_policy
        self.IP_version = sn_args.IP_version
        self.step = sn_args.step
        self.duration = sn_args.duration
        self.dynamic_topology = sn_args.dynamic_topology
        self.routing_wait = sn_args.routing_wait
        self.random_seed = sn_args.random_seed
        self.random = random.Random(self.random_seed)
        self.network_history = []
        self.pod_route_history = []
        self.ground = None
        self._pod_routing = None
        self._applied_pod_routes = None
        self._pod_plan_cache = (None, None)
        self._active_topology_time = None
        self.tick_history = []
        self.sat_bandwidth = sn_args.sat_bandwidth
        self.sat_ground_bandwidth = sn_args.sat_ground_bandwidth
        self.sat_loss = sn_args.sat_loss
        self.sat_ground_loss = sn_args.sat_ground_loss
        self.antenna_number = sn_args.antenna_number
        self.elevation = sn_args.antenna_elevation
        self.configuration_dir = os.path.dirname(
            os.path.abspath(configuration_file_path))
        self.experiment_name = sn_args.cons_name\
            +'-'+ sn_args.link_style +'-'+ sn_args.link_policy
        self.gs_dirname = 'GS'
        for shell_id, shell in enumerate(self.shell_lst):
            shell['name'] = f"shell{shell_id}"

        self.local_dir = os.path.join(self.configuration_dir, self.experiment_name)
        self._init_local()
        
        # Initialize Observer for topology computation
        self.observer = Observer(configuration_file_path, GS_lat_long, 
                            self.antenna_number, self.elevation)
        
        # Compute topology and get updates
        sat_t_shell, gs_t = self.observer.compute_topology(GS_links)
        self.nodes, self.changes_t = self._process_topo(sat_t_shell, gs_t, extra_nodes_links)

        self._assign_worker([shell[0] for shell in sat_t_shell], sn_args.machine_lst, placement)

        self.events: List[EventRecord] = []
        self.event_history: Dict[str, EventRecord] = {}
        self._event_seq = 0
        self._event_lock = threading.Lock()

    def _init_local(self):
        for txt_file in glob.glob(os.path.join(self.local_dir, '*.txt')):
            os.remove(txt_file)
        for shell in self.shell_lst:
            os.makedirs(os.path.join(self.local_dir, shell['name']), exist_ok=True)
        os.makedirs(os.path.join(self.local_dir, self.gs_dirname), exist_ok=True)

    def _process_topo(self, sat_t_shell, gs_t, extra_nodes_links):
        gs_name_lst, gs_cbf, gsls_t = gs_t
        nodes = {}
        idx_dict = {}
        cnt = 0
        changes_t = [{'add': [], 'update':[], 'del': []} for _ in range(len(gsls_t))]

        for name_lst, sat_cbf_t, sat_lla_t, isls_t in sat_t_shell:
            for sat_name in name_lst:
                nodes[sat_name] = NodeInfo(name=sat_name, node_type=NodeType.SAT, cbf_t=[], links_t=[{} for _ in range(len(isls_t))])
        for name_lst, sat_cbf_t, sat_lla_t, isls_t in sat_t_shell:
            old_states = {sat_name: {} for sat_name in name_lst}
            for t, (cbf_lst, isls_lst) in enumerate(zip(sat_cbf_t, isls_t)):
                for sat_name, cbf, isls in zip(name_lst, cbf_lst, isls_lst):
                    nodes[sat_name].cbf_t.append((cbf[0], cbf[1], cbf[2]))
                    new_state = {}
                    for isl in isls:
                        dst = isl[0]
                        new_state[dst] = isl[1]
                        key = (sat_name, dst)
                        if key in idx_dict:
                            idx = idx_dict[key]
                        else:
                            idx = cnt
                            idx_dict[key] = idx
                            cnt += 1
                        # Grid ISLs retain addresses and interface IDs
                        if t and dst in nodes[sat_name].links_t[t - 1]:
                            nodes[sat_name].links_t[t][dst] = nodes[sat_name].links_t[t - 1][dst]
                            nodes[dst].links_t[t][sat_name] = nodes[dst].links_t[t - 1][sat_name]
                            continue
                        nodes[sat_name].links_t[t][dst] = LinkInfo(
                            dst=dst,
                            addr4=ipaddress.IPv4Interface(f'10.{idx >> 8}.{idx & 0xFF}.10/24'),
                            addr6=ipaddress.IPv6Interface(f'2000:{idx >> 8}:{idx & 0xFF}::10/48')
                        )
                        nodes[dst].links_t[t][sat_name] = LinkInfo(
                            dst=sat_name,
                            addr4=ipaddress.IPv4Interface(f'10.{idx >> 8}.{idx & 0xFF}.40/24'),
                            addr6=ipaddress.IPv6Interface(f'2000:{idx >> 8}:{idx & 0xFF}::40/48')
                        )
                    old_state = old_states[sat_name]
                    for dst, old_delay in old_state.items():
                        if dst not in new_state:
                            changes_t[t]['del'].append((sat_name, dst))
                        elif abs(old_delay - new_state[dst]) > 1e-2:
                            changes_t[t]['update'].append((sat_name, dst, f'{new_state[dst]:.2f}'))
                        else:
                            # not accumlate
                            new_state[dst] = old_delay
                    for dst, delay in new_state.items():
                        if dst not in old_state:
                            src_node = nodes[sat_name]
                            src_link = src_node.links_t[t][dst]
                            src_link.if_id = src_node.ifidx_next
                            src_node.ifidx_next += 1
                            dst_node = nodes[dst]
                            dst_link = dst_node.links_t[t][sat_name]
                            dst_link.if_id = dst_node.ifidx_next
                            dst_node.ifidx_next += 1
                            changes_t[t]['add'].append((
                                sat_name, dst, f'{delay:.2f}',
                                src_link.if_id, src_link.addr4.compressed, src_link.addr6.compressed,
                                dst_link.if_id, dst_link.addr4.compressed, dst_link.addr6.compressed,
                            ))
                    old_states[sat_name] = new_state
        
        old_state = {}
        for gs_name in gs_name_lst:
            nodes[gs_name] = NodeInfo(name=gs_name, node_type=NodeType.GS, cbf_t=[], links_t=[])
            old_states[gs_name] = {}
        for t, gsls_lst in enumerate(gsls_t):
            for gs_name, cbf, gsls in zip(gs_name_lst, gs_cbf, gsls_lst):
                nodes[gs_name].cbf_t.append((cbf[0], cbf[1], cbf[2]))
                links = {}
                new_state = {}
                for gsl in gsls:
                    sat = gsl[0]
                    new_state[sat] = gsl[1]
                    key = (gs_name, sat)
                    if key in idx_dict:
                        idx = idx_dict[key]
                    else:
                        idx = cnt
                        idx_dict[key] = idx
                        cnt += 1
                    links[sat] = LinkInfo(
                        dst=sat,
                        addr4=ipaddress.IPv4Interface(f'11.{idx >> 8}.{idx & 0xFF}.40/24'),
                        addr6=ipaddress.IPv6Interface(f'2001:{idx >> 8}:{idx & 0xFF}::40/48')
                    )
                    nodes[sat].links_t[t][gs_name] = LinkInfo(
                        dst=gs_name,
                        addr4=ipaddress.IPv4Interface(f'11.{idx >> 8}.{idx & 0xFF}.10/24'),
                        addr6=ipaddress.IPv6Interface(f'2001:{idx >> 8}:{idx & 0xFF}::10/48')
                    )
                nodes[gs_name].links_t.append(links)

                old_state = old_states[gs_name]
                for dst, old_delay in old_state.items():
                    if dst not in new_state:
                        changes_t[t]['del'].append((gs_name, dst))
                    elif abs(old_delay - new_state[dst]) > 1e-2:
                        changes_t[t]['update'].append((gs_name, dst, f'{new_state[dst]:.2f}'))
                    else:
                        # not accumlate
                        new_state[dst] = old_delay
                for dst, delay in new_state.items():
                    if dst not in old_state:
                        src_node = nodes[gs_name]
                        src_link = links[dst]
                        src_link.if_id = src_node.ifidx_next
                        src_node.ifidx_next += 1
                        dst_node = nodes[dst]
                        dst_link = dst_node.links_t[t][gs_name]
                        dst_link.if_id = dst_node.ifidx_next
                        dst_node.ifidx_next += 1
                        changes_t[t]['add'].append((
                            gs_name, dst, f'{delay:.2f}',
                            src_link.if_id, src_link.addr4.compressed, src_link.addr6.compressed,
                            dst_link.if_id, dst_link.addr4.compressed, dst_link.addr6.compressed,
                        ))
                old_states[gs_name] = new_state
        if extra_nodes_links:
            for name, links in extra_nodes_links.items():
                extra_node = NodeInfo(name=name, node_type=NodeType.EXTRA, cbf_t=[], links_t=[{} for _ in range(len(gsls_t))])
                for dst in links:
                    dst_node = nodes.get(dst)
                    if dst_node is None:
                        continue    # single directed
                        # raise ValueError(f"Extra node {name} links to non-existent node {dst}")
                    if dst_node.node_type == NodeType.SAT:
                        raise ValueError(f"Extra node {name} cannot link to satellite {dst}")
                    for t in range(len(dst_node.links_t)):
                        dst_links = dst_node.links_t[t]
                        key = (name, dst)
                        if key in idx_dict:
                            idx = idx_dict[key]
                        else:
                            idx = cnt
                            idx_dict[key] = idx
                            cnt += 1
                        extra_node.links_t[t][dst] = LinkInfo(
                            dst=dst,
                            addr4=ipaddress.IPv4Interface(f'12.{idx >> 8}.{idx & 0xFF}.40/24'),
                            addr6=ipaddress.IPv6Interface(f'2002:{idx >> 8}:{idx & 0xFF}::40/48')
                        )
                        dst_links[name] = LinkInfo(
                            dst=name,
                            addr4=ipaddress.IPv4Interface(f'12.{idx >> 8}.{idx & 0xFF}.10/24'),
                            addr6=ipaddress.IPv6Interface(f'2002:{idx >> 8}:{idx & 0xFF}::10/48')
                        )
                    src_link = extra_node.links_t[0][dst]
                    src_link.if_id = extra_node.ifidx_next
                    extra_node.ifidx_next += 1
                    dst_link = dst_node.links_t[0][name]
                    dst_link.if_id = dst_node.ifidx_next
                    dst_node.ifidx_next += 1
                    changes_t[0]['add'].append((
                        name, dst, f'{EXTRA_LINK_DELAY:.2f}',
                        src_link.if_id, src_link.addr4.compressed, src_link.addr6.compressed,
                        dst_link.if_id, dst_link.addr4.compressed, dst_link.addr6.compressed,
                    ))
                nodes[name] = extra_node
        return nodes, changes_t

    def _assign_worker(self, sat_names_shell, machine_lst, placement=None):
        assert len(sat_names_shell) == len(self.shell_lst)

        # TODO: better partition
        node_mid_dict = {}
        assigned_shell_lst = []
        if placement is not None:
            if set(placement) != set(self.nodes):
                raise ValueError("placement must cover every topology node exactly once")
            if any(type(index) is not int or not 0 <= index < len(machine_lst)
                   for index in placement.values()):
                raise ValueError("placement contains an invalid Worker index")
            node_mid_dict = dict(placement)
        elif len(sat_names_shell) * 2 <= len(machine_lst):
            # need intra-shell partition
            sat_total = sum(len(sat_names) for sat_names in sat_names_shell)
            sat_per_machine = sat_total // len(machine_lst)
            remainder = sat_total % len(machine_lst)

            shell_id, sat_id = 0, 0
            sat_names = []
            for i, worker in enumerate(machine_lst):
                sat_nr = sat_per_machine
                if i < remainder:
                    sat_nr += 1

                assigned_shells = []
                for _ in range(sat_nr):
                    sat_names.append(sat_names_shell[shell_id][sat_id])
                    node_mid_dict[sat_names[-1]] = i
                    sat_id += 1
                    if(sat_id >= len(sat_names_shell[shell_id])):
                        assigned_shells.append((self.shell_lst[shell_id]['name'], sat_names))
                        shell_id += 1
                        sat_id = 0
                        sat_names = []
                if len(sat_names) > 0:
                    assigned_shells.append((self.shell_lst[shell_id]['name'], sat_names))
                    sat_names = []
                print(f'Worker {i}: {sum(len(names) for _, names in assigned_shells)} satellites')
                assigned_shell_lst.append(assigned_shells)
        else:
            # only divide shell
            shell_per_machine = len(self.shell_lst) // len(machine_lst)
            remainder = len(sat_names_shell) % len(machine_lst)

            shell_id = 0
            for i, worker in enumerate(machine_lst):
                shell_num = shell_per_machine
                if i < remainder:
                    shell_num += 1
                assigned_shells = [
                    (self.shell_lst[j]['name'], sat_names_shell[j])
                      for j in range(shell_id, shell_id + shell_num)
                ]
                # all satellites of a shell assigned to a single machine
                for shell_name, sat_names in assigned_shells:
                    for sat_name in sat_names:
                        node_mid_dict[sat_name] = i
                assigned_shell_lst.append(assigned_shells)
                shell_id += shell_num

        # TODO: better ground station assign
        for name, node in self.nodes.items():
            if name in node_mid_dict:
                continue
            # assigned to the machine of its first neighbor
            for dst in node.links_t[0]:
                dst_mid = node_mid_dict.get(dst)
                if dst_mid is not None:
                    node_mid_dict[name] = dst_mid
                    break
            # TODO: otherwise?
            if name not in node_mid_dict:
                node_mid_dict[name] = 0

        ip_lst = [worker['IP'] for worker in machine_lst]
        assign_obj = {
            'shell_num': len(self.shell_lst),
            'node_mid_dict': node_mid_dict,
            'ip': ip_lst,
        }

        worker_lst = []
        for i, worker in enumerate(machine_lst):
            worker_lst.append(SSHDaemonClient(
                host=worker.get('IP', '127.0.0.1'),
                port=worker.get('port', 18888),
                username=worker.get('username', 'root'),
                password=worker.get('password', ''),
                timeout=30
            ))
        self.worker_lst: List[SSHDaemonClient] = worker_lst
        self.config_json = assign_obj

    def create_nodes(self):
        self._active_topology_time = None
        self.ground = None
        self._applied_pod_routes = None
        print('Initializing nodes ...')
        begin = time.time()
        self.undamaged_lst = list()
        self.total_sat_lst = list()
        for worker in self.worker_lst:
            worker.send_config(
                self.config_json['shell_num'], 
                self.config_json['node_mid_dict'],
                self.config_json['ip']
            )
            node_addrs = worker.init_nodes()
            for name, (addr4, addr6) in node_addrs.items():
                node = self.nodes[name]
                node.addr4 = ipaddress.IPv4Interface(addr4)
                node.addr6 = ipaddress.IPv6Interface(addr6)
                node.worker = worker
                if node.node_type == NodeType.SAT:
                    self.undamaged_lst.append(name)
                    self.total_sat_lst.append(name)
        print("Node initialization:", time.time() - begin, "s consumed.")

    def create_links(self):
        print('Initializing links using pre-computed topology data...')
        begin = time.time()
        
        # Snapshot zero corresponds to the configured UTC start time.
        self._apply_network_update(self.changes_t[0], 0)
        
        print("Link initialization:", time.time() - begin, 's consumed.')

    def _apply_network_update(self, changes, t):
        changes = dict(changes, isl_bw=str(self.sat_bandwidth),
                       isl_loss=str(self.sat_loss), gsl_bw=str(self.sat_ground_bandwidth),
                       gsl_loss=str(self.sat_ground_loss))
        records = []
        with ThreadPoolExecutor(max_workers=len(self.worker_lst)) as pool:
            futures = [pool.submit(worker.update_network, changes) for worker in self.worker_lst]
            for mid, future in enumerate(futures):
                try:
                    result = future.result()
                    if not isinstance(result, dict) or 'errors' not in result:
                        raise RuntimeError('Worker lacks structured link reports; deploy the updated worker')
                    records.append(dict(worker=mid, time=t, **result))
                except Exception as exc:
                    records.append({'worker': mid, 'time': t, 'errors': [str(exc)]})
        self.network_history.extend(records)
        errors = [record for record in records if record['errors']]
        if errors:
            self._applied_pod_routes = None
            raise RuntimeError(f'Network update failed at {t}s: {errors}')
        self._active_topology_time = t
        if self.ground is not None:
            self.ground.sync(self, changes)
        if self._pod_routing is not None:
            self.sync_pod_routes(changes=changes)
        return records

    def enable_ground_routing(self, station, addresses, *, management=None):
        from .ground import GroundNetwork

        if self._active_topology_time is None or station not in self.nodes or self.nodes[station].node_type != NodeType.GS:
            raise ValueError("create the station and links before enabling ground routing")
        if addresses.keys() != set(self.total_sat_lst) | {station}:
            raise ValueError("provide one control address per satellite and one for the station")
        self.ground = GroundNetwork(station, addresses)
        if management is None:
            self.ground.sync(self)
        else:
            self.ground.bootstrap(self, management)

    def deploy_k3s(self, **options):
        """Start satellite Agents on the Workers and wait for them to be Ready."""
        from .k3s_deploy import deploy_agents

        return deploy_agents(self, **options)

    def stop_k3s(self):
        """Stop Worker-managed Agents while retaining the satellite network."""
        for worker in self.worker_lst:
            worker.stop_k3s_agents()

    def enable_pod_routing(self, *, cluster_cidr, pod_cidrs):
        """Opt in to automatic Pod routing for fixed per-satellite subnets."""
        from .pod_network import validate_pod_cidrs

        cluster_cidr = str(cluster_cidr)
        pod_cidrs = {name: str(cidr) for name, cidr in pod_cidrs.items()}
        if not pod_cidrs:
            raise ValueError('Pod routing needs at least one satellite subnet')
        settings = (cluster_cidr, pod_cidrs)
        if self._pod_routing is not None and self._pod_routing != settings:
            raise ValueError('Pod CIDRs must remain fixed for this simulation')
        satellites = {n for n, node in self.nodes.items() if node.node_type == NodeType.SAT}
        validate_pod_cidrs(satellites, cluster_cidr=cluster_cidr, pod_cidrs=pod_cidrs)
        self._pod_routing = settings
        if self._active_topology_time is not None:
            self.sync_pod_routes()

    def sync_pod_routes(self, *, changes=None):
        """Reconcile link changes. Explicit calls always reapply the entire plan."""
        t = self._active_topology_time
        if self._pod_routing is None or t is None:
            raise RuntimeError('Enable Pod routing and apply the satellite topology first')
        cluster_cidr, pod_cidrs = self._pod_routing
        previous = self._applied_pod_routes if changes is not None else None
        if previous is not None:
            # Minimum-hop routes are independent of delay and ground links.
            # Reinstall at both endpoints even if a recreated link has the same IP.
            touched = {name for op in ('add', 'del') for a, b, *_ in changes.get(op, ())
                       if a in previous and b in previous for name in (a, b)}
            if not touched:
                return []
        # A partial write must never be the basis of the next incremental sync.
        self._applied_pod_routes = None
        unavailable = set(self.total_sat_lst) - set(self.undamaged_lst)
        plan = self.plan_pod_routes(cluster_cidr=cluster_cidr, pod_cidrs=pod_cidrs,
                                    t=t, unavailable=unavailable, reuse=True)
        batches = defaultdict(dict)
        for name, routes in plan.items():
            if previous is not None and name not in touched and previous.get(name) == routes:
                continue
            worker = self.nodes[name].worker
            if worker is None:
                raise RuntimeError(f'No Worker owns satellite {name}')
            batches[worker][name] = {'pod_cidr': pod_cidrs.get(name), 'routes': routes}

        reports = []
        workers = [(mid, worker) for mid, worker in enumerate(self.worker_lst) if worker in batches]
        with ThreadPoolExecutor(max_workers=len(workers)) as pool:
            futures = [(mid, worker, pool.submit(worker.update_pod_routes, cluster_cidr, batches[worker]))
                       for mid, worker in workers]
            for mid, worker, future in futures:
                try:
                    result = future.result()
                    if not result['errors'] and set(result['applied']) != set(batches[worker]):
                        raise RuntimeError('Worker did not acknowledge every satellite')
                    reports.append(dict(worker=mid, time=t, **result))
                except Exception as exc:
                    reports.append({'worker': mid, 'time': t, 'errors': [str(exc)]})
        self.pod_route_history.extend(reports)
        failed = [report for report in reports if report['errors']]
        if failed:
            raise RuntimeError(f'Pod route update failed at {t}s: {failed}')
        self._applied_pod_routes = plan
        return reports

    def run_routing_daemon(self, bird_conf_path, node_lst='all', wait_seconds=None):
        wait_seconds = self.routing_wait if wait_seconds is None else wait_seconds
        if wait_seconds < 0:
            raise ValueError('wait_seconds must be nonnegative')
        with open(bird_conf_path, 'r') as f:
            bird_conf = f.read()
        print('Initializing routing ...')
        if node_lst == 'all':
            for worker in self.worker_lst:
                worker.init_routing('all', bird_conf)
            print(f"Routing daemon initialized. Waiting {wait_seconds}s before probes")
        else:
            rtd_lsts = defaultdict(list)
            for name in node_lst:
                rtd_lsts[self.nodes[name].worker].append(name)
            for worker, names in rtd_lsts.items():
                worker.init_routing(','.join(names), bird_conf)

        time.sleep(wait_seconds)
        print("Routing started!")

    def _worker_for_node(self, node):
        node_info = self.nodes.get(node)
        if node_info is None:
            return None
        return node_info.worker

    def _node_lo_ip(self, node):
        # Resolve a node's lo IPv4 on the master side, so cross-machine targets
        # (absent from a worker's local node table) can still be reached.
        node_info = self.nodes.get(node)
        if node_info is not None and getattr(node_info, 'addr4', None) is not None:
            return node_info.addr4.ip.compressed
        return node

    def _next_event_id(self):
        self._event_seq += 1
        return f"e{self._event_seq}"

    def _event_to_dict(self, event: EventRecord):
        result = {
            "event_id": event.event_id,
            "time": event.time,
            "type": event.event_type,
            "params": event.params,
            "result_mode": event.result_mode,
            "status": event.status,
            "created_at": event.created_at,
            "triggered_at": event.triggered_at,
            "finished_at": event.finished_at,
            "error": event.error,
            "task_refs": event.task_refs,
        }
        if event.result is not None:
            result["result"] = event.result
        return result

    def _queue_event(self, event_type, t, params=None, result_mode='none'):
        with self._event_lock:
            event = EventRecord(
                event_id=self._next_event_id(),
                time=self._validate_t(t),
                event_type=event_type,
                params=params or {},
                result_mode=result_mode,
            )
            heapq.heappush(self.events, event)
            self.event_history[event.event_id] = event
        return event.event_id

    def _set_event_result(self, event: EventRecord, result=None, error=None, task_refs=None):
        event.finished_at = time.time()
        event.result = result
        event.error = error
        if task_refs is not None:
            event.task_refs = task_refs
        event.status = 'failed' if error else 'succeeded'
        return event

    def list_events(self):
        with self._event_lock:
            events = list(self.event_history.values())
        events.sort(key=lambda item: (item.time, item.created_at, item.event_id))
        return [self._event_to_dict(event) for event in events]

    def get_event(self, event_id):
        with self._event_lock:
            event = self.event_history.get(event_id)
        if event is None:
            return {}
        return self._event_to_dict(event)

    def list_tasks(self, node=None, status=None, task_type=None):
        if node is not None:
            worker = self._worker_for_node(node)
            if worker is None:
                return []
            return worker.list_tasks(node=node, status=status, task_type=task_type)

        tasks = []
        seen = set()
        for worker in self.worker_lst:
            worker_tasks = worker.list_tasks(status=status, task_type=task_type)
            for task in worker_tasks:
                task_id = task.get('task_id')
                if task_id in seen:
                    continue
                seen.add(task_id)
                tasks.append(task)
        tasks.sort(key=lambda item: item.get('created_at', 0))
        return tasks

    def get_task(self, task_id, node=None):
        if node is not None:
            worker = self._worker_for_node(node)
            if worker is None:
                return {}
            return worker.get_task(task_id)

        for worker in self.worker_lst:
            result = worker.get_task(task_id)
            if result:
                return result
        return {}

    def get_task_output(self, task_id, node=None):
        if node is not None:
            worker = self._worker_for_node(node)
            if worker is None:
                return {}
            return worker.get_task_output(task_id)

        for worker in self.worker_lst:
            result = worker.get_task_output(task_id)
            if result:
                return result
        return {}

    # static information
    def _topology_index(self, t):
        return min(max(int(t // self.step), 0), len(self.changes_t) - 1)

    def plan_pod_routes(self, *, cluster_cidr, pod_cidrs, t, unavailable=(), reuse=False):
        """Compute next hops at t. Callers opting into reuse must treat the plan as read-only."""
        from .pod_network import plan_pod_routes

        index = self._topology_index(t)
        satellites = {name: node for name, node in self.nodes.items()
                      if node.node_type == NodeType.SAT}
        links = {
            name: {peer: link.addr4 for peer, link in node.links_t[index].items()
                   if peer in satellites and peer not in unavailable and name not in unavailable}
            for name, node in satellites.items()
        }
        if not reuse:
            return plan_pod_routes(links, cluster_cidr=cluster_cidr, pod_cidrs=pod_cidrs)
        # Forecasts and the live network can share a plan only for identical
        # satellite links, endpoint addresses and Pod allocations.
        key = (links, cluster_cidr, dict(pod_cidrs))
        previous, plan = self._pod_plan_cache
        if key != previous:
            plan = plan_pod_routes(links, cluster_cidr=cluster_cidr, pod_cidrs=pod_cidrs)
            self._pod_plan_cache = (key, plan)
        return plan

    def get_distance(self, node1, node2, t):
        node1, node2 = self.nodes.get(node1), self.nodes.get(node2)
        if node1 is None or node2 is None:
            return None
        
        tid = self._topology_index(t)
        xyz1 = node1.cbf_t[tid] if tid < len(node1.cbf_t) else node1.cbf_t[-1]
        xyz2 = node2.cbf_t[tid] if tid < len(node2.cbf_t) else node2.cbf_t[-1]
        dx, dy, dz = xyz1[0] - xyz2[0], xyz1[1] - xyz2[1], xyz1[2] - xyz2[2]
        return math.sqrt(dx * dx + dy * dy + dz * dz)

    def get_neighbors(self, node, t):
        node = self.nodes.get(node)
        if node is None:
            return []
        
        tid = self._topology_index(t)
        return list(node.links_t[tid].keys())

    def get_GSes(self, node, t):
        node = self.nodes.get(node)
        if node is None:
            return []
        
        tid = self._topology_index(t)
        GSes = []
        for dst in node.links_t[tid]:
            dst_node = self.nodes[dst]
            if dst_node.node_type == NodeType.GS:
                GSes.append(dst)
        return GSes

    def get_position(self, node, t):
        node = self.nodes.get(node)
        if node is None:
            return None

        tid = self._topology_index(t)
        return node.cbf_t[tid] if tid < len(node.cbf_t) else node.cbf_t[-1]

    def get_IP(self, node):
        node = self.nodes.get(node)
        if node is None:
            return ()
        return node.addr4.compressed, node.addr6.compressed

    # dynamic events
    def _validate_t(self, t):
        if t >= self.duration:
            t = round(self.duration) - 1
        elif t < 0:
            t = 0
        else:
            t = round(t)
        return t

    def check_utility(self, t):
        return self._queue_event('check_utility', t, result_mode='inline')

    def _run_check_utility_event(self, event: EventRecord):
        results = {}
        for mid, worker in enumerate(self.worker_lst):
            result = worker.check_utility()
            key = f'machine{mid}'
            results[key] = result
        self._set_event_result(event, result=results)

    def check_routing_table(self, node, t):
        return self._queue_event(
            'check_routing_table',
            t,
            params={'node': node},
            result_mode='inline',
        )

    def _run_check_routing_table_event(self, event: EventRecord):
        node = event.params['node']
        result = self.nodes[node].worker.check_routing_table(node)
        self._set_event_result(event, result=result)

    def set_damage(self, damaging_ratio, t):
        if not 0 <= damaging_ratio <= 1:
            raise ValueError('damaging_ratio must be between 0 and 1')
        return self._queue_event(
            'damage',
            t,
            params={'damaging_ratio': damaging_ratio},
        )

    def _run_damage_event(self, event: EventRecord):
        damaging_ratio = event.params['damaging_ratio']
        damage_lsts = {worker: [] for worker in self.worker_lst}
        cur_num = len(self.undamaged_lst)
        need_damage_num = min(math.ceil(len(self.total_sat_lst) * damaging_ratio), cur_num)
        chosen = self.random.sample(self.undamaged_lst, need_damage_num)
        for sat in chosen:
            worker = self.nodes[sat].worker
            damage_lsts[worker].append(sat)
        for worker, lst in damage_lsts.items():
            if lst:
                worker.damage_nodes(lst)
        chosen_set = set(chosen)
        self.undamaged_lst = [sat for sat in self.undamaged_lst if sat not in chosen_set]
        if chosen and self.ground is not None:
            self.ground.sync(self)
        if chosen and self._pod_routing is not None:
            self.sync_pod_routes()
        machine_map = {}
        for mid, worker in enumerate(self.worker_lst):
            if damage_lsts[worker]:
                machine_map[f'machine{mid}'] = damage_lsts[worker]
        self._set_event_result(
            event,
            result={
                'damaged_nodes': sum(len(lst) for lst in damage_lsts.values()),
                'machines': machine_map,
                'seed': self.random_seed,
                'satellites': chosen,
            },
        )

    def set_recovery(self, t):
        return self._queue_event('recovery', t)

    def _run_recovery_event(self, event: EventRecord):
        for worker in self.worker_lst:
            worker.recover_nodes()
        self.undamaged_lst = self.total_sat_lst.copy()
        if self.ground is not None:
            self.ground.sync(self)
        if self._pod_routing is not None:
            self.sync_pod_routes()
        self._set_event_result(event, result={'recovered': True})

    def set_static_route(self, src, dst, next_hop, t):
        return self._queue_event(
            'static_route',
            t,
            params={'src': src, 'dst': dst, 'next_hop': next_hop},
        )

    def set_netlink(self, node, nlmsg, t):
        return self._queue_event(
            'netlink',
            t,
            params={'node': node, 'nlmsg': nlmsg},
        )

    def set_ping(self, src, dst, t, extra_args=[]):
        return self._queue_event(
            'ping',
            t,
            params={'src': src, 'dst': dst, 'extra_args': list(extra_args)},
            result_mode='task',
        )

    def set_iperf(self, src, dst, t, src_args = [], dst_args = []):
        return self._queue_event(
            'iperf',
            t,
            params={
                'src': src,
                'dst': dst,
                'src_args': list(src_args),
                'dst_args': list(dst_args),
            },
            result_mode='task',
        )

    def exec_at(self, node, cmd, t):
        return self._queue_event(
            'exec',
            t,
            params={'node': node, 'cmd': cmd},
            result_mode='task',
        )

    def _run_batch_events(self, events: List[EventRecord], event_type, builder, sender, task_ref_builder=None):
        worker_args = defaultdict(list)
        worker_events = defaultdict(list)
        for event in events:
            args = builder(event)
            worker = self.nodes[args[0]].worker
            worker_args[worker].append(args)
            worker_events[worker].append(event)

        for worker, args_lst in worker_args.items():
            response = sender(worker, args_lst) or {}
            results = response.get('result', []) if isinstance(response, dict) else []
            if not isinstance(results, list):
                for event in worker_events[worker]:
                    self._set_event_result(event, result=results)
                continue
            for index, event in enumerate(worker_events[worker]):
                if index >= len(results):
                    self._set_event_result(
                        event,
                        error=f'{event_type} returned fewer results than expected',
                    )
                    continue
                result = results[index]
                if result.get('ok', True):
                    task_refs = task_ref_builder(result) if task_ref_builder else None
                    self._set_event_result(event, result=result, task_refs=task_refs)
                else:
                    self._set_event_result(event, error=result.get('error', f'{event_type} failed'), result=result)

    def _pop_due_events(self, real_t):
        due_events = []
        with self._event_lock:
            while self.events and self.events[0].time <= real_t:
                due_events.append(heapq.heappop(self.events))
        return due_events

    def _event(self, real_t):
        due_events = self._pop_due_events(real_t)
        if not due_events:
            return

        grouped = defaultdict(list)
        for event in due_events:
            event.status = 'running'
            event.triggered_at = time.time()
            grouped[event.event_type].append(event)

        for event in grouped.get('damage', []):
            self._run_damage_event(event)
        for event in grouped.get('recovery', []):
            self._run_recovery_event(event)
        for event in grouped.get('check_utility', []):
            self._run_check_utility_event(event)
        for event in grouped.get('check_routing_table', []):
            self._run_check_routing_table_event(event)

        if grouped.get('static_route'):
            self._run_batch_events(
                grouped['static_route'],
                'static_route',
                lambda event: (
                    event.params['src'],
                    event.params['dst'],
                    event.params['next_hop'],
                ),
                lambda worker, args_lst: worker.static_route_batch(args_lst),
            )
        if grouped.get('netlink'):
            self._run_batch_events(
                grouped['netlink'],
                'netlink',
                lambda event: (
                    event.params['node'],
                    event.params['nlmsg'],
                ),
                lambda worker, args_lst: worker.netlink_batch(args_lst),
            )
        if grouped.get('ping'):
            self._run_batch_events(
                grouped['ping'],
                'ping',
                lambda event: (
                    event.params['src'],
                    self._node_lo_ip(event.params['dst']),
                    event.params.get('extra_args', []),
                ),
                lambda worker, args_lst: worker.ping_batch(args_lst),
                lambda result: [{'task_id': result['task_id'], 'output_file': result.get('output_file')}],
            )
        if grouped.get('iperf'):
            self._run_batch_events(
                grouped['iperf'],
                'iperf',
                lambda event: (
                    event.params['src'],
                    event.params['dst'],
                    event.params.get('src_args', []),
                    event.params.get('dst_args', []),
                ),
                lambda worker, args_lst: worker.iperf_batch(args_lst),
                lambda result: [
                    {'task_id': result['server_task_id'], 'role': 'server'},
                    {'task_id': result['client_task_id'], 'role': 'client'},
                ],
            )
        if grouped.get('exec'):
            self._run_batch_events(
                grouped['exec'],
                'exec',
                lambda event: (
                    event.params['node'],
                    event.params['cmd'],
                ),
                lambda worker, args_lst: worker.exec_batch(args_lst),
                lambda result: [{'task_id': result['task_id'], 'output_file': result.get('output_file')}],
            )

    def start_emulation(self, *, on_tick=None):
        """Call on_tick(t) after each topology update and its scheduled events."""
        start_time = time.monotonic()
        # Include scheduled event times even when they lie between topology ticks.
        times = sorted(set(range(0, self.duration, self.step)) |
                       {event.time for event in self.events})
        for t in times:
            target = start_time + t
            time.sleep(max(0, target - time.monotonic()))
            begin = time.monotonic()
            lateness = max(0, begin - target)
            if self.dynamic_topology and t > 0 and t % self.step == 0:
                self._apply_network_update(self.changes_t[t // self.step], t)
            updated = time.monotonic()
            self._event(t)
            if on_tick is not None and t % self.step == 0:
                on_tick(t)
            elapsed = time.monotonic() - begin
            record = {'time': t, 'lateness_s': lateness,
                      'network_update_s': updated - begin, 'elapsed_s': elapsed,
                      'overrun': elapsed > self.step or lateness > self.step}
            self.tick_history.append(record)
            print(f'Tick {t}s: update={record["network_update_s"]:.3f}s, '
                  f'late={lateness:.3f}s, overrun={record["overrun"]}')
        # A duration of 10 seconds really runs for 10 seconds, including the last slot.
        time.sleep(max(0, start_time + self.duration - time.monotonic()))

    def clean(self):
        print("Removing containers and links...")
        for worker in self.worker_lst:
            worker.clean()
        self._active_topology_time = None
        self.ground = None
        self._applied_pod_routes = None
        self._pod_plan_cache = (None, None)
        print("All containers and links removed.")
