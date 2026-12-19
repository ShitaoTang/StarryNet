"""Worker-side lifecycle for Agents in existing satellites."""

from collections import namedtuple
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass, field
from ipaddress import IPv4Address, IPv4Interface
import json
import os
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4
import subprocess
from tempfile import TemporaryDirectory
import threading
import time

from .k3s import start_agent, validate_server
from .k3s_images import (build_seed, extend_seed, extract_runtime, image_groups,
                         mount_runtime, mount_store, prepare_images, runtime_files,
                         validate_runtime)

DATA_DIR = "/var/lib/starrynet/k3s"
CONTROLLERS = "cpu cpuset io memory pids"


def attach_management(node, node_ip, server, management, cleanup):
    """Connect this Agent to an existing Worker bridge on the Server network."""
    prefix = management['prefix']
    address = IPv4Interface(f"{node_ip}/{prefix}")
    endpoint = IPv4Address(urlsplit(server).hostname)
    if endpoint not in address.network:
        raise ValueError("management bridge must reach the Server on the same IPv4 subnet")
    bridge = management['bridge']
    if not isinstance(bridge, str) or not bridge or len(os.fsencode(bridge)) > 15:
        raise ValueError("invalid management bridge name")
    host_ip = ('nsenter', '-t', '1', '-n', '--', 'ip')
    agent_ip = ('nsenter', '-t', str(node.pid), '-n', '--', 'ip')
    bridge_info = subprocess.check_output((*host_ip, '-j', 'link', 'show', 'dev', bridge))
    mtu = str(json.loads(bridge_info)[0]['mtu'])
    peer = f'snm{node.pid}'
    subprocess.run((*host_ip, 'link', 'add', peer, 'type', 'veth', 'peer', 'name',
                    'sn-mgmt', 'netns', str(node.pid)), check=True)
    cleanup.callback(subprocess.run, (*host_ip, 'link', 'del', peer), check=True)
    subprocess.run((*host_ip, 'link', 'set', peer, 'mtu', mtu, 'master', bridge, 'up'), check=True)
    subprocess.run((*agent_ip, 'addr', 'add', str(address), 'dev', 'sn-mgmt'), check=True)
    subprocess.run((*agent_ip, 'link', 'set', 'sn-mgmt', 'mtu', mtu, 'up'), check=True)


ImageSeed = namedtuple('ImageSeed', 'root images')


@dataclass
class Agent:
    node: object
    group: Path
    log: Path
    spec: tuple
    cleanup: ExitStack
    launch: dict = field(default_factory=dict)
    process: subprocess.Popen = None
    epoch: str = field(default_factory=lambda: uuid4().hex)
    serial: int = 0
    sleeping: bool = False
    registration_restarts: int = 0

    def status(self, outcome):
        running = self.process is not None and self.process.poll() is None
        return dict(outcome=outcome, epoch=self.epoch, serial=self.serial, agent_running=running)

    def start_runtime(self):
        with self.log.open('ab') as output:
            self.process = start_agent(self.node, **self.launch, stdout=output, stderr=subprocess.STDOUT)
        self.sleeping = False

    def stop_runtime(self):
        (self.group / 'cgroup.kill').write_text('1\n')
        if self.process is not None:
            self.process.wait(timeout=10)
        deadline = time.monotonic() + 10
        while 'populated 1' in (self.group / 'cgroup.events').read_text().splitlines():
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{self.node.name}: Agent cgroup is still populated")
            time.sleep(0.1)
        children = [path for path in self.group.rglob('*') if path.is_dir()]
        for directory in sorted(children, key=lambda path: len(path.parts), reverse=True):
            directory.rmdir()
        self.process = None

    def restart_registration(self):
        if (self.sleeping or self.process is None or self.process.poll() is None
                or self.serial != self.registration_restarts or self.registration_restarts >= 2):
            raise RuntimeError(f'{self.node.name}: cannot restart this Agent during registration')
        self.sleep()
        self.start_runtime()
        self.registration_restarts += 1
        self.serial += 1

    def sleep(self):
        # Also check locally: a Pod could have appeared since the inventory check.
        for group in self.group.glob('kubepods*'):
            if 'populated 1' in (group / 'cgroup.events').read_text().splitlines():
                raise RuntimeError("cannot stop an Agent with live Pods")
        self.stop_runtime()
        # run_in_cgroup needs an empty leaf. Keep the budget, mounts, private
        # containerd store, network and credentials until deployment teardown.
        control = self.group / 'cgroup.subtree_control'
        enabled = control.read_text().split()
        if enabled:
            control.write_text(' '.join('-' + name for name in enabled))
        self.sleeping = True


class SatelliteAgents:
    def __init__(self, workdir):
        self.workdir = Path(workdir).resolve()
        self.agents = {}
        self.lock = threading.Lock()
        self.seeds = ExitStack()
        self.prepared = None

    def intent(self, node, operation=None, epoch=None, serial=None):
        """Only replay the deployment's own launch. Fence stale or repeated commands."""
        with self.lock:
            agent = self.agents.get(node.name)
            if agent is None or agent.node is not node or agent.spec[0] != node.pid:
                raise ValueError("Agent does not belong to this deployment")
            if operation is None:
                return agent.status('current')
            if epoch != agent.epoch or type(serial) is not int or serial != agent.serial:
                return agent.status('stale')
            if operation == 'restart_registration':
                if self.prepared is None or (hasattr(node, 'ground_ip') and not hasattr(node, 'ground_management')):
                    raise RuntimeError('not in staged bootstrap')
                agent.restart_registration()
                return agent.status('applied')
            if operation not in ('stop', 'reserve'):
                raise ValueError("unknown Agent operation")
            if not agent.sleeping and not agent.status('current')['agent_running']:
                raise RuntimeError("unexpected Agent exit requires reconciliation")
            if operation == 'stop' and not agent.sleeping:
                agent.sleep()
            elif operation == 'reserve' and agent.sleeping:
                agent.start_runtime()
            # A live Pod veto must leave the running revision valid for uncordon.
            agent.serial += 1
            return agent.status('applied')

    def _prepare(self, satellites, assets_dir):
        """Materialize runtime and image seeds once for the full Worker manifest."""
        participants = {}
        for name, spec in satellites.items():
            snapshotter = spec.get('snapshotter', 'native')
            images = spec.get('offline_images', {})
            validate_runtime(snapshotter, images)
            if snapshotter == 'overlayfs' and images and name not in self.agents:
                participants[name] = images
        assets = Path(assets_dir).resolve(strict=True)
        runtime = None
        if len(satellites.keys() - self.agents.keys()) > 1:
            temp = TemporaryDirectory(dir=self.workdir, prefix='runtime-')
            runtime = extract_runtime(assets, Path(self.seeds.enter_context(temp)))
        seeds = {}
        for members, images, parent in image_groups(participants):
            temp = TemporaryDirectory(dir=self.workdir, prefix='images-')
            seed = ImageSeed(Path(self.seeds.enter_context(temp)), images)
            if parent:
                extend_seed(seeds[next(iter(members))].root, seed.root)
            build_seed(assets, seed.root, images, runtime)
            seeds.update(dict.fromkeys(members, seed))
        return runtime, seeds

    def start_batch(self, nodes, satellites, *, server, assets_dir, cgroup_parent, manifest=None):
        """Run independent starts in parallel, while serializing requests and stop."""
        with self.lock:
            validate_server(server)
            if manifest is None:
                if self.prepared is not None:
                    raise RuntimeError('a staged deployment is already in progress')
                runtime, seeds = self._prepare(satellites, assets_dir)
            else:
                if not satellites or any(manifest.get(n) != spec for n, spec in satellites.items()):
                    raise ValueError('Agent batch does not match the Worker manifest')
                key = (server, assets_dir, cgroup_parent, manifest)
                if self.prepared is None:
                    if self.agents:
                        raise RuntimeError('staged registration requires a fresh deployment')
                    self.prepared = (key, *self._prepare(manifest, assets_dir))
                previous, runtime, seeds = self.prepared
                if key != previous or self.agents.keys() & satellites.keys():
                    raise ValueError('changed manifest or repeated registration batch')
            # A batch has one entry per satellite. Only different satellites
            # can run concurrently; the batch lock also excludes teardown.
            report = {'started': {}, 'errors': []}
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs = {}
                for name, spec in satellites.items():
                    jobs[name] = pool.submit(
                        self._start, nodes[name], server=server, assets_dir=assets_dir,
                        cgroup_parent=cgroup_parent, runtime=runtime,
                        seed=seeds.get(name), **spec,
                    )
                for name, job in jobs.items():
                    try:
                        report['started'][name] = job.result()
                    except Exception as error:
                        report['errors'].append({'satellite': name, 'error': str(error)})
            return report

    def start(self, node, **options):
        """Start a single Agent outside a batch."""
        validate_runtime(options.get('snapshotter', 'native'), options.get('offline_images') or {})
        with self.lock:
            return self._start(node, **options)

    def _start(self, node, *, server, assets_dir, cgroup_parent, node_ip, pod_cidr,
               cpu_max=None, memory_max=None, management=None,
               snapshotter="native", offline_images=None, seed=None, runtime=None):
        offline_images = {} if offline_images is None else offline_images
        validate_server(server)
        assets = Path(assets_dir).resolve(strict=True)
        parent = Path(cgroup_parent).resolve(strict=True)
        root = Path('/sys/fs/cgroup')
        if parent == root or not parent.is_relative_to(root):
            raise ValueError("expected a delegated cgroup parent on the Worker")
        enabled = (parent / "cgroup.subtree_control").read_text().split()
        if not set(CONTROLLERS.split()).issubset(enabled):
            raise ValueError("enable CPU, cpuset, IO, memory and PID controllers on the parent")

        for limit in (cpu_max, memory_max):
            if limit is not None and (type(limit) is not int or limit <= 0):
                raise ValueError("CPU quota and memory limits must be positive integers")

        common = runtime_files(assets)
        files = {**common, "join-token": "0600"}
        for archive in offline_images:
            if not (assets / 'offline' / archive).is_file():
                raise ValueError(f"missing Worker asset: offline/{archive}")
        token = assets / "join-token"
        if not token.is_file() or token.stat().st_mode & 0o077:
            raise ValueError("join-token must be a private Worker file")
        for name in files:
            if not (assets / name).is_file():
                raise ValueError(f"missing Worker asset: {name}")

        name = node.name
        spec = (node.pid, server, str(assets), str(parent), node_ip, pod_cidr, cpu_max, memory_max, management, snapshotter, offline_images)
        if name in self.agents:
            agent = self.agents[name]
            group, process, log = agent.group, agent.process, agent.log
            if spec != agent.spec or process is None or process.poll() is not None:
                raise RuntimeError(f"{name}: stop and reconcile existing Agent; see {log}")
            if offline_images:
                prepare_images(node, group, process, DATA_DIR, snapshotter, offline_images, assets / 'offline')
            return str(log)
        log_dir = self.workdir / 'k3s-logs'
        log_dir.mkdir(mode=0o700, exist_ok=True)
        log = log_dir / f'{name}.log'
        group = parent / f"starrynet-{name.lower()}"
        group.mkdir()
        cleanup = ExitStack()
        agent = self.agents[name] = Agent(node, group, log, spec, cleanup)
        if management is not None:
            attach_management(node, node_ip, server, management, cleanup)
        if cpu_max is not None:
            (group / "cpu.max").write_text(f"{cpu_max} 100000\n")
        if memory_max is not None:
            (group / "memory.max").write_text(f"{memory_max}\n")

        for relative, mode in files.items():
            if relative.startswith('images/'):
                target = f"{DATA_DIR}/agent/{relative}"
            else:
                target = f"{DATA_DIR}/assets/{relative}"
            if runtime and relative in common:
                # Keep the images directory writable for each Agent's .cache.json.
                source = os.path.relpath(f'{DATA_DIR}/data/.starrynet/{relative}', os.path.dirname(target))
                link = 'mkdir -p "${2%/*}"; ln -sfnT -- "$1" "$2"'
                with node.run_in_root(('sh', '-ec', link, 'sh', source, target)) as process:
                    if process.wait():
                        raise RuntimeError(f'cannot link {relative} for {name}')
                continue
            stage = (
                "umask 022; mkdir -p \"${1%/*}\"; tmp=$(mktemp \"${1%/*}/.asset.XXXXXX\"); "
                "trap 'rm -f -- \"$tmp\"' EXIT; cat > \"$tmp\"; chmod \"$2\" \"$tmp\"; mv -f -- \"$tmp\" \"$1\""
            )
            with (assets / relative).open('rb') as source, node.run_in_root(
                ('sh', '-ec', stage, 'sh', target, mode), stdin=source, stderr=subprocess.PIPE,
            ) as copy:
                try:
                    _, error = copy.communicate(timeout=120)
                except subprocess.TimeoutExpired:
                    copy.kill()
                    copy.communicate()
                    raise
                if copy.returncode:
                    raise RuntimeError(error.decode(errors='replace').strip()[-512:])

        cni_bin_dir = f'{DATA_DIR}/assets/cni'
        if runtime:
            mount_runtime(node, runtime, f'{DATA_DIR}/data', cleanup)
            # The Agent bind-mounts this directory at /opt/cni/bin. Relative
            # links in assets/cni would resolve from the new mount point.
            cni_bin_dir = f'{DATA_DIR}/data/.starrynet/cni'
        if snapshotter == 'overlayfs':
            stores = self.workdir / 'containerd-stores'
            store = stores / name
            if seed:
                stores.mkdir(mode=0o700, exist_ok=True)
                store = Path(cleanup.enter_context(TemporaryDirectory(dir=stores, prefix=name + '-')))
            mount_store(node, store, f'{DATA_DIR}/agent/containerd', cleanup,
                        seed=seed.root if seed else None)
        agent.launch = dict(
            cgroup=group, server=server, node_name=name.lower(), node_ip=node_ip,
            pod_cidr=pod_cidr, binary=f"{DATA_DIR}/assets/k3s", data_dir=DATA_DIR,
            token_file=f"{DATA_DIR}/assets/join-token", cni_bin_dir=cni_bin_dir,
            snapshotter=snapshotter,
        )
        agent.start_runtime()
        while offline_images:
            try:
                prepare_images(node, group, agent.process, DATA_DIR, snapshotter, offline_images, assets / 'offline')
                break
            except (RuntimeError, subprocess.SubprocessError, OSError):
                if self.prepared is None or agent.process.poll() is None or agent.registration_restarts >= 2:
                    raise
                agent.restart_registration()
        return str(log)

    def stop(self):
        """Release sleeping and active Agents before their shared runtime."""
        with self.lock:
            for name, agent in list(self.agents.items()):
                agent.stop_runtime()
                agent.cleanup.close()
                agent.group.rmdir()
                del self.agents[name]
            self.seeds.close()
            self.prepared = None
