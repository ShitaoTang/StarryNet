"""Worker-side lifecycle for Agents in existing satellites."""

from pathlib import Path
import subprocess
import threading
import time

from .k3s import start_agent, validate_server

DATA_DIR = "/var/lib/starrynet/k3s"
CONTROLLERS = "cpu cpuset io memory pids"


class SatelliteAgents:
    def __init__(self, workdir):
        self.workdir = Path(workdir)
        self.agents = {}
        self.lock = threading.Lock()

    def start(self, node, *, server, assets_dir, cgroup_parent, node_ip, pod_cidr,
              cpu_max=None, memory_max=None):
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

        files = {
            "k3s": "0755",
            "join-token": "0600",
            "cni/bridge": "0755",
            "cni/host-local": "0755",
            "cni/loopback": "0755",
        }
        for image in sorted((assets / "images").glob("*.tar*")):
            if image.is_file():
                files[f"images/{image.name}"] = "0644"
        token = assets / "join-token"
        if not token.is_file() or token.stat().st_mode & 0o077:
            raise ValueError("join-token must be a private Worker file")
        for name in files:
            if not (assets / name).is_file():
                raise ValueError(f"missing Worker asset: {name}")

        name = node.name
        spec = (node.pid, server, str(assets), str(parent), node_ip, pod_cidr, cpu_max, memory_max)
        with self.lock:
            if name in self.agents:
                group, process, log, previous = self.agents[name]
                if spec != previous or process is None or process.poll() is not None:
                    raise RuntimeError(f"{name}: stop and reconcile existing Agent; see {log}")
                return str(log)
            log_dir = self.workdir / 'k3s-logs'
            log_dir.mkdir(mode=0o700, exist_ok=True)
            log = log_dir / f'{name}.log'
            group = parent / f"starrynet-{name.lower()}"
            group.mkdir()
            self.agents[name] = (group, None, log, spec)
            if cpu_max is not None:
                (group / "cpu.max").write_text(f"{cpu_max} 100000\n")
            if memory_max is not None:
                (group / "memory.max").write_text(f"{memory_max}\n")

            for relative, mode in files.items():
                if relative.startswith('images/'):
                    target = f"{DATA_DIR}/agent/{relative}"
                else:
                    target = f"{DATA_DIR}/assets/{relative}"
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

            with log.open('ab') as output:
                process = start_agent(
                    node, cgroup=group, server=server, node_name=name.lower(), node_ip=node_ip,
                    pod_cidr=pod_cidr, binary=f"{DATA_DIR}/assets/k3s", data_dir=DATA_DIR,
                    token_file=f"{DATA_DIR}/assets/join-token", cni_bin_dir=f"{DATA_DIR}/assets/cni",
                    stdout=output, stderr=subprocess.STDOUT,
                )
            self.agents[name] = (group, process, log, spec)
            return str(log)

    def stop(self):
        """Stop only the cgroups created by this Worker instance."""
        with self.lock:
            for name, (group, process, _, _) in list(self.agents.items()):
                (group / 'cgroup.kill').write_text('1\n')
                if process is not None:
                    process.wait(timeout=10)
                deadline = time.monotonic() + 10
                while 'populated 1' in (group / 'cgroup.events').read_text().splitlines():
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"{name}: Agent cgroup is still populated")
                    time.sleep(0.1)
                directories = sorted((path for path in group.rglob('*') if path.is_dir()),
                                     key=lambda path: len(path.parts), reverse=True)
                for directory in directories:
                    directory.rmdir()
                group.rmdir()
                del self.agents[name]
