"""Two satellites, one inter-satellite link and a separate management network."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import subprocess
from tempfile import TemporaryDirectory
import time

from starrynet.sn_synchronizer import StarryNet

SERVER = 'https://192.0.2.1:6443'
POOL = '10.240.0.0/24'
NODES = ('SH1SAT1', 'SH1SAT2')


def run(*args, **kwargs):
    return subprocess.run(args, check=True, text=True, timeout=120, **kwargs)


def stop(process):
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def wait_for(process, command):
    for _ in range(90):
        if process.poll() is not None:
            raise RuntimeError(f'{process.args[0]} exited with status {process.returncode}')
        if subprocess.run(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                          timeout=10).returncode == 0:
            return
        time.sleep(1)
    raise TimeoutError(f'Timed out waiting for {command[0]}')


def example(work, args, stack):
    assets = work / 'assets'
    assets.mkdir()
    (assets / 'k3s').symlink_to(args.k3s.resolve(strict=True))
    (assets / 'cni').symlink_to(args.cni.resolve(strict=True))
    (assets / 'images').mkdir()
    (assets / 'images' / args.images.name).symlink_to(args.images.resolve(strict=True))
    token = secrets.token_hex(32)
    token_path = assets / 'join-token'
    token_path.write_text(token)
    token_path.chmod(0o600)
    config = work / 'kubeconfig'
    kubectl = (args.k3s, 'kubectl', '--kubeconfig', config)
    server = subprocess.Popen((
        args.k3s, 'server', '--config', '/dev/null', '--data-dir', work / 'server',
        '--token-file', token_path, '--write-kubeconfig', config, '--bind-address', '192.0.2.1',
        '--node-ip', '192.0.2.1', '--advertise-address', '192.0.2.1', '--tls-san', '192.0.2.1',
        '--cluster-cidr', POOL, '--flannel-backend=none', '--disable-network-policy',
        '--disable-agent', '--disable-kube-proxy', '--kube-controller-manager-arg=allocate-node-cidrs=false',
        '--disable', 'traefik,coredns,servicelb,metrics-server,local-storage',
    ))
    stack.callback(stop, server)
    kubectl += ('--server', SERVER)
    wait_for(server, (*kubectl, '--request-timeout=3s', 'get', '--raw=/readyz'))

    template = json.loads(Path(__file__).with_name('topology.json').read_text())
    machine = template['Machines'][0]
    machine['password'] = secrets.token_hex(16)
    topology = work / 'topology.json'
    topology.write_text(json.dumps(template))
    worker_dir = work / 'worker'
    worker_dir.mkdir()
    worker = subprocess.Popen(("sn-worker", '--workdir', worker_dir,
                               '--port', str(machine['port']), '--username', machine['username'],
                               '--password', machine['password']))
    stack.callback(stop, worker)
    sn = StarryNet(str(topology), [])
    # Wait for the local Worker listener before sending the topology.
    wait_for(worker, ('sh', '-c', f'ss -Hltn "sport = :{machine["port"]}" | grep -q .'))
    sn.create_nodes()
    stack.callback(sn.clean)
    sn.create_links()
    agents = {}
    for i, name in enumerate(NODES):
        host, peer = f'mgmt{i}', f'agent{i}'
        gateway, address = f'198.18.{i}.1', f'198.18.{i}.2'
        run('ip', 'link', 'add', host, 'type', 'veth', 'peer', 'name', peer)
        run('ip', 'addr', 'add', gateway + '/30', 'dev', host)
        run('ip', 'link', 'set', host, 'up')
        run('ip', 'link', 'set', peer, 'netns', name)
        run('ip', '-n', name, 'addr', 'add', address + '/30', 'dev', peer)
        run('ip', '-n', name, 'link', 'set', peer, 'up')
        run('ip', '-n', name, 'route', 'add', '192.0.2.1/32', 'via', gateway)
        agents[name] = {'node_ip': address, 'pod_cidr': f'10.240.0.{64*i}/26'}

    stack.callback(sn.stop_k3s)
    worker_options = {'assets_dir': assets, 'cgroup_parent': os.environ['SN_CGROUP']}
    sn.deploy_k3s(server=SERVER, cluster_cidr=POOL, agents=agents, kubeconfig=config,
                  kubectl=(args.k3s, 'kubectl'), workers={0: worker_options})
    run(*kubectl, 'create', 'serviceaccount', 'probe')
    for name in NODES:
        pod = {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': name.lower()},
               'spec': {'nodeName': name.lower(), 'serviceAccountName': 'probe',
                        'automountServiceAccountToken': False, 'containers': [{
                            'name': 'probe', 'image': args.image, 'imagePullPolicy': 'Never',
                            'command': ['sleep', '3600']}]}}
        run(*kubectl, 'create', '-f', '-', input=json.dumps(pod))
    run(*kubectl, 'wait', '--for=condition=Ready', 'pods', '--all', '--timeout=100s')
    run(*kubectl, 'get', 'pods', '-o', 'wide')
    pods = [name.lower() for name in NODES]
    ips = [run(*kubectl, 'get', 'pod', pod, '-o', 'jsonpath={.status.podIP}',
               capture_output=True).stdout for pod in pods]
    for source, address in zip(pods, reversed(ips)):
        run(*kubectl, 'exec', source, '--', 'ping', '-c', '2', '-W', '2', address)

    if args.shell:
        run(*kubectl, 'config', 'set-cluster', 'default', '--server', SERVER)
        (work / 'kubectl').symlink_to(args.k3s.resolve())
        print('Inspect the Pods with kubectl. Exit the shell to cut the ISL.', flush=True)
        subprocess.run(['bash'], check=True, env={**os.environ, 'KUBECONFIG': str(config),
                                                  'PATH': f"{work}:{os.environ['PATH']}"})

    sn.start_emulation()  # The second snapshot removes the only ISL.
    for source, address in zip(pods, reversed(ips)):
        run(*kubectl, 'exec', source, '--', 'sh', '-c',
            'if ping -c 1 -W 2 "$1"; then exit 1; fi', 'sh', address)
    print('PASS: both Pods are Ready; removing the ISL interrupted Pod traffic.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ('k3s', 'cni', 'images'):
        parser.add_argument('--' + option, type=Path, required=True)
    parser.add_argument('--image', default='docker.io/rancher/mirrored-library-busybox:1.37.0')
    parser.add_argument('--shell', action='store_true', help='open a lab shell before cutting the link')
    args = parser.parse_args()
    with TemporaryDirectory(dir='/run') as directory, ExitStack() as stack:
        example(Path(directory), args, stack)
