"""Prepare offline images in the containerd instance belonging to an Agent."""

from contextlib import ExitStack
import os
from pathlib import Path
import re
import subprocess
import time


def validate_runtime(snapshotter, images):
    if snapshotter not in ('native', 'overlayfs'):
        raise ValueError('snapshotter must be native or overlayfs')
    if not isinstance(images, dict):
        raise ValueError('offline_images must map archive names to image references with digests')
    for archive, image in images.items():
        if (not isinstance(archive, str) or not re.fullmatch(r'[A-Za-z0-9][\w.-]*\.tar', archive)
                or not isinstance(image, str)
                or not re.fullmatch(r'[a-z0-9][a-zA-Z0-9./:_-]*:[\w.-]+@sha256:[0-9a-f]{64}', image)):
            raise ValueError('expected an archive basename and a tagged image pinned by SHA-256')


def mount_store(node, store, target, cleanup):
    # The satellite root is itself an overlay. Give its inner overlayfs a
    # dedicated upper/work filesystem on the Worker, visible only in this node.
    store.mkdir(mode=0o700, parents=True, exist_ok=True)
    with node.run_in_root(('mkdir', '-p', target)) as process:
        if process.wait():
            raise RuntimeError(f'cannot create {target}')
    import pyctr
    with ExitStack() as stack:
        ns = os.open(f'/proc/{node.pid}/ns/mnt', os.O_RDONLY)
        stack.callback(os.close, ns)
        destination = os.open(f'/proc/{node.pid}/root{target}', os.O_PATH | os.O_DIRECTORY)
        stack.callback(os.close, destination)
        pyctr.bind_directory(str(store), ns, destination)

    def unmount():
        with node.run_in_root(('umount', target)) as process:
            if process.wait():
                raise RuntimeError(f'cannot unmount {target}')
    cleanup.callback(unmount)


def prepare_images(node, group, process, data_dir, snapshotter, images):
    socket = '/run/k3s/containerd/containerd.sock'
    network_namespace = os.readlink(f'/proc/{node.pid}/ns/net')
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError('Agent exited before containerd became ready')
        try:
            pids = (group / 'runtime/cgroup.procs').read_text().split()
        except FileNotFoundError:
            # The launcher creates the delegated leaf after Popen returns.
            pids = []
        for pid in pids:
            try:
                if os.readlink(f'/proc/{pid}/ns/net') != network_namespace:
                    continue
                if Path(f'/proc/{pid}/root{socket}').is_socket():
                    break
            except FileNotFoundError:
                continue
        else:
            time.sleep(0.5)
            continue
        # Use the Agent mount namespace for both the socket and snapshot mounts.
        root = f'/proc/{pid}/root'
        ctr = ('nsenter', '-t', pid, '-m', '-n', '-p', f'--root={root}', f'--wd={root}', '--',
               f'{data_dir}/data/current/bin/ctr', '--address', socket, '--namespace', 'k8s.io')
        if subprocess.run((*ctr, 'version'), capture_output=True, timeout=5).returncode == 0:
            break
        time.sleep(0.5)
    else:
        raise TimeoutError('timed out waiting for the Agent containerd socket')

    for archive, image in images.items():
        tag, digest = image.split('@')
        def unpacked():
            output = subprocess.check_output((*ctr, 'images', 'check', '--snapshotter', snapshotter,
                                              f'name=="{tag}"'), text=True, timeout=30)
            return any(len(row) >= 5 and row[0] == tag and row[2:4] == [digest, 'complete']
                       and row[-1] == 'true' for row in map(str.split, output.splitlines()))
        if not unpacked():
            subprocess.run((*ctr, 'images', 'import', '--local', '--snapshotter', snapshotter,
                            '--base-name', tag.rsplit(':', 1)[0], f'{data_dir}/offline/{archive}'),
                           check=True, timeout=300)
        if not unpacked():
            raise RuntimeError(f'{image} is not fully unpacked in {snapshotter}')
