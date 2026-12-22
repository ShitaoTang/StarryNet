"""Prepare offline images in the containerd instance belonging to an Agent."""

from collections import Counter
from contextlib import ExitStack
import os
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory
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


def _bind(node, store, target):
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


# Only the content and committed layer files are shared. containerd must
# allocate its own metadata, active snapshot upperdirs and workdirs.
_ATTACH_LAYERS = r"""
cd "$1"
mount -o remount,bind,ro .seed
# Keep ingest and blobs on the same mount for containerd atomic renames.
content=io.containerd.content.v1.content
mkdir -p "$content" .upper .work
mount -t overlay overlay -o "lowerdir=$1/.seed/$content,upperdir=$1/.upper,workdir=$1/.work" "$content"
for layer in .seed/io.containerd.snapshotter.v1.overlayfs/snapshots/*/fs; do
    test -d "$layer" || continue
    dst=${layer#.seed/}
    mkdir -p "$dst"
    mount -o bind,ro "$layer" "$dst"
done
"""


def _mount(node, directory, target, cleanup):
    _bind(node, directory, target)

    def unmount():
        with node.run_in_root(('umount', '-R', target)) as process:
            if process.wait():
                raise RuntimeError(f'cannot unmount {target}')
    cleanup.callback(unmount)


def mount_runtime(node, data, target, cleanup):
    """Expose only the immutable K3s distribution in this satellite."""
    _mount(node, data, target, cleanup)
    with node.run_in_root(('mount', '-o', 'remount,bind,ro', target)) as process:
        if process.wait():
            raise RuntimeError(f'cannot protect the K3s runtime for {node.name}')


def mount_store(node, store, target, cleanup, seed=None):
    # The satellite root is itself an overlay. Give the inner snapshotter
    # a real filesystem for its writable layers.
    store.mkdir(mode=0o700, parents=True, exist_ok=True)
    if seed:
        _copy_metadata(seed, store)
    _mount(node, store, target, cleanup)
    if seed:
        _bind(node, seed, target + '/.seed')
        with node.run_in_root(('sh', '-ec', _ATTACH_LAYERS, 'sh', target)) as process:
            if process.wait():
                raise RuntimeError(f'cannot attach shared layers for {node.name}')


def prepare_images(node, group, process, data_dir, snapshotter, images, directory):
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
            except (FileNotFoundError, PermissionError, ProcessLookupError):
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

    _import_images(ctr, snapshotter, images, directory)


def _import_images(ctr, snapshotter, images, directory):
    for archive, image in images.items():
        tag, digest = image.split('@')
        def unpacked():
            output = subprocess.check_output((*ctr, 'images', 'check', '--snapshotter', snapshotter,
                                              f'name=="{tag}"'), text=True, timeout=30)
            return any(len(row) >= 5 and row[0] == tag and row[2:4] == [digest, 'complete']
                       and row[-1] == 'true' for row in map(str.split, output.splitlines()))
        if not unpacked():
            # Open only this archive on the Worker. nsenter passes the descriptor
            # through to ctr without exposing the asset directory in the satellite.
            with (directory / archive).open('rb') as source:
                subprocess.run((*ctr, 'images', 'import', '--local', '--snapshotter', snapshotter,
                                '--base-name', tag.rsplit(':', 1)[0], '-'),
                               stdin=source, check=True, timeout=300)
            if not unpacked():
                raise RuntimeError(f'{image} is not fully unpacked in {snapshotter}')

        # Offline Pods use Never. Keep the image available on idle migration targets.
        subprocess.run((*ctr, 'images', 'label', tag, 'io.cri-containerd.pinned=pinned'),
                       check=True, stdout=subprocess.DEVNULL, timeout=30)


def common_images(manifests):
    """Share only images requested with the same digest by every participating Agent."""
    sets = [set(images.items()) for images in manifests]
    return dict(sorted(set.intersection(*sets))) if len(sets) > 1 else {}


def image_groups(manifests):
    """Partition a Worker batch by demand, keeping shared subsets as parent seeds."""
    pending = [(manifests, None)]
    while pending:
        group, parent = pending.pop()
        if len(group) < 2:
            continue
        shared = common_images(group.values())
        if shared and shared != parent:
            yield group.keys(), shared, parent
        # Split on the most widely used remaining archive. Singletons import
        # their extra images directly, without another temporary containerd.
        counts = Counter(pair for images in group.values() for pair in images.items()
                         if pair not in shared.items())
        if not counts:
            continue
        pair, count = counts.most_common(1)[0]
        if count < 2:
            continue
        with_image = {k: v for k, v in group.items() if pair in v.items()}
        others = {k: v for k, v in group.items() if k not in with_image}
        pending.extend(((others, shared), (with_image, shared)))


def _copy_metadata(seed, store):
    # Don't clone the daemon identity or a writable snapshot.
    for db in ('io.containerd.metadata.v1.bolt/meta.db',
               'io.containerd.snapshotter.v1.overlayfs/metadata.db'):
        (store / db).parent.mkdir(mode=0o700)
        shutil.copy2(seed / db, store / db)


def extend_seed(parent, seed):
    """Fork a stopped seed before starting Agents. Only committed data is immutable."""
    _copy_metadata(parent, seed)
    for tree in ('io.containerd.content.v1.content/blobs',
                 'io.containerd.snapshotter.v1.overlayfs/snapshots'):
        (seed / tree).parent.mkdir(mode=0o700, exist_ok=True)
        subprocess.run(('cp', '-al', '--', parent / tree, seed / tree), check=True, timeout=120)


def runtime_files(assets):
    """Only these files may be exposed to every Agent in a batch."""
    files = {'k3s': '0755', 'cni/bridge': '0755', 'cni/host-local': '0755', 'cni/loopback': '0755'}
    for image in sorted((assets / 'images').glob('*.tar*')):
        if image.is_file():
            files[f'images/{image.name}'] = '0644'
    return files


def extract_runtime(assets, runtime):
    """Extract once per batch. The resulting data tree is relocatable and read-only on Agents."""
    # A matching host installation otherwise makes K3s skip local extraction.
    extract = '''
    host=/var/lib/rancher/k3s/data
    if test -d "$host"; then mount -t tmpfs tmpfs "$host"; fi
    exec "$1" kubectl --kubeconfig=/dev/null version --client
    '''
    subprocess.run(('unshare', '--mount', '--propagation', 'private', 'sh', '-ec', extract,
                    'sh', assets / 'k3s'), env=dict(os.environ, K3S_DATA_DIR=runtime),
                   check=True, stdout=subprocess.DEVNULL, timeout=90)
    data = runtime / 'data'
    # K3s creates absolute links on the Worker. Keep them valid at the Agent mount point.
    for link in [data / 'current', *(data / 'cni').iterdir()]:
        if link.is_symlink() and link.readlink().is_absolute():
            relative = os.path.relpath(link.readlink(), link.parent)
            link.unlink()
            link.symlink_to(relative)

    # Reuse the existing read-only mount. Never expose the Worker asset
    # directory itself: it also contains the join token and private images.
    for name, mode in runtime_files(assets).items():
        target = data / '.starrynet' / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(assets / name, target)
        target.chmod(int(mode, 8))
    return data


def build_seed(assets, seed, images, data):
    """Import once with the exact K3s runtime. Only copy metadata after a clean stop."""
    with TemporaryDirectory(prefix='sn-img-') as tmp:
        base = Path(tmp)
        binaries = data / 'current/bin'
        config = base / 'config.toml'
        config.write_text('version = 3\ndisabled_plugins = ["io.containerd.grpc.v1.cri", '
                          '"io.containerd.cri.v1.images", "io.containerd.cri.v1.runtime", '
                          '"io.containerd.nri.v1.nri"]\n')
        socket = str(base / 'containerd.sock')
        cmd = ('unshare', '--mount', '--net', binaries / 'containerd', '--config', config,
               '--root', seed, '--state', base / 'state', '--address', socket, '--log-level', 'error')
        ctr = (binaries / 'ctr', '--address', socket, '--namespace', 'k8s.io')
        with subprocess.Popen(cmd) as daemon:
            try:
                deadline = time.monotonic() + 30
                while not Path(socket).is_socket():
                    if daemon.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError('Worker image preparation runtime did not start')
                    time.sleep(0.1)
                _import_images(ctr, 'overlayfs', images, assets / 'offline')
            finally:
                daemon.terminate()
                try:
                    daemon.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    daemon.kill()
                    raise
        if daemon.returncode:
            raise RuntimeError('Worker image preparation runtime did not stop cleanly')
