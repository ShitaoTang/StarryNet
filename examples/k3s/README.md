# Two K3s nodes on one StarryNet Worker

This example starts a native K3s Server and a local StarryNet Worker, creates two satellites, and runs one BusyBox Pod inside each satellite. Separate management interfaces connect both Agents to the Server. The topology has two snapshots: the first includes an inter-satellite link and the second removes it.

## Prepare the host

Use a disposable Linux machine with systemd, cgroup v2, overlayfs, Python 3.10+, a C compiler and Python headers, iproute2, and util-linux. The delegated cgroup needs cpu, cpuset, io, memory and pids. Install StarryNet from the checkout:

```sh
python3 -m venv .venv
.venv/bin/pip install .
```

Prepare these inputs for the host architecture:

- A native K3s executable.
- A CNI binary directory containing executable bridge, host-local and loopback plugins.
- An image archive containing the probe image and the sandbox (pause) image expected by your K3s version. For example, the tested K3s build uses docker.io/rancher/mirrored-pause:3.10.2. With both images available in Docker, create an archive with:

```sh
docker pull rancher/mirrored-library-busybox:1.37.0
docker pull rancher/mirrored-pause:3.10.2
docker save -o probes.tar rancher/mirrored-library-busybox:1.37.0 rancher/mirrored-pause:3.10.2
```

## Run

From the repository root, substitute the paths to your binary and plugins. Keep the checkout, virtual environment and inputs outside /tmp and /run; the launcher mounts private temporary filesystems there.

```sh
sudo systemd-run --scope --unit="starrynet-example-$(date +%s)" -p Delegate=yes \
  env PATH="$PWD/.venv/bin:$PATH" bash examples/k3s/run.sh "$PWD/.venv/bin/python" \
  --k3s /usr/local/bin/k3s --cni /opt/cni/bin --images "$PWD/probes.tar" \
  --image docker.io/rancher/mirrored-library-busybox:1.37.0
```

The program prints both Pods with their node names and IPs, runs ping in both directions, advances the topology, and repeats the probe via kubectl exec. Success ends with a PASS line. Each run uses a private PID, network and mount namespace and fresh cluster state. On exit, the scope and temporary cluster are released.

Add `--shell` to inspect the running cluster. In the lab shell use `kubectl get nodes -o wide`, `kubectl get pods -o wide` and `kubectl exec sh1sat1 -- ping -c 2 10.240.0.66` (use the displayed address of sh1sat2). Type `exit` to advance the topology and finish.
