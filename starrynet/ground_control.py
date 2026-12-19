"""Satellite control sockets stay open while K3s Agents sleep."""
from concurrent.futures import ThreadPoolExecutor
import errno
import hmac
import json
from secrets import token_hex
import selectors
import socket
from subprocess import TimeoutExpired
import threading
import time


PORT = 18773
TRANSIENT = {errno.EAGAIN, errno.ENETUNREACH, errno.EHOSTUNREACH, errno.ENOBUFS, errno.ENETDOWN}


def control_key(password):
    return hmac.digest(password.encode(), b'starrynet-ground-control-v1', 'sha256')


def packet(key, body):
    data = json.dumps(body, separators=(',', ':'), allow_nan=False).encode()
    return hmac.digest(key, data, 'sha256') + data


def unpack(key, wire):
    mac, data = wire[:32], wire[32:]
    if hmac.compare_digest(mac, hmac.digest(key, data, 'sha256')):
        return json.loads(data)
    return {}


def _bound(pid, address, port):
    from .sn_orchestrator import _switch_netns

    _switch_netns(pid)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 << 20)
        sock.bind((address, port))
        return sock
    except BaseException:
        sock.close()
        raise


def send(sock, message, peer):
    try:
        sock.sendto(message, peer)
    except OSError as error:
        if error.errno not in TRANSIENT:
            raise


class SatelliteControl:
    def __init__(self, nodes, station_ip, password, intent):
        self.station_ip = station_ip
        self.key = control_key(password)
        self.intent = intent
        self.nodes = nodes
        self.sensors = (None, {})
        self.last_intent = {}
        self.poll = selectors.DefaultSelector()
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.serve, daemon=True, name='satellite-control')
        try:
            # Keep namespace changes off the daemon thread.
            with ThreadPoolExecutor(1) as pool:
                for name, node in nodes.items():
                    sock = pool.submit(_bound, node.pid, node.ground_ip, PORT).result()
                    self.poll.register(sock, selectors.EVENT_READ, name)
            self.thread.start()
        except BaseException:
            self.close()
            raise

    def close(self):
        self.stop.set()
        if self.thread.is_alive():
            self.thread.join()
        for key in list(self.poll.get_map().values()):
            key.fileobj.close()
        self.poll.close()

    def set_sensors(self, generation, levels):
        if levels.keys() != self.nodes.keys():
            raise ValueError('incomplete local sensor update')
        self.sensors = generation, levels
        return len(levels)

    def handle(self, name, request):
        op = request['op']
        if op == 'observe':
            generation, values = self.sensors
            if generation and generation == request['generation']:
                return values[name]
            raise ValueError('stale observation')
        if self.intent is None:
            raise ValueError('Agent operations disabled')
        node = self.nodes[name]
        if op == 'agent_revision':
            return self.intent(node)
        if op != 'agent_intent':
            raise ValueError('unexpected operation')
        nonce, result = self.last_intent.get(name, (None, None))
        if nonce != request['id']:
            # A timed-out stop may already have killed the Agent.
            self.last_intent[name] = request['id'], None
            result = self.intent(node, request['operation'], request['epoch'], request['serial'])
            self.last_intent[name] = request['id'], result
        return result

    def _reply(self, sock, peer, name, request):
        try:
            value = self.handle(name, request)
        except (KeyError, ValueError, OSError, RuntimeError, TimeoutExpired):
            value = None
        send(sock, packet(self.key, dict(reply=request['id'], source=name, value=value)), peer)

    def serve(self):
        # Stopping an Agent can take longer than the telemetry timeout.
        pending = None
        with ThreadPoolExecutor(1) as commands:
            while not self.stop.is_set():
                for key, _ in self.poll.select(0.2):
                    sock, name = key.fileobj, key.data
                    wire, peer = sock.recvfrom(2048)
                    if peer[0] != self.station_ip:
                        continue
                    request = unpack(self.key, wire)
                    if request.get('target') != name or not request.get('id'):
                        continue
                    if request.get('op') == 'observe':
                        self._reply(sock, peer, name, request)
                    elif pending is None or pending.done():
                        pending = commands.submit(self._reply, sock, peer, name, request)


class GroundControl:
    def __init__(self, sn, pid):
        self.workers = {}
        self.targets = {}
        self.sockets = {}
        station = sn.ground.station
        ip = sn.ground.addresses[station]
        for name, addr in sn.ground.addresses.items():
            if name != station:
                w = sn.nodes[name].worker
                self.workers.setdefault(w, []).append(name)
                self.targets[name] = (addr, control_key(w.password))
        try:
            with ThreadPoolExecutor(1) as pool:
                for channel in [None, *self.workers]:
                    self.sockets[channel] = pool.submit(_bound, pid, ip, 0).result()
        except BaseException:
            self.close()
            raise

    def close(self):
        for s in self.sockets.values():
            s.close()

    def exchange(self, channel, names, op, timeout, **fields):
        sock = self.sockets[channel]
        nonce = token_hex(16)
        pending = {}
        for name in names:
            addr, key = self.targets[name]
            pending[name] = (addr, packet(key, dict(target=name, id=nonce, op=op, **fields)))
        results = {}
        deadline = time.monotonic() + timeout
        while pending and time.monotonic() < deadline:
            # Never inherit the last receive timeout. A full send queue leaves
            # the request pending for the next round under the same deadline.
            sock.setblocking(False)
            for num, (addr, data) in enumerate(pending.values(), 1):
                send(sock, data, (addr, PORT))
                # Pace polls to avoid overflowing the ground link queue.
                if num % 100 == 0:
                    time.sleep(0.001)
            retry = min(deadline, time.monotonic() + 0.7)
            by_ip = {addr: name for name, (addr, _) in pending.items()}
            while pending and (left := retry - time.monotonic()) > 0:
                sock.settimeout(left)
                try:
                    wire, (addr, port) = sock.recvfrom(2048)
                except socket.timeout:
                    break
                name = by_ip.get(addr)
                if port != PORT or name not in pending:
                    continue
                reply = unpack(self.targets[name][1], wire)
                if reply.get('reply') != nonce or reply.get('source') != name:
                    continue
                if reply['value'] is None:
                    raise RuntimeError(f'{name}: rejected {op}')
                results[name] = reply['value']
                del pending[name]
        if pending:
            raise TimeoutError(f'{op}: no ground response from {len(pending)} satellites, e.g. {next(iter(pending))}')
        return results

    def rpc(self, worker, action, target, **fields):
        if target not in self.workers[worker]:
            raise ValueError('unexpected satellite for Worker')
        return self.exchange(worker, [target], action, 15, **fields)[target]

    def observe(self, levels, timeout=4):
        # Inject readings over the physical network, then poll over the ground link.
        generation = token_hex(16)
        with ThreadPoolExecutor(len(self.workers)) as pool:
            jobs = [pool.submit(w.set_sensors, generation, {n: levels[n] for n in names})
                    for w, names in self.workers.items()]
            for job in jobs:
                job.result()
        return self.exchange(None, self.targets, 'observe', timeout, generation=generation)
