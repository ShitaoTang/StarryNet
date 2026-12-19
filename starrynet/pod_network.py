"""IPv4 Pod networking over explicitly selected StarryNet links."""

from ipaddress import IPv4Address, IPv4Network
import json
import subprocess

BRIDGE = "sn-pods"
ROUTE_TABLE = 119
RULE_PRIORITY = 10901
ROUTE_PROTOCOL = 242


def _pod_subnet(cidr):
    subnet = IPv4Network(cidr)
    if subnet.prefixlen > 30:
        raise ValueError("a Pod subnet needs a gateway and at least one Pod address")
    return subnet


def cni_config(pod_cidr):
    """Build a bridge/host-local CNI config for one satellite's IPv4 subnet."""
    subnet = _pod_subnet(pod_cidr)
    return {
        "cniVersion": "1.0.0",
        "name": "starrynet-pods",
        "plugins": [{
            "type": "bridge",
            "bridge": BRIDGE,
            "isGateway": True,
            "ipMasq": False,
            "ipam": {
                "type": "host-local",
                "subnet": str(subnet),
                "gateway": str(subnet.network_address + 1),
                "routes": [{"dst": "0.0.0.0/0"}],
            },
        }],
    }


def _check_disjoint(subnets):
    # A nested or duplicate prefix overlaps its predecessor in network order.
    previous = None
    for subnet in sorted(subnets):
        if previous is not None and subnet.network_address <= previous.broadcast_address:
            raise ValueError("Pod subnets must be disjoint")
        previous = subnet


def validate_pod_cidrs(satellites, *, cluster_cidr, pod_cidrs):
    """Validate the allocation without computing all satellite routes."""
    pool = IPv4Network(cluster_cidr)
    subnets = {}
    for name, cidr in pod_cidrs.items():
        if name not in satellites:
            raise ValueError(f"unknown Pod satellite {name!r}")
        subnet = _pod_subnet(cidr)
        if subnet == pool or not subnet.subnet_of(pool):
            raise ValueError("Pod subnets must be disjoint and smaller than the cluster CIDR")
        subnets[name] = subnet
    _check_disjoint(subnets.values())
    return subnets


def plan_pod_routes(links, *, cluster_cidr, pod_cidrs):
    """Plan symmetric minimum-hop Pod routes over reciprocal satellite links."""
    subnets = validate_pod_cidrs(links, cluster_cidr=cluster_cidr, pod_cidrs=pod_cidrs)

    # Keep only reciprocal IPv4 links. The gateway is the peer end's IP.
    neighbors = {}
    for source, peers in links.items():
        neighbors[source] = {}
        for peer, local in peers.items():
            if peer == source or peer not in links or source not in links[peer]:
                continue
            remote = links[peer][source]
            if local is not None and remote is not None and local.network == remote.network:
                if local.ip != remote.ip:
                    neighbors[source][peer] = (peer, str(remote.ip))

    # Transit conntrack needs both directions. Break shortest-path ties by the
    # set of satellites in the path, which is identical in reverse order.
    bit = {name: 1 << index for index, name in enumerate(sorted(links, reverse=True))}
    plan = {name: {} for name in links}
    for dst, subnet in subnets.items():
        cidr = str(subnet)
        visited = {dst}
        frontier = {dst: 0}
        while frontier:
            parents = {}
            for peer, mask in frontier.items():
                for source in neighbors[peer]:
                    if source in visited:
                        continue
                    if source not in parents or mask > frontier[parents[source]]:
                        parents[source] = peer
            for source, peer in parents.items():
                plan[source][cidr] = neighbors[source][peer]
            visited.update(parents)
            frontier = {source: frontier[peer] | bit[source] for source, peer in parents.items()}
    return plan


def configure_pod_routes(satellite, *, cluster_cidr, pod_cidr, routes):
    """Configure routes and an optional Pod bridge on the satellite's Worker.

    Pass the full map of remote CIDRs to (link name, peer IPv4). Omitted
    prefixes become unreachable. Keep CIDRs fixed and serialize link updates.
    """
    pool = IPv4Network(cluster_cidr)
    local = None if pod_cidr is None else _pod_subnet(pod_cidr)
    if local is not None and (not local.subnet_of(pool) or local == pool):
        raise ValueError("the local Pod subnet must be smaller than the cluster CIDR")

    paths = {}
    for cidr, (peer, gateway) in routes.items():
        network = _pod_subnet(cidr)
        if (network == pool or not network.subnet_of(pool)
                or (local is not None and network.overlaps(local))
                or network in paths):
            raise ValueError("remote Pod subnets must be disjoint and inside the cluster CIDR")
        link = satellite.peer2link.get(peer)
        gateway = IPv4Address(gateway)
        if (peer == "lo" or link is None or link.ipv4 is None
                or gateway not in link.ipv4.network or gateway == link.ipv4.ip):
            raise ValueError(f"invalid next hop on satellite link {peer!r}")
        link_network = link.ipv4.network
        if link_network.prefixlen < 31 and gateway in (link_network.network_address,
                                                       link_network.broadcast_address):
            raise ValueError(f"invalid next hop on satellite link {peer!r}")
        paths[network] = ("via", str(gateway), "dev", peer)
    _check_disjoint(paths)

    def ip(*args, input_text=None):
        return subprocess.run(
            ("nsenter", "-t", str(satellite.pid), "-n", "--", "ip", *args),
            check=True, capture_output=True, text=True, input=input_text, timeout=10,
        ).stdout

    table, priority, protocol = map(str, (ROUTE_TABLE, RULE_PRIORITY, ROUTE_PROTOCOL))
    rules = json.loads(ip("-4", "-j", "-N", "rule", "show"))
    own = [row for row in rules if row.get("priority") == RULE_PRIORITY]
    references = [
        row for row in rules if str(row.get("table")) == table
        and row.get("priority") != RULE_PRIORITY
    ]
    if references or len(own) > 1:
        raise RuntimeError("Pod routing table or rule priority is already in use")
    if own:
        rule = own[0]
        dest = rule.get("dst", "")
        if "dstlen" in rule:
            dest += "/" + str(rule["dstlen"])
        if (dest != str(pool) or str(rule.get("table")) != table
                or rule.get("src") != "all" or rule.get("flags")
                or set(rule) - {"priority", "src", "dst", "dstlen", "table", "protocol", "flags"}):
            raise RuntimeError("Pod routing rule priority is already in use")

    existing = json.loads(ip("-4", "-j", "-N", "route", "show", "table", "all"))
    previous = set()
    for row in existing:
        if str(row.get("table")) != table:
            continue
        if str(row.get("protocol")) != protocol:
            raise RuntimeError("Pod routing table contains a route owned by another caller")
        previous.add(IPv4Network(row["dst"]))

    desired = dict(paths)
    if local is not None:
        gateway = str(local.network_address + 1)
        bridges = json.loads(ip("-j", "link", "show", "type", "bridge"))
        if any(row["ifname"] == BRIDGE for row in bridges):
            addresses = json.loads(ip("-4", "-j", "address", "show", "dev", BRIDGE))
            if any((addr["local"], addr["prefixlen"]) != (gateway, local.prefixlen)
                   for device in addresses for addr in device.get("addr_info", [])):
                raise RuntimeError("Pod bridge already has a different IPv4 address")
        else:
            # Keep the gateway MAC stable when the Pod with the lowest veth MAC leaves.
            mac = "02:00:" + IPv4Address(gateway).packed.hex(":")
            ip("link", "add", BRIDGE, "address", mac, "type", "bridge")
        ip("link", "set", BRIDGE, "up")
        ip("-4", "address", "replace", f"{gateway}/{local.prefixlen}", "dev", BRIDGE)
        desired[local] = ("dev", BRIDGE, "scope", "link", "src", gateway)

    route = ("-4", "route")
    selectors = ("table", table, "proto", protocol)
    # An absent remote route must terminate here, before the main table.
    ip(*route, "replace", "unreachable", str(pool), *selectors)
    if not own:
        ip("-4", "rule", "add", "priority", priority, "to", str(pool), "lookup", table)

    commands = []
    for subnet in sorted(previous - set(desired) - {pool}):
        commands.append(("route", "del", str(subnet), *selectors))
    for subnet, args in sorted(desired.items()):
        commands.append(("route", "replace", str(subnet), *args, *selectors))
    # ip -batch parses lines itself. Only pass single, unquoted route tokens.
    if any(not token or not all(c.isascii() and (c.isalnum() or c in "./_:-")
                                for c in token) for row in commands for token in row):
        raise ValueError("invalid token in Pod route batch")
    if commands:
        ip("-4", "-batch", "-", input_text="".join(" ".join(row) + "\n" for row in commands))
