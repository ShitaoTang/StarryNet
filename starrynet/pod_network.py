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


def configure_pod_routes(satellite, *, cluster_cidr, pod_cidr, routes):
    """Configure the Pod bridge and routes on the satellite's Worker.

    Pass the full map of remote CIDRs to (link name, peer IPv4). Omitted
    prefixes become unreachable. Keep CIDRs fixed and serialize link updates.
    """
    pool = IPv4Network(cluster_cidr)
    local = _pod_subnet(pod_cidr)
    if not local.subnet_of(pool) or local == pool:
        raise ValueError("the local Pod subnet must be smaller than the cluster CIDR")

    paths = {}
    for cidr, (peer, gateway) in routes.items():
        network = _pod_subnet(cidr)
        if not network.subnet_of(pool) or network.overlaps(local) or any(
            network.overlaps(existing) for existing in paths
        ):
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

    def ip(*args):
        return subprocess.run(
            ("nsenter", "-t", str(satellite.pid), "-n", "--", "ip", *args),
            check=True, capture_output=True, text=True, timeout=10,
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

    gateway = str(local.network_address + 1)
    bridges = json.loads(ip("-j", "link", "show", "type", "bridge"))
    if any(row["ifname"] == BRIDGE for row in bridges):
        addresses = json.loads(ip("-4", "-j", "address", "show", "dev", BRIDGE))
        if any((addr["local"], addr["prefixlen"]) != (gateway, local.prefixlen)
               for device in addresses for addr in device.get("addr_info", [])):
            raise RuntimeError("Pod bridge already has a different IPv4 address")
    else:
        ip("link", "add", BRIDGE, "type", "bridge")
    ip("link", "set", BRIDGE, "up")
    ip("-4", "address", "replace", f"{gateway}/{local.prefixlen}", "dev", BRIDGE)

    route = ("-4", "route")
    selectors = ("table", table, "proto", protocol)
    # An absent remote route must terminate here, before the main table.
    ip(*route, "replace", "unreachable", str(pool), *selectors)
    if not own:
        ip("-4", "rule", "add", "priority", priority, "to", str(pool), "lookup", table)

    desired = {local: ("dev", BRIDGE, "scope", "link", "src", gateway), **paths}
    for subnet in sorted(previous - set(desired) - {pool}):
        ip(*route, "del", str(subnet), *selectors)
    for subnet, args in sorted(desired.items()):
        ip(*route, "replace", str(subnet), *args, *selectors)
