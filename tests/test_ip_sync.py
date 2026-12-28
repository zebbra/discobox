"""ip_sync: the read-only plan for an HA pair's floating IPs (profile threenode, VRF from the prefix)."""
from __future__ import annotations

import ipaddress
import os
import sys
from types import SimpleNamespace as NS

import pytest
import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import ConfigError, parse_settings  # noqa: E402
from discobox.ip_sync import IpSyncError, plan_ips  # noqa: E402

RULE = {"name": "web", "match": {"name": r"web0001p[12]h\..*"}, "interfaces": "port1-V100|port2-V200",
        "profile": "threenode", "dns_name": True}
VRF_A, VRF_B = NS(id=1, name="vrf-a"), NS(id=2, name="vrf-b")
P1, P2 = "192.0.2.11", "192.0.2.12"


def _rules(**over):
    return parse_settings({"ip_sync": {"rules": [{**RULE, **over}]}}).ip_sync.model_dump()["rules"]


def _dev(i, name, ip=None):
    return NS(id=i, name=name, primary_ip4=NS(address=f"{ip}/24") if ip else None)


D1, D2 = _dev(1, "web0001p1h.example.net", P1), _dev(2, "web0001p2h.example.net", P2)
D0 = _dev(3, "web0001p0h.example.net")


def _row(alias, port="port1-V100", dns=None, subnet=None):
    return {"alias": alias, "port": port, "dns": dns, "subnet": subnet or f"{alias}/32", "vrf": ""}


def _ip(i, address, vrf=VRF_A, dev=None, iface=None, dns=""):
    return NS(id=i, address=address, vrf=vrf, dns_name=dns,
              assigned_object_type="dcim.interface" if dev else None,
              assigned_object=NS(name=iface, device=dev) if dev else None)


class ReadOnly:
    """A Netbox endpoint with filter() only: any write is an AttributeError."""
    def __init__(self, fn):
        self.filter = fn


class FakeNb:
    def __init__(self, devices=(D1, D2, D0), prefixes=(("198.51.100.0/24", VRF_A),), ips=(), ifaces=()):
        self.devices = devices
        nets = [NS(id=n, prefix=p, vrf=v) for n, (p, v) in enumerate(prefixes)]

        def by_prefix(contains=None, within=None):
            block = ipaddress.ip_network(contains or within)
            return [p for p in nets if (block.subnet_of(ipaddress.ip_network(p.prefix)) if contains else
                                        ipaddress.ip_network(p.prefix).subnet_of(block)
                                        and ipaddress.ip_network(p.prefix) != block)]

        def by_ip(address=None, device_id=None):
            if address is not None:
                return [i for i in ips if i.address.split("/")[0] in address]
            return [i for i in ips if i.assigned_object and i.assigned_object.device.id == device_id]

        self.nb = NS(
            dcim=NS(devices=ReadOnly(lambda name__ie: [d for d in devices if d.name.lower() == name__ie.lower()]),
                    interfaces=ReadOnly(lambda device_id: [NS(name=n) for n in ifaces])),
            ipam=NS(prefixes=ReadOnly(by_prefix), ip_addresses=ReadOnly(by_ip)))

    def find_ha_partner(self, name):
        other = name.replace("p1h", "p2h") if "p1h" in name else name.replace("p2h", "p1h")
        return next((d for d in self.devices if d.name == other), None)


class FakeNd:
    def __init__(self, p1, p2=None):
        self.rows = {P1: p1, P2: p1 if p2 is None else p2}

    def get_device_ips(self, ip):
        if isinstance(self.rows[ip], Exception):
            raise self.rows[ip]
        return self.rows[ip]

    def find_canonical_ip(self, ip):
        return None


def _one(row, **nb):
    plan = plan_ips(FakeNb(**nb), FakeNd([row]), D1, _rules())
    assert len(plan["items"]) == 1
    return plan["items"][0]


def test_new_ips_merged_over_both_members() -> None:
    rows = [_row("198.51.100.10", dns="App.example.net."), _row("198.51.100.9", "port2-V200"),
            _row("10.9.9.1", "ha1"), _row(P1, "port1-V100")]
    plan = plan_ips(FakeNb(ifaces=["port1-V100"]), FakeNd(rows), D2, _rules())
    assert [i["address"] for i in plan["items"]] == ["198.51.100.9/32", "198.51.100.10/32"]
    item = plan["items"][1]
    assert (item["status"], item["vrf"], item["prefix"], item["dns_name"]) == \
        ("new", "vrf-a", "198.51.100.0/24", "app.example.net")
    assert item["seen_on"] == [D1.name, D2.name]
    assert plan["target"] == {"device": D0.name, "exists": True, "interfaces_to_create": ["port2-V200"]}
    assert plan["other_interfaces"] == {"ha1": ["10.9.9.1"]}
    assert plan["summary"]["new"] == 2 and plan["summary"]["not_on_every_member"] == 0


def test_missing_vip_device_still_plans() -> None:
    plan = plan_ips(FakeNb(devices=(D1, D2)), FakeNd([_row("198.51.100.10")]), D1, _rules())
    assert plan["target"]["exists"] is False and plan["target"]["device"] == D0.name
    assert plan["summary"]["new"] == 1 and "not in Netbox" in plan["warnings"][0]


@pytest.mark.parametrize("prefixes, vrf, reason", [
    ([("198.51.0.0/16", VRF_B), ("198.51.100.0/24", VRF_A)], "vrf-a", None),
    ([("198.51.100.0/24", VRF_B), ("198.51.100.0/28", VRF_A)], "vrf-a", None),       # inside the /24
    ([("198.51.100.0/24", None)], "global", None),
    ([("198.51.100.0/24", VRF_A), ("198.51.100.0/24", VRF_B)], None, "more than one VRF: vrf-a, vrf-b"),
    ([("203.0.113.0/24", VRF_A)], None, "no Netbox prefix"),
])
def test_vrf_from_prefix(prefixes, vrf, reason) -> None:
    item = _one(_row("198.51.100.10"), prefixes=prefixes)
    assert item["vrf"] == vrf
    assert item["status"] == ("conflict" if reason else "new")
    assert reason is None or reason in item["reason"]


def test_existing_on_vip_device() -> None:
    row = _row("198.51.100.10", dns="app.example.net")
    held = {"dev": D0, "iface": "port1-V100"}
    item = _one(row, ips=[_ip(5, "198.51.100.10/32", **held)])
    assert item["status"] == "exists" and item["changes"] == {"dns_name": "app.example.net"}
    item = _one(row, ips=[_ip(5, "198.51.100.10/24", dns="other.example.net", **held)])
    assert item["changes"] == {} and len(item["notes"]) == 2
    item = _one(row, ips=[_ip(5, "198.51.100.10/32", dns="app.example.net")])        # unassigned
    assert item["changes"] == {"interface": "port1-V100"}


@pytest.mark.parametrize("ips, reason", [
    ([_ip(5, "198.51.100.10/32", vrf=VRF_B)], "another VRF: vrf-b"),
    ([_ip(5, "198.51.100.10/32", vrf=None)], "another VRF: global"),
    ([_ip(5, "198.51.100.10/32", dev=D1, iface="port1-V100")], "assigned to web0001p1h.example.net / port1-V100"),
    ([_ip(5, "198.51.100.10/32", dev=D0, iface="mgmt")], "assigned to web0001p0h.example.net / mgmt"),
    ([_ip(5, "198.51.100.10/32"), _ip(6, "198.51.100.10/24")], "2 times"),
])
def test_conflicts(ips, reason) -> None:
    item = _one(_row("198.51.100.10"), ips=ips)
    assert item["status"] == "conflict" and reason in item["reason"] and "changes" not in item


def test_members_disagree() -> None:
    plan = plan_ips(FakeNb(), FakeNd([_row("198.51.100.10", dns="a.example.net"), _row("198.51.100.11")],
                                     [_row("198.51.100.10", "port2-V200", dns="b.example.net")]), D1, _rules())
    first, second = plan["items"]
    assert first["status"] == "conflict" and "more than one interface" in first["reason"]
    assert first["dns_name"] is None and "different PTRs" in first["notes"][0]
    assert second["status"] == "new" and plan["summary"]["not_on_every_member"] == 1


def test_not_in_netdisco_only_when_both_members_were_read() -> None:
    nb = FakeNb(ips=[_ip(7, "198.51.100.99/32", dev=D0, iface="port1-V100"), _ip(8, "192.0.2.10/24", dev=D0, iface="mgmt")])
    rows = [_row("198.51.100.10")]
    plan = plan_ips(nb, FakeNd(rows), D1, _rules())
    assert [s["id"] for s in plan["not_in_netdisco"]] == [7]
    gone = requests.HTTPError("404", response=NS(status_code=404))
    plan = plan_ips(nb, FakeNd(rows, gone), D1, _rules())
    assert plan["not_in_netdisco"] == [] and plan["members"][1]["ips"] is None and plan["warnings"]
    with pytest.raises(IpSyncError):
        plan_ips(nb, FakeNd(gone, gone), D1, _rules())


def test_no_rule_and_config() -> None:
    with pytest.raises(IpSyncError, match="no ip_sync rule"):
        plan_ips(FakeNb(), FakeNd([]), D1, _rules(match={"name": "x"}))
    for bad in ({"interfaces": "("}, {"profile": "vrrp"}, {"vrf": "netdisco"}):
        with pytest.raises(ConfigError):
            _rules(**bad)
    with pytest.raises(ConfigError):
        parse_settings({"ip_sync": {"dry_run": False}})
