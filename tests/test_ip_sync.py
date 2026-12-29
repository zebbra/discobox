"""ip_sync: the read-only plan for an HA pair's floating IPs (profile threenode, VRF from the prefix)."""
from __future__ import annotations

import ipaddress
import logging
import os
import sys
from types import SimpleNamespace as NS

import pytest
import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import ConfigError, parse_settings  # noqa: E402
from discobox.ip_sync import IpSyncError, plan_ips, sync_ips  # noqa: E402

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

    def upsert_virtual_chassis(self, name, members):
        self.chassis = (name, [(d.name, pos) for d, pos in members])
        return "updated", None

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
    assert plan["target"] == {"device": D0.name, "exists": True, "interfaces_to_create": ["port2-V200"],
                              "primary_ip": None, "primary_ip_note": None}
    assert plan["other_interfaces"] == {"ha1": ["10.9.9.1"]}
    assert plan["summary"]["new"] == 2


def test_missing_vip_device_still_plans() -> None:
    plan = plan_ips(FakeNb(devices=(D1, D2)), FakeNd([_row("198.51.100.10")]), D1, _rules())
    assert plan["target"]["exists"] is False and plan["target"]["device"] == D0.name
    assert plan["summary"]["new"] == 1 and plan["target"]["interfaces_to_create"] == ["port1-V100"]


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
    assert second["status"] == "member_only" and plan["summary"]["member_only"] == 1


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
    for bad in ({"interfaces": "("}, {"ignore": ["240.0.0.0/99"]}, {"profile": "vrrp"}, {"vrf": "netdisco"}):
        with pytest.raises(ConfigError):
            _rules(**bad)
    assert parse_settings({}).ip_sync.dry_run is True


class Recorder(ReadOnly):
    def __init__(self, fn, made, kind, refuse=()):
        super().__init__(fn)
        self.made, self.kind, self.refuse = made, kind, refuse

    def create(self, *args, **kw):
        rows = args[0] if args and isinstance(args[0], list) else [args[0] if args else kw]
        if any(r.get("address") in self.refuse for r in rows):
            raise RuntimeError("refused")
        for r in rows:
            self.made.append((self.kind, r))
        rec = NS(id=100 + len(self.made), primary_ip4=None, **{k: v for k, v in rows[0].items() if k == "name"})
        rec.update = lambda patch: self.made.append((f"{self.kind}-update", patch))
        return rec


def _member():
    return NS(id=1, name=D1.name, primary_ip4=D1.primary_ip4, device_type=NS(id=7), role=NS(id=8), site=NS(id=9),
              status=NS(value="active"), tenant=None,
              custom_fields={"source": "netdisco", "team": {"id": 4, "name": "web"}, "os_version": "1"})


def _run(ips=(), devices=(D1, D2), rows=None, refuse=(), dry_run=False, vip_mode="threenode", resolver=None,
         rule=None, forced=False, rows2=None, **kw):
    nb, made = FakeNb(devices=devices, ips=ips), []
    nb.cf_on = lambda name, kind: True
    nb.nb.dcim.devices = Recorder(nb.nb.dcim.devices.filter, made, "device")
    nb.nb.dcim.interfaces = Recorder(nb.nb.dcim.interfaces.filter, made, "iface")
    nb.nb.ipam.ip_addresses = Recorder(nb.nb.ipam.ip_addresses.filter, made, "ip", refuse)
    cfg = {"dry_run": dry_run, "rules": _rules(**(rule or {})), "copy_custom_fields": ["team"]}
    rows = rows or [_row("198.51.100.10", dns="app.example.net"), _row("198.51.100.11")]
    out = sync_ips(nb, FakeNd(rows, rows2), _member(), cfg, vip_mode, resolver=resolver, dry_run=forced,
                   source_cf="source", **kw)
    return out, made


def test_sync_creates_vip_device_interface_and_ips() -> None:
    out, made = _run()
    assert out["written"] == {"created": 2, "updated": 0, "error": 0}
    kinds = [k for k, _ in made]
    assert kinds == ["device", "device-update", "iface", "ip", "ip"]
    assert made[0][1]["name"] == D0.name and made[0][1]["site"] == 9
    assert made[1][1] == {"custom_fields": {"team": 4}}
    first = made[3][1]
    assert (first["address"], first["vrf"], first["dns_name"], first["role"]) == \
        ("198.51.100.10/32", 1, "app.example.net", "vip")
    assert first["assigned_object_id"] == 103 and first["custom_fields"] == {"source": "netdisco"}


@pytest.mark.parametrize("kw", [{"dry_run": True}, {"vip_mode": "soft"}])
def test_sync_dry_run_only_logs(kw, caplog) -> None:
    caplog.set_level(logging.INFO)
    foreign = _ip(5, "198.51.100.11/32", vrf=VRF_B)
    out, made = _run(ips=[foreign], **kw)
    assert made == [] and out["dry_run"] is True and "written" not in out
    assert "2 IPs, 1 new, 0 exist (0 to update), 1 conflicts" in caplog.text
    assert f"would create the VIP device {D0.name}" in caplog.text
    assert "conflict 198.51.100.11/32 port1-V100: exists in another VRF: vrf-b" in caplog.text


@pytest.mark.parametrize("general, own, forced, written", [
    (True, None, False, False), (False, None, False, True),
    (True, False, False, True), (False, True, False, False),
    (True, False, True, False),                                  # a rebuild preview never writes
])
def test_dry_run_per_rule(general, own, forced, written) -> None:
    out, made = _run(dry_run=general, rule={"dry_run": own}, forced=forced)
    assert bool(made) is written and out["dry_run"] is not written


def test_sync_updates_in_place_and_leaves_conflicts() -> None:
    patches = []
    free, foreign = _ip(5, "198.51.100.10/32"), _ip(6, "198.51.100.11/32", dev=D1, iface="port1-V100")
    free.update, foreign.update = patches.append, lambda p: pytest.fail("conflict written")
    out, made = _run(ips=[free, foreign], devices=(D1, D2, D0))
    assert out["written"] == {"created": 0, "updated": 1, "error": 0}
    assert [k for k, _ in made] == ["iface"]
    assert patches == [{"assigned_object_type": "dcim.interface", "assigned_object_id": 101, "dns_name": "app.example.net"}]


def test_one_refused_ip_does_not_stop_the_others() -> None:
    out, _ = _run(refuse=("198.51.100.10/32",))
    assert out["written"] == {"created": 1, "updated": 0, "error": 1}


def test_primary_ip_from_dns() -> None:
    resolver = NS(resolve=lambda name: ("203.0.113.5", "dns", name))
    out, made = _run(resolver=resolver)
    assert out["written"]["error"] == 0
    assert made[-1][0] == "device-update" and "primary_ip4" in made[-1][1]
    assert any(k == "ip" and r["address"].startswith("203.0.113.5/") for k, r in made)


def test_sync_without_rule_or_with_broken_netdisco() -> None:
    assert sync_ips(None, None, _dev(9, "sw1"), {"dry_run": True, "rules": _rules()}, "off") == {}
    gone = requests.HTTPError("404", response=NS(status_code=404))
    out = sync_ips(FakeNb(), FakeNd(gone), D1, {"dry_run": True, "rules": _rules()}, "threenode")
    assert "404" in out["error"]


def test_every_interface_leaves_out_member_own_and_ignored(caplog) -> None:
    caplog.set_level(logging.INFO)
    shared = [_row("198.51.100.10"), _row("198.51.100.20", "port9"), _row("240.1.2.3"), _row("169.254.1.1", "ha"),
              _row("198.51.100.30", None)]
    rule = {"interfaces": ".*", "ignore": ["240.0.0.0/4"]}
    out, made = _run(rule=rule, rows=[*shared, _row("198.51.100.41", "mgmt")], rows2=[*shared, _row("198.51.100.42", "mgmt")])
    assert [r["address"] for k, r in made if k == "ip"] == ["198.51.100.10/32", "198.51.100.20/32"]
    assert [r["name"] for k, r in made if k == "iface"] == ["port1-V100", "port9"]
    assert out["summary"]["member_only"] == 2 and out["summary"]["ignored"] == 2
    assert "2 left out, on one member only: 198.51.100.41/32 mgmt" in caplog.text


def test_nothing_written_with_one_member_unread() -> None:
    out, made = _run(rows2=requests.HTTPError("404", response=NS(status_code=404)))
    assert made == [] and "written" not in out


def test_rare_vrf_is_named_in_the_log(caplog) -> None:
    caplog.set_level(logging.INFO)
    nb = FakeNb(prefixes=(("198.51.100.0/24", VRF_A), ("203.0.113.0/24", VRF_B)))
    rows = [_row(f"198.51.100.{i}") for i in range(10, 15)] + [_row("203.0.113.9")]
    sync_ips(nb, FakeNd(rows), D1, {"dry_run": True, "rules": _rules()}, "threenode")
    assert "VRF: vrf-a 5, vrf-b 1 (203.0.113.9/32)" in caplog.text


def test_created_vip_device_already_has_template_interfaces() -> None:
    nb, made = FakeNb(devices=(D1, D2)), []
    nb.cf_on = lambda name, kind: True
    nb.nb.dcim.devices = Recorder(nb.nb.dcim.devices.filter, made, "device")
    # the created device gets id 101; only it has the template's Port1-V100
    nb.nb.dcim.interfaces = Recorder(
        lambda device_id: [NS(id=77, name="Port1-V100")] if device_id == 101 else [], made, "iface")
    nb.nb.ipam.ip_addresses = Recorder(nb.nb.ipam.ip_addresses.filter, made, "ip")
    rows = [_row("198.51.100.10"), _row("198.51.100.11", "port2-V200")]
    out = sync_ips(nb, FakeNd(rows), _member(), {"dry_run": False, "rules": _rules()}, "threenode")
    assert out["written"] == {"created": 2, "updated": 0, "error": 0}
    assert [r["name"] for k, r in made if k == "iface"] == ["port2-V200"]
    assert [r["assigned_object_id"] for k, r in made if k == "ip"][0] == 77


def test_created_vip_device_joins_the_chassis_and_no_dns_is_logged(caplog) -> None:
    caplog.set_level(logging.INFO)
    nb = FakeNb(devices=(D1, D2))
    nb.cf_on = lambda name, kind: True
    nb.nb.dcim.devices = Recorder(nb.nb.dcim.devices.filter, [], "device")
    nb.nb.dcim.interfaces = Recorder(nb.nb.dcim.interfaces.filter, [], "iface")
    nb.nb.ipam.ip_addresses = Recorder(nb.nb.ipam.ip_addresses.filter, [], "ip")
    cfg = {"dry_run": False, "rules": _rules()}
    no_dns = NS(resolve=lambda name: (None, None, "not in DNS"))
    out = sync_ips(nb, FakeNd([_row("198.51.100.10")]), _member(), cfg, "threenode", resolver=no_dns)
    assert nb.chassis == (D0.name, [(D1.name, 1), (D2.name, 2), (D0.name, 0)])
    assert "has no primary IP: not in DNS" in caplog.text
    # a chassis Netbox refuses doesn't cost the IPs
    nb.upsert_virtual_chassis = lambda *a: (_ for _ in ()).throw(RuntimeError("refused"))
    out = sync_ips(nb, FakeNd([_row("198.51.100.10")]), _member(), cfg, "threenode", resolver=no_dns)
    assert out["written"] == {"created": 1, "updated": 0, "error": 0} and "could not join" in caplog.text


ALONE = {"match": {"name": r"mail01\..*"}, "interfaces": ".*", "profile": "standalone"}
D9 = _dev(9, "mail01.example.net", P1)


def test_standalone_plans_on_the_device_itself() -> None:
    rows = [_row("198.51.100.10", dns="mx.example.net"), _row(P1, "port1"), _row("127.0.0.1", "lo"),
            _row("198.51.100.11"), _row("198.51.100.12")]
    nb = FakeNb(devices=(D9,), ifaces=["port1-V100"],
                ips=[_ip(5, "198.51.100.11/32", dev=D9, iface="port1-V100"), _ip(6, "198.51.100.12/32", dev=D1, iface="x")])
    plan = plan_ips(nb, FakeNd(rows), D9, _rules(**ALONE))
    assert [i["status"] for i in plan["items"]] == ["new", "exists", "conflict"]
    assert plan["target"]["device"] == D9.name and plan["target"]["exists"] and plan["complete"]
    assert plan["target"]["interfaces_to_create"] == [] and plan["warnings"] == []


@pytest.mark.parametrize("vip_mode", ["off", "threenode"])
def test_standalone_writes_without_vip_role_or_vip_mode(vip_mode) -> None:
    out, made = _run(rule={"profile": "standalone"}, vip_mode=vip_mode)
    assert out["written"] == {"created": 2, "updated": 0, "error": 0}
    assert [k for k, _ in made] == ["iface", "ip", "ip"] and made[0][1]["device"] == 1
    assert all("role" not in r for k, r in made if k == "ip")
