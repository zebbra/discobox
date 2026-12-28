"""
Interface IPs by rule (config ip_sync), planned per device. Read-only: the plan
lists what a write would do, nothing is changed in Netbox.

Profile threenode: the floating IPs of an HA pair belong on the same-named
interface of the cluster's VIP device (x0001p1h/x0001p2h → x0001p0h). Both
members report them, so the plan is per cluster, whichever member is asked for.
"""
from __future__ import annotations

import ipaddress
import logging
import re
from collections import Counter
from typing import Optional

import requests

from .ha import _ha_node_info
from .netbox import NetboxClient
from .netdisco import NetdiscoClient
from .refresh_ip import _host
from .util import _reraise_if_gateway_error, device_matches

log = logging.getLogger("discobox.ip_sync")

_CHUNK = 50
_DNS_NAME_RE = re.compile(r"[0-9a-z_-]+(\.[0-9a-z_-]+)*")
GLOBAL_VRF = "global"


class IpSyncError(Exception):
    """The device can't be planned (no rule, no HA pair, no data)."""


def rule_for(device, rules: list[dict]) -> Optional[dict]:
    """The first rule whose match fits the Netbox device."""
    return next((r for r in rules or [] if device_matches(device, r["match"])), None)


def _name_vrf(vrf) -> str:
    return getattr(vrf, "name", None) or GLOBAL_VRF


class PrefixVrf:
    """VRF of an address: that of the most specific Netbox prefix holding it."""

    def __init__(self, nb: NetboxClient):
        self._nb = nb
        self._around: dict = {}

    def _prefixes(self, host) -> list:
        # one lookup per /24 (/64): the prefixes around it and those inside it
        block = ipaddress.ip_network((host, 24 if host.version == 4 else 64), strict=False)
        if block not in self._around:
            found = {}
            for query in ({"contains": str(block)}, {"within": str(block)}):
                for p in self._nb.nb.ipam.prefixes.filter(**query):
                    found[p.id] = (ipaddress.ip_network(str(p.prefix), strict=False), getattr(p, "vrf", None))
            self._around[block] = list(found.values())
        return self._around[block]

    def lookup(self, host) -> tuple[Optional[dict], Optional[str]]:
        """({id, name, prefix}, None), or (None, reason) when no prefix or more than one VRF fits."""
        holding = [(net, vrf) for net, vrf in self._prefixes(host) if host in net]
        if not holding:
            return None, "no Netbox prefix holds it"
        longest = max(net.prefixlen for net, _ in holding)
        best = {getattr(vrf, "id", None): (net, vrf) for net, vrf in holding if net.prefixlen == longest}
        if len(best) > 1:
            names = ", ".join(sorted(_name_vrf(vrf) for _, vrf in best.values()))
            return None, f"its prefix exists in more than one VRF: {names}"
        (vrf_id, (net, vrf)), = best.items()
        return {"id": vrf_id, "name": _name_vrf(vrf), "prefix": str(net)}, None


def _device_ips(nd: NetdiscoClient, ip: str) -> list[dict]:
    try:
        return nd.get_device_ips(ip)
    except requests.HTTPError as exc:
        _reraise_if_gateway_error(exc)
        canonical = nd.find_canonical_ip(ip)
        if not canonical or canonical == ip:
            raise
        return nd.get_device_ips(canonical)


def _collect(nd, members: list, pattern: re.Pattern, warnings: list) -> tuple[dict, list, dict]:
    """
    ({host: {seen_on, ports, masks, dns}}, members, {port: [ip]}) from the
    Netdisco device_ips of every member; the last one holds what the rule's
    interfaces leave out.
    """
    found: dict = {}
    report = []
    other: dict = {}
    own = {_host(getattr(getattr(m, "primary_ip4", None), "address", None)) for m in members}
    for member in members:
        ip = _host(getattr(getattr(member, "primary_ip4", None), "address", None))
        entry = {"name": member.name, "ip": ip or None, "ips": None}
        report.append(entry)
        if not ip:
            warnings.append(f"{member.name} has no primary IPv4 in Netbox: not read from Netdisco")
            continue
        try:
            rows = _device_ips(nd, ip)
        except requests.HTTPError as exc:
            _reraise_if_gateway_error(exc)
            warnings.append(f"{member.name} ({ip}): no IPs from Netdisco: {exc}")
            continue
        entry["ips"] = 0
        for row in rows:
            port = str(row.get("port") or "")
            try:
                host = ipaddress.ip_address(_host(row.get("alias") or row.get("ip")))
            except ValueError:
                warnings.append(f"{member.name}: invalid address {row.get('alias')!r} on {port}")
                continue
            if not pattern.fullmatch(port):
                ips = other.setdefault(port or "(no port)", [])
                if str(host) not in ips:
                    ips.append(str(host))
                continue
            if str(host) in own:
                continue
            entry["ips"] += 1
            item = found.setdefault(host, {"seen_on": [], "ports": {}, "masks": set(), "dns": set()})
            if member.name not in item["seen_on"]:
                item["seen_on"].append(member.name)
            item["ports"].setdefault(port.lower(), port)
            try:
                mask = ipaddress.ip_network(str(row.get("subnet")), strict=False).prefixlen
            except ValueError:
                mask = host.max_prefixlen
            item["masks"].add(mask)
            dns = str(row.get("dns") or "").strip().rstrip(".").lower()
            if dns:
                item["dns"].add(dns)
    return found, report, other


def _existing(nb: NetboxClient, hosts: list) -> dict:
    """{host: [Netbox IP objects]}, any VRF and any mask."""
    out: dict = {}
    for i in range(0, len(hosts), _CHUNK):
        for obj in nb.nb.ipam.ip_addresses.filter(address=[str(h) for h in hosts[i:i + _CHUNK]]):
            out.setdefault(ipaddress.ip_address(_host(obj.address)), []).append(obj)
    return out


def _assigned(obj) -> Optional[dict]:
    """{device, device_id, interface} (or {type, name}) an IP object hangs on, None when unassigned."""
    target = getattr(obj, "assigned_object", None)
    if not target:
        return None
    if getattr(obj, "assigned_object_type", None) != "dcim.interface":
        return {"type": obj.assigned_object_type, "name": str(target)}
    device = getattr(target, "device", None)
    return {"device": getattr(device, "name", None), "device_id": getattr(device, "id", None),
            "interface": getattr(target, "name", None)}


def _classify(item: dict, existing: list, vrf: Optional[dict], reason: Optional[str], target) -> None:
    """Set item's status (new | exists | conflict) with its reason, changes and notes."""
    def conflict(why: str) -> None:
        item.update(status="conflict", reason=why)

    if existing:
        item["netbox"] = [{"id": o.id, "address": str(o.address), "vrf": _name_vrf(getattr(o, "vrf", None)),
                           "dns_name": getattr(o, "dns_name", None) or None, "assigned": _assigned(o)}
                          for o in existing]
    if item.get("reason"):                       # the members disagree
        return conflict(item["reason"])
    if vrf is None:
        return conflict(reason)
    same_vrf = [o for o in existing if getattr(getattr(o, "vrf", None), "id", None) == vrf["id"]]
    if existing and not same_vrf:
        return conflict("exists in another VRF: "
                        + ", ".join(sorted({_name_vrf(getattr(o, "vrf", None)) for o in existing})))
    if len(same_vrf) > 1:
        return conflict(f"exists {len(same_vrf)} times in VRF {vrf['name']}")
    if not same_vrf:
        item["status"] = "new"
        return None

    obj, changes = same_vrf[0], {}
    held = _assigned(obj)
    if held is None:
        changes["interface"] = item["interface"]
    elif not (target is not None and held.get("device_id") == target.id
              and str(held.get("interface")).lower() == item["interface"].lower()):
        where = f"{held['device']} / {held['interface']}" if "interface" in held else f"{held['type']} {held['name']}"
        return conflict(f"assigned to {where}")
    current = getattr(obj, "dns_name", None) or None
    if item["dns_name"] and not current:
        changes["dns_name"] = item["dns_name"]
    elif item["dns_name"] and current.lower() != item["dns_name"]:
        item["notes"].append(f"dns_name {current!r} in Netbox is kept (PTR: {item['dns_name']!r})")
    if str(obj.address) != item["address"]:
        item["notes"].append(f"mask in Netbox is kept: {obj.address}")
    item["status"] = "exists"
    item["changes"] = changes
    return None


def _vip_device(nb: NetboxClient, member_name: str):
    """(name, Netbox device or None) of the cluster's VIP device."""
    short = member_name.split(".")[0]
    info = _ha_node_info(short)
    if not info:
        raise IpSyncError(f"{member_name}: no HA node indicator (p1h/p2h, node1/node2, -1/-2) in the name")
    domain = member_name[len(short):]
    for name in dict.fromkeys((info[2] + domain, info[2])):
        hits = list(nb.nb.dcim.devices.filter(name__ie=name))
        if len(hits) > 1:
            raise IpSyncError(f"{name!r} matches {len(hits)} Netbox devices")
        if hits:
            return hits[0].name, hits[0]
    return info[2] + domain, None


def plan_ips(nb: NetboxClient, nd: NetdiscoClient, device, rules: list[dict]) -> dict:
    """What syncing the interface IPs of device's cluster by its ip_sync rule would do. Writes nothing."""
    rule = rule_for(device, rules)
    if rule is None:
        raise IpSyncError(f"{device.name}: no ip_sync rule matches")
    warnings: list[str] = []
    target_name, target = _vip_device(nb, device.name)
    partner = nb.find_ha_partner(device.name)
    if partner is None:
        warnings.append(f"no HA partner of {device.name} in Netbox")
    members = sorted([m for m in (device, partner) if m is not None], key=lambda m: m.name)

    pattern = re.compile(rule["interfaces"], re.IGNORECASE)
    found, member_report, other = _collect(nd, members, pattern, warnings)
    read = [m for m in member_report if m["ips"] is not None]
    if not read:
        raise IpSyncError("; ".join(warnings))
    if target is None:
        warnings.append(f"{target_name} is not in Netbox: create it before the IPs can be written")

    existing = _existing(nb, list(found))
    vrfs = PrefixVrf(nb)
    items = []
    for host in sorted(found, key=lambda h: (h.version, h)):
        data = found[host]
        ports = sorted(data["ports"].values())
        item: dict = {"address": f"{host}/{max(data['masks'])}", "interface": ports[0], "vrf": None,
                      "prefix": None, "dns_name": None, "seen_on": data["seen_on"], "notes": []}
        if len(ports) > 1:
            item["reason"] = f"on more than one interface: {', '.join(ports)}"
        elif len(data["masks"]) > 1:
            item["reason"] = f"reported with different masks: {', '.join(f'/{m}' for m in sorted(data['masks']))}"
        if rule.get("dns_name") and data["dns"]:
            names = sorted(data["dns"])
            if len(names) > 1:
                item["notes"].append(f"different PTRs, none used: {', '.join(names)}")
            elif not _DNS_NAME_RE.fullmatch(names[0]):
                item["notes"].append(f"PTR {names[0]!r} is no valid dns_name")
            else:
                item["dns_name"] = names[0]
        vrf, reason = vrfs.lookup(host)
        if vrf:
            item["vrf"], item["prefix"] = vrf["name"], vrf["prefix"]
        _classify(item, existing.get(host, []), vrf, reason, target)
        items.append(item)

    missing_ifaces, stale = [], []
    if target is not None:
        have = {i.name.lower() for i in nb.nb.dcim.interfaces.filter(device_id=target.id)}
        wanted = {i["interface"].lower(): i["interface"] for i in items}
        missing_ifaces = sorted(name for low, name in wanted.items() if low not in have)
        if len(read) == len(members):            # an unread member may still hold it
            for obj in nb.nb.ipam.ip_addresses.filter(device_id=target.id):
                held = _assigned(obj) or {}
                if held.get("device_id") != target.id:     # for a VC master Netbox lists the members' too
                    continue
                iface = held.get("interface")
                if iface and pattern.fullmatch(iface) and ipaddress.ip_address(_host(obj.address)) not in found:
                    stale.append({"id": obj.id, "address": str(obj.address), "interface": iface})

    status = Counter(i["status"] for i in items)
    summary = {
        "total": len(items),
        **{s: status[s] for s in ("new", "exists", "conflict")},
        "to_update": sum(bool(i.get("changes")) for i in items),
        "not_in_netdisco": len(stale),
        "not_on_every_member": sum(len(i["seen_on"]) < len(read) for i in items),
        "without_dns_name": sum(not i["dns_name"] for i in items),
        "by_interface": dict(Counter(i["interface"] for i in items)),
        "by_vrf": dict(Counter(i["vrf"] or "unknown" for i in items)),
        "conflicts": dict(Counter(i["reason"] for i in items if i["status"] == "conflict")),
    }
    log.info("ip-sync %s (dry run): %d IPs, %d new, %d exist, %d conflicts", target_name,
             summary["total"], summary["new"], summary["exists"], summary["conflict"])
    return {
        "dry_run": True, "device": device.name, "rule": rule.get("name") or None, "profile": rule["profile"],
        "target": {"device": target_name, "exists": target is not None, "interfaces_to_create": missing_ifaces},
        "members": member_report, "summary": summary, "warnings": warnings,
        "items": items, "not_in_netdisco": stale, "other_interfaces": other,
    }
