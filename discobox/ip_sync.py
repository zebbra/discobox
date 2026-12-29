"""
Interface IPs by rule (config ip_sync). plan_ips lists what would be done and
writes nothing; sync_ips (part of every sync) logs that plan and, with
dry_run off, carries out exactly it.

Profile threenode: the floating IPs of an HA pair belong on the same-named
interface of the cluster's VIP device (x0001p1h/x0001p2h → x0001p0h). Both
members report them, so the plan is per cluster, whichever member is asked for.
A missing VIP device is created from the member's role, site, tenant and type.

Profile standalone: the IPs belong on the device's own interfaces. Its primary
IP is left to the management IP step.
"""
from __future__ import annotations

import ipaddress
import logging
import re
from collections import Counter
from typing import Optional

import requests

from .ha import _create_ha_peer, _ha_node_info
from .netbox import NetboxClient
from .netdisco import NetdiscoClient
from .refresh_ip import Resolver, _host, refresh_primary_ip
from .util import PORT_BLACKLIST_PREFIXES, _device_lock, _reraise_if_gateway_error, device_matches

log = logging.getLogger("discobox.ip_sync")

_CHUNK = 50
_LOG_CONFLICTS = 20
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
            if not port or port.lower().startswith(PORT_BLACKLIST_PREFIXES) or not pattern.fullmatch(port):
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
        raise IpSyncError(f"{member_name}: no HA node indicator (p1h/p2h, node1/node2, -1/-2, c1vi/c2vi) in the name")
    domain = member_name[len(short):]
    for name in dict.fromkeys((info[2] + domain, info[2])):
        hits = list(nb.nb.dcim.devices.filter(name__ie=name))
        if len(hits) > 1:
            raise IpSyncError(f"{name!r} matches {len(hits)} Netbox devices")
        if hits:
            return hits[0].name, hits[0]
    return info[2] + domain, None


def _target(nb: NetboxClient, device, rule: dict):
    """(name, Netbox device or None) the rule's IPs belong on."""
    return (device.name, device) if rule["profile"] == "standalone" else _vip_device(nb, device.name)


def plan_ips(nb: NetboxClient, nd: NetdiscoClient, device, rules: list[dict],
             resolver: Optional[Resolver] = None) -> dict:
    """What syncing the interface IPs of device's cluster by its ip_sync rule would do. Writes nothing."""
    return _plan(nb, nd, device, rules, resolver)[0]


def _plan(nb, nd, device, rules, resolver) -> tuple[dict, dict]:
    """(plan, context): the context has the Netbox objects a write needs."""
    rule = rule_for(device, rules)
    if rule is None:
        raise IpSyncError(f"{device.name}: no ip_sync rule matches")
    warnings: list[str] = []
    pair = rule["profile"] == "threenode"
    target_name, target = _target(nb, device, rule)
    partner = nb.find_ha_partner(device.name) if pair else None
    if pair and partner is None:
        warnings.append(f"no HA partner of {device.name} in Netbox")
    members = sorted([m for m in (device, partner) if m is not None], key=lambda m: m.name)

    pattern = re.compile(rule["interfaces"], re.IGNORECASE)
    found, member_report, other = _collect(nd, members, pattern, warnings)
    read = [m for m in member_report if m["ips"] is not None]
    if not read:
        raise IpSyncError("; ".join(warnings))
    nets = [ipaddress.ip_network(n) for n in rule.get("ignore") or []]
    ignored = [h for h in found if h.is_loopback or h.is_link_local or any(h in n for n in nets)]
    reported = set(found)
    for h in ignored:
        del found[h]

    existing = _existing(nb, list(found))
    vrfs = PrefixVrf(nb)
    items: list[dict] = []
    vrf_ids: dict = {}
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
            vrf_ids[item["address"]] = vrf["id"]
        if len(read) > 1 and len(data["seen_on"]) == 1:
            item.update(status="member_only", reason=f"only on {data['seen_on'][0]}: its own, not the cluster's")
        else:
            _classify(item, existing.get(host, []), vrf, reason, target)
        items.append(item)

    stale = []
    have = {} if target is None else {i.name.lower(): i for i in nb.nb.dcim.interfaces.filter(device_id=target.id)}
    wanted = {i["interface"].lower(): i["interface"] for i in items if i["status"] in ("new", "exists")}
    missing_ifaces = sorted(name for low, name in wanted.items() if low not in have)
    primary = _host(getattr(getattr(target, "primary_ip4", None), "address", None)) or None
    primary_note = None
    if primary is None and resolver is not None:
        primary, _, detail = resolver.resolve(target_name)
        primary_note = f"from DNS ({detail})" if primary else detail
    if target is not None:
        if len(read) == len(members):            # an unread member may still hold it
            for obj in nb.nb.ipam.ip_addresses.filter(device_id=target.id):
                held = _assigned(obj) or {}
                if held.get("device_id") != target.id:     # for a VC master Netbox lists the members' too
                    continue
                iface = held.get("interface")
                if iface and pattern.fullmatch(iface) and ipaddress.ip_address(_host(obj.address)) not in reported:
                    stale.append({"id": obj.id, "address": str(obj.address), "interface": iface})

    status = Counter(i["status"] for i in items)
    summary = {
        "total": len(items),
        **{s: status[s] for s in ("new", "exists", "conflict", "member_only")},
        "ignored": len(ignored),
        "to_update": sum(bool(i.get("changes")) for i in items),
        "not_in_netdisco": len(stale),
        "without_dns_name": sum(not i["dns_name"] for i in items),
        "by_interface": dict(Counter(i["interface"] for i in items)),
        "by_vrf": dict(Counter(i["vrf"] or "unknown" for i in items)),
        "conflicts": dict(Counter(i["reason"] for i in items if i["status"] == "conflict")),
    }
    plan = {
        "dry_run": True, "device": device.name, "rule": rule.get("name") or None, "profile": rule["profile"],
        "target": {"device": target_name, "exists": target is not None, "interfaces_to_create": missing_ifaces,
                   "primary_ip": primary, "primary_ip_note": primary_note},
        "complete": len(read) == len(members) == (2 if pair else 1), "members": member_report, "summary": summary, "warnings": warnings,
        "items": items, "not_in_netdisco": stale, "other_interfaces": other,
    }
    objects = {o.id: o for objs in existing.values() for o in objs}
    return plan, {"target": target, "members": members, "ifaces": have, "vrf_ids": vrf_ids, "objects": objects}


def _cf_value(value):
    """A custom field value as the API takes it back: objects by id."""
    if isinstance(value, (list, tuple)):
        return [_cf_value(v) for v in value]
    if isinstance(value, dict):
        return value.get("id", value)
    return getattr(value, "id", value)


def _create_target(nb, device, plan: dict, copy_cfs: list, source_cf, source_value, log):
    target = _create_ha_peer(nb, device, plan["target"]["device"], "", source_cf, source_value)
    log.info("  VIP device %r created", target.name)
    current = dict(getattr(device, "custom_fields", None) or {})
    cfs = {f: _cf_value(current[f]) for f in copy_cfs or [] if current.get(f) not in (None, "", [])}
    if cfs:
        target.update({"custom_fields": cfs})
    return target


def _join_chassis(nb, target, members: list, log) -> None:
    """A VIP device just created joins its members' Virtual Chassis now, not on the next sync."""
    try:
        positions = [(m, _ha_node_info(m.name.split(".")[0])[0]) for m in members]
        action, _ = nb.upsert_virtual_chassis(target.name, [*positions, (target, 0)])
        log.info("  %s: VC member pos=0 (%s)", target.name, action)
    except Exception as exc:                     # the next sync tries again
        log.warning("  %s could not join the Virtual Chassis: %s", target.name, exc)


def _create_ips(nb, payloads: list[dict], counts: dict, log) -> None:
    for i in range(0, len(payloads), _CHUNK):
        chunk = payloads[i:i + _CHUNK]
        try:
            nb.nb.ipam.ip_addresses.create(chunk)
            counts["created"] += len(chunk)
            continue
        except Exception as exc:                 # all or nothing: find the one Netbox refuses
            log.debug("  IP sync: bulk create refused, one by one: %s", exc)
        for payload in chunk:
            try:
                nb.nb.ipam.ip_addresses.create(payload)
                counts["created"] += 1
            except Exception as exc:
                counts["error"] += 1
                log.error("  IP %s could not be created: %s", payload["address"], exc)


def _apply(nb, device, plan: dict, ctx: dict, resolver, copy_cfs, source_cf, source_value, log) -> dict:
    """Carry out the plan: VIP device, its interfaces, then the new and changed IPs. Conflicts stay as they are."""
    counts = {"created": 0, "updated": 0, "error": 0}
    todo = [i for i in plan["items"] if i["status"] == "new" or i.get("changes")]
    target, ifaces = ctx["target"], dict(ctx["ifaces"])
    if todo:
        try:
            if target is None:
                target = _create_target(nb, device, plan, copy_cfs, source_cf, source_value, log)
                # Netbox has already added the interfaces of the DeviceType's templates
                ifaces = {i.name.lower(): i for i in nb.nb.dcim.interfaces.filter(device_id=target.id)}
                _join_chassis(nb, target, ctx["members"], log)
            missing = [n for n in plan["target"]["interfaces_to_create"] if n.lower() not in ifaces]
            types = {i.name.lower(): getattr(getattr(i, "type", None), "value", None)
                     for i in nb.nb.dcim.interfaces.filter(device_id=device.id)} \
                if missing else {}
            for name in missing:
                payload = {"device": target.id, "name": name, "type": types.get(name.lower()) or "virtual"}
                if source_cf and nb.cf_on(source_cf, "dcim.interface"):
                    payload["custom_fields"] = {source_cf: source_value}
                ifaces[name.lower()] = nb.nb.dcim.interfaces.create(**payload)
                log.info("  %s: interface %r created", target.name, name)
        except Exception as exc:
            counts["error"] += 1
            log.error("  IP sync: %s could not be prepared, no IPs written: %s", plan["target"]["device"], exc)
            return counts

    own = {"custom_fields": {source_cf: source_value}} if source_cf and nb.cf_on(source_cf, "ipam.ipaddress") else {}
    role = {"role": "vip"} if plan["profile"] == "threenode" else {}
    payloads = []
    for item in todo:
        assigned = {"assigned_object_type": "dcim.interface",
                    "assigned_object_id": ifaces[item["interface"].lower()].id}
        if item["status"] == "new":
            payloads.append({"address": item["address"], "vrf": ctx["vrf_ids"][item["address"]], "status": "active",
                             "dns_name": item["dns_name"] or "", **role, **assigned, **own})
            continue
        patch = dict(assigned) if "interface" in item["changes"] else {}
        if "dns_name" in item["changes"]:
            patch["dns_name"] = item["changes"]["dns_name"]
        try:
            ctx["objects"][next(e["id"] for e in item["netbox"] if e["vrf"] == item["vrf"])].update(patch)
            counts["updated"] += 1
        except Exception as exc:
            counts["error"] += 1
            log.error("  IP %s could not be updated: %s", item["address"], exc)
    _create_ips(nb, payloads, counts, log)

    if target is not None and not getattr(target, "primary_ip4", None) and not plan["target"]["primary_ip"]:
        log.info("  %s has no primary IP: %s", target.name, plan["target"]["primary_ip_note"] or "no DNS lookup")
    elif target is not None and not getattr(target, "primary_ip4", None):
        done = refresh_primary_ip(nb, target, resolver, dry_run=False, source_cf=source_cf, source_value=source_value)
        if not done.get("applied"):
            log.warning("  %s: no primary IP set: %s", target.name, done.get("error") or done.get("action"))
    return counts


def _log_plan(plan: dict, dry_run: bool, log) -> None:
    s, target = plan["summary"], plan["target"]
    log.info("IP sync%s %s: %d IPs, %d new, %d exist (%d to update), %d conflicts", " (dry run)" if dry_run else "",
             target["device"], s["total"], s["new"], s["exists"], s["to_update"], s["conflict"])
    by_vrf: dict = {}
    for i in plan["items"]:
        if i["status"] in ("new", "exists"):
            by_vrf.setdefault(i["vrf"], []).append(i["address"])
    log.info("  VRF: %s", ", ".join(
        f"{vrf} {len(ips)}" + (f" ({', '.join(ips)})" if len(ips) <= 3 and len(by_vrf) > 1 else "")
        for vrf, ips in sorted(by_vrf.items(), key=lambda kv: -len(kv[1]))) or "-")
    if dry_run:
        primary = f"primary IP {target['primary_ip'] or 'unknown'}" \
            + (f" {target['primary_ip_note']}" if target["primary_ip_note"] else "")
        if not target["exists"]:
            log.info("  would create the VIP device %s, %s", target["device"], primary)
        if target["interfaces_to_create"]:
            log.info("  would create on it: %s", ", ".join(target["interfaces_to_create"]))
    for w in plan["warnings"]:
        log.warning("  %s", w)
    if s["ignored"]:
        log.info("  %d ignored (rule's ignore, loopback, link-local)", s["ignored"])
    single = [i for i in plan["items"] if i["status"] == "member_only"]
    if single:
        log.info("  %d left out, on one member only: %s", len(single),
                 ", ".join(f"{i['address']} {i['interface']}" for i in single[:_LOG_CONFLICTS]))
    conflicts = [i for i in plan["items"] if i["status"] == "conflict"]
    for i in conflicts[:_LOG_CONFLICTS]:
        log.warning("  conflict %s %s: %s", i["address"], i["interface"], i["reason"])
    if len(conflicts) > _LOG_CONFLICTS:
        log.warning("  ... and %d more conflicts, see /ip-sync", len(conflicts) - _LOG_CONFLICTS)
    if plan["not_in_netdisco"]:
        log.info("  %d on %s that Netdisco no longer reports (kept): %s", len(plan["not_in_netdisco"]),
                 target["device"], ", ".join(o["address"] for o in plan["not_in_netdisco"][:_LOG_CONFLICTS]))


def sync_ips(
    nb: NetboxClient, nd: NetdiscoClient, device, cfg: Optional[dict], vip_mode: str,
    resolver: Optional[Resolver] = None, dry_run: bool = False,
    source_cf: Optional[str] = None, source_value: str = "netdisco", log=log,
) -> dict:
    """
    The ip_sync step of a device's sync: {} when no rule matches, else the
    plan's summary and, unless it is a dry run (the rule's dry_run, else the config's), what was
    written. Never raises: the rest of the sync doesn't depend on it.
    """
    cfg = cfg or {}
    rule = rule_for(device, cfg.get("rules") or [])
    if rule is None:
        return {}
    own = rule.get("dry_run")
    dry_run = dry_run or bool(cfg.get("dry_run", True) if own is None else own)
    try:
        if rule["profile"] == "threenode" and vip_mode != "threenode":
            # soft/hard would strip or delete the VIP device again on the next sync
            log.warning("IP sync: profile threenode needs sync.vip_mode threenode for this vendor (is %r)", vip_mode)
            dry_run = True
        # the members sync side by side and share the VIP device
        with _device_lock(f"ip_sync:{_target(nb, device, rule)[0].lower()}"):
            plan, ctx = _plan(nb, nd, device, cfg["rules"], resolver)
            _log_plan(plan, dry_run, log)
            out = {"dry_run": dry_run, "summary": plan["summary"]}
            if not dry_run and not plan["complete"]:
                # with one member only, its own addresses can't be told from the cluster's
                log.warning("  not both members could be read: nothing written")
            elif not dry_run:
                out["written"] = _apply(nb, device, plan, ctx, resolver, cfg.get("copy_custom_fields"),
                                        source_cf, source_value, log)
            return out
    except Exception as exc:
        log.warning("IP sync skipped: %s", exc)
        return {"dry_run": dry_run, "error": str(exc)}
