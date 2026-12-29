"""Reconcile Netbox with Netdisco: gaps, discover jobs, auto-create, liveness, tag fixes."""

import ipaddress
import logging
import time
from datetime import datetime, timedelta
from typing import Optional

import requests

from .netbox import NetboxClient
from .netdisco import NetdiscoClient
from .util import discover_snmptimeout_us, first_matching_rule, read_cf, vendor_from_chassis


def _slugify(text: str) -> str:
    import re as _re
    return _re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


def _resolve_location_chain(
    nb: "NetboxClient", fallback_site_id: int, location_str: str
) -> tuple[int, Optional[int]]:
    """
    Parse a comma-separated SNMP location string.

    If the first part matches an existing NetBox site slug, that site is used
    and the remaining parts become the location chain.  Otherwise all parts are
    treated as locations under fallback_site_id.

    Returns (site_id, deepest_location_id).  deepest_location_id is None when
    no location parts remain or all fail.
    """
    log = logging.getLogger("discobox.reconcile")
    SKIP = {"", "unknown", "-", "n/a", "na", "tbd"}
    parts = [p.strip() for p in location_str.split(",")]
    parts = [p for p in parts if p.lower() not in SKIP]
    if not parts:
        return fallback_site_id, None

    site_slug = _slugify(parts[0])
    matched_sites = list(nb.nb.dcim.sites.filter(slug=site_slug))
    if matched_sites:
        site_id = matched_sites[0].id
        log.debug("SNMP location: site %r (id=%s)", matched_sites[0].name, site_id)
    else:
        log.warning("SNMP location: site slug %r not found, falling back to configured site", site_slug)
        site_id = fallback_site_id
    parts = parts[1:]

    parent_id: Optional[int] = None
    location_id: Optional[int] = None

    for part in parts:
        slug = _slugify(part)
        filter_kwargs: dict = {"site_id": site_id, "slug": slug}
        if parent_id is not None:
            filter_kwargs["parent_id"] = parent_id
        else:
            filter_kwargs["parent_id__isnull"] = True

        existing = list(nb.nb.dcim.locations.filter(**filter_kwargs))
        if existing:
            loc = existing[0]
        else:
            create_kwargs: dict = {"name": part, "slug": slug, "site": site_id}
            if parent_id is not None:
                create_kwargs["parent"] = parent_id
            try:
                loc = nb.nb.dcim.locations.create(**create_kwargs)
                log.debug("Auto-create location: %r (slug=%s, parent_id=%s)", part, slug, parent_id)
            except Exception as exc:
                log.warning("Auto-create location %r failed: %s — stopping chain", part, exc)
                break

        parent_id = loc.id
        location_id = loc.id

    return site_id, location_id


def _create_device_from_nd(
    nb: "NetboxClient",
    nd: "NetdiscoClient",
    ip: str,
    nd_device: dict,
    role_slug: str,
    site_slug: str,
    status: str = "active",
    auto_create_location: bool = False,
    iface_source_cf: Optional[str] = None,
    iface_source_value: str = "netdisco",
) -> bool:
    """
    Bootstrap a new NetBox device from Netdisco discovery data.
    Creates the device, its management interface, and primary IP.
    Returns True on success (even if IP assignment partially fails).
    """
    log = logging.getLogger("discobox.reconcile")
    hostname = nd_device.get("name") or nd_device.get("dns") or ip

    roles = list(nb.nb.dcim.device_roles.filter(slug=role_slug))
    if not roles:
        log.error("Auto-create %s: role slug %r not found in NetBox", ip, role_slug)
        return False
    sites = list(nb.nb.dcim.sites.filter(slug=site_slug))
    if not sites:
        log.error("Auto-create %s: site slug %r not found in NetBox", ip, site_slug)
        return False

    try:
        nd_mods = nd.get_modules(ip)
    except Exception as exc:
        log.warning("Auto-create %s: could not fetch modules: %s: using description as model", ip, exc)
        nd_mods = []
    chassis = [m for m in nd_mods if m.get("class") == "chassis" and m.get("model")]
    primary_ch = chassis[0] if chassis else {}
    vendor_name = vendor_from_chassis(primary_ch) if primary_ch else None
    vendor_name = vendor_name or nd_device.get("vendor") or None
    model = primary_ch.get("model") or nd_device.get("model") or nd_device.get("description") or "Unknown"
    serial = primary_ch.get("serial") or nd_device.get("serial") or ""

    try:
        # Name, not Record: an aliased type brings its own manufacturer, so
        # "Unknown" is only created if a new type actually needs it
        device_type = nb.get_or_create_device_type(
            vendor_name or "Unknown", model, part_number=model, vendor=nd_device.get("vendor"), serial=serial,
        )
    except Exception as exc:
        log.error("Auto-create %s: device type %r/%r failed: %s", ip, vendor_name, model, exc)
        return False
    if not device_type:
        log.warning("Auto-create %s: no DeviceType for %r/%r, device not created", ip, vendor_name, model)
        return False

    resolved_site_id = sites[0].id
    location_id: Optional[int] = None
    if auto_create_location:
        nd_location = nd_device.get("location") or ""
        if nd_location:
            resolved_site_id, location_id = _resolve_location_chain(nb, sites[0].id, nd_location)

    existing = list(nb.nb.dcim.devices.filter(name=hostname, site_id=resolved_site_id))
    if existing:
        log.debug("Auto-create %s: device %r already exists, skipping", ip, hostname)
        nb_device = existing[0]
    else:
        try:
            create_kwargs: dict = {
                "name": hostname,
                "device_type": device_type.id,
                "role": roles[0].id,
                "site": resolved_site_id,
                "status": status,
            }
            if serial:
                create_kwargs["serial"] = serial
            if location_id is not None:
                create_kwargs["location"] = location_id
            if iface_source_cf:
                create_kwargs["custom_fields"] = {iface_source_cf: iface_source_value}
            nb_device = nb.nb.dcim.devices.create(**create_kwargs)
        except Exception as exc:
            log.error("Auto-create %s: device create failed: %s", ip, exc)
            return False

    log.info("Auto-create: created %r (%s)  type=%s/%s", hostname, ip, vendor_name or "?", model)

    # Find management interface name and address from device_ips
    try:
        nd_ips_list = nd.get_device_ips(ip)
    except Exception as exc:
        log.warning("Auto-create %s: could not fetch device_ips: %s", ip, exc)
        nd_ips_list = []

    mgmt_entry = next(
        (e for e in nd_ips_list if (e.get("ip") or "").split("/")[0] == ip),
        None,
    )
    port_name = (mgmt_entry or {}).get("port") or "mgmt0"
    subnet = (mgmt_entry or {}).get("subnet")
    address = ip
    if "/" not in address and subnet:
        try:
            prefix = ipaddress.ip_network(subnet, strict=False).prefixlen
            address = f"{ip}/{prefix}"
        except ValueError:
            address = f"{ip}/32"

    try:
        iface_kwargs: dict = {"device": nb_device.id, "name": port_name, "type": "1000base-t"}
        iface = nb.nb.dcim.interfaces.create(**iface_kwargs)
        if iface_source_cf:
            iface.update({"custom_fields": {iface_source_cf: iface_source_value}})
    except Exception as exc:
        log.error("Auto-create %s: interface %r create failed: %s", ip, port_name, exc)
        return True

    try:
        nb.upsert_ip(address, iface)
        ip_objs = list(nb.nb.ipam.ip_addresses.filter(address=ip))
        if ip_objs:
            nb_device.update({"primary_ip4": ip_objs[0].id})
            log.info("Auto-create: IP %s → %r set as primary on %r", address, port_name, hostname)
    except Exception as exc:
        log.error("Auto-create %s: IP assignment failed: %s", ip, exc)

    return True


def fetch_liveness(
    url: str,
    query: str,
    label: str = "netbox_primary_ip",
    timeout: int = 15,
    verify_tls: bool = True,
) -> dict[str, bool]:
    """
    Run an instant PromQL query against a Prometheus-compatible API
    (e.g. VictoriaMetrics vmselect, URL including any tenant prefix such
    as /select/0/prometheus) and map each series' `label` value to a
    liveness verdict: True when the sample value is > 0.

    A device with multiple series counts as up if any of them is > 0.
    Label values carrying a CIDR suffix are normalized to the bare IP.

    Raises on HTTP or payload errors — the caller decides fail-open behavior.
    """
    resp = requests.get(
        f"{url.rstrip('/')}/api/v1/query",
        params={"query": query},
        timeout=timeout,
        verify=verify_tls,
        headers={"Accept": "application/json", "User-Agent": "discobox"},
    )
    resp.raise_for_status()
    payload = resp.json()
    if payload.get("status") != "success":
        raise RuntimeError(f"liveness query failed: {payload.get('error') or 'unknown error'}")

    liveness: dict[str, bool] = {}
    for series in payload.get("data", {}).get("result", []):
        key = str(series.get("metric", {}).get(label) or "").split("/")[0]
        if not key:
            continue
        try:
            alive = float(series["value"][1]) > 0
        except (KeyError, IndexError, TypeError, ValueError):
            continue
        liveness[key] = liveness.get(key, False) or alive
    return liveness


def _netdisco_queue_ok(
    nd: "NetdiscoClient",
    max_queued: Optional[int],
    max_failed: Optional[int],
    log: logging.Logger,
    action: str,
) -> bool:
    """Check Netdisco's job queue (last 1h) against the given thresholds. None disables a check."""
    if max_queued is None and max_failed is None:
        return True
    try:
        qs = nd.get_queue_status(since="1h")
    except requests.HTTPError as exc:
        log.error("%s aborted: could not fetch Netdisco queue status: %s", action, exc)
        return False
    queued, failed = qs.get("queued", 0), qs.get("failed", 0)
    if (max_queued is not None and queued > max_queued) or \
       (max_failed is not None and failed > max_failed):
        log.warning(
            "%s aborted: queue too busy (queued=%d failed=%d, limits queued=%s failed=%s)",
            action, queued, failed, max_queued, max_failed,
        )
        return False
    return True


def fix_tag_mismatches(
    nd: "NetdiscoClient",
    mismatches: list[dict],
    max_queued: Optional[int] = 500,
    max_failed: Optional[int] = 500,
    max_enqueue: Optional[int] = None,
) -> dict:
    """
    Re-enqueue Netdisco discovery, hinting the Netbox-expected auth tag, for
    devices from reconcile's tag-mismatch report (see reconcile_devices).
    Entries with no Netbox tag to hint toward (reason="missing" and Netbox
    itself has no snmp_auth_profile set) are skipped since there's nothing to
    correct toward.

    This does not re-derive the mismatch list itself — pass in the list from
    a prior reconcile run (e.g. counts["tag_mismatches_list"]).
    """
    log = logging.getLogger("discobox.reconcile")
    result = {"aborted": False, "enqueued": 0, "skipped": 0, "errors": 0}

    if not _netdisco_queue_ok(nd, max_queued, max_failed, log, "Fix tag mismatches"):
        result["aborted"] = True
        return result

    for entry in mismatches:
        nb_tag = entry.get("netbox_tag")
        if not nb_tag:
            result["skipped"] += 1
            continue
        if max_enqueue is not None and result["enqueued"] >= max_enqueue:
            result["skipped"] += 1
            continue

        ip = entry["ip"]
        try:
            nd.enqueue_discover(
                ip, device_auth_tag_hint=nb_tag,
                snmp_timeout_us=discover_snmptimeout_us(entry.get("snmp_polling_timeout")),
            )
            log.info("Re-enqueued discover for %s (%s) to fix auth tag: %r -> %r",
                      ip, entry.get("name"), entry.get("netdisco_tag"), nb_tag)
            result["enqueued"] += 1
        except Exception as exc:
            log.error("Failed to enqueue discover for %s: %s", ip, exc)
            result["errors"] += 1

    return result


def _parse_nd_time(value) -> Optional[datetime]:
    """Netdisco timestamp ('2026-09-24 16:31:20.9008', no zone) → naive datetime, None if unparsable."""
    if not value:
        return None
    try:
        # an offset, if any, is dropped: values are only compared with each other
        return datetime.fromisoformat(str(value).replace(" ", "T", 1)).replace(tzinfo=None)
    except ValueError:
        return None


def _stale_cutoff(nd_devices: list[dict], hours: Optional[float]) -> Optional[datetime]:
    """
    Discoveries older than this count as stale: `hours` before Netdisco's newest
    last_discover rather than before now, so the (zone-less) Netdisco clock is
    never compared with ours, and a Netdisco whose discovery stopped altogether
    doesn't flag its whole inventory. None when off or no device has a timestamp.
    """
    if not hours:
        return None
    newest = max(filter(None, (_parse_nd_time(d.get("last_discover")) for d in nd_devices)), default=None)
    return newest - timedelta(hours=hours) if newest else None


def find_gaps(
    nd: "NetdiscoClient",
    nb: "NetboxClient",
    roles: Optional[list] = None,      # empty/None = all roles
    statuses: Optional[list] = None,   # empty/None = ["active"]
    liveness: Optional[dict] = None,   # from fetch_liveness(); None = no liveness status
    liveness_key: str = "ip",          # device attribute matched against liveness keys: ip | name
    not_in_netbox_stale_hours: Optional[float] = 24,   # see _stale_cutoff; None/0 = off
    exclude: Optional[list] = None,    # [{"name", "match"}]: Netbox devices left out entirely
    require_auth_tag: bool = False,    # unknown to Netdisco and no auth tag: counted, not listed
    expire_statuses: Optional[list] = None,     # Netbox statuses whose Netdisco device expire deletes
    expire_stale_days: Optional[float] = None,  # not in Netbox and not discovered for this long: expire
    check_aliases: bool = True,        # look up each not-in-Netdisco IP among Netdisco's device IPs
) -> dict:
    """
    Compare Netbox with Netdisco (read-only on both): Netbox devices (roles,
    statuses, with a primary IP) that Netdisco doesn't know, Netdisco devices
    missing from Netbox, and auth tag mismatches. discover_missing and
    fix_tag_mismatches act on the lists this returns.

    Each not_in_netdisco entry carries what a discover job needs (auth_tag,
    snmp_timeout from the device's read custom fields) and, with liveness,
    a status up/down/unknown. Devices reported down stay in the list but
    don't count: discovery can't reach them anyway.

    Netdisco devices missing from Netbox whose last discovery is more than
    not_in_netbox_stale_hours older than Netdisco's newest one are gone (or
    unreachable): listed with "stale": true, not counted, never auto-created.

    Netbox devices matching an exclude rule are counted as excluded and land
    in no list, so neither discover-missing nor fix-tags pushes them. With
    require_auth_tag, Netbox devices Netdisco doesn't know and that have no
    auth tag are only counted (no_auth_tag): discover-missing can't enqueue them;
    the ones Netdisco knows aren't tag mismatches either.

    The expire list holds the Netdisco devices the expire job deletes: those
    whose Netbox device has one of expire_statuses (matched by primary IP, else
    by name), and those missing from Netbox whose last discovery is more than
    expire_stale_days older than Netdisco's newest. Pseudo devices, excluded
    Netbox devices and IPs that are the primary IP of another Netbox device
    (a new device on an old address) are never listed.

    With check_aliases, every Netbox primary IP Netdisco doesn't key a device
    on is looked up among all of Netdisco's device IPs: one that another
    Netdisco device holds as an alias moves to the ip_aliases list (a discover
    for it would only rediscover the holder). same_device marks a holder whose
    name matches the Netbox device: Netdisco keys it on the wrong IP and a
    renumber to the Netbox primary IP fixes it. Otherwise it is a cluster
    member (Netbox has the VIP) or an address conflict.

    Raises when Netdisco's device list can't be fetched.
    """
    log = logging.getLogger("discobox.reconcile")
    nd_all_devices = nd.get_all_devices()
    nd_by_ip = {d["ip"]: d for d in nd_all_devices if d.get("ip")}
    log.info("Netdisco knows %d devices", len(nd_by_ip))

    role_filter = {"role": roles} if roles else {}
    status_filter = statuses or ["active"]
    counts = {"netbox_total": 0, "netdisco_total": len(nd_by_ip), "already_known": 0, "skipped": 0,
              "excluded": 0, "no_auth_tag": 0}
    not_in_netdisco: list[dict] = []
    tag_mismatches: list[dict] = []
    for device in nb.nb.dcim.devices.filter(status=status_filter, has_primary_ip=True, **role_filter):
        counts["netbox_total"] += 1
        primary = device.primary_ip4
        if not primary:
            counts["skipped"] += 1
            continue
        ip = str(primary).split("/")[0]
        rule = first_matching_rule(device, exclude)
        if rule:
            counts["excluded"] += 1
            log.debug("Gaps: %s (%s) excluded by rule [%s]", device.name, ip, rule)
            continue
        cf = getattr(device, "custom_fields", {}) or {}
        nb_tag = read_cf(cf, "auth_profile")
        snmp_timeout = read_cf(cf, "snmp_timeout")

        if ip in nd_by_ip:
            counts["already_known"] += 1
            nd_tag = nd_by_ip[ip].get("device_auth_tag") or None
            # carried along so fix-tags' re-discover uses the device's own SNMP timeout
            if require_auth_tag and not nb_tag:
                pass    # no auth profile in Netbox: not a device we push, so no mismatch either
            elif not nd_tag:
                tag_mismatches.append({"ip": ip, "name": device.name, "netbox_tag": nb_tag, "netdisco_tag": nd_tag,
                                       "reason": "missing", "snmp_polling_timeout": snmp_timeout})
            elif nb_tag and nd_tag != nb_tag:
                tag_mismatches.append({"ip": ip, "name": device.name, "netbox_tag": nb_tag, "netdisco_tag": nd_tag,
                                       "reason": "mismatch", "snmp_polling_timeout": snmp_timeout})
            continue

        if require_auth_tag and not nb_tag:
            counts["no_auth_tag"] += 1
            continue
        entry = {"ip": ip, "name": device.name, "auth_tag": nb_tag, "snmp_timeout": snmp_timeout}
        if liveness is not None:
            alive = liveness.get(ip if liveness_key == "ip" else str(device.name or ""))
            entry["status"] = "unknown" if alive is None else ("up" if alive else "down")
        not_in_netdisco.append(entry)

    ip_aliases = _find_ip_aliases(nd, nd_by_ip, not_in_netdisco, log) if check_aliases else []
    if ip_aliases:
        held = {e["ip"] for e in ip_aliases}
        not_in_netdisco = [e for e in not_in_netdisco if e["ip"] not in held]

    # Deliberately NOT role/status-scoped: a device under any other role or
    # status still counts as "in Netbox" for the not-in-Netbox list.
    expire_status_set = {str(s).lower() for s in expire_statuses or []}
    nb_all_ips: set = set()
    nb_kept_ips: set = set()   # primary IPs of devices expire leaves alone
    for d in nb.nb.dcim.devices.filter(primary_ip4__isnull=False):
        if d.primary_ip4:
            ip = str(d.primary_ip4).split("/")[0]
            nb_all_ips.add(ip)
            status = getattr(d, "status", None)
            if not expire_status_set or str(getattr(status, "value", status) or "").lower() not in expire_status_set:
                nb_kept_ips.add(ip)
    cutoff = _stale_cutoff(nd_all_devices, not_in_netbox_stale_hours)
    not_in_netbox: list[dict] = []
    for d in nd_all_devices:
        if not d.get("ip") or d["ip"] in nb_all_ips:
            continue
        seen = _parse_nd_time(d.get("last_discover"))
        not_in_netbox.append({
            "ip": d["ip"], "name": d.get("name") or d.get("dns") or d["ip"],
            "last_discover": seen.strftime("%Y-%m-%d %H:%M") if seen else None,
            "stale": cutoff is not None and (seen is None or seen < cutoff),
        })
    offline = sum(1 for e in not_in_netdisco if e.get("status") == "down")
    stale = sum(1 for e in not_in_netbox if e["stale"])
    counts.update({
        "not_in_netdisco": len(not_in_netdisco) - offline, "offline": offline,
        "not_in_netbox": len(not_in_netbox) - stale, "not_in_netbox_stale": stale,
        "tag_mismatches": len(tag_mismatches), "ip_aliases": len(ip_aliases),
        "renumber": sum(1 for e in ip_aliases if e["same_device"]),
    })
    log.info("Gaps: not_in_netdisco=%d (+%d offline)  not_in_netbox=%d (+%d stale)  tag_mismatches=%d  "
             "ip_aliases=%d (renumber %d)  excluded=%d  no_auth_tag=%d",
             counts["not_in_netdisco"], offline, counts["not_in_netbox"], stale, len(tag_mismatches),
             counts["ip_aliases"], counts["renumber"], counts["excluded"], counts["no_auth_tag"])
    expire = _expire_candidates(nb, nd_all_devices, not_in_netbox, nb_kept_ips, expire_statuses,
                                expire_stale_days, exclude, log)
    counts["expire"] = len(expire)
    if expire:
        log.info("Gaps: %d Netdisco device(s) to expire", len(expire))
    counts["expire_list"] = expire
    counts["not_in_netdisco_list"] = not_in_netdisco
    counts["not_in_netbox_list"] = not_in_netbox
    counts["tag_mismatches_list"] = tag_mismatches
    counts["ip_aliases_list"] = ip_aliases
    return counts


def _short(name) -> str:
    return str(name or "").strip().lower().split(".")[0]


def _find_ip_aliases(nd: "NetdiscoClient", nd_by_ip: dict, not_in_netdisco: list[dict],
                     log: logging.Logger) -> list[dict]:
    """The ip_aliases list of find_gaps: not-in-Netdisco IPs another Netdisco device holds as an alias."""
    out: list[dict] = []
    for entry in not_in_netdisco:
        ip = entry["ip"]
        try:
            holder_ip = nd.find_canonical_ip(ip)
        except Exception as exc:
            log.debug("Gaps: alias lookup for %s failed: %s", ip, exc)
            continue
        if not holder_ip or holder_ip == ip:
            continue
        holder = nd_by_ip.get(holder_ip) or {}
        nd_name = holder.get("name") or holder.get("dns") or ""
        nb_short = _short(entry.get("name"))
        same = bool(nb_short) and nb_short in {_short(holder.get("name")), _short(holder.get("dns"))}
        out.append({"ip": ip, "name": entry.get("name"), "netdisco_ip": holder_ip,
                    "netdisco_name": nd_name, "same_device": same})
        log.info("Gaps: %s (%s) is an alias of Netdisco device %s (%s)%s", ip, entry.get("name"),
                 holder_ip, nd_name, ": same device, renumber candidate" if same else "")
    return out


def _is_pseudo(d: dict) -> bool:
    return str(d.get("is_pseudo")).lower() in ("1", "true") or (d.get("vendor") or "").lower() == "netdisco"


def _expire_candidates(
    nb: "NetboxClient",
    nd_all_devices: list[dict],
    not_in_netbox: list[dict],
    nb_kept_ips: set,
    statuses: Optional[list],
    stale_days: Optional[float],
    exclude: Optional[list],
    log: logging.Logger,
) -> list[dict]:
    """The expire list of find_gaps: [{ip, name, reason, last_discover}], oldest discovery first."""
    if not statuses and not stale_days:
        return []
    nd_by_ip = {d["ip"]: d for d in nd_all_devices if d.get("ip") and not _is_pseudo(d)}
    out: dict[str, dict] = {}

    if statuses:
        by_name: dict[str, set] = {}
        for d in nd_by_ip.values():
            for n in {(d.get("name") or "").lower(), (d.get("dns") or "").lower()} - {""}:
                for key in {n, n.split(".")[0]}:
                    by_name.setdefault(key, set()).add(d["ip"])
        for device in nb.nb.dcim.devices.filter(status=list(statuses)):
            if first_matching_rule(device, exclude):
                continue
            primary = str(device.primary_ip4).split("/")[0] if device.primary_ip4 else None
            ip = primary if primary in nd_by_ip else None
            if not ip and device.name:
                name = str(device.name).lower()
                found = by_name.get(name) or by_name.get(name.split(".")[0]) or set()
                ip = next(iter(found)) if len(found) == 1 else None
            if not ip:
                continue
            status = getattr(device.status, "value", device.status)
            seen = _parse_nd_time(nd_by_ip[ip].get("last_discover"))
            out[ip] = {"ip": ip, "name": device.name, "reason": f"Netbox status {status}",
                       "last_discover": seen.strftime("%Y-%m-%d %H:%M") if seen else None}
        # an address another Netbox device has as its primary IP belongs to that one now
        for ip in [ip for ip in out if ip in nb_kept_ips]:
            log.info("Expire: %s (%s) kept, the IP is the primary IP of another Netbox device",
                     ip, out.pop(ip)["name"])

    cutoff = _stale_cutoff(nd_all_devices, stale_days * 24 if stale_days else None)
    if cutoff:
        for e in not_in_netbox:
            seen = _parse_nd_time(e.get("last_discover"))
            if e["ip"] in out or e["ip"] not in nd_by_ip or seen is None or seen >= cutoff:
                continue
            out[e["ip"]] = {"ip": e["ip"], "name": e["name"], "last_discover": e["last_discover"],
                            "reason": f"not in Netbox, not discovered for {stale_days:g}d"}
    return sorted(out.values(), key=lambda e: (e["last_discover"] or "", e["ip"]))


def expire_devices(
    nd: "NetdiscoClient",
    candidates: list[dict],
    max_delete: Optional[int] = 10,
    archive: bool = True,
    dry_run: bool = True,
    max_queued: Optional[int] = 500,
    max_failed: Optional[int] = 500,
) -> dict:
    """
    Act on find_gaps' expire list: enqueue a Netdisco delete job per device;
    archive keeps its nodes (MAC/ARP history) as inactive ones. dry_run only
    logs what would be deleted. max_delete caps the delete jobs per run.

    Returns counts: deleted (would_delete on a dry run) / capped / errors / aborted.
    """
    log = logging.getLogger("discobox.reconcile")
    key = "would_delete" if dry_run else "deleted"
    counts = {"aborted": False, key: 0, "capped": 0, "errors": 0}
    if not dry_run and not _netdisco_queue_ok(nd, max_queued, max_failed, log, "Expire"):
        counts["aborted"] = True
        return counts
    for entry in candidates:
        ip, name, reason = entry["ip"], entry.get("name"), entry.get("reason")
        if max_delete is not None and counts[key] >= max_delete:
            counts["capped"] += 1
            continue
        if dry_run:
            log.info("Expire (dry run): would delete %s (%s): %s, last discover %s",
                     ip, name, reason, entry.get("last_discover"))
            counts[key] += 1
            continue
        try:
            nd.enqueue_delete(ip, archive=archive, log_msg=f"discobox expire: {reason}")
            log.info("Expire: delete enqueued for %s (%s): %s, last discover %s%s",
                     ip, name, reason, entry.get("last_discover"), ", nodes archived" if archive else "")
            counts[key] += 1
        except Exception as exc:
            log.error("Expire: failed to enqueue delete for %s: %s", ip, exc)
            counts["errors"] += 1
    if counts["capped"]:
        log.info("Expire cap reached (%d): %d left for the next run", max_delete, counts["capped"])
    return counts


def discover_missing(
    nd: "NetdiscoClient",
    nb: "NetboxClient",
    not_in_netdisco: list[dict],
    not_in_netbox: Optional[list[dict]] = None,
    max_queued: Optional[int] = 500,
    max_failed: Optional[int] = 500,
    max_enqueue: Optional[int] = None,
    offset: Optional[int] = None,
    require_auth_tag: bool = False,
    auto_create_role: Optional[str] = None,
    auto_create_site: Optional[str] = None,
    auto_create_status: str = "active",
    auto_create_location: bool = False,
    iface_source_cf: Optional[str] = None,
    iface_source_value: str = "netdisco",
    attempts: Optional[dict] = None,
    now: Optional[float] = None,
) -> dict:
    """
    Act on a find_gaps result: enqueue Netdisco discovery for the Netbox
    devices Netdisco doesn't know (skipping those liveness reports down and,
    with require_auth_tag, those without an auth tag), and with
    auto_create_role/site create Netbox devices for the (non-stale) Netdisco
    devices missing from Netbox.

    Nothing is enqueued while Netdisco's queue exceeds max_queued queued or
    max_failed failed jobs (last 1h): returns aborted. max_enqueue caps the
    discover jobs per run (0: none), offset skips the first N candidates.

    attempts ({ip: {"last": ts, "count": n}}, updated in place) rotates the
    candidates: never tried first, then the longest ago, so a device that
    never comes in (ACL, credentials) doesn't hold the cap every run.

    Returns counts: enqueued / skipped (no auth tag) / skipped_offline /
    offset_skipped / created / failed / aborted (bool).
    """
    log = logging.getLogger("discobox.reconcile")
    counts = {"aborted": False, "enqueued": 0, "skipped": 0, "skipped_offline": 0}
    if not _netdisco_queue_ok(nd, max_queued, max_failed, log, "Discover missing"):
        counts["aborted"] = True
        return counts

    cap_logged = False
    if attempts is not None:
        not_in_netdisco = sorted(not_in_netdisco, key=lambda e: (attempts.get(e["ip"]) or {}).get("last", 0))
    for entry in not_in_netdisco:
        ip, name = entry["ip"], entry.get("name")
        if entry.get("status") == "down":
            counts["skipped_offline"] += 1
            continue
        tag = entry.get("auth_tag") or None
        if require_auth_tag and not tag:
            log.debug("Skipping %s (%s): no auth profile (custom_fields.auth_profile) set", ip, name)
            counts["skipped"] += 1
            continue
        if offset and counts["enqueued"] + counts.get("offset_skipped", 0) < offset:
            counts["offset_skipped"] = counts.get("offset_skipped", 0) + 1
            continue
        if max_enqueue is not None and counts["enqueued"] >= max_enqueue:
            if not cap_logged:
                cap_logged = True
                log.info("Enqueue cap reached (%d): skipping further enqueues this run", max_enqueue)
            continue
        timeout_us = discover_snmptimeout_us(entry.get("snmp_timeout"))
        try:
            nd.enqueue_discover(ip, device_auth_tag_hint=tag, snmp_timeout_us=timeout_us)
            log.info("Enqueued discover for %s (%s) device_auth_tag_hint=%r timeout=%dus", ip, name, tag, timeout_us)
            counts["enqueued"] += 1
            if attempts is not None:
                prev = attempts.get(ip) or {}
                attempts[ip] = {"last": now or time.time(), "count": prev.get("count", 0) + 1}
        except Exception as exc:
            log.error("Failed to enqueue discover for %s: %s", ip, exc)

    if auto_create_role and auto_create_site:
        create_counts: dict[str, int] = {"created": 0, "failed": 0}
        for entry in not_in_netbox or []:
            if entry.get("stale"):
                continue
            nd_ip = entry["ip"]
            try:
                nd_device_full = nd.get_device(nd_ip)
            except Exception as exc:
                log.error("Auto-create %s: could not fetch device info: %s", nd_ip, exc)
                create_counts["failed"] += 1
                continue
            ok = _create_device_from_nd(
                nb, nd, nd_ip, nd_device_full,
                role_slug=auto_create_role,
                site_slug=auto_create_site,
                status=auto_create_status,
                auto_create_location=auto_create_location,
                iface_source_cf=iface_source_cf,
                iface_source_value=iface_source_value,
            )
            create_counts["created" if ok else "failed"] += 1
        if any(create_counts.values()):
            log.info("Auto-create: %s", "  ".join(f"{k}: {v}" for k, v in create_counts.items() if v))
        counts.update(create_counts)

    log.info("Discover missing done: %s", counts)
    return counts
