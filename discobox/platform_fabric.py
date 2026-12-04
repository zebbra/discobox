"""Device platform by rules, and fabric role + pod/node id, from Netdisco."""

import json
import logging
import re
from typing import Optional

from .util import _merged_custom_fields, device_matches

_POD_NODE_RE = re.compile(r"pod-(\d+)/node-(\d+)")


def netdisco_custom_fields(nd_device: dict) -> dict:
    """Netdisco's device.custom_fields (a JSON string in the API) as a dict; {} when unset or broken."""
    raw = nd_device.get("custom_fields")
    if isinstance(raw, dict):
        return raw
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def platform_for(nd_device: dict, rules: list[dict]) -> Optional[str]:
    """Platform slug of the first rule whose match fits the Netdisco device (custom_fields parsed), else None."""
    view = {**nd_device, "custom_fields": netdisco_custom_fields(nd_device)}
    for rule in rules or []:
        if device_matches(view, rule["match"]):
            return rule["slug"]
    return None


def fabric_node(nd_device: dict) -> Optional[dict]:
    """
    {role, pod, node_id, apic} for a fabric node Netdisco's ACI plugin annotated
    (topSystem_role set, not JSON null), else None. pod/node_id come from
    topSystem_dn (topology/pod-1/node-1115/sys) and are None when it doesn't parse.
    """
    cf = netdisco_custom_fields(nd_device)
    role = cf.get("topSystem_role")
    if not role:
        return None
    m = _POD_NODE_RE.search(cf.get("topSystem_dn") or "")
    return {
        "role": str(role).lower(),
        "pod": int(m.group(1)) if m else None,
        "node_id": int(m.group(2)) if m else None,
        "apic": cf.get("APIC") or None,
    }


def _apply(device, patch: dict, changes: dict, dry_run: bool, what: str, log,
           level: int = logging.INFO) -> dict:
    if not changes:
        return {}
    if dry_run:
        log.log(level, "%s (dry run): would set %s", what, changes)
    else:
        device.update(patch)
        log.log(level, "%s: set %s", what, changes)
    return {**changes, "dry_run": dry_run}


def apply_platform(nb, device, nd_device: dict, cfg: Optional[dict],
                   log: Optional[logging.Logger] = None) -> dict:
    """
    Per the platforms config ({dry_run, rules}): set the platform of the first
    matching rule; no match leaves it alone. Returns {"platform": slug,
    "dry_run": bool} when it differs (written unless dry_run), else {}.
    """
    log = log or logging.getLogger(__name__)
    cfg = cfg or {}
    slug = platform_for(nd_device, cfg.get("rules") or [])
    if not slug or getattr(getattr(device, "platform", None), "slug", None) == slug:
        return {}
    pid = nb.platform_id(slug)
    if pid is None:
        log.warning("Platform: %r not found in NetBox", slug)
        return {}
    return _apply(device, {"platform": pid}, {"platform": slug},
                  bool(cfg.get("dry_run", True)), "Platform", log, logging.DEBUG)


def apply_fabric(nb, device, nd_device: dict, cfg: Optional[dict],
                 log: Optional[logging.Logger] = None) -> dict:
    """
    Per the fabric config: for a fabric node, map its role (only replacing a
    current role in replace_roles; hand-set roles stay), set the pod/node
    custom fields, and the cluster mapped from its APIC (clusters: APIC IP →
    cluster name; a device in a cluster outside that map is left alone).
    Returns {"role": slug, "custom_fields": {...}, "cluster": name,
    "dry_run": bool} with what differs (written unless dry_run), else {}.
    """
    log = log or logging.getLogger(__name__)
    cfg = cfg or {}
    node = fabric_node(nd_device) if cfg.get("enabled") else None
    if not node:
        return {}
    changes: dict = {}
    patch: dict = {}
    target = (cfg.get("roles") or {}).get(node["role"])
    current = getattr(getattr(device, "role", None), "slug", None)
    if target and current != target:
        if current in (cfg.get("replace_roles") or []):
            rid = nb.role_id(target)
            if rid is None:
                log.warning("Fabric: role %r not found in NetBox", target)
            else:
                changes["role"] = target
                patch["role"] = rid
        else:
            log.info("Fabric: %s keeps hand-set role %r (not in replace_roles)", node["role"], current)
    cfs = {}
    for key, cf_name in (("pod", cfg.get("cf_pod")), ("node_id", cfg.get("cf_node_id"))):
        value = node[key]
        if cf_name and value is not None and nb.cf_on(cf_name, "dcim.device") \
                and (getattr(device, "custom_fields", None) or {}).get(cf_name) != value:
            cfs[cf_name] = value
    if cfs:
        changes["custom_fields"] = cfs
        patch["custom_fields"] = _merged_custom_fields(device, cfs)
    clusters = cfg.get("clusters") or {}
    cluster_name = clusters.get(node["apic"] or "")
    current_cluster = getattr(getattr(device, "cluster", None), "name", None)
    if not cluster_name:
        if clusters:
            log.info("Fabric: no cluster mapped for APIC %r", node["apic"])
    elif current_cluster != cluster_name:
        if current_cluster and current_cluster not in clusters.values():
            log.info("Fabric: keeps cluster %r (not a mapped fabric)", current_cluster)
        else:
            cid = nb.cluster_id(cluster_name)
            if cid is None:
                log.warning("Fabric: cluster %r not found in NetBox", cluster_name)
            else:
                changes["cluster"] = cluster_name
                patch["cluster"] = cid
    return _apply(device, patch, changes, bool(cfg.get("dry_run", True)), "Fabric", log)
