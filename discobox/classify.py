"""Device classification from Netdisco: NetBox platform by rules, fabric role and pod/node id."""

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


def classify_device(nb, device, nd_device: dict, cfg: Optional[dict],
                    log: Optional[logging.Logger] = None) -> dict:
    """
    Per the classify config ({dry_run, platforms, fabric}): set the platform
    (first matching rule), and for fabric nodes the role and pod/node custom
    fields. A role is only replaced when the current one is in
    fabric["replace_roles"] (hand-set roles stay). With dry_run nothing is
    written; the result lists what would change: {"platform": slug, "role": slug,
    "custom_fields": {...}, "dry_run": bool}, empty when nothing differs.
    """
    log = log or logging.getLogger(__name__)
    cfg = cfg or {}
    fabric = cfg.get("fabric") or {}
    dry_run = bool(cfg.get("dry_run", True))
    changes: dict = {}
    patch: dict = {}

    slug = platform_for(nd_device, cfg.get("platforms") or [])
    if slug and getattr(getattr(device, "platform", None), "slug", None) != slug:
        pid = nb.platform_id(slug)
        if pid is None:
            log.warning("Classify: platform %r not found in NetBox", slug)
        else:
            changes["platform"] = slug
            patch["platform"] = pid

    node = fabric_node(nd_device) if fabric.get("enabled") else None
    if node:
        target = (fabric.get("roles") or {}).get(node["role"])
        current = getattr(getattr(device, "role", None), "slug", None)
        if target and current != target:
            if current in (fabric.get("replace_roles") or []):
                rid = nb.role_id(target)
                if rid is None:
                    log.warning("Classify: role %r not found in NetBox", target)
                else:
                    changes["role"] = target
                    patch["role"] = rid
            else:
                log.info("Classify: fabric %s keeps hand-set role %r (not in replace_roles)",
                         node["role"], current)
        cfs = {}
        for key, cf_name in (("pod", fabric.get("cf_pod")), ("node_id", fabric.get("cf_node_id"))):
            value = node[key]
            if cf_name and value is not None and nb.cf_on(cf_name, "dcim.device") \
                    and (getattr(device, "custom_fields", None) or {}).get(cf_name) != value:
                cfs[cf_name] = value
        if cfs:
            changes["custom_fields"] = cfs
            patch["custom_fields"] = _merged_custom_fields(device, cfs)

    if not changes:
        return {}
    changes["dry_run"] = dry_run
    if dry_run:
        log.info("Classify (dry run): would set %s", {k: v for k, v in changes.items() if k != "dry_run"})
    else:
        device.update(patch)
        log.info("Classify: set %s", {k: v for k, v in changes.items() if k != "dry_run"})
    return changes
