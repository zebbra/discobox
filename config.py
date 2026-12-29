"""
discobox settings: one schema for discobox.yaml (DISCOBOX_CONFIG), checked at
startup. An unknown key or a wrong type stops the server with the offending
path instead of being silently ignored.

Connections and secrets come from the environment, everything else from the
YAML file:

    NETBOX_URL, NETBOX_TOKEN, NETBOX_TLS_VERIFY
    NETDISCO_URL, NETDISCO_TOKEN (or NETDISCO_USERNAME + NETDISCO_PASSWORD), NETDISCO_TLS_VERIFY
    DISCOBOX_AUTH_TOKEN, DISCOBOX_CONFIG, DISCOBOX_STATE_DIR, DISCOBOX_LISTEN_PORT

Optional strings follow the YAML convention discobox always had: a missing key
takes the default, null or "" turns the feature off.
"""
from __future__ import annotations

import ipaddress
import os
import re
from typing import Annotated, Any, Literal, Optional, Union

import yaml
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, ValidationError


def _blank_none(value: Any) -> Any:
    if isinstance(value, str) and not value.strip():
        return None
    return value.strip() if isinstance(value, str) else value


def _str_list(value: Any) -> Any:
    if value is None:
        return []
    if isinstance(value, str):
        return [v.strip() for v in value.split(",") if v.strip()]
    return [str(v).strip() for v in value if str(v).strip()]


def _vip_mode(value: Any) -> Any:
    return "off" if value is False else value     # YAML reads a bare off as false


OptStr = Annotated[Optional[str], BeforeValidator(_blank_none)]
VipMode = Annotated[str, BeforeValidator(_vip_mode)]
StrList = Annotated[list[str], BeforeValidator(_str_list)]
Duration = Union[int, str]            # µs int or "10s" / "2m"


class _Section(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class Auth(_Section):
    token: OptStr = None              # prefer DISCOBOX_AUTH_TOKEN
    metrics_path: str = "/metrics"


class Retry(_Section):
    delay: int = 480                  # seconds before the first retry of a timed-out sync, doubling
    max_delay: int = 1800
    max: int = 6


class CircuitBreaker(_Section):
    window: int = 120                 # seconds looked back
    threshold: int = 3                # timeouts in the window that pause syncing
    backoff: int = 120                # seconds paused


class HaResolve(_Section):
    url: OptStr = None                # Prometheus-compatible query API; default: reconcile.liveness.url
    metric: str = "fgHaStatsSyncStatus_info"
    hostname_label: str = "fgHaStatsHostname"
    target_label: str = "netbox_primary_ip"
    timeout: int = 15
    instance_label: str = "instance"
    mgmt_iface_name: str = "mgmt1"


class Sync(_Section):
    cooldown: int = 3600
    no_mac: bool = False
    no_ip: bool = False
    no_modules: bool = False
    no_sfp: bool = False
    no_poe: bool = False
    housekeeping: bool = False
    lldp_clear_stale: bool = False
    vip_mode: VipMode = "off"        # off | threenode | soft | hard
    vip_mode_by_vendor: dict[str, VipMode] = {}
    pause_on_error: bool = False
    remove_orphaned_interfaces: Optional[bool] = None   # unset: follows housekeeping
    orphan_delete_max_percent: int = 25
    touch_cooldown_days: int = 1
    skip_tags: StrList = ["pin-inventory"]   # device tag slugs: never synced or rebuilt
    max_concurrent: int = 3
    max_queue: int = 10000
    retry: Retry = Retry()
    circuit_breaker: CircuitBreaker = CircuitBreaker()
    ha_resolve: HaResolve = HaResolve()


class Cabling(_Section):
    scope: str = "site"
    source_cf: OptStr = "source"
    source_value: OptStr = "netdisco"


class CustomFields(_Section):
    source: OptStr = "source"
    source_value: str = "netdisco"
    os_version: OptStr = "os_version"
    os_name: OptStr = "os_name"
    os_release: OptStr = "os_release"
    stack_members: OptStr = "stack_members"
    stack_members_only_increase: bool = True
    touch: OptStr = "netdisco_last_update"
    inventory_rebuild: OptStr = "inventory_last_rebuild"
    controller: OptStr = "controller"
    auth_profile: OptStr = "snmp_auth_profile"       # read: Netdisco device_auth tag hint for discover jobs
    snmp_timeout: OptStr = "snmp_polling_timeout"    # read: SNMP polling budget → per-request discover timeout
    neighbor_text: OptStr = "neighbor"
    neighbor_port: OptStr = "neighbor_port"
    neighbor_device: OptStr = "neighbor_device"
    neighbor_iface: OptStr = "neighbor_iface"


class Aps(_Section):
    prune_interfaces: bool = True
    type_confirmed_untag: StrList = []
    skip_unchanged: bool = True
    full_pass_days: float = 7


class Types(_Section):
    create_missing: bool = True
    alias_cf: OptStr = "snmp_models"
    device_aliases: dict[str, Any] = {}
    module_aliases: dict[str, Any] = {}


class Library(_Section):
    path: OptStr = "/opt/devicetype-library"
    overlay: OptStr = None
    roles: StrList = []
    device_types: dict[str, str] = {}
    source_value: str = "devicetype-library"


class RefreshIp(_Section):
    domains: StrList = []
    exclude_roles: StrList = ["lwapp-ap"]


class Rebuild(_Section):
    max_devices: int = Field(default=20, ge=1)            # per /rebuild/all run
    max_delete_percent: Optional[int] = Field(default=50, ge=0, le=100)   # /rebuild/all brake; None = off


class DiscoverSnmpTimeout(_Section):
    divisor: Optional[int] = None
    floor: Optional[Duration] = None
    cap: Optional[Duration] = None


class Netdisco(_Section):
    discover_snmptimeout: DiscoverSnmpTimeout = DiscoverSnmpTimeout()


class Liveness(_Section):
    url: OptStr = None
    query: str = 'max_over_time(up{job="snmp"}[6h])'
    label: str = "netbox_primary_ip"
    key: str = "ip"                   # ip | name
    timeout: int = 15
    tls_verify: bool = True


def _match_patterns(value: Any) -> Any:
    if not isinstance(value, dict) or not value:
        raise ValueError("match needs at least one path: pattern")
    out = {}
    for path, pattern in value.items():
        pattern = "" if pattern is None else str(pattern)
        try:
            re.compile(pattern)
        except re.error as exc:
            raise ValueError(f"match {path}: invalid pattern {pattern!r}: {exc}") from None
        out[str(path)] = pattern
    return out


class ExcludeRule(_Section):
    name: str = ""
    match: Annotated[dict[str, str], BeforeValidator(_match_patterns)]
                                      # dotted device path → regex (fullmatch, case-insensitive),
                                      # all must match: name, device_type.model, site.slug, tags


class Expire(_Section):
    statuses: StrList = []            # Netbox statuses whose device is deleted from Netdisco, e.g. decommissioning
    stale_days: Optional[float] = None    # Netdisco devices not in Netbox and not discovered for this long
    archive: bool = True              # keep the device's MAC/ARP history (Netdisco's "Archive Nodes")
    max_delete: Optional[int] = 10    # delete jobs per run
    dry_run: bool = True              # only log and list what would be deleted


class Reconcile(_Section):
    max_queued: Optional[int] = None
    max_failed: Optional[int] = None
    max_enqueue: Optional[int] = None
    roles: StrList = ["router", "switch", "firewall", "appliance"]
    statuses: StrList = ["active"]
    require_auth_tag: bool = False
    defer_if_queued: bool = True
    defer_seconds: int = 3600
    not_in_netbox_stale_hours: Optional[float] = 24
    exclude: list[ExcludeRule] = []   # Netbox devices never pushed to Netdisco (gaps, discover-missing, fix-tags)
    liveness: Liveness = Liveness()
    expire: Expire = Expire()         # delete gone devices from Netdisco (the expire job)


class AutoCreate(_Section):
    role: OptStr = None
    site: OptStr = None
    status: str = "active"
    location: bool = False


class JobSchedule(_Section):
    interval: int                     # seconds; 0 = on demand only


class GapsSchedule(JobSchedule):
    max_age: int = 7200               # discover-missing / fix-tags refuse an older gaps result


class Jobs(_Section):
    gaps: GapsSchedule = GapsSchedule(interval=3600)
    discover_missing: JobSchedule = Field(default=JobSchedule(interval=86400), alias="discover-missing")
    types_bare: JobSchedule = Field(default=JobSchedule(interval=3600), alias="types-bare")
    expire: JobSchedule = JobSchedule(interval=0)


class InterfaceDefault(_Section):
    name: str = ""
    match: Annotated[dict[str, str], BeforeValidator(_match_patterns)]
                                      # dotted device path → regex (fullmatch, case-insensitive),
                                      # all must match: status.value, role.slug, custom_fields.x, tags
    set: dict[str, Any]               # interface custom field → value, filled where empty
    physical_only: bool = True        # skip virtual, LAG, bridge and wireless interfaces


class PlatformRule(_Section):
    name: str = ""
    match: Annotated[dict[str, str], BeforeValidator(_match_patterns)]
                                      # dotted Netdisco device path → regex (fullmatch, case-insensitive):
                                      # os, model, vendor, description, custom_fields.x
    slug: str                         # NetBox platform slug


class Platforms(_Section):
    dry_run: bool = True              # only log what would change
    rules: list[PlatformRule] = []    # first match wins; no match = platform left alone


class Fabric(_Section):
    enabled: bool = False             # role + pod/node id from Netdisco's ACI plugin (custom_fields.topSystem_*)
    dry_run: bool = True              # only log what would change
    roles: dict[str, str] = {"leaf": "leaf", "spine": "spine", "controller": "fabric-controller"}
    replace_roles: StrList = ["switch", "appliance", "server"]   # only these roles are replaced
    cf_pod: OptStr = "fabric_pod"
    cf_node_id: OptStr = "fabric_node_id"
    clusters: dict[str, str] = {}     # Netdisco custom_fields.APIC (IP) → NetBox cluster name of that fabric


def _pattern_str(value: Any) -> Any:
    if not isinstance(value, str) or not value:
        raise ValueError("needs a pattern")
    try:
        re.compile(value)
    except re.error as exc:
        raise ValueError(f"invalid pattern {value!r}: {exc}") from None
    return value


def _networks(value: Any) -> Any:
    out = []
    for net in _str_list(value):
        try:
            out.append(str(ipaddress.ip_network(net)))
        except ValueError as exc:
            raise ValueError(f"invalid network {net!r}: {exc}") from None
    return out


class IpRule(_Section):
    name: str = ""
    match: Annotated[dict[str, str], BeforeValidator(_match_patterns)]
                                      # dotted Netbox device path → regex (fullmatch, case-insensitive)
    interfaces: Annotated[str, BeforeValidator(_pattern_str)] = ".*"   # regex on the Netdisco port name
    ignore: Annotated[list[str], BeforeValidator(_networks)] = []      # networks whose addresses are left out
    # where the IPs belong: the HA pair's VIP device (p0h), or the device itself
    profile: Literal["threenode", "standalone"]
    vrf: Literal["prefix"] = "prefix"    # VRF of the most specific Netbox prefix
    dry_run: Optional[bool] = None    # None = ip_sync.dry_run
    dns_name: bool = False            # PTR → dns_name, only where empty


class IpSync(_Section):
    dry_run: bool = True              # only log what would change; a rule can set its own
    copy_custom_fields: StrList = []  # device custom fields a created VIP device takes over from the member
    rules: list[IpRule] = []          # first match wins; no match = sync.no_ip decides as before


InventoryRoleKind = Literal["transceiver", "fan", "power_supply", "stack_cable"]


class Settings(_Section):
    auth: Auth = Auth()
    sync: Sync = Sync()
    cabling: Cabling = Cabling()
    custom_fields: CustomFields = CustomFields()
    aps: Aps = Aps()
    types: Types = Types()
    library: Library = Library()
    refresh_ip: RefreshIp = RefreshIp()
    rebuild: Rebuild = Rebuild()
    netdisco: Netdisco = Netdisco()
    reconcile: Reconcile = Reconcile()
    auto_create: AutoCreate = AutoCreate()
    jobs: Jobs = Jobs()
    interface_defaults: list[InterfaceDefault] = []
    platforms: Platforms = Platforms()
    fabric: Fabric = Fabric()
    ip_sync: IpSync = IpSync()
    inventory_roles: dict[InventoryRoleKind, str] = {}   # item kind → NetBox inventory item role slug;
                                                         # set on create and on items without a role


class ConfigError(Exception):
    pass


def parse_settings(data: Optional[dict]) -> Settings:
    try:
        return Settings.model_validate(data or {})
    except ValidationError as exc:
        lines = [f"  {'.'.join(str(p) for p in e['loc'])}: {e['msg']}" for e in exc.errors()]
        raise ConfigError("invalid configuration:\n" + "\n".join(lines)) from None


def load_settings(path: Optional[str] = None) -> tuple[Settings, str]:
    """(settings, source): DISCOBOX_CONFIG, else ./discobox.yaml if present, else the defaults."""
    explicit = path or os.getenv("DISCOBOX_CONFIG")
    path = explicit or "discobox.yaml"
    try:
        with open(path) as f:
            data = yaml.safe_load(f)
    except FileNotFoundError:
        if explicit:
            raise ConfigError(f"config file not found: {path}") from None
        return parse_settings({}), "defaults"
    except yaml.YAMLError as exc:
        raise ConfigError(f"{path}: {exc}") from None
    if data is not None and not isinstance(data, dict):
        raise ConfigError(f"{path}: top level must be a mapping")
    return parse_settings(data), path


def env_flag(name: str, default: bool = True) -> bool:
    return os.getenv(name, "true" if default else "false").lower() != "false"


_SECRET_ENV = ("NETBOX_TOKEN", "NETDISCO_TOKEN", "NETDISCO_PASSWORD", "DISCOBOX_AUTH_TOKEN")
_PLAIN_ENV = ("NETBOX_URL", "NETBOX_TLS_VERIFY", "NETDISCO_URL", "NETDISCO_USERNAME", "NETDISCO_TLS_VERIFY",
              "DISCOBOX_CONFIG", "DISCOBOX_STATE_DIR", "DISCOBOX_LISTEN_PORT")


def effective(settings: Settings, source: str) -> dict:
    """The settings as JSON for GET /config, secrets masked."""
    data = settings.model_dump(by_alias=True)
    if data["auth"].get("token"):
        data["auth"]["token"] = "***"
    env = {k: os.environ[k] for k in _PLAIN_ENV if k in os.environ}
    env.update({k: "***" for k in _SECRET_ENV if os.environ.get(k)})
    return {"source": source, "env": env, "settings": data}
