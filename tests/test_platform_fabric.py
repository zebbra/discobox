from types import SimpleNamespace

from config import parse_settings
from discobox.platform_fabric import apply_fabric, apply_platform, fabric_node, platform_for

ACI_DESCR = ("Cisco NX-OS(tm) aci, Software (aci-n9000-dk9), Version 16.1(6g), RELEASE SOFTWARE\r\n"
             "Copyright (c) 2002-2025 by Cisco Systems, Inc.")
NXOS_DESCR = "Cisco NX-OS(tm) Nexus9000 C93180YC-FX3, Software (NXOS 64-bit), Version 10.4(8)"

RULES = parse_settings({"platforms": {"rules": [
    {"name": "aci", "match": {"description": r"(?s)Cisco NX-OS\(tm\) aci.*"}, "slug": "cisco-aci"},
    {"name": "apic", "match": {"model": "ACIController"}, "slug": "cisco-aci"},
    {"match": {"os": "nx-os"}, "slug": "cisco-nxos"},
    {"match": {"os": "ios-xe"}, "slug": "cisco-ios-xe"},
]}}).platforms.model_dump()["rules"]


def _leaf(role="leaf", dn="topology/pod-2/node-1115/sys"):
    return {"os": "nx-os", "model": "N9KC93180YCFX3", "description": ACI_DESCR,
            "custom_fields": f'{{"APIC": "192.0.2.11", "topSystem_dn": "{dn}", "topSystem_role": "{role}"}}'}


class FakeNb:
    def __init__(self, platforms=("cisco-aci", "cisco-nxos"), roles=("leaf", "spine", "fabric-controller"),
                 cfs=("fabric_pod", "fabric_node_id")):
        self.platforms = {s: i for i, s in enumerate(platforms, 1)}
        self.roles = {s: i for i, s in enumerate(roles, 100)}
        self.cfs = set(cfs)

    def platform_id(self, slug):
        return self.platforms.get(slug)

    def role_id(self, slug):
        return self.roles.get(slug)

    def cluster_id(self, name):
        return {"fab-a.example.net": 500, "fab-b.example.net": 501}.get(name)

    def cf_on(self, name, object_type):
        return name in self.cfs


class FakeDevice:
    def __init__(self, platform=None, role="switch", custom_fields=None, cluster=None):
        self.platform = SimpleNamespace(slug=platform) if platform else None
        self.cluster = SimpleNamespace(name=cluster) if cluster else None
        self.role = SimpleNamespace(slug=role)
        self.custom_fields = dict(custom_fields or {})
        self.patches = []

    def update(self, patch):
        self.patches.append(patch)
        return True


def _plat(dry_run=False):
    return parse_settings({"platforms": {"dry_run": dry_run, "rules": RULES}}).platforms.model_dump()


def _fab(dry_run=False, enabled=True, **fabric):
    return parse_settings({"fabric": {"dry_run": dry_run, "enabled": enabled, **fabric}}).fabric.model_dump()


def _both(nb, dev, nd, dry_run=False, enabled=True):
    out = {}
    for part in (apply_platform(nb, dev, nd, _plat(dry_run)), apply_fabric(nb, dev, nd, _fab(dry_run, enabled))):
        out.update(part)
    return out


def test_platform_rules_first_match_wins():
    assert platform_for(_leaf(), RULES) == "cisco-aci"            # multi-line sysDescr, before the nx-os rule
    assert platform_for({"os": "nx-os", "description": NXOS_DESCR}, RULES) == "cisco-nxos"
    assert platform_for({"model": "ACIController", "os": ""}, RULES) == "cisco-aci"
    assert platform_for({"os": "fortios"}, RULES) is None


def test_platform_rule_can_match_netdisco_custom_fields():
    rules = [{"match": {"custom_fields.topSystem_role": "leaf|spine"}, "slug": "cisco-aci"}]
    assert platform_for(_leaf(), rules) == "cisco-aci"
    assert platform_for({"custom_fields": '{"topSystem_role": null}'}, rules) is None


def test_fabric_node_parses_role_pod_node():
    assert fabric_node(_leaf()) == {"role": "leaf", "pod": 2, "node_id": 1115, "apic": "192.0.2.11"}


def test_fabric_node_ignores_json_null_and_missing():
    assert fabric_node({"custom_fields": '{"topSystem_role": null, "topSystem_dn": null}'}) is None
    assert fabric_node({"custom_fields": "{}"}) is None
    assert fabric_node({"custom_fields": "not json"}) is None
    assert fabric_node({}) is None


def test_leaf_gets_platform_role_and_pod_node():
    dev = FakeDevice(platform="cisco-nxos", role="switch")
    nb = FakeNb()
    assert apply_platform(nb, dev, _leaf(), _plat()) == {"platform": "cisco-aci", "dry_run": False}
    assert apply_fabric(nb, dev, _leaf(), _fab()) == {
        "role": "leaf", "custom_fields": {"fabric_pod": 2, "fabric_node_id": 1115}, "dry_run": False}
    assert dev.patches == [{"platform": 1},
                           {"role": 100, "custom_fields": {"fabric_pod": 2, "fabric_node_id": 1115}}]


def test_dry_run_reports_without_writing():
    dev = FakeDevice(role="switch")
    changes = _both(FakeNb(), dev, _leaf(), dry_run=True)
    assert changes["role"] == "leaf" and changes["platform"] == "cisco-aci" and changes["dry_run"] is True
    assert dev.patches == []


def test_hand_set_role_stays():
    dev = FakeDevice(platform="cisco-aci", role="core", custom_fields={"fabric_pod": 2, "fabric_node_id": 1115})
    assert _both(FakeNb(), dev, _leaf()) == {}
    assert dev.patches == []


def test_apic_role_mapping_and_unchanged_is_quiet():
    apic = {"model": "ACIController", "os": "", "description": "APIC VERSION 6.1(6g); PID APIC-SERVER-L4",
            "custom_fields": '{"topSystem_role": "controller", "topSystem_dn": "topology/pod-1/node-1/sys"}'}
    dev = FakeDevice(role="appliance")
    assert apply_fabric(FakeNb(), dev, apic, _fab())["role"] == "fabric-controller"
    done = FakeDevice(platform="cisco-aci", role="fabric-controller",
                      custom_fields={"fabric_pod": 1, "fabric_node_id": 1})
    assert _both(FakeNb(), done, apic) == {}


def test_fabric_disabled_only_sets_platform():
    dev = FakeDevice(role="switch")
    assert _both(FakeNb(), dev, _leaf(), enabled=False) == {"platform": "cisco-aci", "dry_run": False}


def test_missing_netbox_objects_are_skipped():
    dev = FakeDevice(role="switch")
    nb = FakeNb(platforms=(), roles=(), cfs=())
    assert _both(nb, dev, _leaf()) == {}
    assert dev.patches == []


def test_defaults_are_off():
    s = parse_settings({})
    assert s.platforms.dry_run is True and s.platforms.rules == []
    assert s.fabric.enabled is False and s.fabric.dry_run is True
    assert s.fabric.replace_roles == ["switch", "appliance", "server"]


CLUSTERS = {"192.0.2.11": "fab-a.example.net", "198.51.100.11": "fab-b.example.net"}
DONE = {"fabric_pod": 2, "fabric_node_id": 1115}


def test_cluster_from_apic():
    dev = FakeDevice(platform="cisco-aci", role="leaf", custom_fields=DONE)
    assert apply_fabric(FakeNb(), dev, _leaf(), _fab(clusters=CLUSTERS)) == {
        "cluster": "fab-a.example.net", "dry_run": False}
    assert dev.patches == [{"cluster": 500}]


def test_cluster_moves_between_mapped_fabrics_only():
    moved = FakeDevice(role="leaf", custom_fields=DONE, cluster="fab-b.example.net")
    assert apply_fabric(FakeNb(), moved, _leaf(), _fab(clusters=CLUSTERS))["cluster"] == "fab-a.example.net"
    foreign = FakeDevice(role="leaf", custom_fields=DONE, cluster="vmware-prod")
    assert apply_fabric(FakeNb(), foreign, _leaf(), _fab(clusters=CLUSTERS)) == {}


def test_cluster_unmapped_apic_or_missing_cluster_is_skipped():
    dev = FakeDevice(role="leaf", custom_fields=DONE)
    assert apply_fabric(FakeNb(), dev, _leaf(), _fab(clusters={"203.0.113.1": "fab-a.example.net"})) == {}
    assert apply_fabric(FakeNb(), dev, _leaf(), _fab(clusters={"192.0.2.11": "gone.example.net"})) == {}
    assert dev.patches == []


def test_cluster_already_set_is_quiet():
    dev = FakeDevice(role="leaf", custom_fields=DONE, cluster="fab-a.example.net")
    assert apply_fabric(FakeNb(), dev, _leaf(), _fab(clusters=CLUSTERS)) == {}
