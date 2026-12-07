"""Gaps: Netbox primary IPs Netdisco holds as an alias of a device go to ip_aliases, not not_in_netdisco."""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from test_expire import NB, ND, nb_dev, nd_dev  # noqa: E402

from discobox.reconcile import find_gaps  # noqa: E402


class AliasND(ND):
    def __init__(self, devices, aliases):
        super().__init__(devices)
        self.aliases = aliases

    def find_canonical_ip(self, ip):
        if ip == "10.0.0.99":
            raise RuntimeError("search failed")
        return self.aliases.get(ip)


ND_DEVICES = [
    nd_dev("10.0.0.1", "edge-1.example.net"),
    nd_dev("10.0.0.2", "fw-node-a"),
]
NB_DEVICES = [
    nb_dev("edge-1", "192.0.2.1"),           # Netdisco keys it on 10.0.0.1
    nb_dev("fw-cluster", "192.0.2.2"),       # VIP held by a cluster member
    nb_dev("sw-new", "192.0.2.3"),           # really missing
    nb_dev("sw-err", "10.0.0.99"),           # lookup fails: stays missing
]


def test_aliases_split_from_not_in_netdisco() -> None:
    nd = AliasND(ND_DEVICES, {"192.0.2.1": "10.0.0.1", "192.0.2.2": "10.0.0.2"})
    c = find_gaps(nd, NB(NB_DEVICES))
    assert {e["ip"] for e in c["not_in_netdisco_list"]} == {"192.0.2.3", "10.0.0.99"}
    by_ip = {e["ip"]: e for e in c["ip_aliases_list"]}
    assert by_ip["192.0.2.1"] == {"ip": "192.0.2.1", "name": "edge-1", "netdisco_ip": "10.0.0.1",
                                  "netdisco_name": "edge-1.example.net", "same_device": True}
    assert by_ip["192.0.2.2"]["same_device"] is False
    assert c["ip_aliases"] == 2 and c["renumber"] == 1 and c["not_in_netdisco"] == 2


def test_check_aliases_off() -> None:
    nd = AliasND(ND_DEVICES, {"192.0.2.1": "10.0.0.1"})
    c = find_gaps(nd, NB(NB_DEVICES), check_aliases=False)
    assert c["ip_aliases_list"] == [] and c["not_in_netdisco"] == 4
