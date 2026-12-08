"""Orphan brake: a whole stack member removed goes through, anything less stays braked."""
from __future__ import annotations

import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from test_prune_ap_interfaces import _If, _nb  # noqa: E402

from discobox.interfaces import _gone_stack_members, _remove_orphaned_interfaces, _stack_member  # noqa: E402

LOG = logging.getLogger()


def _member(m: int) -> list[str]:
    return [f"GigabitEthernet{m}/0/{p}" for p in range(1, 25)] + [f"TenGigabitEthernet{m}/1/{p}" for p in range(1, 5)]


def _stack(members) -> dict:
    names = [n for m in members for n in _member(m)] + ["Vlan10"]
    return {n: _If(i, n, source="netdisco") for i, n in enumerate(names)}


def test_stack_member_parsing() -> None:
    assert _stack_member("GigabitEthernet3/0/12") == "3"
    assert _stack_member("Te3/1/4") == "3"
    assert _stack_member("GE2/0/1") == "2"
    assert _stack_member("Gi0/1") is None
    assert _stack_member("Vlan10") is None
    assert _stack_member("Port-channel1") is None


def test_whole_member_gone_lifts_brake() -> None:
    existing = _stack([1, 2, 3])                     # 85 interfaces, limit 21
    nd = set(_member(1) + _member(2) + ["Vlan10"])
    stats: dict = {}
    deleted = _remove_orphaned_interfaces(_nb(), existing, nd, len(nd), "source", "netdisco", 25, LOG, stats=stats)
    assert sorted(deleted) == sorted(_member(3)) and not stats.get("braked")


def test_two_members_gone_lift_brake() -> None:
    existing = _stack([1, 2, 3])
    nd = set(_member(1) + ["Vlan10"])
    deleted = _remove_orphaned_interfaces(_nb(), existing, nd, len(nd), "source", "netdisco", 25, LOG)
    assert sorted(deleted) == sorted(_member(2) + _member(3))


def test_partial_member_stays_braked() -> None:
    existing = _stack([1, 2, 3])
    nd = set(_member(1) + _member(2) + ["Vlan10", "GigabitEthernet3/0/1"])   # member 3 half there
    stats: dict = {}
    assert _remove_orphaned_interfaces(_nb(), existing, nd, len(nd), "source", "netdisco", 25, LOG, stats=stats) == []
    assert stats["braked"] == 27


def test_non_member_orphan_keeps_brake() -> None:
    existing = _stack([1, 2, 3])
    nd = set(_member(1) + _member(2))                # Vlan10 gone as well
    assert _remove_orphaned_interfaces(_nb(), existing, nd, len(nd), "source", "netdisco", 25, LOG) == []


def test_no_member_left_in_netdisco_keeps_brake() -> None:
    assert _gone_stack_members(_member(3), {"Vlan10"}) is None
    assert _gone_stack_members(_member(3), {"1", "2"}) is None
    assert _gone_stack_members([], set(_member(1))) is None
