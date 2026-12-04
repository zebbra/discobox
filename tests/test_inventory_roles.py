"""Inventory item roles: set on create and on items without a role, hand-set roles stay."""
from __future__ import annotations

import os
import sys
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest  # noqa: E402

from config import Settings  # noqa: E402
from discobox import NetboxClient  # noqa: E402


class _Item:
    def __init__(self, serial="S1", part_id="M1", role=None):
        self.serial = serial
        self.part_id = part_id
        self.role = role
        self.updates: list = []

    def update(self, patch):
        self.updates.append(patch)


def _client(existing: list) -> tuple[NetboxClient, list]:
    created: list = []
    client = NetboxClient.__new__(NetboxClient)
    client.nb = SimpleNamespace(dcim=SimpleNamespace(inventory_items=SimpleNamespace(
        filter=lambda **kw: list(existing),
        create=lambda **kw: created.append(kw),
    )))
    return client, created


DEV = SimpleNamespace(id=1)
IFACE = SimpleNamespace(id=2)
MFR = SimpleNamespace(id=3)


def test_create_sets_role() -> None:
    client, created = _client([])
    assert client.upsert_inventory_item(DEV, "PSU 1", MFR, "M1", "S1", role=7) == "created"
    assert created[0]["role"] == 7


def test_create_without_role_sends_none() -> None:
    client, created = _client([])
    client.upsert_sfp(DEV, IFACE, MFR, "Te1/1", "M1", "S1")
    assert "role" not in created[0]


def test_missing_role_is_filled() -> None:
    item = _Item()
    client, _ = _client([item])
    assert client.upsert_sfp(DEV, IFACE, MFR, "Te1/1", "M1", "S1", role=7) == "updated"
    assert item.updates == [{"role": 7}]


def test_hand_set_role_stays() -> None:
    item = _Item(role=SimpleNamespace(id=9))
    client, _ = _client([item])
    assert client.upsert_inventory_item(DEV, "Fan 1", MFR, "M1", "S1", role=7) == "unchanged"
    assert item.updates == []


def test_config_kinds() -> None:
    s = Settings.model_validate({"inventory_roles": {"transceiver": "transceiver", "power_supply": "power-supply"}})
    assert s.inventory_roles == {"transceiver": "transceiver", "power_supply": "power-supply"}
    with pytest.raises(Exception):
        Settings.model_validate({"inventory_roles": {"sfp": "transceiver"}})
