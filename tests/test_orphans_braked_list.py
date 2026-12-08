"""/orphans-braked state: a braked sync records the device, a clean sync or a rebuild drops it."""
from __future__ import annotations

import os
import sys
import tempfile

os.environ.setdefault("DISCOBOX_STATE_DIR", tempfile.mkdtemp(prefix="discobox-test-"))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import server  # noqa: E402


def test_record_and_drop(tmp_path) -> None:
    server._ORPHANS_BRAKED_FILE = str(tmp_path / "braked.json")
    server._record_orphans_braked("sw-1", "192.0.2.1", ["Gi3/0/1", "Gi3/0/2"])
    first = server._load_orphans_braked()["sw-1"]
    assert first["braked"] == 2 and first["ip"] == "192.0.2.1" and first["interfaces"] == ["Gi3/0/1", "Gi3/0/2"]
    server._record_orphans_braked("sw-1", "192.0.2.1", ["Gi3/0/1"])
    again = server._load_orphans_braked()["sw-1"]
    assert again["since"] == first["since"] and again["braked"] == 1
    server._record_orphans_braked("sw-1", "192.0.2.1", [])
    assert server._load_orphans_braked() == {}
    server._record_orphans_braked("sw-2", "192.0.2.2", None)    # nothing recorded: no file write needed
    assert server._load_orphans_braked() == {}
