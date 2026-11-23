# -*- coding: utf-8 -*-
"""Tests for the post-switchover order reconciliation logic and state store."""

from __future__ import annotations

import shutil
from multiprocessing import Pool
from pathlib import Path

import pytest

from pitr.core import ManifestError, parse_lsn
from pitr.reconcile import (
    ANOMALY,
    REENTRY,
    InventoryError,
    ReconciliationOrder,
    ReconciliationStore,
    classify_order,
    parse_inventory,
    parse_order_journal,
    register_orders,
    replay_intervals_from_plan,
)

TLI2 = "00000002"
TLI3 = "00000003"
TARGET = parse_lsn("0/600000")


def order(oid, tli, lsn_text, deleted=False, delete_lsn=None):
    return ReconciliationOrder(
        order_id=oid, commit_timeline=tli, commit_lsn=parse_lsn(lsn_text),
        deleted=deleted,
        delete_lsn=parse_lsn(delete_lsn) if delete_lsn else None,
    )


# ---------------------------------------------------------------------------
# Journal parsing
# ---------------------------------------------------------------------------

def test_journal_loads_sample_orders(catalog):
    ids = [o.order_id for o in catalog.orders]
    assert "ORD-2001" in ids and "ORD-4001" in ids
    deleted = next(o for o in catalog.orders if o.order_id == "ORD-4001")
    assert deleted.deleted and deleted.delete_lsn == parse_lsn("0/470000")


def test_journal_rejects_duplicate_and_unknown_timeline(catalog):
    base = {"orders": [
        {"order_id": "A1", "commit_timeline": TLI3, "commit_lsn": "0/5A0000"},
    ]}
    dup = {"orders": base["orders"] * 2}
    with pytest.raises(ManifestError, match="重复"):
        parse_order_journal(dup, catalog.timelines)
    bad = {"orders": [
        {"order_id": "A1", "commit_timeline": "00000009", "commit_lsn": "0/5A0000"},
    ]}
    with pytest.raises(ManifestError, match="未知提交时间线"):
        parse_order_journal(bad, catalog.timelines)


def test_journal_deleted_requires_delete_lsn(catalog):
    bad = {"orders": [
        {"order_id": "A1", "commit_timeline": TLI2, "commit_lsn": "0/400000",
         "deleted": True},
    ]}
    with pytest.raises(ManifestError, match="delete_lsn"):
        parse_order_journal(bad, catalog.timelines)


def test_journal_rejects_lsn_before_timeline_start(catalog):
    bad = {"orders": [
        # timeline 3 starts at 0/580000
        {"order_id": "A1", "commit_timeline": TLI3, "commit_lsn": "0/500000"},
    ]}
    with pytest.raises(ManifestError, match="早于时间线"):
        parse_order_journal(bad, catalog.timelines)


# ---------------------------------------------------------------------------
# Registration scope
# ---------------------------------------------------------------------------

def test_register_only_post_consistency_undeleted(catalog):
    consistency = parse_lsn("0/3C0000")
    registered = register_orders(catalog.orders, consistency)
    ids = {o.order_id for o in registered}
    # pre-consistency orders (incl. exactly on the point) and deleted excluded
    assert ids == {
        "ORD-2001", "ORD-2002", "ORD-2003",
        "ORD-3001", "ORD-3002", "ORD-3003", "ORD-3004",
    }
    assert all(not o.deleted for o in registered)


def test_register_sorted_by_commit_lsn(catalog):
    registered = register_orders(catalog.orders, parse_lsn("0/3C0000"))
    lsns = [o.commit_lsn for o in registered]
    assert lsns == sorted(lsns)


# ---------------------------------------------------------------------------
# Replay span classification
# ---------------------------------------------------------------------------

@pytest.fixture()
def intervals(catalog):
    plan = catalog.plan(TLI3, TARGET)
    return replay_intervals_from_plan(
        # emulate the serialised package plan (text LSNs)
        {"steps": [
            {"kind": "wal", "timeline": s.timeline,
             "start_lsn": _fmt(s.start_lsn), "end_lsn": _fmt(s.end_lsn)}
            for s in plan.wal_steps
        ]}
    )


def _fmt(value):
    from pitr.core import format_lsn
    return format_lsn(value)


def test_intervals_span_fork_timelines(intervals):
    tlis = {iv.timeline for iv in intervals}
    assert tlis == {TLI2, TLI3}


@pytest.mark.parametrize("oid,tli,lsn_text,expected", [
    ("A", TLI2, "0/400000", ANOMALY),     # inside a replayed parent segment
    ("A", TLI2, "0/57FFFF", ANOMALY),     # last byte before intra-segment fork
    ("A", TLI3, "0/580000", ANOMALY),     # first byte after fork, replayed
    ("A", TLI3, "0/5FFFFF", ANOMALY),     # last replayed byte (target - 1)
    ("A", TLI3, "0/600000", REENTRY),     # target LSN itself is not replayed
    ("A", TLI3, "0/680000", REENTRY),     # beyond target
    ("A", TLI2, "0/590000", REENTRY),     # abandoned branch past the fork
])
def test_classification(intervals, oid, tli, lsn_text, expected):
    assert classify_order(order(oid, tli, lsn_text), intervals) == expected


# ---------------------------------------------------------------------------
# Inventory validation
# ---------------------------------------------------------------------------

def endpoint(tli=TLI3, lsn_text="0/600000"):
    return {"timeline": tli, "lsn": lsn_text}


def test_inventory_accepts_string_and_object_rows():
    pid = "a" * 32
    raw = {
        "package_id": pid,
        "replay_endpoint": endpoint(),
        "found_orders": [
            "ORD-1",
            {"order_id": "ORD-2", "package_id": pid,
             "replay_endpoint": endpoint()},
        ],
    }
    assert parse_inventory(raw, pid, TLI3, TARGET) == ["ORD-1", "ORD-2"]


def test_inventory_rejects_wrong_package_id():
    pid = "a" * 32
    raw = {"package_id": "b" * 32, "replay_endpoint": endpoint(),
           "found_orders": []}
    with pytest.raises(InventoryError, match="包号"):
        parse_inventory(raw, pid, TLI3, TARGET)


@pytest.mark.parametrize("bad_endpoint", [
    {"timeline": TLI2, "lsn": "0/600000"},
    {"timeline": TLI3, "lsn": "0/610000"},
])
def test_inventory_rejects_endpoint_mismatch(bad_endpoint):
    pid = "a" * 32
    raw = {"package_id": pid, "replay_endpoint": bad_endpoint,
           "found_orders": []}
    with pytest.raises(InventoryError, match="终点"):
        parse_inventory(raw, pid, TLI3, TARGET)


def test_inventory_rejects_row_level_mismatch_and_duplicates():
    pid = "a" * 32
    raw = {"package_id": pid, "replay_endpoint": endpoint(),
           "found_orders": [
               {"order_id": "ORD-1", "package_id": "b" * 32}]}
    with pytest.raises(InventoryError, match="包号"):
        parse_inventory(raw, pid, TLI3, TARGET)
    raw = {"package_id": pid, "replay_endpoint": endpoint(),
           "found_orders": ["ORD-1", "ORD-1"]}
    with pytest.raises(InventoryError, match="重复"):
        parse_inventory(raw, pid, TLI3, TARGET)


# ---------------------------------------------------------------------------
# Persistent per-package store
# ---------------------------------------------------------------------------

@pytest.fixture()
def reconciliation(packages_dir):
    return ReconciliationStore(packages_dir)


@pytest.fixture()
def registered_state(reconciliation, catalog):
    consistency = parse_lsn("0/3C0000")
    return reconciliation.ensure_registered(
        package_id="c" * 32, target_timeline=TLI3, target_lsn=TARGET,
        backup_id="base_20251122_0100", consistency_lsn=consistency,
        orders=catalog.orders,
    )


def test_registration_is_a_one_shot_snapshot(reconciliation, catalog,
                                             registered_state):
    first = registered_state["registered_orders"]
    # A second call must never rewrite the snapshot even if inputs change.
    again = reconciliation.ensure_registered(
        package_id="c" * 32, target_timeline=TLI3, target_lsn=TARGET,
        backup_id="other", consistency_lsn=0, orders=[],
    )
    assert again["registered_orders"] == first
    assert again["backup_id"] == "base_20251122_0100"


def test_accept_inventory_merges_union_and_ignores_unknown(
        reconciliation, registered_state):
    pid = "c" * 32
    summary = reconciliation.accept_inventory(pid, {
        "package_id": pid, "replay_endpoint": endpoint(),
        "found_orders": ["ORD-2001", "ORD-9999"],
    })
    assert summary["newly_confirmed"] == 1
    assert summary["ignored_unknown"] == ["ORD-9999"]
    state = reconciliation.load(pid)
    assert state["confirmed_orders"] == ["ORD-2001"]


def test_late_smaller_inventory_cannot_unconfirm(reconciliation,
                                                 registered_state):
    pid = "c" * 32
    reconciliation.accept_inventory(pid, {
        "package_id": pid, "replay_endpoint": endpoint(),
        "found_orders": ["ORD-2001", "ORD-3001"],
    })
    # Late, smaller count that no longer mentions either order.
    reconciliation.accept_inventory(pid, {
        "package_id": pid, "replay_endpoint": endpoint(),
        "found_orders": [],
    })
    state = reconciliation.load(pid)
    assert set(state["confirmed_orders"]) == {"ORD-2001", "ORD-3001"}
    assert len(state["inventories"]) == 2


def test_invalid_inventory_keeps_previous_result(reconciliation,
                                                 registered_state):
    pid = "c" * 32
    reconciliation.accept_inventory(pid, {
        "package_id": pid, "replay_endpoint": endpoint(),
        "found_orders": ["ORD-2001"],
    })
    with pytest.raises(InventoryError):
        reconciliation.accept_inventory(pid, {
            "package_id": "b" * 32, "replay_endpoint": endpoint(),
            "found_orders": ["ORD-3001"],
        })
    state = reconciliation.load(pid)
    assert state["confirmed_orders"] == ["ORD-2001"]
    assert len(state["inventories"]) == 1


def test_build_view_counts_and_missing_classification(
        reconciliation, catalog, registered_state, intervals):
    pid = "c" * 32
    reconciliation.accept_inventory(pid, {
        "package_id": pid, "replay_endpoint": endpoint(),
        "found_orders": ["ORD-2001"],
    })
    state = reconciliation.load(pid)
    view = ReconciliationStore.build_view(state, intervals)
    assert view["has_inventory"]
    assert view["anomaly_count"] == 3
    assert view["reentry_count"] == 3
    missing = {m["order_id"]: m["classification"] for m in view["missing"]}
    assert missing == {
        "ORD-2002": ANOMALY,
        "ORD-3001": ANOMALY,
        "ORD-3002": ANOMALY,
        "ORD-2003": REENTRY,
        "ORD-3003": REENTRY,
        "ORD-3004": REENTRY,
    }
    assert "ORD-2001" not in missing
    assert view["confirmed"] == ["ORD-2001"]


def test_view_before_any_inventory_lists_no_missing(reconciliation,
                                                    registered_state,
                                                    intervals):
    view = ReconciliationStore.build_view(registered_state, intervals)
    assert view["has_inventory"] is False
    assert view["missing"] == []
    assert len(view["registered"]) == 7


def test_store_rejects_bad_package_id(reconciliation):
    with pytest.raises(InventoryError):
        reconciliation.load("../escape")


def test_remove_for_deletes_state_and_lock(reconciliation, registered_state,
                                           packages_dir):
    pid = "c" * 32
    reconciliation.remove_for(pid)
    assert reconciliation.load(pid) is None
    assert not (packages_dir / f"reconcile-{pid}.json").exists()
    # The lock file is only held during an operation; removal with no lock
    # held deletes it too.
    assert not (packages_dir / f".reconcile-{pid}.lock").exists()


# ---------------------------------------------------------------------------
# Multi-process ingestion (two Gunicorn workers)
# ---------------------------------------------------------------------------

def _mp_accept(payload):
    packages_dir, package_id, found = payload
    store = ReconciliationStore(Path(packages_dir))
    raw = {
        "package_id": package_id,
        "replay_endpoint": {"timeline": TLI3, "lsn": "0/600000"},
        "found_orders": found,
    }
    store.accept_inventory(package_id, raw)


def test_two_processes_retain_orders_from_both_sides(reconciliation, catalog,
                                                     packages_dir):
    pid = "d" * 32
    reconciliation.ensure_registered(
        package_id=pid, target_timeline=TLI3, target_lsn=TARGET,
        backup_id="base_20251122_0100",
        consistency_lsn=parse_lsn("0/3C0000"), orders=catalog.orders,
    )
    rounds = 20
    payloads = [(str(packages_dir), pid, ["ORD-2001", "ORD-2002"])] * rounds
    payloads += [(str(packages_dir), pid,
                  ["ORD-3001", "ORD-3002", "ORD-3003"])] * rounds
    with Pool(processes=2) as pool:
        pool.map(_mp_accept, payloads)
    state = reconciliation.load(pid)
    assert set(state["confirmed_orders"]) == {
        "ORD-2001", "ORD-2002", "ORD-3001", "ORD-3002", "ORD-3003",
    }
    assert len(state["inventories"]) == 2 * rounds


# ---------------------------------------------------------------------------
# Archive without an order journal
# ---------------------------------------------------------------------------

def test_catalog_without_orders_journal(sample_dir, tmp_path):
    stripped = tmp_path / "no-orders"
    shutil.copytree(sample_dir, stripped)
    (stripped / "orders.json").unlink()
    from pitr.store import Catalog
    cat = Catalog.load(stripped)
    assert cat.orders_available is False
    assert cat.orders == []
