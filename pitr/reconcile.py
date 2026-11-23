# -*- coding: utf-8 -*-
"""Post-switchover order reconciliation (切主演练订单核对).

After a primary switchover drill the order team must tell two kinds of lost
work apart:

* orders the old primary confirmed *inside* the WAL span the recovery package
  replayed -- if the new library cannot find them the recovery itself is
  suspect (恢复异常);
* orders confirmed outside the replayed span -- the recovery never promised
  them, so they simply have to be re-keyed (待补录).

The module is split in two halves:

* pure domain logic -- journal parsing, registration filtering, replay-span
  classification, inventory validation -- with no Flask and no global state;
* :class:`ReconciliationStore` -- per-package JSON state guarded by
  ``flock`` so two Gunicorn worker processes can accept inventories at the
  same time without losing orders found by either side.

Important monotonicity rule: once an order has been seen in any accepted
inventory it is *confirmed present* forever.  A later, smaller inventory that
no longer lists the order cannot put it back on the missing list.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

from .core import (
    LSN_RE,
    TIMELINE_RE,
    ManifestError,
    Timeline,
    format_lsn,
    parse_lsn,
)

ORDER_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
PACKAGE_ID_RE = re.compile(r"^[0-9a-f]{32}$")
STATE_VERSION = 1
MAX_INVENTORY_ROWS = 10000
MAX_JOURNAL_ROWS = 100000


class InventoryError(ManifestError):
    """An uploaded inventory is malformed or does not match the package."""


# ---------------------------------------------------------------------------
# Domain models
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ReconciliationOrder:
    """One order the old primary confirmed (旧主已确认订单)."""
    order_id: str
    commit_timeline: str
    commit_lsn: int
    deleted: bool = False
    delete_lsn: Optional[int] = None

    @property
    def commit_lsn_text(self) -> str:
        return format_lsn(self.commit_lsn)


@dataclass(frozen=True)
class ReplayInterval:
    """An inclusive LSN span replayed on one timeline inside a package."""
    timeline: str
    start_lsn: int
    end_lsn: int

    def contains(self, timeline: str, lsn: int) -> bool:
        return (self.timeline == timeline
                and self.start_lsn <= lsn <= self.end_lsn)


ANOMALY = "recovery_anomaly"   # 恢复异常
REENTRY = "manual_reentry"     # 待补录

ANOMALY_LABEL = "恢复异常"
REENTRY_LABEL = "待补录"


# ---------------------------------------------------------------------------
# Old-primary order journal
# ---------------------------------------------------------------------------

def _validate_order_id(value, where: str) -> str:
    if not isinstance(value, str) or not ORDER_ID_RE.match(value):
        raise ManifestError(
            f"{where}：订单号必须是 1–64 位字母/数字/._- 字符，实际 {value!r}"
        )
    return value


def parse_order_journal(raw: dict,
                        timelines: Dict[str, Timeline]) -> List[ReconciliationOrder]:
    """Parse ``orders.json`` -- the old primary's confirmed-order journal."""
    if not isinstance(raw, dict):
        raise ManifestError("订单清单必须是 JSON 对象")
    items = raw.get("orders")
    if not isinstance(items, list):
        raise ManifestError("订单清单：orders 必须是列表")
    if len(items) > MAX_JOURNAL_ROWS:
        raise ManifestError(f"订单清单：条目数超过上限 {MAX_JOURNAL_ROWS}")
    out: List[ReconciliationOrder] = []
    seen: Set[str] = set()
    for i, item in enumerate(items):
        where = f"orders[{i}]"
        if not isinstance(item, dict):
            raise ManifestError(f"{where}：必须是对象")
        oid = _validate_order_id(item.get("order_id"), f"{where}.order_id")
        if oid in seen:
            raise ManifestError(f"{where}：订单号 {oid!r} 重复")
        seen.add(oid)
        tli = str(item.get("commit_timeline", "")).upper()
        if not TIMELINE_RE.match(tli) or tli not in timelines:
            raise ManifestError(f"{where}：未知提交时间线 {tli!r}")
        lsn = _parse_lsn_field(item.get("commit_lsn"), f"{where}.commit_lsn")
        if lsn < timelines[tli].start_lsn:
            raise ManifestError(
                f"{where}：提交 LSN {format_lsn(lsn)} 早于时间线 {tli} 起点 "
                f"{format_lsn(timelines[tli].start_lsn)}"
            )
        deleted = item.get("deleted", False)
        if not isinstance(deleted, bool):
            raise ManifestError(f"{where}：deleted 必须是布尔值")
        delete_raw = item.get("delete_lsn")
        delete_lsn: Optional[int] = None
        if delete_raw is not None:
            delete_lsn = _parse_lsn_field(delete_raw, f"{where}.delete_lsn")
        if deleted:
            if delete_lsn is None:
                raise ManifestError(f"{where}：已删除订单必须登记 delete_lsn")
            if delete_lsn < lsn:
                raise ManifestError(
                    f"{where}：删除 LSN {format_lsn(delete_lsn)} 早于提交 LSN"
                )
        elif delete_lsn is not None:
            raise ManifestError(f"{where}：未删除订单不应携带 delete_lsn")
        out.append(ReconciliationOrder(
            order_id=oid, commit_timeline=tli, commit_lsn=lsn,
            deleted=deleted, delete_lsn=delete_lsn,
        ))
    return out


def _parse_lsn_field(value, where: str) -> int:
    if not isinstance(value, str) or not LSN_RE.match(value):
        raise ManifestError(f"{where}：无效 LSN {value!r}")
    return parse_lsn(value)


def register_orders(orders: Iterable[ReconciliationOrder],
                    consistency_lsn: int) -> List[ReconciliationOrder]:
    """Orders to register against a package.

    Scope rule: only orders added *after* the base backup's consistency point
    and never deleted.  An order at or before the consistency point is already
    part of the base backup and is outside the reconciliation scope.
    """
    eligible = [
        o for o in orders
        if not o.deleted and o.commit_lsn > consistency_lsn
    ]
    eligible.sort(key=lambda o: (o.commit_lsn, o.commit_timeline, o.order_id))
    return eligible


# ---------------------------------------------------------------------------
# Replay span classification
# ---------------------------------------------------------------------------

def replay_intervals_from_plan(plan: dict) -> List[ReplayInterval]:
    """Extract inclusive replayed LSN spans from a package's ``pitr_plan``."""
    out: List[ReplayInterval] = []
    for step in plan.get("steps", []):
        if step.get("kind") != "wal":
            continue
        start_text, end_text = step.get("start_lsn"), step.get("end_lsn")
        if not start_text or not end_text:
            continue
        out.append(ReplayInterval(
            timeline=str(step["timeline"]).upper(),
            start_lsn=parse_lsn(start_text),
            end_lsn=parse_lsn(end_text),
        ))
    return out


def classify_order(order: ReconciliationOrder,
                   intervals: Sequence[ReplayInterval]) -> str:
    """Anomaly when the commit sits inside a replayed span, else re-entry.

    The package target LSN itself is *not* replayed (the recovery span is
    ``[start, target)``); the last WAL step's inclusive end is ``target - 1``
    so a commit exactly on the target naturally falls through to re-entry.
    """
    for iv in intervals:
        if iv.contains(order.commit_timeline, order.commit_lsn):
            return ANOMALY
    return REENTRY


# ---------------------------------------------------------------------------
# Inventory validation
# ---------------------------------------------------------------------------

def _endpoint(raw, where: str) -> Tuple[str, int]:
    if not isinstance(raw, dict):
        raise InventoryError(f"{where}：replay_endpoint 必须是对象")
    tli = str(raw.get("timeline", "")).upper()
    if not TIMELINE_RE.match(tli):
        raise InventoryError(f"{where}：终点时间线非法 {tli!r}")
    lsn_text = raw.get("lsn")
    if not isinstance(lsn_text, str) or not LSN_RE.match(lsn_text):
        raise InventoryError(f"{where}：终点 LSN 非法 {lsn_text!r}")
    return tli, parse_lsn(lsn_text)


def parse_inventory(raw: dict, expected_package_id: str,
                    expected_timeline: str,
                    expected_lsn: int) -> List[str]:
    """Validate an uploaded full count against the package it claims.

    Returns the found order ids in upload order.  Every accepted row must
    carry -- directly or inherited from the document header -- the same
    package id and replay endpoint (timeline + LSN); anything else raises
    :class:`InventoryError` and the caller must keep the previous state.
    """
    if not PACKAGE_ID_RE.match(expected_package_id):
        raise InventoryError(f"非法包号 {expected_package_id!r}")
    if not isinstance(raw, dict):
        raise InventoryError("清点文件必须是 JSON 对象")
    package_id = raw.get("package_id")
    if package_id != expected_package_id:
        raise InventoryError(
            f"清点包号 {package_id!r} 与当前包 {expected_package_id} 不一致，拒绝接收"
        )
    header_tli, header_lsn = _endpoint(raw.get("replay_endpoint"),
                                       "replay_endpoint")
    if header_tli != expected_timeline or header_lsn != expected_lsn:
        raise InventoryError(
            f"清点终点 {header_tli} {format_lsn(header_lsn)} 与包实际终点 "
            f"{expected_timeline} {format_lsn(expected_lsn)} 不一致，拒绝接收"
        )
    rows = raw.get("found_orders")
    if not isinstance(rows, list):
        raise InventoryError("found_orders 必须是列表")
    if len(rows) > MAX_INVENTORY_ROWS:
        raise InventoryError(f"清点条目数超过上限 {MAX_INVENTORY_ROWS}")
    found: List[str] = []
    seen: Set[str] = set()
    for i, row in enumerate(rows):
        where = f"found_orders[{i}]"
        # Two row shapes are accepted: a bare order id inheriting the header
        # package id / endpoint, or a full object overriding them.
        if isinstance(row, str):
            oid = _validate_order_id(row, f"{where}.order_id")
        elif isinstance(row, dict):
            oid = _validate_order_id(row.get("order_id"), f"{where}.order_id")
            row_pkg = row.get("package_id", package_id)
            if row_pkg != expected_package_id:
                raise InventoryError(
                    f"{where}：所用包号 {row_pkg!r} 与包头包号不一致，拒绝接收"
                )
            if "replay_endpoint" in row and row["replay_endpoint"] is not None:
                row_tli, row_lsn = _endpoint(row["replay_endpoint"],
                                             f"{where}.replay_endpoint")
                if row_tli != header_tli or row_lsn != header_lsn:
                    raise InventoryError(
                        f"{where}：重放终点 {row_tli} {format_lsn(row_lsn)} "
                        f"与包头终点不一致，拒绝接收"
                    )
        else:
            raise InventoryError(f"{where}：每条清点必须是订单号字符串或对象")
        if oid in seen:
            raise InventoryError(f"{where}：订单号 {oid!r} 在清点中重复")
        seen.add(oid)
        found.append(oid)
    return found


def inventory_template(package_id: str, timeline: str, lsn: int) -> dict:
    """Pre-filled skeleton offered from the package detail page."""
    return {
        "package_id": package_id,
        "replay_endpoint": {
            "timeline": timeline,
            "lsn": format_lsn(lsn),
        },
        "found_orders": [],
    }


# ---------------------------------------------------------------------------
# Per-package persistent state (multi-process safe)
# ---------------------------------------------------------------------------

class ReconciliationStore:
    """JSON state per package under ``packages_dir``, guarded by flock.

    State lives next to the package tarball so both Gunicorn workers share
    it.  All reads/writes take a per-package lock (shared for reads,
    exclusive for writes); writes go through a temp file + ``os.replace``.
    """

    def __init__(self, packages_dir: Path):
        self.dir = Path(packages_dir)
        self.dir.mkdir(parents=True, exist_ok=True)

    # -- paths / locking --------------------------------------------------

    def _state_path(self, package_id: str) -> Path:
        self._check_id(package_id)
        return self.dir / f"reconcile-{package_id}.json"

    def _lock_path(self, package_id: str) -> Path:
        self._check_id(package_id)
        return self.dir / f".reconcile-{package_id}.lock"

    @staticmethod
    def _check_id(package_id: str) -> None:
        if not PACKAGE_ID_RE.match(package_id or ""):
            raise InventoryError("非法包号")

    @contextlib.contextmanager
    def _locked(self, package_id: str, exclusive: bool):
        lock_fh = open(self._lock_path(package_id), "a+")
        try:
            fcntl.flock(lock_fh, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
            yield
        finally:
            fcntl.flock(lock_fh, fcntl.LOCK_UN)
            lock_fh.close()

    def _read(self, package_id: str) -> Optional[dict]:
        path = self._state_path(package_id)
        if not path.is_file():
            return None
        try:
            state = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ManifestError(f"核对状态文件损坏：{exc}") from exc
        if not isinstance(state, dict) or state.get("package_id") != package_id:
            raise ManifestError("核对状态文件内容不匹配")
        return state

    def _write(self, state: dict) -> None:
        path = self._state_path(state["package_id"])
        tmp = path.with_name(f".{path.name}.part")
        tmp.write_text(
            json.dumps(state, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        os.replace(tmp, path)

    # -- registration -----------------------------------------------------

    def ensure_registered(self, package_id: str, target_timeline: str,
                          target_lsn: int, backup_id: str,
                          consistency_lsn: int,
                          orders: Sequence[ReconciliationOrder],
                          now: Optional[float] = None) -> dict:
        """Create the per-package registration snapshot once; never overwrite.

        The first detail-page visit fixes which orders belong to this
        package; later journal reloads cannot silently rewrite history.
        """
        with self._locked(package_id, exclusive=True):
            state = self._read(package_id)
            if state is not None:
                return state
            registered = register_orders(orders, consistency_lsn)
            state = {
                "version": STATE_VERSION,
                "package_id": package_id,
                "target_timeline": target_timeline,
                "target_lsn": format_lsn(target_lsn),
                "backup_id": backup_id,
                "consistency_lsn": format_lsn(consistency_lsn),
                "registered_at": time.time() if now is None else now,
                "registered_orders": [
                    {
                        "order_id": o.order_id,
                        "commit_timeline": o.commit_timeline,
                        "commit_lsn": format_lsn(o.commit_lsn),
                    }
                    for o in registered
                ],
                "confirmed_orders": [],
                "inventories": [],
            }
            self._write(state)
            return state

    def load(self, package_id: str) -> Optional[dict]:
        path = self._state_path(package_id)
        if not path.is_file():
            return None
        with self._locked(package_id, exclusive=False):
            return self._read(package_id)

    # -- inventory ingestion ----------------------------------------------

    def accept_inventory(self, package_id: str, raw: dict,
                         now: Optional[float] = None) -> dict:
        """Validate then merge one inventory; returns a summary.

        Merging is a pure union over *confirmed* order ids, so concurrent
        workers each keep the orders they found, and a late, smaller
        inventory can never un-confirm an order an earlier one proved.
        Unknown order ids (not registered against this package) are ignored
        but recorded for audit.
        """
        with self._locked(package_id, exclusive=True):
            state = self._read(package_id)
            if state is None:
                raise InventoryError("该包尚未登记订单清单，无法接收清点")
            expected_lsn = parse_lsn(state["target_lsn"])
            found = parse_inventory(
                raw, package_id, state["target_timeline"], expected_lsn,
            )
            registered_ids = {o["order_id"] for o in state["registered_orders"]}
            known = [oid for oid in found if oid in registered_ids]
            ignored = [oid for oid in found if oid not in registered_ids]
            before = set(state["confirmed_orders"])
            merged = sorted(before | set(known))
            state["confirmed_orders"] = merged
            state["inventories"].append({
                "received_at": time.time() if now is None else now,
                "endpoint_timeline": state["target_timeline"],
                "endpoint_lsn": state["target_lsn"],
                "found_order_ids": found,
                "accepted_known": known,
                "ignored_unknown": ignored,
            })
            self._write(state)
            return {
                "state": state,
                "found_total": len(found),
                "newly_confirmed": len(set(known) - before),
                "already_confirmed": len(set(known) & before),
                "ignored_unknown": ignored,
            }

    # -- view model --------------------------------------------------------

    @staticmethod
    def build_view(state: dict, intervals: Sequence[ReplayInterval]) -> dict:
        """Derive everything the detail page renders from state + plan."""
        confirmed = set(state["confirmed_orders"])
        has_inventory = bool(state["inventories"])
        registered: List[dict] = []
        missing: List[dict] = []
        anomaly_count = 0
        reentry_count = 0
        for row in state["registered_orders"]:
            order = ReconciliationOrder(
                order_id=row["order_id"],
                commit_timeline=row["commit_timeline"],
                commit_lsn=parse_lsn(row["commit_lsn"]),
            )
            is_confirmed = order.order_id in confirmed
            registered.append({**row, "confirmed": is_confirmed})
            # Missing orders are only reported once a valid inventory has
            # been received; before that the list simply does not exist yet.
            if is_confirmed or not has_inventory:
                continue
            kind = classify_order(order, intervals)
            if kind == ANOMALY:
                anomaly_count += 1
            else:
                reentry_count += 1
            missing.append({
                **row,
                "classification": kind,
                "classification_label": (
                    ANOMALY_LABEL if kind == ANOMALY else REENTRY_LABEL
                ),
            })
        return {
            "state": state,
            "registered": registered,
            "confirmed": sorted(confirmed),
            "missing": missing,
            "has_inventory": has_inventory,
            "anomaly_count": anomaly_count,
            "reentry_count": reentry_count,
            "inventory_count": len(state["inventories"]),
        }

    # -- housekeeping ------------------------------------------------------

    def remove_for(self, package_id: str) -> None:
        """Delete state + lock when a package is pruned."""
        for p in (self._state_path(package_id), self._lock_path(package_id)):
            with contextlib.suppress(OSError):
                p.unlink()
