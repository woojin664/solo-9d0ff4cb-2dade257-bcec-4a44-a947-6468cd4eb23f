# -*- coding: utf-8 -*-
"""HTTP-level tests through Flask's test client."""

from __future__ import annotations

import hashlib
import json
import re
from io import BytesIO



def post_plan(client, tli, lsn, endpoint="/plan"):
    return client.post(endpoint, data={"target_timeline": tli, "target_lsn": lsn})


def build_package_id(client, tli="00000003", lsn="0/600000"):
    resp = client.post("/build", data={"target_timeline": tli, "target_lsn": lsn})
    assert resp.status_code == 302
    return resp.headers["Location"].rstrip("/").split("/")[-1]


def upload_inventory(client, package_id, payload):
    data = {"inventory": (BytesIO(json.dumps(payload).encode()), "inv.json")}
    resp = client.post(
        f"/packages/{package_id}/reconcile/inventories",
        data=data, content_type="multipart/form-data",
    )
    assert resp.status_code == 302
    return client.get(resp.headers["Location"]).get_data(as_text=True)


def test_dashboard_lists_catalogue(client):
    resp = client.get("/")
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "时间线历史" in body
    assert "全备清单" in body
    assert "WAL 归档清单" in body
    for name in ("000000010000000000000003", "000000030000000000000006"):
        assert name in body


def test_healthz(client):
    resp = client.get("/healthz")
    assert resp.status_code == 200
    data = resp.get_json()
    assert data["status"] == "ok"
    assert data["timelines"] == 3
    assert data["backups"] == 5


def test_plan_shows_replay_order_with_fork(client):
    resp = post_plan(client, "00000003", "0/600000")
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "重放顺序" in body
    assert "000000020000000000000005" in body
    assert "000000030000000000000005" in body
    assert "分叉前" in body and "分叉后" in body
    assert "全部校验通过" in body
    # Fork detail section lists both sides.
    assert "段内分叉" in body


def test_plan_reports_copy_substitution(client):
    resp = post_plan(client, "00000003", "0/600000")
    body = resp.get_data(as_text=True)
    assert "copies/000000030000000000000005" in body
    assert "副本" in body


def test_gap_target_returns_breakpoint_page(client):
    resp = post_plan(client, "00000003", "0/800000")
    assert resp.status_code == 422
    body = resp.get_data(as_text=True)
    assert "断点" in body
    assert "000000030000000000000007" in body
    assert "0/700000" in body


def test_invalid_lsn_is_rejected(client):
    resp = post_plan(client, "00000003", "not-an-lsn", endpoint="/plan_format")
    # Unknown endpoint; use the real one below.
    assert resp.status_code == 404
    resp = post_plan(client, "00000003", "zz/1")
    assert resp.status_code == 302  # flash + redirect back to the form
    follow = client.get(resp.headers["Location"])
    assert "无效的 LSN" in follow.get_data(as_text=True)


def test_target_on_wrong_timeline_is_explained(client):
    resp = post_plan(client, "00000001", "0/400000")
    assert resp.status_code == 400
    body = resp.get_data(as_text=True)
    assert "分叉点" in body or "时间线" in body


def test_build_then_download(client, packages_dir):
    resp = client.post("/build", data={"target_timeline": "00000003",
                                       "target_lsn": "0/600000"})
    assert resp.status_code == 302
    listing = client.get("/packages")
    body = listing.get_data(as_text=True)
    match = re.search(r"/packages/([0-9a-f]{32})", body)
    assert match, body[:2000]
    package_id = match.group(1)

    detail = client.get(f"/packages/{package_id}")
    assert detail.status_code == 200
    assert "已通过校验" in detail.get_data(as_text=True)

    dl = client.get(f"/packages/{package_id}/download")
    assert dl.status_code == 200
    assert dl.headers["Content-Disposition"].startswith("attachment")
    assert dl.data[:2] == b"\x1f\x8b"
    meta = json.loads(
        (packages_dir / (re.search(r"pitr-[^\s<\"]+\.tar\.gz", body)
                         .group(0) + ".json")).read_text())
    assert hashlib.sha256(dl.data).hexdigest() == meta["sha256"]


def test_download_detects_tampered_package(client, packages_dir):
    client.post("/build", data={"target_timeline": "00000003",
                                "target_lsn": "0/600000"})
    listing = client.get("/packages").get_data(as_text=True)
    package_id = re.search(r"/packages/([0-9a-f]{32})", listing).group(1)
    archive = next(packages_dir.glob("*.tar.gz"))
    archive.write_bytes(b"tampered")
    resp = client.get(f"/packages/{package_id}/download")
    assert resp.status_code == 409


def test_build_refused_when_chain_has_gap(client):
    resp = client.post("/build", data={"target_timeline": "00000003",
                                       "target_lsn": "0/800000"})
    assert resp.status_code == 422
    assert "断点" in resp.get_data(as_text=True)
    assert "暂无交付包" not in resp.get_data(as_text=True)


def test_unknown_package_404(client):
    assert client.get("/packages/deadbeef").status_code == 404


# ---------------------------------------------------------------------------
# Reconciliation entry on the package detail page
# ---------------------------------------------------------------------------

def test_detail_page_registers_scoped_orders(client):
    pid = build_package_id(client)
    body = client.get(f"/packages/{pid}").get_data(as_text=True)
    assert "切主订单核对" in body
    # Scope: post-consistency, never deleted (7 of the 10 sample orders).
    for oid in ("ORD-2001", "ORD-3003", "ORD-3004"):
        assert oid in body
    for oid in ("ORD-1001", "ORD-1002", "ORD-4001"):
        assert oid not in body
    assert "尚未收到有效清点" in body


def test_inventory_template_download(client):
    pid = build_package_id(client)
    resp = client.get(f"/packages/{pid}/reconcile/template")
    assert resp.status_code == 200
    payload = resp.get_json()
    assert payload["package_id"] == pid
    assert payload["replay_endpoint"] == {"timeline": "00000003",
                                          "lsn": "0/600000"}
    assert "attachment" in resp.headers["Content-Disposition"]


def test_rejected_inventory_keeps_previous_result(client):
    pid = build_package_id(client)
    # wrong package id
    body = upload_inventory(client, pid, {
        "package_id": "0" * 32,
        "replay_endpoint": {"timeline": "00000003", "lsn": "0/600000"},
        "found_orders": ["ORD-2001"]})
    assert "清点被拒绝" in body and "尚未收到有效清点" in body
    # wrong endpoint timeline and lsn
    for ep in ({"timeline": "00000002", "lsn": "0/600000"},
               {"timeline": "00000003", "lsn": "0/610000"}):
        body = upload_inventory(client, pid, {
            "package_id": pid, "replay_endpoint": ep, "found_orders": []})
        assert "清点被拒绝" in body and "尚未收到有效清点" in body


def test_first_valid_inventory_lists_missing_with_classification(client):
    pid = build_package_id(client)
    body = upload_inventory(client, pid, {
        "package_id": pid,
        "replay_endpoint": {"timeline": "00000003", "lsn": "0/600000"},
        "found_orders": ["ORD-2001", "ORD-9999"]})
    assert "清点已接收" in body
    assert "恢复异常 3 笔" in body and "待补录 3 笔" in body
    section = body.split("缺单清单（")[1].split("本包登记订单")[0]
    assert "ORD-2001" not in section          # confirmed -> removed
    for oid in ("ORD-2002", "ORD-3001", "ORD-3002"):
        assert oid in section and "恢复异常" in section
    for oid in ("ORD-2003", "ORD-3003", "ORD-3004"):
        assert oid in section and "待补录" in section
    # unknown orders are ignored but audited
    assert "ORD-9999" in body and "范围外忽略" in body


def test_late_smaller_inventory_never_relists_confirmed(client):
    pid = build_package_id(client)
    endpoint = {"timeline": "00000003", "lsn": "0/600000"}
    upload_inventory(client, pid, {"package_id": pid,
                                   "replay_endpoint": endpoint,
                                   "found_orders": ["ORD-2001", "ORD-3001"]})
    body = upload_inventory(client, pid, {"package_id": pid,
                                          "replay_endpoint": endpoint,
                                          "found_orders": []})
    section = body.split("缺单清单（")[1].split("本包登记订单")[0]
    assert "ORD-2001" not in section
    assert "ORD-3001" not in section
    assert "已确认存在 2 笔" in body


def test_malformed_json_is_rejected_without_state_change(client):
    pid = build_package_id(client)
    data = {"inventory": (BytesIO(b"{not json"), "bad.json")}
    resp = client.post(f"/packages/{pid}/reconcile/inventories",
                       data=data, content_type="multipart/form-data")
    body = client.get(resp.headers["Location"]).get_data(as_text=True)
    assert "不是合法 JSON" in body and "原结果" in body
    assert "尚未收到有效清点" in body


def test_missing_file_field_is_rejected(client):
    pid = build_package_id(client)
    resp = client.post(f"/packages/{pid}/reconcile/inventories", data={})
    assert resp.status_code == 302
    body = client.get(resp.headers["Location"]).get_data(as_text=True)
    assert "请选择新库清点" in body


def test_reconcile_routes_404_for_unknown_package(client):
    assert client.get("/packages/deadbeef/reconcile/template").status_code == 404
    resp = client.post("/packages/deadbeef/reconcile/inventories", data={})
    assert resp.status_code == 404


def test_detail_page_without_order_journal(sample_dir, tmp_path, monkeypatch):
    import shutil
    stripped = tmp_path / "no-orders"
    shutil.copytree(sample_dir, stripped)
    (stripped / "orders.json").unlink()
    monkeypatch.setenv("PITR_DATA_DIR", str(stripped))
    monkeypatch.setenv("PITR_PACKAGES_DIR", str(tmp_path / "pkgs"))
    monkeypatch.setenv("PITR_ALLOW_DEV_SECRET", "1")
    from pitr.webapp import create_app
    app = create_app()
    app.config.update(TESTING=True)
    client = app.test_client()
    pid = build_package_id(client)
    body = client.get(f"/packages/{pid}").get_data(as_text=True)
    assert "orders.json" in body and "核对功能不可用" in body
    # An upload must not create state behind the user's back.
    payload = {
        "package_id": pid,
        "replay_endpoint": {"timeline": "00000003", "lsn": "0/600000"},
        "found_orders": [],
    }
    resp = client.post(
        f"/packages/{pid}/reconcile/inventories",
        data={"inventory": (BytesIO(json.dumps(payload).encode()), "i.json")},
        content_type="multipart/form-data")
    page = client.get(resp.headers["Location"]).get_data(as_text=True)
    assert "无法接收清点" in page
    assert not (app.config["PACKAGES_DIR"] /
                f"reconcile-{pid}.json").exists()
