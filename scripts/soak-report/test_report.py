"""Synthetic archives only. No driver, credentials, Docker or hosts required."""
import hashlib
import io
import json
import tarfile
from datetime import datetime, timezone

import pytest
from pypdf import PdfReader

import evidence as ev
from report import main


def campaign(smoke=False):
    profile = ev.SMOKE if smoke else ev.FULL
    duration = profile["seconds"]
    run = "b" * 20 if smoke else "a" * 20
    common = dict(version="1.18.1", revision=ev.REVISION, profile=profile)
    ids = dict(id=run, mode="cluster")
    hosts = {str(n): dict(host=str(n)*64, engine=str(n+3)*64) for n in (1, 2, 3)}
    config = dict(brokers=["10.1.1.1", "10.1.1.2", "10.1.1.3"], ssh_user="privateuser",
                  broker_memory_gib=8, data_budget_gib=96, free_reserve_gib=15, cycle_ms=15000)
    image = dict(image_index=ev.INDEX, runtime_manifest=ev.MANIFEST)
    events = []

    def emit(t, name, data):
        events.append(dict(time=datetime.fromtimestamp(1800000000+t, timezone.utc).isoformat(),
                           event=name, data=data))

    emit(0, "hosts", hosts)
    epochs = [0, 0, 0]
    controller = 1

    def metrics(t, skip=0):
        emit(t, "metrics", {str(n): dict(started=str(epochs[n-1]), jvm_heap_used_bytes=ev.GIB,
             jvm_heap_max_bytes=4*ev.GIB, disk_usable_bytes=20*ev.GIB, data_bytes=5000+t,
             broker_up=1, broker_fenced=0, broker_clustered=1, broker_controller_id=controller,
             peer_authentication_rejections_total=0, sasl_authentication_failures_total=0,
             distributed_quota_rejected_total=0, storage_rejected_appends_total=0,
             tls_material_reload_failures_total=0) for n in (1, 2, 3) if n != skip})

    metrics(0)
    for nodes, file in [([1, 2, 3], "client.p12"), ([1], "new-1.p12"), ([2], "new-2.p12"),
                        ([3], "new-3.p12"), ([1, 2, 3], "new.p12")]:
        emit(10, "reload", dict(nodes=nodes, file=file))
    for t in range(60, duration, 60):
        if t == 240:
            controller = 2
            metrics(t, 1)
            epochs[0] += 1
            metrics(t+10)
            emit(t+11, "election", dict(previous=1, replacement=2))
        else:
            metrics(t)
    metrics(duration)
    epochs = [2, 2, 2]
    metrics(duration+5)
    emit(duration+6, "full_restart", dict(nodes=[1, 2, 3]))
    metrics(duration+9)
    emit(duration+10, "audit", {"1": [f"tenant-{n}" for n in range(8)], "2": [], "3": []})

    result = dict(status="passed", failure=None, profile="authenticated-cluster", revision=ev.REVISION,
                  tenants=8, authenticated_tenants=8, cycles=14, records=11200, verified_records=11200,
                  recovered_records=11200, aborted_records=16, mismatches=0, authentication_failures=0,
                  quota_rejected=0, controller_failovers=1, broker_restarts=1, rebalances=2, tls_rotations=1,
                  quota_reservations=10, authentication_successes=8, peer_tls=9, restart_verified=True,
                  configured_duration_seconds=duration, elapsed_seconds=duration+0.01,
                  peak_heap_bytes=ev.GIB, peak_data_bytes=5000+duration+9,
                  minimum_observed_free_bytes=20*ev.GIB, **image,
                  ledgers=[dict(tenant=i, verified=1400, recovered=1400, aborted=2,
                                last_offset=1430, offsets_crc32c=i) for i in range(8)])
    return {"run.json": dict(**common, **ids, kit=ev.KIT, config=config, smoke=None if smoke else "b"*20),
            "environment.json": dict(**common, **image, topology="cluster", hosts=hosts),
            "state.json": dict(**ids, phase="passed", seconds=duration),
            "verdict.json": dict(**ids, status="passed", completed_72h=not smoke),
            "result.json": result, "events.jsonl": events}


def pack(folder, docs):
    folder.mkdir()
    bundle = folder / "evidence.tar.gz"
    with tarfile.open(bundle, "w:gz") as tar:
        for name, value in docs.items():
            raw = ("".join(json.dumps(x)+"\n" for x in value) if name.endswith(".jsonl")
                   else json.dumps(value)).encode()
            member = tarfile.TarInfo(name)
            member.size = len(raw)
            tar.addfile(member, io.BytesIO(raw))
    checksum = hashlib.sha256(bundle.read_bytes()).hexdigest()
    (folder / "evidence.sha256").write_text(checksum + "  evidence.tar.gz\n")
    return folder


def test_full_pair(tmp_path):
    full = pack(tmp_path/"full", campaign())
    smoke = pack(tmp_path/"smoke", campaign(True))
    out = tmp_path/"report"
    assert main([str(full), "--smoke", str(smoke), "--out", str(out)]) == 0
    data = json.loads((out/"summary.json").read_text())
    assert data["verdict"] == "PASS"
    assert len(data["nodes"]) == 3 and data["nodes"]["1"]["restarts"] == 2
    assert data["elections"][0]["replacement"] == 2
    assert data["restart_window_s"] == 6
    html = (out/"report.html").read_text()
    assert "<svg" in html and "privateuser" not in html and "10.1.1.1" not in html
    pdf = PdfReader(out/"report.pdf")
    assert len(pdf.pages) >= 2
    assert "PASS" in pdf.pages[0].extract_text()
    assert main([str(full), "--out", str(out)]) != 0
    assert ev.analyze(full)["reason"] == "Missing smoke archive"
    assert ev.analyze(full, full)["reason"] == "Smoke pair mismatch"


@pytest.mark.parametrize("file,key,value", [
    ("run.json", "kit", "wrong"), ("environment.json", "revision", "other"),
    ("verdict.json", "id", "c"*20), ("state.json", "phase", "running"),
    ("result.json", "runtime_manifest", "wrong"), ("result.json", "records", True),
    ("result.json", "recovered_records", 1), ("result.json", "ledgers", []),
    ("result.json", "controller_failovers", 2), ("result.json", "mismatches", 1),
    ("result.json", "elapsed_seconds", 100), ("result.json", "peak_heap_bytes", 1),
    ("result.json", "tls_rotations", 0), ("result.json", "quota_rejected", 1),
    ("result.json", "authentication_failures", 1), ("result.json", "restart_verified", False),
])
def test_bad_archive(tmp_path, file, key, value):
    docs = campaign(True)
    docs[file][key] = value
    assert ev.analyze(pack(tmp_path/"data", docs))["verdict"] != "PASS"
    assert ev.analyze(tmp_path/"data")["reason"] != "Smoke only"


def test_corrupt_and_missing(tmp_path):
    path = pack(tmp_path/"data", campaign(True))
    assert ev.analyze(path)["reason"] == "Smoke only"
    (path/"evidence.tar.gz").write_bytes(b"bad")
    assert ev.analyze(path)["verdict"] == "INCONCLUSIVE"
    assert ev.analyze(tmp_path)["verdict"] == "INCONCLUSIVE"


def test_failed_driver_without_final_report(tmp_path):
    docs = campaign(True)
    docs["verdict.json"]["status"] = "failed"
    del docs["result.json"]
    out = tmp_path/"failed"
    assert main([str(pack(tmp_path/"data", docs)), "--out", str(out)]) == 1
    assert "FAIL" in (out/"report.html").read_text()


def test_ignore_heap_changes_across_jvm_restarts():
    row = campaign(True)["events.jsonl"][1]["data"]["1"]
    node = dict(points=[], peak_heap=0, peak_data=0, max_limit=0, min_free=2**63,
                restarts=-1, growth=False)
    for i in range(5):
        ev.sample(node, dict(row, started=str(i), jvm_heap_used_bytes=ev.GIB+i*ev.GIB//4), i*300)
    assert not node["growth"]
    for i in range(5):
        ev.sample(node, dict(row, started="new", jvm_heap_used_bytes=ev.GIB+i*ev.GIB//4), (i+6)*300)
    assert node["growth"]


@pytest.mark.parametrize("damage", ["unexpected", "audit", "reload", "gap", "duplicate", "garbage", "source"])
def test_reject_incomplete_evidence(tmp_path, damage):
    docs = campaign(True)
    if damage == "unexpected":
        docs["../unsafe"] = {}
    elif damage == "audit":
        docs["events.jsonl"].pop()
    elif damage == "reload":
        docs["events.jsonl"][2]["event"] = "other"
    elif damage == "gap":
        del docs["events.jsonl"][7:17]
    elif damage == "duplicate":
        docs["environment.json"]["hosts"]["2"]["host"] = "1"*64
    elif damage == "source":
        docs["run.json"]["mode"] = "source"
    else:
        del docs["environment.json"]
    path = pack(tmp_path/"data", docs)
    result = ev.analyze(path)
    assert result["verdict"] == "INCONCLUSIVE" and result["reason"] != "Smoke only"
    assert not (tmp_path/"unsafe").exists()
