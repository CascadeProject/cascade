"""Read the frozen Cascade 1.18.1 cluster handoff format without importing the driver."""
from datetime import datetime
import gzip
import hashlib
import ipaddress
import json
import re
import tarfile
import zlib

GIB = 1 << 30
MIB = 1 << 20
VERSION = "1.18.1"
REVISION = "e9dc383971bb02a210ccd7bb2d4a8f4237eba406"
KIT = "8f6db63d16d3df5ba3124cb4c6e9c9c591aadf350a8a2fc89f678ddb26b058c4"
INDEX = "sha256:9de6450755086111d06df83717c69aabedcf119f1bf58080871f16ca8b33573d"
MANIFEST = "sha256:98bf5205a4fe6227c568b5423b301efd31fbf13119bd8d57969ade0a184aa23e"
FULL = dict(seconds=259200, balance=300, churn=900, rotate=3600)
SMOKE = dict(seconds=900, balance=120, churn=240, rotate=180)
NODES = ("1", "2", "3")


class Missing(ValueError):
    """Missing or inconsistent provenance is not a measured broker failure."""


class Failed(ValueError):
    """The driver or an acceptance check reported a failure."""


def require(ok, message):
    if not ok:
        raise Missing(message)


def check(ok, message):
    if not ok:
        raise Failed(message)


def unique(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "Duplicate JSON field")
    return obj


def number(value):
    require(type(value) is int and 0 <= value < 2**63, "Invalid counter")
    return value


def sample(node, row, moment):
    heap = number(row["jvm_heap_used_bytes"])
    limit = number(row["jvm_heap_max_bytes"])
    data = number(row["data_bytes"])
    free = number(row["disk_usable_bytes"])
    check(0 < heap <= limit and row["broker_up"] == row["broker_clustered"] == 1
          and row["broker_fenced"] == 0, "Invalid broker health")
    for field in ("peer_authentication_rejections_total", "sasl_authentication_failures_total",
                  "distributed_quota_rejected_total", "storage_rejected_appends_total",
                  "tls_material_reload_failures_total"):
        check(number(row[field]) == 0, "Nonzero " + field)
    started = row["started"]
    require(isinstance(started, str) and 0 < len(started) <= 64, "Missing JVM identity")
    if node.get("epoch") != started:
        node["epoch"] = started
        node["restarts"] += 1
        node["floor"] = {}
        node["origin"] = moment
    node["peak_heap"] = max(heap, node["peak_heap"])
    node["max_limit"] = max(limit, node["max_limit"])
    node["peak_data"] = max(data, node["peak_data"])
    node["min_free"] = min(free, node["min_free"])
    # Compare consecutive five-minute low-water marks within one observed JVM lifetime.
    floors = node["floor"]
    bucket = int((moment - node["origin"]) // 300)
    floors[bucket] = min(heap, floors.get(bucket, heap))
    window = [floors.get(i) for i in range(bucket-4, bucket)]
    if None not in window and all(a < b for a, b in zip(window, window[1:])):
        node["growth"] |= window[-1] - window[0] >= limit * .1
    node["points"].append((moment, heap, data, free, node["restarts"]))


def history(stream):
    nodes = {n: dict(points=[], peak_heap=0, peak_data=0, max_limit=0, min_free=2**63,
                     restarts=-1, growth=False) for n in NODES}
    elections, reloads = [], []
    audit = hosts = restart = previous_metrics = None
    last = -1
    while line := stream.readline(MIB + 1):
        require(not audit and len(line) <= MIB, "Unexpected event after audit or oversized line")
        entry = json.loads(line, object_pairs_hook=unique)
        kind, data = entry["event"], entry["data"]
        when = datetime.fromisoformat(entry["time"])
        require(when.tzinfo is not None, "Timestamp needs timezone")
        now = when.timestamp()
        require(now >= last, "Out-of-order events")
        last = now
        if kind == "hosts":
            require(hosts is None, "Repeated host inventory")
            hosts = data
        elif kind == "metrics":
            require(len(data) in (2, 3) and set(data) <= set(NODES), "Unexpected sample nodes")
            controllers = {number(row["broker_controller_id"]) for row in data.values()}
            check(len(controllers) == 1 and str(next(iter(controllers))) in data, "Controller disagreement")
            for n, row in data.items():
                require(len(nodes[n]["points"]) < 30000, "Excessive sample count")
                sample(nodes[n], row, now)
            # The last all-node sample before the simultaneous change bounds restart time.
            if all(len(n["points"]) >= 2 and n["points"][-1][0] == now and
                   n["points"][-1][-1] != n["points"][-2][-1] for n in nodes.values()):
                require(restart is None, "Duplicate simultaneous restart")
                restart = (previous_metrics, now)
            previous_metrics = now
        elif kind == "election":
            old, new = number(data["previous"]), number(data["replacement"])
            require(not restart and old != new and old in (1, 2, 3) and new in (1, 2, 3)
                    and len(elections) < 2000, "Invalid election history")
            elections.append(dict(time=now, previous=old, replacement=new))
        elif kind == "reload":
            require(len(reloads) < 5, "Unexpected TLS reload")
            reloads.append((data["nodes"], data["file"]))
        elif kind == "full_restart":
            require(restart and len(restart) == 2 and data["nodes"] == [1, 2, 3], "Missing full restart")
            restart = (*restart, now)
        elif kind == "audit":
            require(set(data) == set(NODES) and all(isinstance(v, list) for v in data.values())
                    and {f"tenant-{n}" for n in range(8)} <= set().union(*data.values()),
                    "Missing tenant audit")
            audit = True
        else:
            raise Missing("Unknown event")
    return nodes, elections, reloads, hosts, restart, audit


class BoundedGzip(gzip.GzipFile):
    def read(self, size=-1):
        require(0 <= size <= 1*MIB and self.tell() + size <= 264*MIB, "Archive size limit")
        return super().read(size)


def unpack(folder):
    archive = folder / "evidence.tar.gz"
    checksum = folder / "evidence.sha256"
    require(all(p.is_file() and not p.is_symlink() for p in (archive, checksum))
            and checksum.stat().st_size <= 256 and archive.stat().st_size <= 270*MIB,
            "Missing or oversized evidence pair")
    names = {"run.json", "state.json", "environment.json", "result.json", "events.jsonl", "verdict.json"}
    docs = {}
    with archive.open("rb") as raw:
        digest = hashlib.sha256()
        for block in iter(lambda: raw.read(MIB), b""):
            digest.update(block)
        require(checksum.read_text().split() == [digest.hexdigest(), archive.name], "Checksum mismatch")
        raw.seek(0)
        # Reject unbounded metadata before tarfile can allocate extended headers.
        with BoundedGzip(fileobj=raw, mode="rb") as gz, tarfile.open(fileobj=gz, mode="r|", bufsize=32768) as tar:
            for member in tar:
                require(member.name in names and member.isfile() and not member.issparse(), "Unexpected member")
                names.remove(member.name)
                events = member.name == "events.jsonl"
                require(0 < member.size <= (256 if events else 1)*MIB, "Invalid member length")
                stream = tar.extractfile(member)
                docs[member.name] = history(stream) if events else json.loads(stream.read(), object_pairs_hook=unique)
            require(not tar.fileobj.read(16385).strip(b"\0") and not tar.fileobj.read(1), "Unexpected archive trailer")
    return docs, digest.hexdigest()


def confirm_result(r, seconds):
    require(r["profile"] == "authenticated-cluster" and r["revision"] == REVISION
            and r["image_index"] == INDEX and r["runtime_manifest"] == MANIFEST, "Wrong release image")
    require(r["configured_duration_seconds"] == seconds
            and seconds <= r["elapsed_seconds"] < seconds + 28800, "Invalid duration")
    check(r["status"] == "passed" and r["failure"] is None and r["restart_verified"] is True,
          "Unverified restart or failed workload")
    for field in ("cycles", "records", "verified_records", "recovered_records", "aborted_records",
                  "broker_restarts", "controller_failovers", "rebalances", "tls_rotations", "peer_tls",
                  "quota_reservations", "authentication_successes"):
        check(number(r[field]) > 0, "Missing " + field)
    for field in ("mismatches", "authentication_failures", "quota_rejected"):
        check(number(r[field]) == 0, "Nonzero " + field)
    cycles = r["cycles"]
    check(r["tenants"] == r["authenticated_tenants"] == len(r["ledgers"]) == 8,
          "Missing tenant")
    check(r["records"] == r["verified_records"] == r["recovered_records"] == cycles * 800
          and r["aborted_records"] == cycles // 7 * 8, "Transaction count mismatch")
    ledgers = []
    for i, row in enumerate(r["ledgers"]):
        check(number(row["tenant"]) == i and number(row["verified"]) == number(row["recovered"]) == cycles*100
              and number(row["aborted"]) == cycles//7 and number(row["last_offset"]) >= cycles*100-1
              and number(row["offsets_crc32c"]) < 2**32, "Tenant ledger mismatch")
        ledgers.append({k: row[k] for k in ("tenant", "verified", "recovered", "aborted",
                                            "last_offset", "offsets_crc32c")})
    return ledgers


def validate_config(c):
    require(set(c) == {"ssh_user", "brokers", "broker_memory_gib", "data_budget_gib",
                       "free_reserve_gib", "cycle_ms"} and re.fullmatch("[a-z_][a-z0-9_-]{0,30}", c["ssh_user"]),
            "Unexpected configuration")
    require(isinstance(c["brokers"], list) and len(c["brokers"]) == len(set(c["brokers"])) == 3
            and all(any(ipaddress.IPv4Address(ip) in ipaddress.ip_network(net)
                        for net in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))
                    for ip in c["brokers"]), "Invalid host configuration")
    for field, low, high in (("broker_memory_gib", 4, 64), ("data_budget_gib", 1, 8192),
                             ("free_reserve_gib", 5, 1024), ("cycle_ms", 1000, 60000)):
        require(low <= number(c[field]) <= high, "Invalid resource configuration")


def review(folder):
    docs, digest = unpack(folder)
    spec, state, verdict = (docs[name + ".json"] for name in ("run", "state", "verdict"))
    run, profile = spec["id"], spec["profile"]
    require(re.fullmatch("[0-9a-f]{20}", run) and state["id"] == verdict["id"] == run
            and spec["kit"] == KIT and spec["version"] == VERSION and spec["revision"] == REVISION,
            "Wrong kit, release or run ID")
    require(spec["mode"] == state["mode"] == verdict["mode"] == "cluster", "Three-host evidence required")
    require(profile in (FULL, SMOKE) and state["seconds"] == profile["seconds"], "Unknown profile")
    check(verdict["status"] != "failed" and state["phase"] != "failed", "Driver reported failure")
    require(verdict["status"] == state["phase"] == "passed"
            and verdict["completed_72h"] is (profile == FULL), "Missing final verdict")
    env, r = docs["environment.json"], docs["result.json"]
    require(env["version"] == VERSION and env["revision"] == REVISION and env["topology"] == "cluster"
            and env["profile"] == profile and env["image_index"] == INDEX
            and env["runtime_manifest"] == MANIFEST, "Environment mismatch")
    cfg = spec["config"]
    validate_config(cfg)
    ledgers = confirm_result(r, profile["seconds"])
    nodes, elections, reloads, hosts, restart, audited = docs["events.jsonl"]
    require(hosts == env["hosts"] and set(hosts) == set(NODES), "Missing inventory")
    for field in ("host", "engine"):
        values = {row[field] for row in hosts.values()}
        require(len(values) == 3 and all(re.fullmatch("[0-9a-f]{64}", v) for v in values),
                "Duplicate host or engine")
    require(audited and restart and len(restart) == 3, "Missing audit or full restart")
    require(len(elections) == r["controller_failovers"] == r["broker_restarts"], "Election count mismatch")
    require(reloads == [([1, 2, 3], "client.p12"), ([1], "new-1.p12"), ([2], "new-2.p12"),
                        ([3], "new-3.p12"), ([1, 2, 3], "new.p12")] and r["tls_rotations"] == 1,
            "Missing TLS rotation")
    for n, node in nodes.items():
        require(node["restarts"] == 1 + sum(e["previous"] == int(n) for e in elections),
                "Restart history mismatch")
        require(node["points"] and node["points"][-1][0] >= restart[2]
                and restart[0] - node["points"][0][0] >= profile["seconds"] - 5,
                "Incomplete metrics timeline")
        require(all(b[0]-a[0] <= 900 or b[0] == restart[1]
                    for a, b in zip(node["points"], node["points"][1:])), "Unexplained sample gap")
        check(node["max_limit"] <= cfg["broker_memory_gib"]*GIB
              and 0 < node["peak_data"] < cfg["data_budget_gib"]*GIB
              and node["min_free"] >= cfg["free_reserve_gib"]*GIB, "Resource budget violation")
        for key in ("epoch", "floor", "origin"):
            del node[key]
    require(max(n["peak_heap"] for n in nodes.values()) == r["peak_heap_bytes"]
            and max(n["peak_data"] for n in nodes.values()) == r["peak_data_bytes"]
            and min(n["min_free"] for n in nodes.values()) == r["minimum_observed_free_bytes"],
            "Resource peaks disagree with samples")
    fields = ("cycles", "records", "verified_records", "recovered_records", "aborted_records", "rebalances",
              "controller_failovers", "broker_restarts", "tls_rotations", "elapsed_seconds", "mismatches",
              "authentication_failures", "quota_rejected", "quota_reservations")
    report = dict(run=run, sha256=digest, nodes=nodes, elections=elections, ledgers=ledgers,
                  totals={key: r[key] for key in fields}, restart_window_s=restart[2]-restart[0],
                  restart_time=restart[2])
    return report, spec, [(hosts[n]["host"], hosts[n]["engine"]) for n in NODES]


def analyze(folder, smoke=None):
    try:
        report, run, inventory = review(folder)
        if run["profile"] == SMOKE:
            return dict(report, verdict="INCONCLUSIVE", reason="Smoke only")
        if not smoke:
            return dict(report, verdict="INCONCLUSIVE", reason="Missing smoke archive")
        prior, spec, previous = review(smoke)
        require(spec["profile"] == SMOKE and spec["id"] == run["smoke"] != run["id"]
                and previous == inventory and spec["config"] == run["config"], "Smoke pair mismatch")
        return dict(report, verdict="PASS", reason="72h cluster and smoke checks passed",
                    smoke=spec["id"], smoke_sha256=prior["sha256"])
    except Failed as exc:
        return dict(verdict="FAIL", reason=str(exc))
    except Missing as exc:
        return dict(verdict="INCONCLUSIVE", reason=str(exc))
    except (OSError, EOFError, ValueError, TypeError, KeyError, AttributeError, IndexError,
            OverflowError, RecursionError, tarfile.TarError, zlib.error):
        return dict(verdict="INCONCLUSIVE", reason="Incomplete or malformed archive")
