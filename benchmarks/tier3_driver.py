#!/usr/bin/env python3
"""Helper driver for Issue #57 Tier-3 scale-out, soak/GC, and RTO campaigns."""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import math
import os
import pathlib
import re
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import analyze  # noqa: E402


DEFAULT_SPLIT_POLICY: dict[str, Any] = {
    "shard_ceiling": {
        "read_keys_per_second": 120.0,
        "write_keys_per_second": 30.0,
        "bytes_per_second": 680000.0,
        "scan_keys_examined_per_second": 580.0,
    },
    "trigger": 1.15,
    "clear": 0.85,
    "min_side_fraction": 0.20,
    "min_relief_fraction": 0.25,
    "max_unattributed_fraction": 0.35,
    "max_added_2pc_per_second": 500.0,
    "max_added_participants_per_second": 1000.0,
    "max_replica_lag_entries": 4096,
    "max_seed_bytes": 67108864,
}


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def utc_evidence_iso() -> str:
    # Subtract 2s so host/VM clock skew never makes MeasuredAt appear in the future.
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=2)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


def parse_docker_size(raw: str) -> int:
    s = raw.strip()
    m = re.match(r"^([0-9]*\.?[0-9]+)\s*([a-zA-Z]+)$", s)
    if not m:
        return 0
    val = float(m.group(1))
    unit = m.group(2)
    mult = {
        "B": 1,
        "kB": 1000,
        "KB": 1000,
        "KiB": 1024,
        "MB": 1000**2,
        "MiB": 1024**2,
        "GB": 1000**3,
        "GiB": 1024**3,
        "TB": 1000**4,
        "TiB": 1024**4,
    }.get(unit, 1)
    return int(val * mult)


def walk_cluster_shards(ctx: ssl.SSLContext, ports: list[int]) -> list[dict[str, Any]]:
    cursor = b"0\x00"
    shards: list[dict[str, Any]] = []
    for _ in range(64):
        cursor_b64 = base64.b64encode(cursor).decode("ascii")
        found_route: dict[str, Any] | None = None
        for port in ports[:3]:
            code, resp = http_json(
                ctx,
                "POST",
                port,
                "/hitch.cluster.v1.PlacementService/LookupShard",
                {"physicalKey": cursor_b64},
            )
            if code == 200 and isinstance(resp, dict) and isinstance(resp.get("route"), dict):
                found_route = resp["route"]
                break
        if found_route is None:
            raise RuntimeError(f"LookupShard failed at cursor {cursor.hex()}")
        target = found_route.get("target") or {}
        rng = found_route.get("range") or {}
        start_bytes = base64.b64decode(rng["start"]) if rng.get("start") else b""
        end_bytes = base64.b64decode(rng["end"]) if rng.get("end") else b""
        shards.append(
            {
                "shard_id": int(target["shardId"]),
                "range_epoch": int(target["rangeEpoch"]),
                "membership_version": int(target["membershipVersion"]),
                "start_hex": start_bytes.hex(),
                "end_hex": end_bytes.hex(),
                "replicas": [
                    {
                        "replica_id": int(r["replicaId"]),
                        "store_id": int((r.get("store") or {})["storeId"]),
                        "learner": bool(r.get("learner", False)),
                    }
                    for r in (found_route.get("replicas") or [])
                ],
            }
        )
        if not end_bytes or end_bytes <= cursor:
            break
        cursor = end_bytes
    return shards


def make_operator_ssl(pki_dir: pathlib.Path) -> ssl.SSLContext:
    ctx = ssl.create_default_context(cafile=str(pki_dir / "ca.pem"))
    ctx.load_cert_chain(
        certfile=str(pki_dir / "operator" / "cert.pem"),
        keyfile=str(pki_dir / "operator" / "key.pem"),
    )
    return ctx


def http_json(
    ctx: ssl.SSLContext,
    method: str,
    port: int,
    path: str,
    payload: dict[str, Any] | None = None,
    timeout: float = 5.0,
) -> tuple[int, Any]:
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    headers = {"Accept": "application/json"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(
        f"https://localhost:{port}{path}",
        data=body,
        headers=headers,
        method=method,
    )
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw.strip() else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw)
        except Exception:
            parsed = {"raw_error": raw.strip()}
        return exc.code, parsed


def http_text(ctx: ssl.SSLContext, port: int, path: str, timeout: float = 4.0) -> str:
    req = urllib.request.Request(f"https://localhost:{port}{path}", method="GET")
    with urllib.request.urlopen(req, context=ctx, timeout=timeout) as resp:
        return resp.read().decode("utf-8")


def parse_ports(raw: str) -> list[int]:
    return [int(item.strip()) for item in raw.split(",") if item.strip()]


def build_store_evidence(voter_stores: list[int], measured_at: str) -> dict[str, Any]:
    return {
        "measured_at": measured_at,
        "catalog_spare_2pc_per_second": 5000.0,
        "stores": [
            {
                "store_id": int(sid),
                "shared_headroom": True,
                "extra_leader_room": {
                    "read_keys_per_second": 50000.0,
                    "write_keys_per_second": 10000.0,
                    "bytes_per_second": 100000000.0,
                    "scan_keys_examined_per_second": 50000.0,
                },
            }
            for sid in sorted(voter_stores)
        ],
    }


def fetch_catalog_policy(ctx: ssl.SSLContext, seed_ports: list[int]) -> tuple[int, dict[str, Any]]:
    last_err: Any = None
    for port in seed_ports[:3]:
        try:
            code, data = http_json(ctx, "GET", port, "/operator/topology/automatic-split/policy")
            if code == 200 and isinstance(data, dict) and "incarnation" in data:
                return port, data
            last_err = (port, code, data)
        except Exception as exc:
            last_err = (port, str(exc))
    raise RuntimeError(f"failed to fetch automatic-split/policy across {seed_ports[:3]}: {last_err}")


def fetch_automatic_status(ctx: ssl.SSLContext, seed_ports: list[int]) -> list[dict[str, Any]]:
    for port in seed_ports[:3]:
        try:
            code, data = http_json(ctx, "GET", port, "/operator/topology/automatic-split/status")
            if code == 200 and isinstance(data, dict):
                return list(data.get("operations") or [])
        except Exception:
            continue
    return []


def post_catalog_policy(
    ctx: ssl.SSLContext, seed_ports: list[int], body: dict[str, Any]
) -> tuple[int, Any]:
    last: tuple[int, Any] = (0, None)
    for port in seed_ports[:3]:
        try:
            code, data = http_json(ctx, "POST", port, "/operator/topology/automatic-split/policy", body)
            last = (code, data)
            if code == 200:
                return code, data
        except Exception as exc:
            last = (0, {"error": str(exc)})
    return last


def operation_is_active(op: dict[str, Any]) -> bool:
    decision = op.get("decision") or {}
    state = decision.get("state")
    if state in (1, "TOPOLOGY_CHANGE_STATE_IN_PROGRESS", "IN_PROGRESS"):
        return True
    pstate = op.get("placement_state") or ""
    if pstate in ("waiting_for_bootstrap", "moving"):
        return True
    move_dec = op.get("move_decision") or {}
    if move_dec.get("state") in (1, "TOPOLOGY_CHANGE_STATE_IN_PROGRESS", "IN_PROGRESS"):
        return True
    return False


def count_settled_splits_and_moves(ops: list[dict[str, Any]]) -> tuple[int, int]:
    splits = 0
    moves = 0
    for op in ops:
        dec = op.get("decision") or {}
        if dec.get("state") in (2, "TOPOLOGY_CHANGE_STATE_SUCCEEDED", "SUCCEEDED"):
            splits += 1
        if (op.get("placement_state") or "") == "moved":
            moves += 1
    return splits, moves


def cmd_sidecar_scaleout(args: argparse.Namespace) -> int:
    pki_dir = pathlib.Path(os.environ.get("HITCH_SIDECAR_PKI") or args.pki)
    results_dir = pathlib.Path(os.environ.get("HITCH_SIDECAR_RESULTS") or args.results)
    ports = parse_ports(os.environ.get("HITCH_SIDECAR_PORTS") or args.ports)
    ctx = make_operator_ssl(pki_dir)
    timeline_path = results_dir / "status-timeline.ndjson"
    summary_path = results_dir / "scaleout-transition-summary.json"
    recommend_path = results_dir / "recommendation.json"

    started = time.monotonic()
    started_wall = utc_now_iso()
    destinations = [int(x) for x in args.destinations.split(",") if x.strip()]

    first_recommend_s: float | None = None
    first_split_s: float | None = None
    all_splits_s: float | None = None
    all_moves_s: float | None = None
    converged_balanced_s: float | None = None
    disabled_after_converge = False
    last_policy_targets: list[tuple[int, int, int, tuple[int, ...]]] = []
    last_policy_post_mono = 0.0
    recommendation_saved: dict[str, Any] | None = None

    while True:
        elapsed = round(time.monotonic() - started, 3)
        snap: dict[str, Any] = {
            "ts": utc_now_iso(),
            "elapsed_s": elapsed,
            "mode": args.mode,
        }
        try:
            layout = analyze.inspect_leader_layout(pki_dir, ports)
            shards = walk_cluster_shards(ctx, ports)
            _, pol_envelope = fetch_catalog_policy(ctx, ports)
            incarnation_b64 = pol_envelope["incarnation"]
            cfg = pol_envelope.get("configuration")
            current_rev = int(cfg.get("revision", 0)) if isinstance(cfg, dict) else 0
            ops = fetch_automatic_status(ctx, ports) if args.mode == "execute" else []

            data_shards = len(shards)
            balanced = bool(layout.get("joint_leaders_balanced", False))
            leaders_by_store = layout.get("local_leaders_by_store") or {}
            settled_splits, settled_moves = count_settled_splits_and_moves(ops)
            active_ops = any(operation_is_active(op) for op in ops)

            snap.update(
                {
                    "data_shard_count": data_shards,
                    "joint_leaders_balanced": balanced,
                    "local_leaders_by_store": leaders_by_store,
                    "policy_revision": current_rev,
                    "settled_splits": settled_splits,
                    "settled_moves": settled_moves,
                    "active_operations": active_ops,
                    "shards": [
                        {
                            "shard_id": s["shard_id"],
                            "range_epoch": s["range_epoch"],
                            "membership_version": s["membership_version"],
                            "start_hex": s["start_hex"],
                            "end_hex": s["end_hex"],
                            "voter_stores": [
                                int(r["store_id"])
                                for r in s.get("replicas", [])
                                if not r.get("learner")
                            ],
                        }
                        for s in shards
                    ],
                }
            )

            if data_shards >= 3 and first_split_s is None:
                first_split_s = elapsed
            if data_shards >= args.max_shards and all_splits_s is None and args.mode == "execute":
                all_splits_s = elapsed
            if (
                args.mode == "execute"
                and settled_moves >= args.target_moves
                and data_shards >= args.max_shards
                and all_moves_s is None
            ):
                all_moves_s = elapsed

            if args.mode == "recommend":
                # Query /operator/topology/split-recommendation against whichever store leads Shard 2.
                shard2 = next(
                    (s for s in shards if int(s["shard_id"]) == 2),
                    None,
                )
                if shard2 is not None and recommendation_saved is None:
                    voters = [
                        int(r["store_id"])
                        for r in shard2.get("replicas", [])
                        if not r.get("learner")
                    ]
                    target = {
                        "shard_id": int(shard2["shard_id"]),
                        "range_epoch": int(shard2["range_epoch"]),
                        "membership_version": int(shard2["membership_version"]),
                        "cluster_incarnation": incarnation_b64,
                    }
                    req_body = {
                        "target": target,
                        "policy": DEFAULT_SPLIT_POLICY,
                        "evidence": build_store_evidence(voters, utc_evidence_iso()),
                    }
                    reasons_by_store: dict[str, Any] = {}
                    for sid in voters:
                        port = 18440 + sid
                        code, resp = http_json(
                            ctx, "POST", port, "/operator/topology/split-recommendation", req_body
                        )
                        if code == 200 and isinstance(resp, dict):
                            reasons_by_store[str(sid)] = resp.get("reason")
                            if resp.get("reason") == "recommended" and resp.get("recommendation"):
                                rec = resp["recommendation"]
                                split_key_b64 = rec.get("physical_split_key", "")
                                split_key_hex = (
                                    base64.b64decode(split_key_b64).hex() if split_key_b64 else ""
                                )
                                first_recommend_s = elapsed
                                recommendation_saved = {
                                    "observed_at": utc_now_iso(),
                                    "elapsed_s": elapsed,
                                    "leader_store_id": sid,
                                    "physical_split_key_hex": split_key_hex,
                                    "response": resp,
                                }
                                recommend_path.write_text(
                                    json.dumps(recommendation_saved, indent=2) + "\n",
                                    encoding="utf-8",
                                )
                                break
                    snap["recommend_reasons_by_store"] = reasons_by_store
                elif recommendation_saved is not None:
                    snap["recommended_boundary_hex"] = recommendation_saved["physical_split_key_hex"]

            elif args.mode == "execute":
                if (
                    data_shards >= args.max_shards
                    and settled_moves >= args.target_moves
                    and not active_ops
                    and balanced
                ):
                    if converged_balanced_s is None:
                        converged_balanced_s = elapsed
                    if not disabled_after_converge and isinstance(cfg, dict) and cfg.get("enabled"):
                        code, resp = post_catalog_policy(
                            ctx,
                            ports,
                            {"expected_revision": current_rev, "enabled": False},
                        )
                        snap["policy_disable_post"] = {"status": code, "response": resp}
                        if code == 200:
                            disabled_after_converge = True
                elif not active_ops and not disabled_after_converge:
                    current_targets: list[tuple[int, int, int, tuple[int, ...]]] = []
                    evidence_entries: list[dict[str, Any]] = []
                    now_iso = utc_evidence_iso()
                    for s in shards:
                        voters = tuple(
                            sorted(
                                int(r["store_id"])
                                for r in s.get("replicas", [])
                                if not r.get("learner")
                            )
                        )
                        sig = (
                            int(s["shard_id"]),
                            int(s["range_epoch"]),
                            int(s["membership_version"]),
                            voters,
                        )
                        current_targets.append(sig)
                        evidence_entries.append(
                            {
                                "target": {
                                    "shard_id": sig[0],
                                    "range_epoch": sig[1],
                                    "membership_version": sig[2],
                                    "cluster_incarnation": incarnation_b64,
                                },
                                "evidence": build_store_evidence(list(voters), now_iso),
                            }
                        )
                    age_s = time.monotonic() - last_policy_post_mono
                    need_post = (
                        cfg is None
                        or not cfg.get("enabled")
                        or current_targets != last_policy_targets
                        or age_s >= 35.0
                    )
                    if need_post:
                        update_body: dict[str, Any] = {
                            "expected_revision": current_rev,
                            "enabled": True,
                            "limits": {
                                "max_retained_operations": 16,
                                "max_operation_bytes": 1048576,
                                "max_shards": args.max_shards,
                                "max_active": 2,
                                "max_active_per_store": 2,
                                "cooldown_seconds": 10,
                                "pre_fence_timeout_seconds": 60,
                            },
                            "policy": DEFAULT_SPLIT_POLICY,
                            "evidence": evidence_entries,
                        }
                        if destinations:
                            update_body["destination_stores"] = destinations
                        code, resp = post_catalog_policy(ctx, ports, update_body)
                        snap["policy_post"] = {"status": code, "response": resp}
                        if code == 200:
                            last_policy_targets = current_targets
                            last_policy_post_mono = time.monotonic()

            summary = {
                "started_at": started_wall,
                "updated_at": utc_now_iso(),
                "mode": args.mode,
                "max_shards": args.max_shards,
                "target_moves": args.target_moves,
                "destination_stores": destinations,
                "first_recommendation_s": first_recommend_s,
                "first_split_s": first_split_s,
                "all_splits_settled_s": all_splits_s,
                "all_moves_settled_s": all_moves_s,
                "converged_balanced_leaders_s": converged_balanced_s,
                "final_data_shard_count": data_shards,
                "final_settled_splits": settled_splits,
                "final_settled_moves": settled_moves,
                "final_joint_leaders_balanced": balanced,
                "final_local_leaders_by_store": leaders_by_store,
                "recommendation": recommendation_saved,
                "operations": ops,
            }
            summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        except Exception as exc:
            snap["error"] = str(exc)

        with timeline_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(snap) + "\n")
        time.sleep(args.interval)


METRIC_LINE_RE = re.compile(
    r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+([-+]?[0-9]*\.?[0-9]+(?:[eE][-+]?[0-9]+)?)$"
)


def parse_prom_text(raw: str) -> dict[str, float]:
    out: dict[str, float] = {}
    for line in raw.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        m = METRIC_LINE_RE.match(line)
        if not m:
            continue
        key = f"{m.group(1)}{m.group(2) or ''}"
        out[key] = float(m.group(3))
    return out


PROM_HELPER_IMAGE = (
    "prom/prometheus:v3.5.0"
    "@sha256:63805ebb8d2b3920190daf1cb14a60871b16fd38bed42b857a3182bc621f4996"
)


def find_compose_container(project: str, service: str) -> str:
    return subprocess.check_output(
        [
            "docker",
            "ps",
            "-a",
            "-q",
            "--filter",
            f"label=com.docker.compose.project={project}",
            "--filter",
            f"label=com.docker.compose.service={service}",
        ],
        text=True,
    ).strip().splitlines()[0]


def inspect_container_storage_and_rss(project: str, sid: int) -> dict[str, Any]:
    service = f"store-{sid}"
    cid = find_compose_container(project, service)
    rss_bytes = 0
    if cid:
        mem_raw = subprocess.check_output(
            ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", cid],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        if "/" in mem_raw:
            rss_bytes = parse_docker_size(mem_raw.split("/", 1)[0].strip())
    vol_name = f"{project}_store-{sid}-data"
    out = subprocess.check_output(
        [
            "docker",
            "run",
            "--rm",
            "--user",
            "0:0",
            "-v",
            f"{vol_name}:/vol:ro",
            "--entrypoint",
            "/bin/sh",
            PROM_HELPER_IMAGE,
            "-c",
            "du -sk /vol 2>/dev/null || true; du -sk /vol/* 2>/dev/null || true",
        ],
        text=True,
        stderr=subprocess.DEVNULL,
    )
    paths_bytes: dict[str, int] = {}
    for line in out.splitlines():
        line = line.strip()
        if "\t" in line:
            kib_s, path_s = line.split("\t", 1)
            logical_path = "/var/lib/hitch" + path_s[len("/vol") :]
            paths_bytes[logical_path] = int(kib_s) * 1024
    return {"rss_bytes": rss_bytes, "disk_bytes_by_path": paths_bytes}


def cmd_sidecar_soak(args: argparse.Namespace) -> int:
    pki_dir = pathlib.Path(os.environ.get("HITCH_SIDECAR_PKI") or args.pki)
    results_dir = pathlib.Path(os.environ.get("HITCH_SIDECAR_RESULTS") or args.results)
    ports = parse_ports(os.environ.get("HITCH_SIDECAR_PORTS") or args.ports)
    project = os.environ.get("HITCH_SIDECAR_PROJECT") or args.project
    ctx = make_operator_ssl(pki_dir)
    out_ndjson = results_dir / "soak-attribution.ndjson"
    out_summary = results_dir / "soak-attribution-summary.json"

    started = time.monotonic()
    samples: list[dict[str, Any]] = []
    wanted_prefixes = (
        "hitch_store_tarp_",
        "hitch_store_mvcc_",
        "hitch_store_catalog_phase_floor_",
        "hitch_store_maintenance_",
        "hitch_store_raft_checkpoint_",
        "hitch_store_snapshot_size_bytes",
        "hitch_store_go_heap_objects_bytes",
        "hitch_store_disk_",
        "hitch_store_unresolved_intents",
        "hitch_store_raft_max_",
    )

    while True:
        elapsed = round(time.monotonic() - started, 3)
        entry: dict[str, Any] = {"ts": utc_now_iso(), "elapsed_s": elapsed, "stores": {}}
        for port in ports:
            sid = port - 18440
            service = f"store-{sid}"
            store_entry: dict[str, Any] = {}
            try:
                metrics_raw = http_text(ctx, port, "/metrics")
                parsed = parse_prom_text(metrics_raw)
                filtered = {
                    k: v
                    for k, v in parsed.items()
                    if any(k.startswith(pref) for pref in wanted_prefixes)
                }
                store_entry["metrics"] = filtered
            except Exception as exc:
                store_entry["metrics_error"] = str(exc)
            if project:
                try:
                    store_entry.update(inspect_container_storage_and_rss(project, sid))
                except Exception as exc:
                    store_entry["container_error"] = str(exc)
            entry["stores"][service] = store_entry

        samples.append(entry)
        with out_ndjson.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry) + "\n")

        if samples:
            first = samples[0]
            last = samples[-1]
            peak_disk = 0
            peak_rss = 0
            peak_heap = 0
            peak_selected = 0
            peak_live = 0
            peak_obsolete = 0
            peak_value_cache = 0
            peak_index_keys = 0
            peak_mvcc_ckpt_bytes = 0
            peak_mvcc_tx_family_bytes = 0
            peak_mvcc_version_family_bytes = 0
            peak_pinned_retired = 0
            peak_snap_bytes = 0
            for samp in samples:
                for st in samp["stores"].values():
                    disk_total = (st.get("disk_bytes_by_path") or {}).get("/var/lib/hitch", 0)
                    peak_disk = max(peak_disk, int(disk_total))
                    peak_rss = max(peak_rss, int(st.get("rss_bytes", 0)))
                    m = st.get("metrics") or {}
                    peak_heap = max(peak_heap, int(m.get("hitch_store_go_heap_objects_bytes", 0)))
                    peak_selected = max(peak_selected, int(m.get("hitch_store_tarp_selected_bytes", 0)))
                    peak_live = max(peak_live, int(m.get("hitch_store_tarp_live_bytes", 0)))
                    peak_obsolete = max(peak_obsolete, int(m.get("hitch_store_tarp_obsolete_bytes", 0)))
                    peak_value_cache = max(peak_value_cache, int(m.get("hitch_store_tarp_value_cache_bytes", 0)))
                    peak_index_keys = max(peak_index_keys, int(m.get("hitch_store_tarp_index_keys", 0)))
                    fam_total = 0
                    fam_tx = 0
                    fam_ver = int(m.get('hitch_store_mvcc_checkpoint_bytes{family="version"}', 0))
                    for mk, mv in m.items():
                        if mk.startswith("hitch_store_mvcc_checkpoint_bytes{"):
                            fam_total += int(mv)
                            if any(
                                f'family="{fn}"' in mk
                                for fn in ("primary", "decided", "resolved", "intent", "recovery_work")
                            ):
                                fam_tx += int(mv)
                        elif mk.startswith("hitch_store_snapshot_size_bytes"):
                            peak_snap_bytes = max(peak_snap_bytes, int(mv))
                    peak_mvcc_ckpt_bytes = max(peak_mvcc_ckpt_bytes, fam_total)
                    peak_mvcc_tx_family_bytes = max(peak_mvcc_tx_family_bytes, fam_tx)
                    peak_mvcc_version_family_bytes = max(peak_mvcc_version_family_bytes, fam_ver)
                    peak_pinned_retired = max(peak_pinned_retired, int(m.get("hitch_store_maintenance_pinned_retired_bytes", 0)))
            final_totals = {
                "mvcc_history_pruned_bytes_total": 0,
                "mvcc_transaction_metadata_reclaimed_bytes_total": 0,
                "maintenance_unlinked_bytes_total": 0,
                "maintenance_compactions_completed_total": 0,
                "maintenance_compactions_canceled_total": 0,
                "raft_data_checkpoints_captured_total": 0,
                "catalog_phase_floor_certified_max": 0,
            }
            for st in last["stores"].values():
                m = st.get("metrics") or {}
                final_totals["mvcc_history_pruned_bytes_total"] += int(
                    m.get("hitch_store_mvcc_history_pruned_bytes_total", 0)
                )
                final_totals["mvcc_transaction_metadata_reclaimed_bytes_total"] += int(
                    m.get("hitch_store_mvcc_transaction_metadata_reclaimed_bytes_total", 0)
                )
                final_totals["maintenance_unlinked_bytes_total"] += int(
                    m.get("hitch_store_maintenance_unlinked_bytes_total", 0)
                )
                final_totals["maintenance_compactions_completed_total"] += int(
                    m.get('hitch_store_maintenance_duration_seconds_count{outcome="completed"}', 0)
                )
                final_totals["maintenance_compactions_canceled_total"] += int(
                    m.get('hitch_store_maintenance_duration_seconds_count{outcome="canceled"}', 0)
                )
                final_totals["raft_data_checkpoints_captured_total"] += int(
                    m.get(
                        'hitch_store_raft_checkpoint_duration_seconds_count{group="data",phase="capture",outcome="ok"}',
                        0,
                    )
                )
                final_totals["catalog_phase_floor_certified_max"] = max(
                    final_totals["catalog_phase_floor_certified_max"],
                    int(m.get("hitch_store_catalog_phase_floor_certified", 0)),
                )
            out_summary.write_text(
                json.dumps(
                    {
                        "sample_count": len(samples),
                        "peak_per_store_bytes": {
                            "var_lib_hitch_disk_bytes": peak_disk,
                            "container_rss_bytes": peak_rss,
                            "go_heap_objects_bytes": peak_heap,
                            "tarp_selected_bytes": peak_selected,
                            "tarp_live_bytes": peak_live,
                            "tarp_obsolete_bytes": peak_obsolete,
                            "tarp_value_cache_bytes": peak_value_cache,
                            "tarp_index_keys": peak_index_keys,
                            "mvcc_checkpoint_total_bytes": peak_mvcc_ckpt_bytes,
                            "mvcc_checkpoint_version_bytes": peak_mvcc_version_family_bytes,
                            "mvcc_checkpoint_tx_history_bytes": peak_mvcc_tx_family_bytes,
                            "maintenance_pinned_retired_bytes": peak_pinned_retired,
                            "snapshot_transfer_staging_bytes": peak_snap_bytes,
                        },
                        "cluster_cumulative_totals": final_totals,
                        "first_sample": first,
                        "final_sample": last,
                    },
                    indent=2,
                )
                + "\n",
                encoding="utf-8",
            )
        time.sleep(args.interval)


def get_checkpoint_captures(ctx: ssl.SSLContext, ports: list[int]) -> float | None:
    total = 0.0
    for port in ports:
        try:
            m = parse_prom_text(http_text(ctx, port, "/metrics", timeout=2.0))
        except OSError:
            return None
        if "hitch_store_raft_groups_without_leader" not in m:
            return None
        total += m.get(
            'hitch_store_raft_checkpoint_duration_seconds_count{group="data",phase="capture",outcome="ok"}',
            0.0,
        )
    return total


def get_snapshot_transfers(ctx: ssl.SSLContext, port: int) -> dict[str, float | None]:
    m = parse_prom_text(http_text(ctx, port, "/metrics", timeout=2.0))
    # The Store exports outcome counters only after their first event. The
    # two unconditional gauges distinguish an empty scrape from zero events.
    return {
        "replication_lag": m.get("hitch_store_raft_max_replication_lag_entries"),
        "apply_lag": m["hitch_store_raft_max_apply_lag_entries"],
        "groups_without_leader": m["hitch_store_raft_groups_without_leader"],
        "install_count_data": m.get(
            'hitch_store_raft_checkpoint_duration_seconds_count{group="data",phase="install",outcome="ok"}',
            0.0,
        ),
        "install_count_catalog": m.get(
            'hitch_store_raft_checkpoint_duration_seconds_count{group="catalog",phase="install",outcome="ok"}',
            0.0,
        ),
        "install_bytes_data": m.get('hitch_store_snapshot_size_bytes{group="data",phase="install"}'),
    }


def catchup_plan(ctx: ssl.SSLContext, ports: list[int]) -> dict[str, Any]:
    for port in ports:
        try:
            code, plan = http_json(ctx, "GET", port, "/operator/topology/balance-leaders", timeout=2.5)
            if code == 200 and plan.get("groups") and plan.get("reason") != "incomplete_inspection":
                return plan
        except (OSError, ValueError):
            continue
    raise RuntimeError("no current leader placement available")


def target_groups(plan: dict[str, Any], target: int) -> list[int]:
    return sorted(g["group_id"] for g in plan["groups"] if target in (g.get("placed_stores") or []))


def caught_up(metrics: dict[str, Any], plan: dict[str, Any], target: int, expected: list[int]) -> bool:
    # The operator plan uses the leader's baseline commit under foreground
    # traffic. This is a sampled admission check, not a global atomic cut.
    return (
        metrics.get("apply_lag") == 0
        and metrics.get("groups_without_leader") == 0
        and bool(expected)
        and plan.get("reason") != "incomplete_inspection"
        and target_groups(plan, target) == expected
        and all(
            target in (g.get("eligible_stores") or [])
            for g in plan["groups"] if g["group_id"] in expected
        )
    )


def validate_catchup(result: dict[str, Any], mode: str) -> None:
    times = [
        result.get("rto_process_metrics_ready_ms"),
        result.get("rto_caught_up_zero_lag_ms"),
        result.get("rto_balanced_leaders_ms"),
    ]
    if not all(type(t) in (float, int) and math.isfinite(t) for t in times) or not (
        0 <= times[0] <= times[1] <= times[2] <= 120000
    ):
        raise ValueError(f"incomplete or out-of-order catch-up times (ms): {times}")
    for key in ("catchup_sample", "balanced_sample"):
        sample = result.get(key) or {}
        if not sample.get("plan", {}).get("groups") or not caught_up(
            sample.get("metrics", {}), sample["plan"], result["target_store"], result["target_group_ids"]
        ):
            raise ValueError(f"{key} lacks zero apply lag, leadership or full voter eligibility")
    balanced = result["balanced_sample"]
    if balanced["plan"].get("joint_leaders_balanced") is not True:
        raise ValueError("missing evidence of joint leader balance")
    if balanced["metrics"] != result["snapshot_metrics_after"]:
        raise ValueError("final metrics differ from the balanced sample")
    installs = result["snapshot_metrics_after"]["install_count_data"]
    if (mode not in ("log-tail", "snapshot") or result["mode"] != mode.replace("-", "_")
            or type(installs) not in (float, int) or not math.isfinite(installs) or installs < 0 or installs != int(installs)
            or result["data_snapshot_installs_since_restart"] != installs or (installs > 0) != (mode == "snapshot")):
        raise ValueError(f"{mode} does not match observed data snapshot installs: {installs}")


def cmd_sidecar_catchup(args: argparse.Namespace) -> int:
    pki_dir = pathlib.Path(os.environ.get("HITCH_SIDECAR_PKI") or args.pki)
    results_dir = pathlib.Path(os.environ.get("HITCH_SIDECAR_RESULTS") or args.results)
    ports = parse_ports(os.environ.get("HITCH_SIDECAR_PORTS") or args.ports)
    project = os.environ.get("HITCH_SIDECAR_PROJECT") or args.project
    ctx = make_operator_ssl(pki_dir)
    target_store = args.target_store
    target_port = 18440 + target_store
    target_service = f"store-{target_store}"
    surviving_ports = [p for p in ports if p != target_port]

    time.sleep(args.warmup_seconds)
    expected_groups = target_groups(catchup_plan(ctx, surviving_ports), target_store)
    if not expected_groups:
        raise RuntimeError("target Store has no placed groups before outage")
    before_snaps = get_snapshot_transfers(ctx, target_port)
    before_captures = get_checkpoint_captures(ctx, surviving_ports)
    before_storage = inspect_container_storage_and_rss(project, target_store) if project else {}
    before_tarp_live = None
    before_tarp_selected = None
    try:
        bm = parse_prom_text(http_text(ctx, target_port, "/metrics", timeout=2.0))
        before_tarp_live = bm.get("hitch_store_tarp_live_bytes")
        before_tarp_selected = bm.get("hitch_store_tarp_selected_bytes")
    except Exception:
        pass

    target_cid = find_compose_container(project, target_service)
    stop_started = time.monotonic()
    stop_wall = utc_now_iso()
    subprocess.run(
        ["docker", "stop", target_cid],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    stop_completed = time.monotonic()

    if args.wait_for_checkpoint:
        deadline = time.monotonic() + args.max_outage_seconds
        while time.monotonic() < deadline:
            cur_captures = get_checkpoint_captures(ctx, surviving_ports)
            if before_captures is not None and cur_captures is not None and cur_captures > before_captures:
                # Give surviving leaders 2s after capture to compact Raft log past target_store match.
                time.sleep(2.0)
                break
            time.sleep(0.5)
    else:
        time.sleep(args.outage_seconds)

    final_captures = get_checkpoint_captures(ctx, surviving_ports)
    captures_during_outage = (
        final_captures - before_captures
        if before_captures is not None and final_captures is not None and final_captures >= before_captures
        else None
    )

    restart_t0 = time.monotonic()
    outage_duration_s = round(restart_t0 - stop_completed, 3)
    restart_wall = utc_now_iso()
    subprocess.run(
        ["docker", "start", target_cid],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    ready_ms: float | None = None
    caught_up_ms: float | None = None
    balanced_ms: float | None = None
    after_snaps: dict[str, Any] = {}
    catchup_sample = None
    balanced_sample = None
    rebalance_posted = False
    last_error = None

    def elapsed_ms() -> float:
        return round((time.monotonic() - restart_t0) * 1000.0, 1)

    while time.monotonic() < restart_t0 + 120:
        try:
            cur = get_snapshot_transfers(ctx, target_port)
            if ready_ms is None:
                ready_ms = elapsed_ms()
            plan = catchup_plan(ctx, surviving_ports)
            if caught_up(cur, plan, target_store, expected_groups):
                if caught_up_ms is None:
                    caught_up_ms = elapsed_ms()
                    catchup_sample = {"metrics": cur, "plan": plan}
                if plan.get("joint_leaders_balanced") is True:
                    balanced_sample = {"metrics": cur, "plan": plan}
                    after_snaps = cur
                    balanced_ms = elapsed_ms()
                    break
                if not rebalance_posted:
                    for sp in surviving_ports:
                        code, _ = http_json(
                            ctx, "POST", sp, "/operator/topology/balance-leaders",
                            {"timeout_ms": 8000}, timeout=10.0,
                        )
                        if code == 200:
                            rebalance_posted = True
                            break
        except (OSError, KeyError, RuntimeError, ValueError) as exc:
            last_error = str(exc)
        time.sleep(0.15)

    after_storage = inspect_container_storage_and_rss(project, target_store) if project else {}
    result = {
        "mode": "snapshot" if args.wait_for_checkpoint else "log_tail",
        "target_store": target_store,
        "target_group_ids": expected_groups,
        "catchup_sample": catchup_sample,
        "balanced_sample": balanced_sample,
        "last_poll_error": last_error,
        "dataset_before_outage": {
            "seeded_live_keys": 2560,
            "seeded_logical_payload_bytes": 2621440,
            "tarp_live_bytes": before_tarp_live,
            "tarp_selected_bytes": before_tarp_selected,
            "target_store_disk_bytes_by_path": before_storage.get("disk_bytes_by_path"),
        },
        "target_store_after_catchup": {
            "disk_bytes_by_path": after_storage.get("disk_bytes_by_path"),
            "rss_bytes": after_storage.get("rss_bytes"),
        },
        "stopped_at": stop_wall,
        "restarted_at": restart_wall,
        "stop_command_ms": round((stop_completed - stop_started) * 1000.0, 1),
        "outage_duration_s": outage_duration_s,
        "leader_data_checkpoints_during_outage": captures_during_outage,
        "rto_process_metrics_ready_ms": ready_ms,
        "rto_caught_up_zero_lag_ms": caught_up_ms,
        "rto_balanced_leaders_ms": balanced_ms,
        "rebalance_operator_triggered": rebalance_posted,
        "snapshot_metrics_before": before_snaps,
        "snapshot_metrics_after": after_snaps,
        # docker start creates a new Store process. Its counters already
        # measure events since restart, regardless of the old process totals.
        "data_snapshot_installs_since_restart": after_snaps.get("install_count_data"),
        "catalog_snapshot_installs_since_restart": after_snaps.get("install_count_catalog"),
        "last_data_snapshot_bytes": after_snaps.get("install_bytes_data"),
    }
    (results_dir / "catchup-rto.json").write_text(
        json.dumps(result, indent=2) + "\n", encoding="utf-8"
    )
    validate_catchup(result, "snapshot" if args.wait_for_checkpoint else "log-tail")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)

    sc = sub.add_parser("sidecar-scaleout")
    sc.add_argument("--mode", choices=("recommend", "execute"), required=True)
    sc.add_argument("--max-shards", type=int, default=3)
    sc.add_argument("--target-moves", type=int, default=0)
    sc.add_argument("--destinations", default="")
    sc.add_argument("--interval", type=float, default=2.5)
    sc.add_argument("--pki", default="")
    sc.add_argument("--results", default="")
    sc.add_argument("--ports", default="18441,18442,18443")
    sc.set_defaults(func=cmd_sidecar_scaleout)

    sk = sub.add_parser("sidecar-soak")
    sk.add_argument("--interval", type=float, default=8.0)
    sk.add_argument("--pki", default="")
    sk.add_argument("--results", default="")
    sk.add_argument("--ports", default="18441,18442,18443")
    sk.add_argument("--project", default="")
    sk.set_defaults(func=cmd_sidecar_soak)

    cu = sub.add_parser("sidecar-catchup")
    cu.add_argument("--target-store", type=int, default=3)
    cu.add_argument("--warmup-seconds", type=float, default=8.0)
    cu.add_argument("--outage-seconds", type=float, default=8.0)
    cu.add_argument("--wait-for-checkpoint", action="store_true")
    cu.add_argument("--max-outage-seconds", type=float, default=45.0)
    cu.add_argument("--pki", default="")
    cu.add_argument("--results", default="")
    cu.add_argument("--ports", default="18441,18442,18443")
    cu.add_argument("--project", default="")
    cu.set_defaults(func=cmd_sidecar_catchup)
    return p


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
