#!/usr/bin/env python3
"""Issue #57 Tier-3 Soak & Recovery/Backup RTO orchestrator and report generator."""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import os
import pathlib
import re
import shutil
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from typing import Any

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "benchmarks"))
import analyze  # noqa: E402
import tier3_driver as t3  # noqa: E402


def parse_env_file(path: pathlib.Path) -> dict[str, str]:
    env: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip().strip("'\"")
    return env


def make_role_ssl(pki_dir: pathlib.Path, role: str) -> ssl.SSLContext:
    ctx = ssl.create_default_context(cafile=str(pki_dir / "ca.pem"))
    ctx.load_cert_chain(
        certfile=str(pki_dir / role / "cert.pem"),
        keyfile=str(pki_dir / role / "key.pem"),
    )
    ctx.check_hostname = False
    return ctx


def connect_post_json(
    ctx: ssl.SSLContext, port: int, rpc_path: str, payload: dict[str, Any], timeout: float = 10.0
) -> tuple[int, dict[str, Any]]:
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        f"https://localhost:{port}{rpc_path}",
        data=body,
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw.strip() else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            parsed = {"raw_error": raw}
        return exc.code, parsed


def run_compose(
    fixture: pathlib.Path,
    extra_files: list[str],
    args: list[str],
    extra_env: dict[str, str] | None = None,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    cmd = ["sh", str(REPO_ROOT / "deploy/compose/hitch-compose.sh"), str(fixture)]
    for ef in extra_files:
        cmd.extend(["-f", str(REPO_ROOT / ef)])
    cmd.extend(args)
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    return subprocess.run(cmd, cwd=REPO_ROOT, env=env, text=True, capture_output=True, check=check)


def wait_stores_ready(ctx: ssl.SSLContext, ports: list[int], timeout_s: float = 60.0) -> float:
    t0 = time.monotonic()
    deadline = t0 + timeout_s
    while time.monotonic() < deadline:
        ok = True
        for port in ports:
            try:
                m = t3.parse_prom_text(t3.http_text(ctx, port, "/metrics", timeout=1.5))
                if m.get("hitch_store_raft_groups_without_leader", 1.0) != 0.0:
                    ok = False
                    break
            except Exception:
                ok = False
                break
        if ok:
            return round((time.monotonic() - t0) * 1000.0, 1)
        time.sleep(0.15)
    raise RuntimeError(f"Stores on ports {ports} did not reach ready leader state within {timeout_s}s")


def balance_cluster_leaders(ctx: ssl.SSLContext, ports: list[int], timeout_s: float = 30.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last_body: dict[str, Any] = {}
    while time.monotonic() < deadline:
        for port in ports:
            try:
                code, body = t3.http_json(
                    ctx, "POST", port, "/operator/topology/balance-leaders", {"timeout_ms": 8000}, timeout=12.0
                )
                last_body = body
                if code == 200 and body.get("joint_leaders_balanced"):
                    return body
            except Exception:
                continue
        time.sleep(0.25)
    raise RuntimeError(f"Failed to balance cluster leaders: {last_body}")


def split_lower_shard(pki_dir: pathlib.Path, ports: list[int]) -> dict[str, Any]:
    coord_ctx = make_role_ssl(pki_dir, "coordinator")
    op_ctx = make_role_ssl(pki_dir, "operator")
    split_key_b64 = base64.b64encode(b"default\x00\x40").decode("ascii")
    lookup_key_b64 = base64.b64encode(b"default\x00\x10").decode("ascii")

    route: dict[str, Any] | None = None
    for port in ports:
        code, resp = connect_post_json(
            coord_ctx,
            port,
            "/hitch.cluster.v1.PlacementService/LookupShard",
            {"physicalKey": lookup_key_b64},
        )
        if code == 200 and resp.get("route"):
            route = resp["route"]
            break
    if not route:
        raise RuntimeError("LookupShard failed before split")

    target = route["target"]
    req_id_b64 = base64.b64encode(uuid.uuid4().bytes).decode("ascii")
    change_id = {
        "clusterIncarnation": target["clusterIncarnation"],
        "requestId": req_id_b64,
    }
    submit_payload = {
        "id": change_id,
        "splitShard": {
            "target": target,
            "physicalSplitKey": split_key_b64,
        },
    }
    submitted = False
    for port in ports:
        code, resp = connect_post_json(
            op_ctx,
            port,
            "/hitch.cluster.v1.TopologyAdminService/SubmitTopologyChange",
            submit_payload,
        )
        if code == 200:
            submitted = True
            break
    if not submitted:
        raise RuntimeError(f"SubmitTopologyChange SplitShard failed across ports {ports}")

    t0 = time.monotonic()
    deadline = t0 + 60.0
    while time.monotonic() < deadline:
        for port in ports:
            code, resp = connect_post_json(
                op_ctx,
                port,
                "/hitch.cluster.v1.TopologyAdminService/GetTopologyChange",
                {"id": change_id},
            )
            if code == 200:
                op_obj = resp.get("operation") or resp.get("change") or {}
                state = op_obj.get("state", "")
                if state in ("TOPOLOGY_CHANGE_STATE_SUCCEEDED", 2):
                    return {
                        "split_duration_ms": round((time.monotonic() - t0) * 1000.0, 1),
                        "parent_shard_id": target.get("shardId"),
                    }
                if state in ("TOPOLOGY_CHANGE_STATE_FAILED", 3):
                    raise RuntimeError(f"SplitShard failed: {resp}")
        time.sleep(0.2)
    raise RuntimeError("Timed out waiting for SplitShard to settle")


def inspect_backup_volume(backup_vol: str) -> dict[str, Any]:
    out = subprocess.check_output(
        [
            "docker",
            "run",
            "--rm",
            "--user",
            "0:0",
            "-v",
            f"{backup_vol}:/cutvol:ro",
            "--entrypoint",
            "/bin/sh",
            t3.PROM_HELPER_IMAGE,
            "-c",
            "du -sk /cutvol/cut 2>/dev/null || true; du -sk /cutvol/cut/* 2>/dev/null || true; echo '===MANIFEST==='; cat /cutvol/cut/manifest.json 2>/dev/null || true",
        ],
        text=True,
    )
    du_part, _, manifest_raw = out.partition("===MANIFEST===")
    files_bytes: dict[str, int] = {}
    for line in du_part.splitlines():
        line = line.strip()
        if "\t" in line:
            kib_s, p_s = line.split("\t", 1)
            files_bytes[p_s] = int(kib_s) * 1024
    manifest = json.loads(manifest_raw) if manifest_raw.strip() else {}
    return {
        "cut_total_bytes": files_bytes.get("/cutvol/cut", 0),
        "cut_files_bytes": files_bytes,
        "manifest": manifest,
    }


POST_RESTORE_PROFILES = "read-hit-8,read-scan-32,mixed-80r-20w-1pc-8,mixed-80r-20w-2pc-8"


def validate_active_windows(windows: list[dict[str, Any]], path_mode: str, profiles: str) -> int:
    if [w.get("profile") for w in windows] != profiles.split(","):
        raise ValueError(f"missing or unexpected {path_mode} workload profiles")
    non_acks = 0
    for w in windows:
        attempted, acks = w.get("attempted"), w.get("acks")
        if (w.get("path") != path_mode or type(attempted) is not int or type(acks) is not int
                or attempted <= 0 or not 0 <= acks <= attempted):
            raise ValueError(f"invalid {path_mode} workload window for {w['profile']}")
        non_acks += attempted - acks
    return non_acks


def run_workload_container(
    workload_bin: pathlib.Path,
    project: str,
    pki_dir: pathlib.Path,
    out_dir: pathlib.Path,
    suite: str,
    path_mode: str,
    data_mode: str,
    profiles: str,
    duration: str = "6s",
    offer_rate: str = "",
) -> list[dict[str, Any]]:
    out_dir.mkdir(parents=True, exist_ok=True)
    credential = "client" if path_mode == "gateway" else "coordinator"
    cmd = [
        "docker",
        "run",
        "--rm",
        "--network",
        f"{project}_default",
        "--cpus",
        "2",
        "--memory",
        "2g",
        "--read-only",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--user",
        "0:0",
        "-v",
        f"{workload_bin}:/hitch-workload:ro",
        "-v",
        f"{pki_dir / 'ca.pem'}:/fixture/ca.pem:ro",
        "-v",
        f"{pki_dir / 'operator'}:/fixture/operator:ro",
        "-v",
        f"{pki_dir / credential}:/fixture/{credential}:ro",
        "--env",
        "HITCH_COMPOSE_WORKLOAD_ENV=/fixture/benchmark.env",
        "--env",
        "HITCH_WORKLOAD_CLOCK=compose_vm",
        "--env",
        "HITCH_WORKLOAD_STORE_ORIGINS=https://store-1:8443,https://store-2:8443,https://store-3:8443",
        "--env",
        "HITCH_WORKLOAD_GATEWAY_ORIGINS=https://gateway-1:8443,https://gateway-2:8443",
        "--env",
        f"HITCH_WORKLOAD_SUITE={suite}",
        "--env",
        f"HITCH_WORKLOAD_PATH={path_mode}",
        "--env",
        f"HITCH_WORKLOAD_DATA_MODE={data_mode}",
        "--env",
        f"HITCH_WORKLOAD_PROFILES={profiles}",
        "--env",
        f"HITCH_WORKLOAD_DURATION={duration}",
        "--env",
        "HITCH_WORKLOAD_PAUSE=3s",
        "--env",
        "HITCH_WORKLOAD_REPEATS=1",
        "--env",
        f"HITCH_WORKLOAD_OFFER_RATE={offer_rate}",
        "--entrypoint",
        "/hitch-workload",
        f"hitch-store-dev:{project}",
        "-test.count=1",
        "-test.timeout=10m",
        "-test.v",
        "-test.run",
        "^TestComposeWorkloads$",
    ]
    proc = subprocess.run(cmd, cwd=REPO_ROOT, text=True, capture_output=True)
    log_path = out_dir / "workloads.log"
    log_path.write_text((proc.stdout or "") + "\n" + (proc.stderr or ""), encoding="utf-8")
    if proc.returncode != 0:
        raise RuntimeError(f"workload failed ({suite}/{path_mode}): {(proc.stdout + proc.stderr)[-1500:]}")
    windows = [extract_raw_window_stats(w) for w in parse_workloads_log_windows(log_path)]
    if data_mode != "seed-only":
        validate_active_windows(windows, path_mode, profiles)
    return windows


def cmd_backup_restore_rto(args: argparse.Namespace) -> int:
    out_dir = pathlib.Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    if any(out_dir.iterdir()):
        raise ValueError("choose a new or empty backup/restore output directory")
    regime = args.regime
    ports = [18441, 18442, 18443]

    bench_env: dict[str, str] = {
        "HITCH_BENCHMARK_STORE_CPUS": "1.5",
        "HITCH_BENCHMARK_GATEWAY_CPUS": "2.0",
        "HITCH_BENCHMARK_PROMETHEUS_CONFIG": str(REPO_ROOT / "benchmarks" / "prometheus.yaml"),
        "HITCH_BENCHMARK_NETWORK_RTT": "2ms" if regime == "2ms_1ms" else "",
        "HITCH_BENCHMARK_WAL_SYNC_DELAY": "1ms" if regime == "2ms_1ms" else "",
    }
    prod_overlays = ["deploy/compose/benchmark.yaml", "deploy/compose/store-cpus.yaml"]

    source_fixture: pathlib.Path | None = None
    restore_fixture: pathlib.Path | None = None
    source_proj = ""
    restore_proj = ""
    source_pki: pathlib.Path | None = None
    restore_pki: pathlib.Path | None = None
    workload_bin = out_dir / "hitch-workload"

    try:
        go_env = os.environ.copy()
        go_env["GOWORK"] = "off"
        go_env["GOTOOLCHAIN"] = os.environ.get("GOTOOLCHAIN", "go1.26.11")
        docker_arch = subprocess.check_output(
            ["docker", "version", "--format", "{{.Server.Arch}}"], text=True
        ).strip()

        src_raw = subprocess.check_output(
            ["go", "run", "./deploy/compose/pki.go"], cwd=REPO_ROOT, env=go_env, text=True
        ).strip()
        dst_raw = subprocess.check_output(
            ["go", "run", "./deploy/compose/pki.go"], cwd=REPO_ROOT, env=go_env, text=True
        ).strip()
        source_fixture = pathlib.Path(src_raw)
        restore_fixture = pathlib.Path(dst_raw)
        src_cfg = parse_env_file(source_fixture)
        dst_cfg = parse_env_file(restore_fixture)
        source_proj = src_cfg["COMPOSE_PROJECT_NAME"]
        restore_proj = dst_cfg["COMPOSE_PROJECT_NAME"]
        source_pki = pathlib.Path(src_cfg["HITCH_COMPOSE_PKI_DIR"])
        restore_pki = pathlib.Path(dst_cfg["HITCH_COMPOSE_PKI_DIR"])

        # Compile Linux workload binary once.
        cgo_env = go_env.copy()
        cgo_env["CGO_ENABLED"] = "0"
        cgo_env["GOOS"] = "linux"
        cgo_env["GOARCH"] = docker_arch
        subprocess.run(
            ["go", "-C", "sdk", "test", "-c", "-o", str(workload_bin), "./integration"],
            cwd=REPO_ROOT,
            env=cgo_env,
            check=True,
        )

        # Build images once on source_fixture and tag for restore_fixture.
        run_compose(source_fixture, prod_overlays, ["build", "store-1", "gateway-1"], bench_env)
        subprocess.run(
            ["docker", "tag", f"hitch-store-dev:{source_proj}", f"hitch-store-dev:{restore_proj}"],
            check=True,
        )
        subprocess.run(
            ["docker", "tag", f"hitch-gateway-dev:{source_proj}", f"hitch-gateway-dev:{restore_proj}"],
            check=True,
        )

        # Bring up 3-Store + 2-Gateway source cluster and populate multi-shard dataset.
        run_compose(
            source_fixture,
            prod_overlays,
            ["up", "-d", "--no-build", "store-1", "store-2", "store-3", "gateway-1", "gateway-2"],
            bench_env,
        )
        src_op_ctx = make_role_ssl(source_pki, "operator")
        wait_stores_ready(src_op_ctx, ports)
        balance_cluster_leaders(src_op_ctx, ports)

        # Seed both CRUD (all read/1pc/2pc subkinds) and Capacity (8 KiB held-out-mix + uniform/fixed keys).
        run_workload_container(
            workload_bin,
            source_proj,
            source_pki,
            out_dir / "source-seed",
            suite="capacity",
            path_mode="direct",
            data_mode="seed-only",
            profiles="read-hit-8,mixed-80r-20w-1pc-8,mixed-80r-20w-2pc-8,held-out-mix,update-uniform,overwrite-fixed",
        )
        # Split Shard 2 at 0x40 so the cluster spans 3 Data Shards + 1 Catalog (4 Raft groups).
        split_info = split_lower_shard(source_pki, ports)
        balance_cluster_leaders(src_op_ctx, ports)

        # Run a live 1PC + 2PC workload across the 3 Data Shards before quiescing.
        run_workload_container(
            workload_bin,
            source_proj,
            source_pki,
            out_dir / "source-precut-load",
            suite="capacity",
            path_mode="gateway",
            data_mode="preseeded",
            profiles="mixed-80r-20w-2pc-8,held-out-mix",
            duration="8s",
            offer_rate="400",
        )

        # Snapshot pre-backup per-Store Tarp + StoreWAL + Raft disk & Prometheus metrics.
        pre_backup_stores: dict[str, Any] = {}
        max_live_bytes = 0
        max_selected_bytes = 0
        max_store_disk_bytes = 0
        for sid, port in enumerate(ports, start=1):
            m = t3.parse_prom_text(t3.http_text(src_op_ctx, port, "/metrics"))
            storage = t3.inspect_container_storage_and_rss(source_proj, sid)
            live_b = int(m.get("hitch_store_tarp_live_bytes", 0))
            sel_b = int(m.get("hitch_store_tarp_selected_bytes", 0))
            disk_b = int((storage.get("disk_bytes_by_path") or {}).get("/var/lib/hitch", 0))
            max_live_bytes = max(max_live_bytes, live_b)
            max_selected_bytes = max(max_selected_bytes, sel_b)
            max_store_disk_bytes = max(max_store_disk_bytes, disk_b)
            pre_backup_stores[f"store-{sid}"] = {
                "tarp_live_bytes": live_b,
                "tarp_selected_bytes": sel_b,
                "tarp_obsolete_bytes": int(m.get("hitch_store_tarp_obsolete_bytes", 0)),
                "tarp_index_keys": int(m.get("hitch_store_tarp_index_keys", 0)),
                "disk_bytes_by_path": storage.get("disk_bytes_by_path"),
                "rss_bytes": storage.get("rss_bytes"),
            }

        cut_id = f"rto-cut-{regime}"
        cut_env = dict(bench_env)
        cut_env["HITCH_COMPOSE_BACKUP_CUT_ID"] = cut_id

        # Phase 1: Online backup runs directly against live Stores (zero quiescence downtime).
        quiesce_and_stop_ms = 0.0

        # Phase 2: Online consistent backup cut creation (hitch-cluster-backup).
        t_backup0 = time.monotonic()
        backup_proc = run_compose(
            source_fixture,
            prod_overlays + ["deploy/compose/backup.yaml"],
            ["run", "--rm", "cluster-backup"],
            cut_env,
        )
        backup_create_ms = round((time.monotonic() - t_backup0) * 1000.0, 1)
        backup_stdout = (backup_proc.stdout + "\n" + backup_proc.stderr).strip()

        # Tear down source containers (keeping ${source_proj}_backup-data volume) so host ports are free.
        run_compose(
            source_fixture,
            prod_overlays + ["deploy/compose/backup.yaml"],
            ["--profile", "*", "down"],
            cut_env,
            check=False,
        )
        backup_vol = f"{source_proj}_backup-data"
        cut_inspection = inspect_backup_volume(backup_vol)
        cut_total_bytes = int(cut_inspection["cut_total_bytes"])

        # Phase 3: Restore onto fresh Store volumes on isolated internal network (HITCH_STORE_RESTORE_BACKUP_DIR).
        restore_env_vars = dict(bench_env)
        restore_env_vars["HITCH_COMPOSE_RESTORE_VOLUME"] = backup_vol
        t_rto_total0 = time.monotonic()
        t_restore_boot0 = time.monotonic()
        run_compose(
            restore_fixture,
            prod_overlays + ["deploy/compose/restore.yaml"],
            ["up", "-d", "--no-build", "store-1", "store-2", "store-3"],
            restore_env_vars,
        )
        restore_isolated_boot_ms = round((time.monotonic() - t_restore_boot0) * 1000.0, 1)

        # Phase 4: Cryptographic quorum restore verification before ingress (hitch-verify-restore).
        t_verify0 = time.monotonic()
        verify_proc = run_compose(
            restore_fixture,
            prod_overlays + ["deploy/compose/restore.yaml"],
            ["run", "--rm", "restore-verify"],
            restore_env_vars,
        )
        backup_verify_container_ms = round((time.monotonic() - t_verify0) * 1000.0, 1)
        verify_stdout = (verify_proc.stdout + "\n" + verify_proc.stderr).strip()

        range_records: list[dict[str, Any]] = []
        for m_rng in re.finditer(r"verified range (\d+) records=(\d+) sha256=([0-9a-f]+)", verify_stdout):
            range_records.append(
                {
                    "range_index": int(m_rng.group(1)),
                    "records": int(m_rng.group(2)),
                    "sha256": m_rng.group(3),
                }
            )
        total_live_records = sum(r["records"] for r in range_records)
        m_vtime = re.search(r"verification_time=(?:(\d+)m)?([0-9.]+)(ms|s)", verify_stdout)
        internal_verify_ms: float | None = None
        if m_vtime:
            mins = int(m_vtime.group(1)) if m_vtime.group(1) else 0
            val = float(m_vtime.group(2))
            unit_ms = val * 1000.0 if m_vtime.group(3) == "s" else val
            internal_verify_ms = round(mins * 60_000.0 + unit_ms, 1)

        # Phase 5: Reopen production client ingress (store-1..3 + gateway-1..2) & converge balanced leadership.
        t_reopen0 = time.monotonic()
        run_compose(
            restore_fixture,
            prod_overlays + ["deploy/compose/restore.yaml"],
            ["down"],
            restore_env_vars,
        )
        run_compose(
            restore_fixture,
            prod_overlays,
            ["up", "-d", "--no-build", "store-1", "store-2", "store-3", "gateway-1", "gateway-2"],
            bench_env,
        )
        dst_op_ctx = make_role_ssl(restore_pki, "operator")
        stores_ready_ms = wait_stores_ready(dst_op_ctx, ports)
        balance_report = balance_cluster_leaders(dst_op_ctx, ports)
        reopen_ingress_and_balance_ms = round((time.monotonic() - t_reopen0) * 1000.0, 1)
        total_restore_to_serving_rto_ms = round((time.monotonic() - t_rto_total0) * 1000.0, 1)

        post_layout = analyze.inspect_leader_layout(restore_pki, ports)

        # Phase 6: Post-restore Direct & Gateway exact readback + new 1PC and 2PC writes.
        direct_windows = run_workload_container(
            workload_bin,
            restore_proj,
            restore_pki,
            out_dir / "post-restore-direct",
            suite="crud",
            path_mode="direct",
            data_mode="preseeded",
            profiles=POST_RESTORE_PROFILES,
            duration="5s",
        )
        gateway_windows = run_workload_container(
            workload_bin,
            restore_proj,
            restore_pki,
            out_dir / "post-restore-gateway",
            suite="crud",
            path_mode="gateway",
            data_mode="preseeded",
            profiles=POST_RESTORE_PROFILES,
            duration="5s",
        )

        def mb_s(num_bytes: int, dur_ms: float) -> float:
            if dur_ms <= 0:
                return 0.0
            return round((num_bytes / 1_000_000.0) / (dur_ms / 1000.0), 2)

        summary = {
            "regime": regime,
            "topology_label": (
                "Single-host Docker Compose (3 Stores x 1.5 vCPU + 2 Gateways x 2.0 vCPU, "
                f"network_rtt={'2ms' if regime == '2ms_1ms' else '0ms'}, "
                f"wal_sync_delay={'1ms' if regime == '2ms_1ms' else '0ms'})"
            ),
            "dataset": {
                "data_shards": len(range_records),
                "raft_groups_total": len(range_records) + 1,
                "total_live_keys": total_live_records,
                "ranges": range_records,
                "tarp_live_bytes_per_store": max_live_bytes,
                "tarp_selected_bytes_per_store": max_selected_bytes,
                "pre_backup_var_lib_hitch_bytes_max": max_store_disk_bytes,
                "backup_cut_total_bytes": cut_total_bytes,
                "backup_cut_files_bytes": cut_inspection["cut_files_bytes"],
                "pre_backup_stores": pre_backup_stores,
                "source_split": split_info,
            },
            "timings_ms": {
                "quiesce_fence_and_stop_ms": quiesce_and_stop_ms,
                "backup_create_ms": backup_create_ms,
                "restore_isolated_boot_ms": restore_isolated_boot_ms,
                "backup_verify_container_ms": backup_verify_container_ms,
                "backup_verify_internal_rpc_ms": internal_verify_ms,
                "reopen_ingress_and_balance_ms": reopen_ingress_and_balance_ms,
                "stores_ready_after_reopen_ms": stores_ready_ms,
                "total_restore_to_serving_rto_ms": total_restore_to_serving_rto_ms,
            },
            "throughput_mb_per_s": {
                "backup_create_cut_mb_per_s": mb_s(cut_total_bytes, backup_create_ms),
                "backup_create_live_tarp_mb_per_s": mb_s(max_live_bytes, backup_create_ms),
                "backup_verify_cut_mb_per_s": mb_s(cut_total_bytes, backup_verify_container_ms),
                "backup_verify_internal_cut_mb_per_s": (
                    mb_s(cut_total_bytes, internal_verify_ms) if internal_verify_ms else None
                ),
                "restore_to_serving_cut_mb_per_s": mb_s(cut_total_bytes, total_restore_to_serving_rto_ms),
                "restore_to_serving_store_disk_mb_per_s": mb_s(
                    max_store_disk_bytes, total_restore_to_serving_rto_ms
                ),
            },
            "backup_cli_output": backup_stdout,
            "verify_cli_output": verify_stdout,
            "post_restore_leader_layout": post_layout,
            "post_restore_balance_report": {
                "joint_leaders_balanced": balance_report.get("joint_leaders_balanced"),
                "data_shards_balanced": balance_report.get("data_shards_balanced"),
                "catalog_leader_store": balance_report.get("catalog_leader_store"),
            },
            "post_restore_verification": {
                "direct": direct_windows,
                "gateway": gateway_windows,
            },
        }
        (out_dir / "backup-restore-rto.json").write_text(
            json.dumps(summary, indent=2) + "\n", encoding="utf-8"
        )
        print(json.dumps(summary["timings_ms"], indent=2))
        return 0
    finally:
        if workload_bin.exists():
            workload_bin.unlink()
        for fix, proj in ((source_fixture, source_proj), (restore_fixture, restore_proj)):
            if fix and fix.exists():
                run_compose(
                    fix,
                    prod_overlays + ["deploy/compose/backup.yaml"],
                    ["--profile", "*", "down", "-v", "--remove-orphans"],
                    {"HITCH_COMPOSE_BACKUP_CUT_ID": "cleanup", **bench_env},
                    check=False,
                )
                fix.unlink(missing_ok=True)
            if proj:
                for suffix in (
                    "store-1-data",
                    "store-2-data",
                    "store-3-data",
                    "store-4-data",
                    "store-5-data",
                    "store-6-data",
                    "backup-data",
                ):
                    subprocess.run(
                        ["docker", "volume", "rm", f"{proj}_{suffix}"],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        check=False,
                    )
                subprocess.run(
                    ["docker", "rmi", f"hitch-store-dev:{proj}", f"hitch-gateway-dev:{proj}"],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    check=False,
                )
        for pki in (source_pki, restore_pki):
            if pki and pki.exists():
                shutil.rmtree(pki, ignore_errors=True)


def cmd_summarize_soak(args: argparse.Namespace) -> int:
    work_soak = pathlib.Path(args.work_dir).resolve()
    dest_dir = pathlib.Path(args.dest_dir).resolve()
    dest_dir.mkdir(parents=True, exist_ok=True)

    arms = [
        ("0ms_direct", "0ms", "direct", 400),
        ("0ms_gateway", "0ms", "gateway", 400),
        ("2ms_1ms_direct", "2ms_1ms", "direct", 400),
        ("2ms_1ms_gateway", "2ms_1ms", "gateway", 400),
        ("highrate_1200_0ms_direct", "0ms", "direct", 1200),
        ("highrate_1200_0ms_gateway", "0ms", "gateway", 1200),
    ]
    records: list[dict[str, Any]] = []
    for name, regime, path_mode, rate in arms:
        src = work_soak / name
        if not src.exists():
            continue
        dst = dest_dir / name
        dst.mkdir(parents=True, exist_ok=True)
        for fn in (
            "crud-summary.json",
            "crud-summary.md",
            "leader-layout.json",
            "soak-attribution-summary.json",
            "soak-attribution.ndjson",
        ):
            if (src / fn).exists():
                shutil.copy2(src / fn, dst / fn)

        crud = json.loads((src / "crud-summary.json").read_text(encoding="utf-8"))
        attr = json.loads((src / "soak-attribution-summary.json").read_text(encoding="utf-8"))
        final_stores = (attr.get("final_sample") or {}).get("stores") or {}
        if not any(
            "/var/lib/hitch/state-2" in (sd.get("disk_bytes_by_path") or {})
            for sd in final_stores.values()
        ) and (src / "soak-attribution.ndjson").exists():
            for line in reversed(
                (src / "soak-attribution.ndjson").read_text(encoding="utf-8", errors="replace").splitlines()
            ):
                if not line.strip():
                    continue
                cand = (json.loads(line).get("stores")) or {}
                if any(
                    "/var/lib/hitch/state-2" in (sd.get("disk_bytes_by_path") or {})
                    for sd in cand.values()
                ):
                    final_stores = cand
                    break
        final_disk_max = 0
        deferred_disk_io = 0
        sample_breakdown: dict[str, int] = {}
        for sname, sdata in final_stores.items():
            dbp = sdata.get("disk_bytes_by_path") or {}
            dtotal = int(dbp.get("/var/lib/hitch", 0))
            if dtotal >= final_disk_max:
                final_disk_max = dtotal
                sample_breakdown = dbp
            m = sdata.get("metrics") or {}
            deferred_disk_io += int(m.get('hitch_store_maintenance_deferred_total{reason="disk_io"}', 0))

        profs = {p["profile"]: p for p in crud.get("profiles", [])}
        records.append(
            {
                "run_id": name,
                "regime": regime,
                "path": path_mode,
                "offer_rate_ops_s": rate,
                "joint_leaders_balanced": (crud.get("leader_placement") or {}).get("joint_leaders_balanced"),
                "window_raft_elections_delta": (crud.get("cluster_stability") or {}).get(
                    "window_raft_elections_delta", 0
                ),
                "peak_per_store_bytes": attr.get("peak_per_store_bytes"),
                "final_store_disk_bytes_max": final_disk_max,
                "final_store_disk_breakdown_bytes": sample_breakdown,
                "cluster_cumulative_totals": {
                    **(attr.get("cluster_cumulative_totals") or {}),
                    "maintenance_deferred_disk_io_total": deferred_disk_io,
                },
                "key_profiles": {
                    k: {
                        "ack_ops_s": round(float(profs[k]["throughput"]["ack_ops_s"]), 1),
                        "ack_pct_of_attempted": round(float(profs[k]["rates_pct"]["ack_rate_pct"]), 2),
                        "busy": profs[k]["counts"]["busy"],
                        "timeouts": profs[k]["counts"]["timeout"],
                        "unknown": profs[k]["counts"]["unknown"],
                        "p50_ms": round(float(profs[k]["ack_latency_ms"]["p50"]), 2),
                        "p95_ms": round(float(profs[k]["ack_latency_ms"]["p95"]), 2),
                        "p99_ms": round(float(profs[k]["ack_latency_ms"]["p99"]), 2),
                    }
                    for k in (
                        "mixed-80r-20w-2pc-8",
                        "held-out-mix",
                        "overwrite-fixed",
                        "update-uniform",
                        "scan-under-write",
                        "read-hit-8",
                        "read-scan-32",
                    )
                    if k in profs
                },
            }
        )

    out_json = {
        "generated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "topology_note": (
            "Single-host multi-Store Docker Compose (3 Stores x 1.5 vCPU + 2 Gateways x 2.0 vCPU, "
            "isolated per-Store volumes; does NOT claim multi-host physical hardware fault-domain independence)."
        ),
        "runs": records,
    }
    (dest_dir / "soak-summary.json").write_text(json.dumps(out_json, indent=2) + "\n", encoding="utf-8")

    md = [
        "# Issue #57 Campaign 2 — Sustained Multi-Cycle Soak, GC/Compaction & Storage Attribution",
        "",
        f"- **Topology**: {out_json['topology_note']}",
        "- **Paced Multi-Cycle Workload (`400 ops/s`, 2 full cycles = 18 measured windows)**: `mixed-80r-20w-2pc-8`, `held-out-mix` (`8 KiB` 2PC), `overwrite-fixed`, `update-uniform`, `update-skew`, `ordered-queue`, `scan-under-write`, `read-hit-8`, `read-scan-32` with `HITCH_STORE_RECLAIM_TRANSACTIONS=true`.",
        "- **High-Rate Stress Envelope (`1,200 ops/s`)**: Included to demonstrate the `maxIdleDiskBytesPerSecond = 8 MiB/s` foreground disk-IO protection guard (`hitch_store_maintenance_deferred_total{reason=\"disk_io\"}`).",
        "",
        "## Lifecycle & Space-Amplification Summary",
        "",
        "| Run | Regime | Path | Offer/s | Elections | Raft Ckpts | Certified `phaseFloor` | MVCC Pruned (KB) | 2PC Reclaimed (B) | Tarp Compactions (ok/cancel/disk_io-defer) | Unlinked Bytes (MB) | Peak -> Final Disk/Store (MB) | Peak Live / Selected Tarp (MB) | Peak RSS / Go Heap (MB) |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- | --- | --- |",
    ]
    for r in records:
        pk = r["peak_per_store_bytes"]
        ct = r["cluster_cumulative_totals"]
        md.append(
            f"| `{r['run_id']}` | `{r['regime']}` | `{r['path']}` | {r['offer_rate_ops_s']} | "
            f"{r['window_raft_elections_delta']} | {ct['raft_data_checkpoints_captured_total']} | "
            f"{ct['catalog_phase_floor_certified_max']} | {ct['mvcc_history_pruned_bytes_total']/1024.0:.1f} | "
            f"{ct['mvcc_transaction_metadata_reclaimed_bytes_total']} | "
            f"`{ct['maintenance_compactions_completed_total']}/{ct['maintenance_compactions_canceled_total']}/{ct['maintenance_deferred_disk_io_total']}` | "
            f"{ct['maintenance_unlinked_bytes_total']/1e6:.1f} | "
            f"`{pk['var_lib_hitch_disk_bytes']/1e6:.1f} -> {r['final_store_disk_bytes_max']/1e6:.1f}` | "
            f"`{pk['tarp_live_bytes']/1e6:.1f} / {pk['tarp_selected_bytes']/1e6:.1f}` | "
            f"`{pk['container_rss_bytes']/1e6:.1f} / {pk['go_heap_objects_bytes']/1e6:.1f}` |"
        )

    md.extend(
        [
            "",
            "## Per-Directory On-Disk & Checkpoint Attribution (Final Sample Max Store)",
            "",
            "| Run | `/var/lib/hitch` (MB) | `state-2 + state-3` Tarp (MB) | `raft-2 + raft-3` Ckpts (MB) | `raft-store-wal` (MB) | MVCC `version` Ckpt (MB) | MVCC `2PC` History Ckpt (MB) | Value Cache (MB) | Snapshot Staging Peak / Idle |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
        ]
    )
    for r in records:
        pk = r["peak_per_store_bytes"]
        bd = r["final_store_disk_breakdown_bytes"]
        tarp_dir = (bd.get("/var/lib/hitch/state-2", 0) + bd.get("/var/lib/hitch/state-3", 0)) / 1e6
        raft_dir = (bd.get("/var/lib/hitch/raft-2", 0) + bd.get("/var/lib/hitch/raft-3", 0)) / 1e6
        wal_dir = bd.get("/var/lib/hitch/raft-store-wal", 0) / 1e6
        stg_idle = bd.get("/var/lib/hitch/checkpoint-staging", 0) / 1024.0
        md.append(
            f"| `{r['run_id']}` | {r['final_store_disk_bytes_max']/1e6:.1f} | {tarp_dir:.1f} | {raft_dir:.1f} | "
            f"{wal_dir:.1f} | {pk['mvcc_checkpoint_version_bytes']/1e6:.1f} | "
            f"{pk['mvcc_checkpoint_tx_history_bytes']/1e6:.2f} | {pk['tarp_value_cache_bytes']/1e6:.1f} | "
            f"`{pk['snapshot_transfer_staging_bytes']/1e6:.1f} MB / {stg_idle:.0f} KiB` |"
        )

    (dest_dir / "soak-summary.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    print(f"Wrote {dest_dir / 'soak-summary.json'} and {dest_dir / 'soak-summary.md'}")
    return 0


def parse_workloads_log_windows(log_path: pathlib.Path) -> list[dict[str, Any]]:
    windows: list[dict[str, Any]] = []
    if not log_path.exists():
        return windows
    prefix = "HITCH_WORKLOAD_WINDOW "
    for line in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
        if line.startswith(prefix):
            windows.append(json.loads(line[len(prefix) :]))
    return windows


def extract_raw_window_stats(w: dict[str, Any]) -> dict[str, Any]:
    analyze.check_offers(w)
    ops = w["operations"]
    total_succ = sum(v["successful"] for v in ops.values())
    outcomes_agg: dict[str, int] = {}
    for v in ops.values():
        if v["successful"] != v["outcomes"].get("ok", 0):
            raise ValueError("successful count differs from observed SDK outcomes")
        for ok_k, ok_v in v["outcomes"].items():
            outcomes_agg[ok_k] = outcomes_agg.get(ok_k, 0) + int(ok_v)
    elapsed_s = w["requested_duration_ms"] / 1000.0
    if elapsed_s <= 0:
        raise ValueError("expected a positive workload duration")
    lat = w.get("successful_latency_ms")
    store_apply_outcomes = ((w.get("sdk_events") or {}).get("store_rpc/apply") or {}).get("outcomes") or {}
    return {
        "profile": w["profile"],
        "path": w["path"],
        "offered": w["offered"],
        "attempted": w["attempted"],
        "skipped_busy": w["skipped_busy"],
        "skipped_late": w["skipped_late"],
        "acks": total_succ,
        "ack_ops_s": round(total_succ / elapsed_s, 1),
        "outcomes": outcomes_agg,
        "busy": int(outcomes_agg.get("unavailable", 0) + outcomes_agg.get("resource_exhausted", 0)),
        "timeouts": int(outcomes_agg.get("deadline_exceeded", 0) + outcomes_agg.get("timeout", 0)),
        "unknown": int(outcomes_agg.get("unknown_commit", 0)),
        **{f"{p}_ms": round(lat[p], 2) if lat else None for p in ("p50", "p95", "p99")},
        "sdk_transparent_failover_outcomes": store_apply_outcomes,
        "slices_count": len(w.get("slices") or []),
    }


def verified_receipts(windows: list[dict[str, Any]], verification: dict[str, Any] | None) -> dict[str, Any]:
    """Check the run-wide ordered Scan against both raw workload windows."""
    if not verification or verification.get("intact_ordered_scan") is not True:
        raise ValueError("missing or failed scale-out Scan verification")
    if (verification["seeded_docs_expected"] <= 0
            or verification["seeded_docs_verified"] != verification["seeded_docs_expected"]
            or verification["partial_2pc_commits"] != 0):
        raise ValueError("incomplete seed or partial 2PC commit")
    for mode in ("1pc", "2pc"):
        acks = sum(w["operations"].get(f"scaleout_write_{mode}", {}).get("successful", 0) for w in windows)
        if (acks <= 0 or acks != verification[f"acked_{mode}_total"]
                or acks != verification[f"acked_{mode}_verified"] or verification[f"lost_acked_{mode}"] != 0):
            raise ValueError(f"missing or inconsistent {mode} receipt verification")
    return verification


def cmd_summarize_rto(args: argparse.Namespace) -> int:
    work_rto = pathlib.Path(args.work_dir).resolve()
    dest_dir = pathlib.Path(args.dest_dir).resolve()
    dest_dir.mkdir(parents=True, exist_ok=True)

    catchup_arms = [
        ("log-tail", "0ms", "direct"),
        ("log-tail", "0ms", "gateway"),
        ("log-tail", "2ms_1ms", "direct"),
        ("log-tail", "2ms_1ms", "gateway"),
        ("snapshot", "0ms", "direct"),
        ("snapshot", "0ms", "gateway"),
        ("snapshot", "2ms_1ms", "direct"),
        ("snapshot", "2ms_1ms", "gateway"),
    ]
    catchup_records: list[dict[str, Any]] = []
    for mode, regime, path_mode in catchup_arms:
        name = f"catchup_{mode}_{regime}_{path_mode}"
        src = work_rto / name
        if not src.exists():
            continue
        dst = dest_dir / name
        dst.mkdir(parents=True, exist_ok=True)
        for fn in (
            "catchup-rto.json",
            "crud-summary.json",
            "crud-summary.md",
            "leader-layout.json",
            "invalid-windows.json",
            "workloads.log",
            "scaleout-transition-summary.json",
        ):
            if (src / fn).exists():
                shutil.copy2(src / fn, dst / fn)
        cjson = json.loads((src / "catchup-rto.json").read_text(encoding="utf-8"))
        sjson = json.loads((src / "crud-summary.json").read_text(encoding="utf-8"))
        raw_wins = parse_workloads_log_windows(src / "workloads.log")
        t3.validate_catchup(cjson, mode)
        outage_profile = "scaleout-write-1pc" if mode == "snapshot" else "scaleout-live-transition"
        if [w["profile"] for w in raw_wins] != [outage_profile, "scaleout-mixed-80r-20w"] or any(
            w["path"] != path_mode for w in raw_wins
        ):
            raise ValueError(f"{name} requires both matching workload windows")
        verification = verified_receipts(raw_wins, sjson.get("scaleout_verification"))
        # Store downtime can invalidate Prometheus deltas while the SDK
        # continues to report complete offers, outcomes and receipts.
        invalid = json.loads((src / "invalid-windows.json").read_text(encoding="utf-8"))
        measured = [w["profile"] for w in sjson["windows"]]
        if not measured or sorted(measured + [w["profile"] for w in invalid]) != sorted(w["profile"] for w in raw_wins):
            raise ValueError(f"{name} has incomplete Prometheus window accounting")
        catchup_records.append(
            {
                "run_id": name,
                "mode": mode,
                "regime": regime,
                "path": path_mode,
                "catchup": cjson,
                "first_window": extract_raw_window_stats(raw_wins[0]),
                "second_window": extract_raw_window_stats(raw_wins[1]),
                "receipt_verification": verification,
                "prometheus_valid_profiles": measured,
                "prometheus_invalid_windows": invalid,
                "final_leader_layout": sjson.get("leader_placement"),
            }
        )

    backup_records: list[dict[str, Any]] = []
    for regime in ("0ms", "2ms_1ms"):
        name = f"backup_restore_{regime}"
        src = work_rto / name
        if not src.exists():
            continue
        dst = dest_dir / name
        dst.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src / "backup-restore-rto.json", dst / "backup-restore-rto.json")
        record = json.loads((src / "backup-restore-rto.json").read_text(encoding="utf-8"))
        record["post_restore_non_acks"] = {
            path: validate_active_windows(record["post_restore_verification"].get(path, []), path, POST_RESTORE_PROFILES)
            for path in ("direct", "gateway")
        }
        backup_records.append(record)

    if not catchup_records and not backup_records:
        raise ValueError("no matching RTO runs")
    out_json = {
        "generated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "topology_note": "Single-host Compose, three Stores with separate volumes. Gateway runs use two Gateways.",
        "catchup_rto_runs": catchup_records,
        "backup_restore_rto_runs": backup_records,
    }
    (dest_dir / "rto-summary.json").write_text(json.dumps(out_json, indent=2) + "\n", encoding="utf-8")

    md = [
        "# Issue #57 Campaign 3 — Single-Store Catch-Up RTO & Online Multi-Shard Backup/Restore RTO",
        "",
        f"- **Topology**: {out_json['topology_note']}",
        "",
        "## 1. Single-Store Stop/Restart Catch-Up RTO with foreground workload windows (`store-3` Outage)",
        "",
        "First-window workload counts and latencies come from SDK records. "
        "A stopped Store can interrupt Prometheus scrapes. See each arm’s `invalid-windows.json` for exclusions.",
        "",
        "| Mode | Regime | Path | Outage (s) | Survivor checkpoint delta | Data Installs (last transfer MB) | Metrics Ready (ms) | Voter eligible + zero apply lag (ms) | Joint leader balance RTO (ms) | Valid Prometheus windows | First window skipped busy / late | First window ACK/s | First window `p50 / p95 / p99` (ms) | Run-wide lost ACKs / First window unknown |",
        "| --- | --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | --- | ---: | --- | --- |",
    ]
    for r in catchup_records:
        c = r["catchup"]
        fg = r["first_window"]
        verified = r["receipt_verification"]
        lost = verified["lost_acked_1pc"] + verified["lost_acked_2pc"]
        captures = c["leader_data_checkpoints_during_outage"]
        size = c["last_data_snapshot_bytes"]
        last_mb = f"{size/1e6:.2f}" if size is not None else "n/a"
        latency = " / ".join(str(fg[k]) if fg[k] is not None else "n/a" for k in ("p50_ms", "p95_ms", "p99_ms"))
        md.append(
            f"| `{r['mode']}` | `{r['regime']}` | `{r['path']}` | {c['outage_duration_s']:.2f} | "
            f"{int(captures) if captures is not None else 'n/a'} | "
            f"`{int(c['data_snapshot_installs_since_restart'])} ({last_mb})` | "
            f"{c['rto_process_metrics_ready_ms']} | {c['rto_caught_up_zero_lag_ms']} | "
            f"**{c['rto_balanced_leaders_ms']}** | {len(r['prometheus_valid_profiles'])}/2 | "
            f"`{fg['skipped_busy']} / {fg['skipped_late']}` | {fg['ack_ops_s']} | "
            f"`{latency}` | `{lost} / {fg['unknown']}` |"
        )

    md.extend(
        [
            "",
            "## 2. Online Multi-Shard Cluster Backup / Verify / Restore RTO (`hitch-cluster-backup` + `hitch-verify-restore`)",
            "",
            "| Regime | Data Shards | Live Keys | Tarp Live / Store Disk / Cut Size (MB) | `cluster-backup` Create (ms / MB/s) | Isolated Restore Boot (ms) | `verify-restore` (Container / RPC ms, MB/s) | Reopen ingress + joint leader balance (ms) | Total Restore->Serving RTO (ms / Disk MB/s) | Post-restore attempts without ACK (direct / gateway) |",
            "| --- | ---: | ---: | --- | ---: | --- | ---: | --- | ---: | --- | --- |",
        ]
    )
    for b in backup_records:
        ds = b["dataset"]
        tm = b["timings_ms"]
        tp = b["throughput_mb_per_s"]
        non_acks = b["post_restore_non_acks"]
        md.append(
            f"| `{b['regime']}` | {ds['data_shards']} | {ds['total_live_keys']} | "
            f"`{ds['tarp_live_bytes_per_store']/1e6:.2f} / {ds['pre_backup_var_lib_hitch_bytes_max']/1e6:.2f} / {ds['backup_cut_total_bytes']/1e6:.2f}` | "
            f"`{tm['backup_create_ms']} ms ({tp['backup_create_cut_mb_per_s']} MB/s)` | "
            f"{tm['restore_isolated_boot_ms']} | "
            f"`{tm['backup_verify_container_ms']} / {tm['backup_verify_internal_rpc_ms']} ms ({tp['backup_verify_internal_cut_mb_per_s']} MB/s)` | "
            f"{tm['reopen_ingress_and_balance_ms']} | "
            f"**`{tm['total_restore_to_serving_rto_ms']} ms ({tp['restore_to_serving_store_disk_mb_per_s']} MB/s)`** | "
            f"`{non_acks['direct']} / {non_acks['gateway']}` |"
        )

    (dest_dir / "rto-summary.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    print(f"Wrote {dest_dir / 'rto-summary.json'} and {dest_dir / 'rto-summary.md'}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)

    br = sub.add_parser("backup-restore-rto")
    br.add_argument("--regime", choices=("0ms", "2ms_1ms"), required=True)
    br.add_argument("--out-dir", required=True)
    br.set_defaults(func=cmd_backup_restore_rto)

    ss = sub.add_parser("summarize-soak")
    ss.add_argument("--work-dir", required=True)
    ss.add_argument("--dest-dir", required=True)
    ss.set_defaults(func=cmd_summarize_soak)

    sr = sub.add_parser("summarize-rto")
    sr.add_argument("--work-dir", required=True)
    sr.add_argument("--dest-dir", required=True)
    sr.set_defaults(func=cmd_summarize_rto)

    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
