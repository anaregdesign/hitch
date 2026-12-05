#!/usr/bin/env python3
import base64
import collections
import json
import math
import sys
from pathlib import Path


def records(path):
    rows = collections.defaultdict(list)
    for line in Path(path).read_text().splitlines():
        if " DIAG " not in line:
            continue
        kind, raw = line.split(" DIAG ", 1)[1].split(" ", 1)
        # The Go testing logger tabs are outside the JSON payload.
        parsed = json.loads(raw)
        rows[kind].extend(parsed if kind == "sdk_timestamp" else [parsed])
    return rows


def ms(ns):
    return round(ns / 1_000_000, 3)


def samples_ns(values):
    values = sorted(values)
    if not values:
        return {"n": 0}
    return {
        "n": len(values),
        "p50_ms": ms(values[math.ceil(0.50 * len(values)) - 1]),
        "p95_ms": ms(values[math.ceil(0.95 * len(values)) - 1]),
        "max_ms": ms(values[-1]),
        "over_150_ms": sum(v > 150_000_000 for v in values),
    }


def counter_delta(pre, post):
    assert pre["Store"] == post["Store"]
    assert pre["MeasuredNS"] <= post["MeasuredNS"]
    delta = {}
    for label, after in post["Catalog"].items():
        before = pre["Catalog"].get(label, {"Count": 0, "NS": 0})
        n, ns = after["Count"] - before["Count"], after["NS"] - before["NS"]
        assert n >= 0 and ns >= 0, label
        if n:
            delta[label] = {"n": n, "sum_ms": ms(ns)}
    return delta


def analyze_probes(rows):
    result = {"arms": [], "by_mode": {}, "metric_tails": []}
    for mode in ("idle", "load"):
        subset = [r for r in rows["probe"] if r["Mode"] == mode]
        result["by_mode"][mode] = {
            **samples_ns(r["ElapsedNS"] for r in subset),
            "outcomes": dict(collections.Counter(r["Outcome"] for r in subset)),
        }
    for arm in rows["arm"]:
        subset = [r for r in rows["probe"] if r["Arm"] == arm["Arm"]]
        sdk = [r for r in rows["sdk_timestamp"] if arm["Start"] <= r["EndNS"] < arm["End"]]
        result["arms"].append({
            "arm": arm["Arm"],
            "mode": arm["Mode"],
            "probes_offered": arm["Offered"],
            "lane_completed": arm["Attempts"],
            "written_records_read_back": arm["Writes"],
            "probes": samples_ns(r["ElapsedNS"] for r in subset),
            "sdk_allocations": samples_ns(r["ElapsedNS"] for r in sdk),
            "sdk_outcomes": dict(collections.Counter(r["Outcome"] for r in sdk)),
            "per_store": {
                post["Store"]: counter_delta(pre, post) for pre, post in zip(arm["Pre"], arm["Post"], strict=True)
            },
        })
    for p in sorted(rows["probe"], key=lambda r: r["ElapsedNS"], reverse=True)[:10]:
        result["metric_tails"].append({
            "probe": p["ID"],
            "mode": p["Mode"],
            "start_ns": p["StartNS"],
            "latency_ms": ms(p["ElapsedNS"]),
            "per_store": {
                post["Store"]: counter_delta(pre, post) for pre, post in zip(p["Pre"], p["Post"], strict=True)
            },
        })
    return result


def analyze_trace(rows):
    joined = []
    for p in rows["probe"]:
        events = rows["trace"]
        acceptance = [r for r in events if r["Phase"] == "accepted" and r["Label"] == p["ID"]]
        if not acceptance and p["Outcome"] != "ok":
            joined.append({"probe": p["ID"], "outcome": p["Outcome"], "durable": "unknown"})
            continue
        accepted, = acceptance
        ident, store, term = accepted["Proposal"], accepted["Store"], accepted["Term"]

        def exact(phase):
            return [r for r in events if r["Phase"] == phase and r["Proposal"] == ident and r["Store"] == store and r["Term"] == term]

        apps, boundaries = exact("catalog_apply"), exact("save_applied")
        if not apps or not boundaries:
            assert p["Outcome"] != "ok", p["ID"]
            joined.append({"probe": p["ID"], "outcome": p["Outcome"], "durable": "unknown"})
            continue
        apply, = apps
        applied, = boundaries
        idx = apply["Last"]
        receipt = int.from_bytes(base64.b64decode(apply["Receipt"]), "big")
        assert p["Outcome"] != "ok" or receipt == p["TS"], p["ID"]
        local_append = next(r for r in exact("append_durable") if r["Last"] == idx)
        commit = next(r for r in events if r["Store"] == store and r["Phase"] == "save_ready"
                      and r["PreviousCommit"] < idx <= r["Commit"])
        acks = [r for r in events if r["Store"] == store and r["Phase"] == "app_response_received" and r["Other"] != store
                and r["Term"] == term and r["Last"] >= idx and local_append["EndNS"] <= r["BeginNS"] <= commit["BeginNS"]]
        ack = min(acks, key=lambda r: r["BeginNS"]) if acks else None
        follower = None if ack is None else next((r for r in events if r["Store"] == ack["Other"]
            and r["Phase"] == "append_durable" and r["Proposal"] == ident and r["Last"] == idx
            and local_append["EndNS"] <= r["BeginNS"] <= r["EndNS"] <= ack["BeginNS"]), None)
        assert (p["StartNS"] <= accepted["BeginNS"] <= local_append["BeginNS"] <= local_append["EndNS"]
                <= commit["BeginNS"] <= commit["EndNS"] <= apply["BeginNS"] <= apply["EndNS"] <= applied["BeginNS"] <= applied["EndNS"]), p["ID"]
        row = {
            "probe": p["ID"], "mode": p["Mode"], "outcome": p["Outcome"], "latency_ms": ms(p["ElapsedNS"]),
            "term": term, "index": idx, "start_ns": p["StartNS"], "durable_allocated_ts": receipt,
            "accept_from_start_ms": ms(accepted["BeginNS"] - p["StartNS"]),
            "leader_append_ms": ms(local_append["EndNS"] - local_append["BeginNS"]),
            "append_to_commit_ready_ms": ms(commit["BeginNS"] - local_append["EndNS"]),
            "commit_save_ready_ms": ms(commit["EndNS"] - commit["BeginNS"]),
            "catalog_apply_ms": ms(apply["EndNS"] - apply["BeginNS"]),
            "save_applied_ms": ms(applied["EndNS"] - applied["BeginNS"]),
            "ack_voter": None if ack is None else ack["Other"],
            "follower_append_ms": None if follower is None else ms(follower["EndNS"] - follower["BeginNS"]),
            "follower_end_to_accepted_ack_ms": None if follower is None else ms(ack["BeginNS"] - follower["EndNS"]),
        }
        joined.append(row)
    return sorted(joined, key=lambda r: r.get("latency_ms", -1), reverse=True)


def health(metrics, trace):
    failures = []
    for label, data, order in (("metrics", metrics, ["idle", "load", "load", "idle"]),
                               ("trace", trace, ["load", "idle"])):
        if [a["mode"] for a in data["arms"]] != order:
            failures.append(f"{label}: arm order or coverage is incomplete")
        for mode, observed in data["by_mode"].items():
            want = 16 * order.count(mode)
            if observed["outcomes"] != {"ok": want} or observed.get("p95_ms", math.inf) > 150:
                failures.append(f"{label}/{mode}: {observed}")
        for a in data["arms"]:
            want_counts = [64, 64, 2, 16] if a["mode"] == "load" else [0, 0, 0, 16]
            if a["lane_completed"] != want_counts or a["probes"].get("p95_ms", math.inf) > 150:
                failures.append(f"{label} arm {a['arm']}: insufficient load or slow probe")
            if a["mode"] == "load" and (a["written_records_read_back"] != 6
                                        or a["sdk_outcomes"] != {"ok": 4}
                                        or a["sdk_allocations"].get("p95_ms", math.inf) > 150):
                failures.append(f"{label} arm {a['arm']}: insufficient healthy SDK Catalog evidence")
    joined = trace.get("exact_trace", [])
    if len(joined) != 32 or any(r.get("durable_allocated_ts", 0) == 0
                                or r.get("ack_voter") is None
                                or r.get("follower_append_ms") is None for r in joined):
        failures.append("trace: not all probe receipts joined to a durable index and follower ACK")
    if failures:
        print("\n".join(failures))
        return 1
    print("The independent short Linux arms were healthy at 150 ms; run the unchanged three-window gate once.")
    return 0


if __name__ == "__main__":
    if sys.argv[1] == "--health":
        sys.exit(health(*(json.loads(Path(p).read_text()) for p in sys.argv[2:])))
    data = records(sys.argv[1])
    result = analyze_probes(data)
    if data["trace"]:
        result["exact_trace"] = analyze_trace(data)
    print(json.dumps(result, indent=2))
