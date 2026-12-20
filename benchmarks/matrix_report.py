"""Compare full, ordered pairs of verified matrix campaigns. Never authorize a release."""

import argparse
import collections
import json
import math
from pathlib import Path
from statistics import median

import analyze
from matrix import digest


def require(ok, why):
    if not ok:
        raise ValueError(why)


def placement(layout, n):
    """Check the complete observed placement. Equality of missing hints is not evidence."""
    before, after = layout['before'], layout['after']
    require(layout['leaders_unchanged_during_run'], 'leader changed')
    voters = sorted(before['local_leaders_by_store'])
    require(len(voters) >= 3, 'missing voters')
    for key in ('local_leaders_by_store', 'elections_by_store', 'leader_losses_by_store'):
        require(sorted(before[key]) == voters and before[key] == after[key], 'missing or changed ' + key)

    def leaders(view):
        if 'groups' in view:
            groups = view['groups']
            require(len(groups) == n + 1, 'incomplete group map')
            ids = {int(g['group_id']): g['leader_store_id'] for g in groups}
        else:
            ids = {1: view['catalog_leader_store'],
                   view['lower_shard_id']: view['lower_shard_leader_store'],
                   view['upper_shard_id']: view['upper_shard_leader_store']}
        require(set(ids) == set(range(1, n + 2)), 'missing or duplicate shard')
        counts = collections.Counter(ids.values())
        require(all(view['local_leaders_by_store'][v] == counts[int(v.split('-')[1])] for v in voters)
                and sum(view['local_leaders_by_store'].values()) == n + 1, 'unobserved leader')
        return [ids[i] for i in sorted(ids)]
    left, right = leaders(before), leaders(after)
    require(left == right, 'unstable group placement')
    return left


def stage_counts(item):
    data = item['counters']

    def total(metric, **tags):
        return sum(row['delta'] for row in data
                   if row['labels'].get('job') == 'hitch-store'
                   and row['labels']['__name__'] == metric
                   and all(row['labels'].get(k) == v for k, v in tags.items()))

    events = item['workload'].get('sdk_events', {})
    ages = [g['max'] for g in item['gauges']
            if g['labels']['__name__'] == 'hitch_store_persistence_oldest_seconds']
    # Old Direct captures contain only 1PC retry advice. Gateway clients
    # cannot see the server's coordination attempts.
    observed = item['workload'].get('sdk_retry_events_observed', False)

    def retries(prefix):
        if not observed:
            return None
        return sum(sum(event['outcomes'].values()) for name, event in events.items()
                   if name.startswith(prefix + '/'))

    prewrite = collections.Counter()
    prechecks = collections.Counter()
    reasons = collections.Counter()
    for row in data:
        labels = row['labels']
        if labels.get('job') != 'hitch-store':
            continue
        if labels['__name__'] == 'hitch_store_prewrite_rejected_total':
            prewrite[labels['role'] + '/' + labels['reason']] += row['delta']
        if labels['__name__'] == 'hitch_store_apply_precheck_total':
            prechecks[labels['outcome']] += row['delta']
        if labels['__name__'] == 'hitch_store_write_backlog_rejected_by_reason_total':
            reasons[labels['reasons']] += row['delta']
    rejected = total('hitch_store_rpc_requests_total', operation='prewrite', outcome='resource_exhausted')
    # Legacy captures predate the reason counter. Never infer the cause
    # from global admission counters which include non-Prewrite work.
    if prewrite:
        require(sum(prewrite.values()) == rejected, 'inconsistent Prewrite rejection counts')
    elif rejected:
        prewrite['unattributed'] = rejected
    return dict(prewrite_rejections=dict(prewrite), apply_prechecks=dict(prechecks),
                backlog_reasons=dict(reasons), oldest_persistence_s=max(ages, default=None),
                backlog_rejected=total('hitch_store_write_backlog_rejected_total'),
                disk_rejected=total('hitch_store_write_disk_rejected_total'),
                store_cpu_seconds=total('process_cpu_seconds_total'),
                store_write_bytes=total('hitch_store_disk_written_bytes_total'),
                rpc=total('hitch_store_rpc_requests_total'),
                timestamp_rpc=sum(total('hitch_store_rpc_requests_total', operation=op)
                                  for op in ('allocate_timestamp', 'allocate_one_phase_timestamps')),
                local_timestamps=total('hitch_store_one_phase_local_timestamps_total'),
                wal_syncs=total('hitch_store_wal_sync_duration_seconds_count'),
                data_quorum=total('hitch_store_raft_proposal_duration_seconds_count',
                                  group='data', phase='quorum'),
                data_quorum_seconds=total('hitch_store_raft_proposal_duration_seconds_sum',
                                          group='data', phase='quorum'),
                transaction_retries=retries('transaction_retry'),
                store_rpc_retries=retries('store_rpc_retry'),
                retry_advice=sum(e['outcomes'].get('retry', 0) for k, e in events.items()
                                 if k.startswith('store_rpc/')) if events else None,
                route_cache=events.get('route_cache/', {}).get('outcomes', {}))


def check_latency(quantiles):
    seq = [quantiles[k] for k in ('p50', 'p95', 'p99', 'p999', 'max')]
    require(seq == sorted(seq) and all(math.isfinite(v) and v > 0 for v in seq), 'bad tails')


def summarize(item, row, repeat):
    w = item['workload']
    expected = dict(row)
    for key in ('cold', 'groups'):
        if not expected.get(key):
            expected.pop(key, None)
    require(w['suite'] == 'matrix' and w['profile'] == row['name'] and
            w['matrix'] == expected and w['workers'] == row['workers'] and
            w.get('offer_rate', 0) == row['offer_rate'] and w['repetition'] == repeat,
            'matrix identity or order mismatch')
    analyze.check_offers(w)
    require(analyze.check_commit_paths(w, item['counters']) == item['commit_path_counts'],
            'inconsistent commit paths')
    if w['path'] == 'gateway':
        require(analyze.check_gateway_rpcs(w, item['counters']) == item['gateway_rpc_accounting'],
                'inconsistent gateway requests')
    write = f"matrix_{row['mutation']}_{min(2, row['shards'])}pc"
    mix = {'matrix_get': row['read_percent'] - row['scan_percent'],
           'matrix_scan': row['scan_percent'], write: 100 - row['read_percent']}
    planned = [{'operation': k, 'percent': v} for k, v in mix.items() if v]
    require(w['mix_percent'] == planned and
            all(mix.get(k) for k in w['operations']), 'incorrect operation mix')
    counters = [w[k] for k in ('offered', 'attempted', 'skipped_busy', 'skipped_late')]
    totals = collections.Counter()
    writes = 0
    for name, op in w['operations'].items():
        counts = op['outcomes']
        counters.extend([op['offered'], op['attempted'], op['successful'], *counts.values()])
        require(op['successful'] == counts.get('ok', 0), 'false successful count')
        # Older captures have only all-attempt and successful latency.
        if 'outcome_latency_ms' in op:
            tails = op['outcome_latency_ms']
            require(set(tails) == {k for k, v in counts.items() if v}, 'incomplete outcome latency')
            require(tails.get('ok') == op.get('successful_latency_ms'), 'inconsistent successful latency')
            for quantiles in tails.values():
                check_latency(quantiles)
        if name.endswith(('_1pc', '_2pc')):
            writes += op['successful']
            if row['mutation'] == 'reject':
                require(op['successful'] == 0, 'failed guard reported applied')
        if counts.get('condition_failed'):
            require(name == write and row['mutation'] in ('cas', 'reject'),
                    'unexpected failed guard')
        totals.update(counts)
    require(all(type(x) is int and x >= 0 for x in counters), 'invalid count')
    require(w['attempted'] > 0 and not w['limited_workers'], 'empty or capped trial')
    duration = w['requested_duration_ms']
    elapsed = w['elapsed_ms']
    require(duration > 0 and math.isfinite(elapsed) and elapsed > 0, 'bad duration')
    if row['offer_rate']:
        require(w['offered'] == duration * row['offer_rate'] // 1000 and
                w.get('scheduled_latency_ms'), 'incomplete schedule')
    if 'delete_state' in row:
        require(row['delete_state'] in ('present', 'absent') and row['mutation'] == 'delete' and
                row['keys'] == row['shards'] == 1 and row['distribution'] == 'sequential' and
                row['read_percent'] == 0 and row['offer_rate'] > 0 and
                w['offered'] <= (row.get('groups') or 2) * row['records'], 'uncontrolled Delete schedule')
    successful = totals['ok']
    quantiles = w.get('successful_latency_ms', {})
    if successful:
        check_latency(quantiles)
    return dict(profile=w['profile'], repetition=repeat, planned_rate=row['offer_rate'],
                started_unix_ms=w['started_unix_ms'],
                offered=w['offered'], skipped_busy=w['skipped_busy'], skipped_late=w['skipped_late'],
                attempted=w['attempted'], successes=successful, write_acks=writes, outcomes=dict(totals),
                unexpected=w['attempted'] - successful - totals['condition_failed'],
                successes_s=successful * 1000 / elapsed, write_acks_s=writes * 1000 / elapsed,
                duration_ms=duration, elapsed_ms=elapsed, success_ms=quantiles,
                all_ms=w['all_latency_ms'], scheduled_ms=w.get('scheduled_latency_ms'),
                operations=w['operations'], stages=stage_counts(item))


def read_arm(root, rows, repeats):
    def read(name):
        return json.loads((root / name).read_text())

    require((root / 'driver-exit-status.txt').read_text().strip() == '0', 'driver failure')
    require(not read('invalid-windows.json'), 'invalid windows in ' + str(root))
    require(read('plan.json') == rows, 'different frozen plan')
    config, end = analyze.read_workload_metadata(root / 'workloads.log')
    require(config and end and end.get('changed') is False and config['repetitions'] == repeats
            and config['data_mode'] == 'seed-and-run', 'missing or changed driver layout')
    layout = read('leader-layout.json')
    leaders = placement(layout, rows[0].get('groups') or 2)
    env = (root / 'environment.txt').read_text().splitlines()
    settings = [line for line in env if line.startswith('suite=matrix ')]
    require(len(settings) == 1, 'missing fixture details')
    windows = read('windows.json')
    raw, _ = analyze.read_workload_log(root / 'workloads.log')
    require(raw == [item['workload'] for item in windows], 'raw/collected windows disagree')
    require(len(windows) == len(rows) * repeats, 'incomplete campaign')
    summaries = []
    for i, item in enumerate(windows):
        w = item['workload']
        require(w['path'] == config['path'] and w['clock_domain'] and
                w['requested_duration_ms'] == config['duration_ms']
                and w['quiet_ms'] == config['quiet_ms'], 'changed window conditions')
        summaries.append(summarize(item, rows[i % len(rows)], i // len(rows) + 1))
    policy = {}
    if (root / 'matrix-policy.json').is_file():
        policy = read('matrix-policy.json')
        require(isinstance(policy.get('peer_policy'), str) and type(policy.get('check_before_propose')) is bool,
                'incomplete matrix policy')
    for window in summaries:
        window['check_before_propose'] = policy.get('check_before_propose')
    resources = [s for s in env if ' CPUs | ' in s and ' bytes' in s]
    require(len(resources) == 1, 'missing Docker resource description')
    fixture = dict(resources=resources[0], peer_policy=policy.get('peer_policy'), matrix=digest(rows), leaders=leaders, settings=settings[0],
                   latency=layout['simulated_latency'], path=config['path'],
                   duration_ms=config['duration_ms'], quiet_ms=config['quiet_ms'],
                   clock_domains=[x['workload']['clock_domain'] for x in windows])
    return fixture, summaries


def assess(left, right, operation=None, outcome='ok'):
    def observed(sample):
        if operation is None:
            return sample['offered'], sample['attempted'], sample['success_ms'] if sample['successes'] else None
        op = sample['operations'].get(operation, {})
        if outcome == 'ok':
            latency = op.get('successful_latency_ms') if op.get('successful') else None
        else:
            latency = op.get('outcome_latency_ms', {}).get(outcome)
        return op.get('offered', 0), op.get('attempted', 0), latency

    offered, attempted, base = observed(left)
    other_offered, other_attempted, candidate = observed(right)
    if (not left['planned_rate'] or left['planned_rate'] != right['planned_rate'] or offered != other_offered
            or attempted != other_attempted or left['unexpected'] or right['unexpected'] or not base or not candidate):
        return 'unmatched'
    # Use nanoseconds to implement the strict relative boundary without
    # binary floating-point tie breaking at +5%.
    a, b = [round(q['p99'] * 1_000_000) for q in (base, candidate)]
    if 100 * b > 105 * a:
        return 'investigate'
    if attempted < offered:
        return 'skipped'
    return 'clear'


def operation_tails(left, right, outcome='ok'):
    # An aggregate read-heavy p99 can conceal a regression in writes.
    return {name: assess(left, right, name, outcome)
            for name in sorted(left['operations'].keys() | right['operations'].keys())
            if outcome == 'ok' or name.startswith(('matrix_cas_', 'matrix_reject_'))}


def operation_delivery(left, right):
    """Compare observed fractions at fixed input even when one arm dropped work."""
    def fractions(op):
        successes, attempted, offered = op['successful'], op['attempted'], op['offered']
        return dict(success_per_attempt=successes / attempted if attempted else None,
                    success_per_offer=successes / offered if offered else None,
                    attempt_per_offer=attempted / offered if offered else None,
                    skipped=offered - attempted)

    def change(a, b, matched):
        if not matched or a is None or b is None:
            return 'unmatched'
        return 'lower' if b < a else 'higher' if b > a else 'same'

    result = {}
    empty = dict(successful=0, attempted=0, offered=0)
    for name in sorted(left['operations'].keys() | right['operations'].keys()):
        a, b = (sample['operations'].get(name, empty) for sample in (left, right))
        matched = (left['planned_rate'] == right['planned_rate'] > 0 and a['offered'] == b['offered'] > 0)
        base, candidate = fractions(a), fractions(b)
        result[name] = dict(baseline=base, candidate=candidate,
                            changes={k: change(v, candidate[k], matched) for k, v in base.items()})
    return result


def compare(rows, pairs, repeats, trials):
    require(len(pairs) == trials, 'expected one complete pair per planned trial')
    require(rows and pairs and repeats > 0, 'empty plan or comparison')
    require(len(set(row['name'] for row in rows)) == len(rows), 'duplicate case')
    fixture = None
    prechecks = {}
    used = set()
    seen_windows = set()
    results = []
    for a, b in pairs:
        arms = []
        for role, path in (('baseline', a), ('candidate', b)):
            require(path.resolve() not in used, 'capture reused')
            used.add(path.resolve())
            current, values = read_arm(path, rows, repeats)
            for window in values:
                # A deliberate precheck control may differ between arms, but
                # mixing settings within one arm invalidates paired evidence.
                setting = window.get('check_before_propose')
                require(prechecks.setdefault(role, setting) is setting, 'changed precheck setting for ' + role)
                stamp = window['started_unix_ms']
                require(stamp not in seen_windows, 'window reused across captures')
                seen_windows.add(stamp)
            if fixture is None:
                fixture = current
            require(current == fixture, 'mismatched fixtures')
            arms.append(values)
        results.append(dict(baseline=str(a), candidate=str(b), windows=[
            dict(baseline=x, candidate=y, tail_check=assess(x, y), operation_tails=operation_tails(x, y),
                 condition_failed_tails=operation_tails(x, y, 'condition_failed'),
                 operation_delivery=operation_delivery(x, y))
            for x, y in zip(*arms)]))
    summary = []
    for index, row in enumerate(rows):
        cases = [w for pair in results for w in pair['windows'][index::len(rows)]]
        changes = [100 * (w['candidate']['successes_s'] / w['baseline']['successes_s'] - 1)
                   for w in cases if w['baseline']['successes']]

        def counts(samples):
            # A rare operation may have no offers in one repetition.
            return {name: dict(collections.Counter(s.get(name, 'unmatched') for s in samples))
                    for name in sorted(set().union(*samples))}

        tails = counts([case['operation_tails'] for case in cases])
        delivery = {name: counts([case['operation_delivery'].get(name, {}).get('changes', {}) for case in cases])
                    for name in tails}
        summary.append(dict(profile=row['name'],
                            operation_tails=tails,
                            condition_failed_tails=counts([case['condition_failed_tails'] for case in cases]),
                            operation_delivery=delivery,
                            paired_success_rate_change_pct=changes,
                            median_pct=median(changes) if len(changes) == len(cases) else None,
                            tails=dict(collections.Counter(w['tail_check'] for w in cases))))
        if row['mutation'] == 'delete':
            summary[-1]['delete_state'] = row.get('delete_state', 'uncontrolled')
    return dict(fixture=fixture, check_before_propose=prechecks, pairs=results, summary=summary)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('plan', type=Path)
    cli.add_argument('--pair', type=Path, nargs=2, required=True, action='append',
                     metavar=('BASE', 'CANDIDATE'))
    cli.add_argument('--trials', type=int, required=True, help='number of predeclared fixture pairs')
    cli.add_argument('--repeats', type=int, default=1)
    args = cli.parse_args()
    try:
        result = compare(json.loads(args.plan.read_text()), args.pair, args.repeats, args.trials)
    except (OSError, KeyError, ValueError, TypeError) as error:
        cli.error(str(error))
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == '__main__':
    main()
