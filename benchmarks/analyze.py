#!/usr/bin/env python3
"""Verify and collect raw Prometheus samples for SDK benchmark windows."""

import argparse
import base64
from bisect import bisect_left, bisect_right
import gzip
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler


OPENER = build_opener(ProxyHandler({}))
STORE_TARGETS = tuple(('hitch-store', f'store-{i}:8443') for i in (1, 2, 3))
CONFIG_MARKER = 'HITCH_WORKLOAD_CONFIG '
WINDOW_MARKER = 'HITCH_WORKLOAD_WINDOW '
LAYOUT_MARKER = 'HITCH_WORKLOAD_LAYOUT '
READBACK_MARKER = 'HITCH_WORKLOAD_READBACK_START '
SCALEOUT_VERIFY_MARKER = 'HITCH_SCALEOUT_VERIFICATION '
COUNTER_SUFFIXES = ('_total', '_bucket', '_count', '_sum')


def api(base, endpoint, **params):
    suffix = '?' + urlencode(params) if params else ''
    with OPENER.open(f'{base}/api/v1/{endpoint}{suffix}', timeout=30) as response:
        payload = json.load(response)
    if payload.get('status') != 'success':
        raise ValueError(payload)
    return payload['data']


def write_json(path, payload):
    path.write_text(json.dumps(payload, indent=2) + '\n')


def target_of(labels):
    return labels.get('job'), labels.get('instance')


def expected_targets(path, results):
    if path not in ('direct', 'gateway'):
        raise ValueError(f'unknown client path: {path}')
    inventory = results / 'targets.json'
    if not inventory.exists():
        return set(STORE_TARGETS) | ({('hitch-gateway', f'gateway-{i}:8443') for i in (1, 2)}
                                     if path == 'gateway' else set())
    targets = json.loads(inventory.read_text())
    minimums = {'hitch-store': 3}
    if path == 'gateway':
        minimums['hitch-gateway'] = 1
    if not isinstance(targets, dict) or targets.keys() != minimums.keys():
        raise ValueError(f'targets.json for {path} must contain exactly {", ".join(minimums)}')
    expected = set()
    for job, minimum in minimums.items():
        instances = targets[job]
        if (not isinstance(instances, list) or len(instances) < minimum or
                any(not isinstance(instance, str) or not instance.strip() or instance != instance.strip()
                    for instance in instances) or len(set(instances)) != len(instances)):
            raise ValueError(f'targets.json must list at least {minimum} distinct {job} instance labels')
        expected.update((job, instance) for instance in instances)
    return expected


def check_targets(base, results, path, timeout=30):
    expected = expected_targets(path, results)
    end = time.monotonic() + timeout
    while True:
        try:
            targets = api(base, 'targets', state='active')['activeTargets']
            observed = {target_of(target['labels']) for target in targets if target['health'] == 'up'}
            if len(targets) == len(expected) and observed == expected:
                write_json(results / 'targets-ready.json', targets)
                return
            last = [(target['scrapeUrl'], target['health'], target['lastError']) for target in targets]
        except (URLError, TimeoutError) as error:
            last = str(error)
        if time.monotonic() >= end:
            raise ValueError(f'{path} authenticated scrape targets did not become ready: {last}')
        time.sleep(0.5)


def read_workload_log(path):
    windows = []
    readback_ms = None
    for line in path.read_text().splitlines():
        if WINDOW_MARKER in line:
            windows.append(json.loads(line.split(WINDOW_MARKER, 1)[1]))
        elif READBACK_MARKER in line:
            if readback_ms is not None:
                raise ValueError('workload log contains multiple readback starts')
            readback_ms = json.loads(line.split(READBACK_MARKER, 1)[1])['started_unix_ms']
            if not isinstance(readback_ms, int):
                raise ValueError('invalid workload readback start')
    if not windows:
        raise ValueError('workload log contains no benchmark windows')
    if readback_ms is not None and readback_ms <= windows[-1]['ended_unix_ms']:
        raise ValueError('receipt readback must start after the last workload window')
    return windows, readback_ms


def server_offset(base):
    samples = []
    for _ in range(3):
        before = time.time()
        remote = float(api(base, 'query', query='time()')['result'][1])
        after = time.time()
        samples.append((after - before, remote - (before + after) / 2))
    return min(samples)


def index(series):
    times, values = zip(*((float(ts), float(value)) for ts, value in series['values']))
    return series['metric'], times, values


def summarize_window(window, following, offset, indexed, health, scrape_durations, expected):
    start = window['started_unix_ms'] / 1000 + offset
    end = window['ended_unix_ms'] / 1000 + offset
    next_start = following['started_unix_ms'] / 1000 + offset if following else math.inf
    if end <= start or next_start < end + 1.5:
        raise ValueError(f'workload windows need a quiet interval: {window}')

    boundaries = {}
    path = window.get('path', 'gateway')
    for target in sorted(expected):
        _, stamps, values = health[target]
        # Prometheus stamps the sample at scrape start. The baseline scrape
        # must finish before traffic starts, with room for clock alignment.
        duration = scrape_durations[target]
        left = bisect_right(stamps, start - 0.05) - 1
        while left >= 0 and stamps[left] + duration[stamps[left]] >= start - 0.05:
            left -= 1
        right = bisect_left(stamps, end + 0.05)
        if (left < 0 or right >= len(stamps) or right <= left or
                stamps[left] < start - 2 or stamps[right] >= min(next_start, end + 2) or
                any(value != 1 for value in values[left:right + 1]) or
                any(b - a > 1.75 for a, b in zip(stamps[left:right], stamps[left + 1:right + 1]))):
            raise ValueError(f'{target} lacks continuous healthy scrapes around {window["profile"]}')
        boundaries[target] = (stamps[left], stamps[right])

    deltas, gauges = [], []
    for labels, stamps, values in indexed:
        name = labels['__name__']
        target = target_of(labels)
        if target not in boundaries or name == 'up':
            continue
        before, after = boundaries[target]
        if name.endswith(COUNTER_SUFFIXES):
            left = bisect_right(stamps, before) - 1
            right = bisect_right(stamps, after) - 1
            if right < 0 or stamps[right] != after:
                continue
            if left >= 0 and stamps[left] == before:
                previous = values[left]
                observed = values[left:right + 1]
            else:
                # Series was not exported at the healthy baseline scrape `before`
                # (lazily initialized on first observation in `(before, after]`,
                # including after a prior-window target restart).
                first_in_window = bisect_left(stamps, before)
                previous = 0
                observed = [0, *values[first_in_window:right + 1]]
            if any(second < first for first, second in zip(observed, observed[1:])):
                raise ValueError(f'counter reset in {window["profile"]}: {labels}')
            delta = values[right] - previous
            if delta:
                deltas.append({'labels': labels, 'delta': delta})
        else:
            left = bisect_left(stamps, before)
            right = bisect_right(stamps, after)
            observed = [value for value in values[left:right] if math.isfinite(value)]
            if observed:
                gauges.append({'labels': labels, 'min': min(observed),
                               'median': statistics.median(observed), 'max': max(observed)})

    check_histograms(deltas)
    check_offers(window)
    return {
        'workload': window,
        'scrapes': [{'job': job, 'instance': instance, 'before': bounds[0], 'after': bounds[1],
                     'before_duration_seconds': scrape_durations[job, instance][bounds[0]]}
                    for (job, instance), bounds in boundaries.items()],
        'gateway_rpc_accounting': check_gateway_rpcs(window, deltas) if path == 'gateway' else None,
        'commit_path_counts': check_commit_paths(window, deltas),
        'counters': deltas,
        'gauges': gauges,
    }


def check_histograms(deltas):
    def key(labels):
        return tuple(sorted((name, value) for name, value in labels.items() if name != 'le'))

    counts, buckets = {}, {}
    for row in deltas:
        labels = row['labels']
        name = labels['__name__']
        if name.endswith('_count'):
            counts[key(labels)] = row['delta']
        elif name.endswith('_bucket') and labels.get('le') == '+Inf':
            count_labels = dict(labels, __name__=name.removesuffix('_bucket') + '_count')
            buckets[key(count_labels)] = row['delta']
    for labels in counts.keys() | buckets.keys():
        if counts.get(labels) != buckets.get(labels):
            raise ValueError(f'histogram count differs from the +Inf bucket: {dict(labels)}')


def check_gateway_rpcs(window, deltas):
    def counts(name, dimensions):
        result = {}
        for row in deltas:
            labels = row['labels']
            if labels['__name__'] == name:
                group = tuple(labels[dimension] for dimension in dimensions)
                result[group] = result.get(group, 0) + int(row['delta'])
        return result

    requests = counts('hitch_gateway_rpc_requests_total', ('method',))
    if requests != counts('hitch_gateway_rpc_duration_seconds_count', ('method',)):
        raise ValueError(f'Gateway request and duration counters differ: {window["profile"]}')
    dimensions = ('operation', 'outcome')
    if counts('hitch_gateway_store_rpc_requests_total', dimensions) != counts(
            'hitch_gateway_store_rpc_duration_seconds_count', dimensions):
        raise ValueError(f'Gateway Store RPC and duration counters differ: {window["profile"]}')
    requests = {method: count for (method,), count in requests.items()}
    accounting = {}
    for method in sorted(window['rpc'].keys() | requests.keys()):
        sdk = window['rpc'].get(method, {})
        attempted = sdk.get('attempted', 0)
        successful = sdk.get('successful', 0)
        seen = requests.get(method, 0)
        if seen < successful or attempted == 0:
            raise ValueError(f'Gateway traffic cannot account for SDK {method}: {window["profile"]}')
        if method == 'Apply' and seen > attempted:
            raise ValueError(f'Gateway observed more than one Apply per SDK call: {window["profile"]}')
        # SDK reads may retry and transport failures can occur before a Gateway
        # sees a request. Keep both counts so such windows remain diagnosable.
        accounting[method] = {'sdk_calls': attempted, 'gateway_requests': seen}
    return accounting


def check_offers(window):
    if 'path' not in window:  # Older captures only report aggregate offers.
        return
    counts = window['operations'].values()
    if (sum(stat['offered'] for stat in counts) != window['offered'] or
            sum(stat['attempted'] for stat in counts) != window['attempted'] or
            window['attempted'] + window['skipped_busy'] + window['skipped_late'] != window['offered'] or
            any(stat['successful'] > stat['attempted'] or stat['attempted'] > stat['offered'] or
                sum(stat['outcomes'].values()) != stat['attempted'] for stat in counts)):
        raise ValueError(f'Offer accounting mismatch: {window["profile"]}')


def check_commit_paths(window, deltas):
    path = window.get('path', 'gateway')
    if path == 'direct':
        events = window.get('sdk_events')
        if not events:
            raise ValueError(f'SDK observation missing: {window["profile"]}')
        paths = {name.split('/', 1)[1]: sample['outcomes'] for name, sample in events.items()
                 if name.startswith('apply/')}
    else:
        paths = {}
        for row in deltas:
            labels = row['labels']
            if labels['__name__'] == 'hitch_gateway_apply_total':
                outcomes = paths.setdefault(labels['mode'], {})
                outcome = labels['outcome']
                outcomes[outcome] = outcomes.get(outcome, 0) + int(row['delta'])
    for mode in ('1pc', '2pc'):
        successful = sum(stat['successful'] for name, stat in window['operations'].items() if name.endswith('_' + mode))
        uncertain = sum(
            stat['outcomes'].get('unknown_commit', 0) + stat['outcomes'].get('deadline_exceeded', 0)
            for name, stat in window['operations'].items() if name.endswith('_' + mode)
        )
        observed = paths.get(mode, {}).get('ok', 0)
        if observed < successful or observed > successful + uncertain:
            raise ValueError(f'{mode} client and {path} instrumentation counts differ: {window["profile"]}')
    if window['profile'] in ('reservation-1pc', 'reservation-2pc', 'reservation-2pc-primary-group') and len(paths) != 1:
        raise ValueError(f'reservation control used unexpected commit paths: {window["profile"]}')
    return paths


def offers_writes(window):
    return any(offer['operation'].endswith(('_1pc', '_2pc')) for offer in window['mix_percent'])


def summarize_intent_drain(end, cutoff, intents, health, scrape_durations, stores):
    # A scrape can see a follower before its local cleanup applies. Confirm
    # zero on all replicas with two successive observations per instance.
    confirmed, observed_until = [], []
    for target in stores:
        stamps, values = intents[target]
        _, health_stamps, health_values = health[target]
        up = dict(zip(health_stamps, health_values))
        durations = scrape_durations[target]
        samples = [(stamp, value) for stamp, value in zip(stamps, values)
                   if stamp > end + 0.05 and up.get(stamp) == 1
                   and stamp + durations[stamp] < cutoff - 0.05]
        settled, previous = None, None
        for stamp, value in samples:
            if value != 0 or (previous is not None and stamp - previous > 1.75):
                settled, previous = None, None
            if value == 0:
                if previous is not None and settled is None:
                    settled = previous
                previous = stamp
        confirmed.append(settled)
        observed_until.append(samples[-1][0] if samples else end)
    return {
        'confirmed_zero_seconds': (round(max(confirmed) - end, 3)
                                   if all(stamp is not None for stamp in confirmed) else None),
        'observed_after_workload_seconds': round(min(observed_until) - end, 3),
    }


def collect(base, results, allow_partial=False):
    windows, readback_ms = read_workload_log(results / 'workloads.log')
    rtt, server_from_host = server_offset(base)
    offset = 0 if windows[0].get('clock_domain') == 'compose_vm' else server_from_host
    duration = math.ceil(time.time() + server_from_host - offset - windows[0]['started_unix_ms'] / 1000 + 12)
    query = ('{__name__=~"hitch_.*|up|scrape_duration_seconds|scrape_samples_scraped'
             '|process_cpu_seconds_total"}')
    data = api(base, 'query', query=f'{query}[{duration}s]')
    if data['resultType'] != 'matrix':
        raise ValueError('expected raw scraped sample matrix from Prometheus')
    with gzip.open(results / 'prometheus-samples.json.gz', 'wt') as file:
        json.dump({'query': query, 'clock_rtt_seconds': rtt, 'clock_offset_seconds': offset,
                   'data': data}, file, separators=(',', ':'))
    summarize(results, windows, data, rtt, offset, allow_partial=allow_partial, readback_ms=readback_ms)


def summarize(results, windows, data, rtt, offset, allow_partial=False, readback_ms=None):
    if rtt >= 0.05:
        raise ValueError(f'Prometheus clock alignment query took {rtt:.3f} seconds')
    indexed = [index(series) for series in data['result'] if series['values']]
    health = {target_of(labels): (labels, stamps, values) for labels, stamps, values in indexed
              if labels['__name__'] == 'up'}
    durations = {target_of(labels): dict(zip(stamps, values)) for labels, stamps, values in indexed
                 if labels['__name__'] == 'scrape_duration_seconds'}
    streams = {(window.get('path', 'gateway'), window.get('clock_domain')) for window in windows}
    if len(streams) != 1:
        raise ValueError('Do not pool different client paths or clock domains in one capture')
    path, _ = streams.pop()
    expected = expected_targets(path, results)
    stores = sorted(target for target in expected if target[0] == 'hitch-store')
    if not expected <= health.keys() & durations.keys():
        raise ValueError(f'Prometheus did not record scrape health and duration for all {len(expected)} targets')
    measured, invalid = {}, []
    for i, window in enumerate(windows):
        following = windows[i + 1] if i + 1 < len(windows) else None
        try:
            measured[i] = summarize_window(window, following, offset, indexed, health, durations, expected)
        except ValueError as error:
            invalid.append({'window': i + 1, 'profile': window['profile'],
                            'repetition': window['repetition'], 'error': str(error)})
    intents = {target_of(labels): (stamps, values) for labels, stamps, values in indexed
               if labels['__name__'] == 'hitch_store_unresolved_intents'}
    if not all(target in intents for target in stores):
        raise ValueError('Prometheus did not record the unresolved intent gauge on every Store')
    next_write = math.inf if readback_ms is None else readback_ms / 1000 + offset
    for i, window in reversed(list(enumerate(windows))):
        if offers_writes(window):
            if i in measured and any(offer['operation'].endswith('_2pc') for offer in window['mix_percent']):
                end = window['ended_unix_ms'] / 1000 + offset
                measured[i]['intent_drain'] = summarize_intent_drain(end, next_write, intents, health, durations, stores)
            next_write = window['started_unix_ms'] / 1000 + offset
    measured_list = list(measured.values())
    write_json(results / 'windows.json', measured_list)
    write_json(results / 'invalid-windows.json', invalid)
    print(f'Verified {len(measured)} of {len(windows)} {path} windows with {len(expected)} live Prometheus targets.')
    if invalid and (not allow_partial or not measured):
        profiles = ', '.join(f'{window["profile"]}#{window["repetition"]}' for window in invalid)
        raise ValueError(f'Invalid Prometheus windows: {profiles}. See invalid-windows.json.')
    if measured_list and any(is_crud_window(item['workload']) for item in measured_list):
        write_crud_artifacts(results, measured_list)


def is_crud_window(window):
    return window.get('suite') in ('matrix', 'crud', 'crud-mixed', 'crud-openloop', 'scaleout', 'capacity') or bool(window.get('crud_category'))


def read_workload_metadata(path):
    config = None
    layout = None
    if not path.exists():
        return config, layout
    for line in path.read_text().splitlines():
        if CONFIG_MARKER in line:
            config = json.loads(line.split(CONFIG_MARKER, 1)[1])
        elif LAYOUT_MARKER in line:
            layout = json.loads(line.split(LAYOUT_MARKER, 1)[1])
    return config, layout


def read_scaleout_verification(path):
    verification = None
    if not path.exists():
        return verification
    for line in path.read_text().splitlines():
        if SCALEOUT_VERIFY_MARKER in line:
            verification = json.loads(line.split(SCALEOUT_VERIFY_MARKER, 1)[1])
    return verification


def _histogram_delta_by_instance(counters, metric_prefix, match_fn=None):
    sum_name = metric_prefix + '_sum'
    count_name = metric_prefix + '_count'
    grouped = {}
    for row in counters:
        labels = row['labels']
        name = labels.get('__name__')
        if name not in (sum_name, count_name):
            continue
        if match_fn is not None and not match_fn(labels):
            continue
        inst = labels.get('instance') or 'unknown'
        bucket = grouped.setdefault(inst, {'count': 0, 'sum_seconds': 0.0})
        if name == sum_name:
            bucket['sum_seconds'] += float(row['delta'])
        else:
            bucket['count'] += int(round(float(row['delta'])))
    out = {}
    for inst in sorted(grouped):
        cnt = grouped[inst]['count']
        tot = grouped[inst]['sum_seconds']
        out[inst] = {
            'count': cnt,
            'sum_seconds': round(tot, 6),
            'mean_ms': round(1000.0 * tot / cnt, 4) if cnt > 0 else None,
        }
    return out


def _histogram_delta(counters, metric_prefix, match_fn=None):
    total_sum = 0.0
    total_count = 0
    sum_name = metric_prefix + '_sum'
    count_name = metric_prefix + '_count'
    for row in counters:
        labels = row['labels']
        name = labels.get('__name__')
        if name not in (sum_name, count_name):
            continue
        if match_fn is not None and not match_fn(labels):
            continue
        if name == sum_name:
            total_sum += float(row['delta'])
        else:
            total_count += int(round(float(row['delta'])))
    mean_ms = round(1000.0 * total_sum / total_count, 4) if total_count > 0 else None
    return {'count': total_count, 'sum_seconds': round(total_sum, 6), 'mean_ms': mean_ms}


def _counter_delta(counters, metric_name, match_fn=None):
    total = 0.0
    for row in counters:
        labels = row['labels']
        if labels.get('__name__') != metric_name:
            continue
        if match_fn is not None and not match_fn(labels):
            continue
        total += float(row['delta'])
    return int(round(total))


def extract_prometheus_stages(measured_window):
    counters = measured_window.get('counters', [])
    gauges = measured_window.get('gauges', [])

    catalog_commit = _histogram_delta(
        counters, 'hitch_store_raft_proposal_duration_seconds',
        lambda lb: lb.get('group') == 'catalog' and lb.get('phase') == 'commit',
    )
    data_commit = _histogram_delta(
        counters, 'hitch_store_raft_proposal_duration_seconds',
        lambda lb: lb.get('group') == 'data' and lb.get('phase') == 'commit',
    )
    tso_all = _histogram_delta(
        counters, 'hitch_store_timestamp_duration_seconds',
        lambda lb: lb.get('outcome') == 'ok',
    )
    tso_local = _histogram_delta(
        counters, 'hitch_store_timestamp_duration_seconds',
        lambda lb: lb.get('path') == 'local' and lb.get('outcome') == 'ok',
    )
    tso_peer = _histogram_delta(
        counters, 'hitch_store_timestamp_duration_seconds',
        lambda lb: lb.get('path') == 'peer' and lb.get('outcome') == 'ok',
    )
    read_fence = _histogram_delta(
        counters, 'hitch_store_read_fence_duration_seconds',
        lambda lb: lb.get('outcome') == 'ok',
    )
    read_barrier = _histogram_delta(
        counters, 'hitch_store_read_barrier_duration_seconds',
        lambda lb: lb.get('outcome') == 'ok',
    )
    wal_journal = _histogram_delta(
        counters, 'hitch_store_tarp_commit_duration_seconds',
        lambda lb: lb.get('database') == 'journal' and lb.get('phase') == 'data_sync' and lb.get('outcome') == 'committed',
    )
    wal_catalog_journal = _histogram_delta(
        counters, 'hitch_store_tarp_commit_duration_seconds',
        lambda lb: (lb.get('group') == 'catalog' and lb.get('database') == 'journal'
                    and lb.get('phase') == 'data_sync' and lb.get('outcome') == 'committed'),
    )
    wal_data_journal = _histogram_delta(
        counters, 'hitch_store_tarp_commit_duration_seconds',
        lambda lb: (lb.get('group') == 'data' and lb.get('database') == 'journal'
                    and lb.get('phase') == 'data_sync' and lb.get('outcome') == 'committed'),
    )
    wal_state = _histogram_delta(
        counters, 'hitch_store_tarp_commit_duration_seconds',
        lambda lb: lb.get('database') == 'state' and lb.get('phase') == 'data_sync' and lb.get('outcome') == 'committed',
    )
    wal_all_sync = _histogram_delta(
        counters, 'hitch_store_tarp_commit_duration_seconds',
        lambda lb: lb.get('phase') == 'data_sync' and lb.get('outcome') == 'committed',
    )
    wal_by_store = _histogram_delta_by_instance(
        counters, 'hitch_store_tarp_commit_duration_seconds',
        lambda lb: lb.get('phase') == 'data_sync' and lb.get('outcome') == 'committed',
    )
    ready_persist = _histogram_delta(
        counters, 'hitch_store_raft_ready_persist_duration_seconds',
        lambda lb: lb.get('kind') == 'entries' and lb.get('outcome') == 'ok',
    )

    intent_gauges = [row for row in gauges if row['labels'].get('__name__') == 'hitch_store_unresolved_intents']
    max_intents = int(round(max((row['max'] for row in intent_gauges), default=0)))
    sum_median_intents = round(sum(row['median'] for row in intent_gauges), 3)
    drain = measured_window.get('intent_drain')

    return {
        'catalog_tso_commit': catalog_commit,
        'data_raft_commit': data_commit,
        'tso_allocate': {
            'count': tso_all['count'],
            'sum_seconds': tso_all['sum_seconds'],
            'mean_ms': tso_all['mean_ms'],
            'local_count': tso_local['count'],
            'local_mean_ms': tso_local['mean_ms'],
            'peer_count': tso_peer['count'],
            'peer_mean_ms': tso_peer['mean_ms'],
        },
        'read_fence': read_fence,
        'read_barrier': read_barrier,
        'read_fallbacks': _counter_delta(counters, 'hitch_store_read_fallbacks_total'),
        'store_wal_data_sync': {
            'journal_count': wal_journal['count'],
            'journal_sum_seconds': wal_journal['sum_seconds'],
            'journal_mean_ms': wal_journal['mean_ms'],
            'catalog_journal_count': wal_catalog_journal['count'],
            'catalog_journal_sum_seconds': wal_catalog_journal['sum_seconds'],
            'catalog_journal_mean_ms': wal_catalog_journal['mean_ms'],
            'data_journal_count': wal_data_journal['count'],
            'data_journal_sum_seconds': wal_data_journal['sum_seconds'],
            'data_journal_mean_ms': wal_data_journal['mean_ms'],
            'state_count': wal_state['count'],
            'state_sum_seconds': wal_state['sum_seconds'],
            'state_mean_ms': wal_state['mean_ms'],
            'total_count': wal_all_sync['count'],
            'total_sum_seconds': wal_all_sync['sum_seconds'],
            'total_mean_ms': wal_all_sync['mean_ms'],
            'by_store': wal_by_store,
        },
        'raft_ready_persist_entries': ready_persist,
        'unresolved_intents': {
            'max_store_gauge': max_intents,
            'sum_store_median': sum_median_intents,
            'confirmed_zero_seconds': drain.get('confirmed_zero_seconds') if drain else None,
        },
        'raft_elections_delta': _counter_delta(counters, 'hitch_store_raft_elections_observed_total'),
        'raft_leader_losses_delta': _counter_delta(counters, 'hitch_store_raft_leader_losses_total'),
    }


def _infer_crud_category(profile_name):
    for prefix in ('create', 'read', 'update', 'delete', 'mixed', 'openloop', 'scaleout'):
        if profile_name.startswith(prefix + '-') or profile_name == prefix:
            return prefix
    return 'other'


def _infer_commit_mode(window):
    if window.get('commit_mode'):
        return window['commit_mode']
    ops = list(window.get('operations', {}).keys())
    if any(op.endswith('_2pc') for op in ops):
        return '2pc'
    if any(op.endswith('_1pc') for op in ops):
        return '1pc'
    return 'read'


def _normalize_latency(lat):
    if not lat:
        return None
    p50 = round(float(lat['p50']), 4)
    p95 = round(float(lat['p95']), 4)
    p99 = round(float(lat['p99']), 4)
    mean = round(float(lat['mean']), 4) if 'mean' in lat and lat['mean'] is not None else None
    return {'p50': p50, 'p95': p95, 'p99': p99, 'mean': mean}


def summarize_crud_window_entry(measured_window):
    w = measured_window['workload']
    duration_s = w['requested_duration_ms'] / 1000.0
    offered = int(w['offered'])
    attempted = int(w['attempted'])
    skipped_busy = int(w.get('skipped_busy', 0))
    skipped_late = int(w.get('skipped_late', 0))

    outcomes = {}
    records = 0
    value_bytes = 0
    primary_stat = None
    operation_breakdown = {}
    for op_name, stat in sorted(w['operations'].items()):
        if primary_stat is None:
            primary_stat = stat
        records += int(stat.get('records', 0))
        value_bytes += int(stat.get('logical_value_bytes', 0))
        for k, count in stat.get('outcomes', {}).items():
            outcomes[k] = outcomes.get(k, 0) + int(count)
        operation_breakdown[op_name] = {
            'offered': int(stat.get('offered', 0)),
            'attempted': int(stat.get('attempted', 0)),
            'successful': int(stat.get('successful', 0)),
            'ack_ops_s': round(float(stat.get('successful_per_sec', 0.0)), 3),
            'ack_latency_ms': _normalize_latency(stat.get('successful_latency_ms')),
        }

    ack = outcomes.get('ok', 0)
    condition_failed = outcomes.get('condition_failed', 0)
    conflict = outcomes.get('transaction_conflict', 0)
    busy = outcomes.get('resource_exhausted', 0) + outcomes.get('unavailable', 0)
    timeout = outcomes.get('deadline_exceeded', 0)
    unknown = outcomes.get('unknown_commit', 0)
    other_error = attempted - (ack + condition_failed + conflict + busy + timeout + unknown)
    normal_completed = ack + condition_failed

    pct = lambda num, den: round(100.0 * num / den, 4) if den > 0 else 0.0
    stages = extract_prometheus_stages(measured_window)
    ack_lat_raw = w.get('successful_latency_ms') or (primary_stat.get('successful_latency_ms') if primary_stat else None)
    all_lat_raw = w.get('all_latency_ms') or (primary_stat.get('all_latency_ms') if primary_stat else None)

    entry = {
        'profile': w['profile'],
        'category': w.get('crud_category') or _infer_crud_category(w['profile']),
        'commit_mode': _infer_commit_mode(w),
        'path': w.get('path', 'gateway'),
        'repetition': int(w['repetition']),
        'workers': int(w['workers']),
        'offer_rate': int(w.get('offer_rate', 0)),
        'batch_size': int(w.get('batch_size', 0)),
        'scan_limit': int(w.get('scan_limit', 0)),
        'payload_bytes': int(w.get('put_value_bytes', 0)),
        'hot_percent': int(w.get('hot_percent', 0)),
        'fixed_keys': int(w.get('fixed_keys', 0)),
        'duration_ms': int(w['requested_duration_ms']),
        'elapsed_ms': round(float(w.get('elapsed_ms', w['requested_duration_ms'])), 3),
        'counts': {
            'offered': offered,
            'attempted': attempted,
            'skipped_busy': skipped_busy,
            'skipped_late': skipped_late,
            'ack': ack,
            'normal_completed': normal_completed,
            'condition_failed': condition_failed,
            'conflict': conflict,
            'busy': busy,
            'timeout': timeout,
            'unknown': unknown,
            'other_error': other_error,
            'records': records,
            'logical_value_bytes': value_bytes,
            'raw_outcomes': outcomes,
        },
        'throughput': {
            'offered_ops_s': round(offered / duration_s, 3),
            'attempted_ops_s': round(attempted / duration_s, 3),
            'ack_ops_s': round(ack / duration_s, 3),
            'completed_ops_s': round(normal_completed / duration_s, 3),
            'records_s': round(records / duration_s, 3),
            'logical_mib_s': round(value_bytes / duration_s / (1024 * 1024), 4),
        },
        'rates_pct': {
            'ack_rate_pct': pct(ack, attempted),
            'normal_rpc_rate_pct': pct(normal_completed, attempted),
            'condition_failed_rate_pct': pct(condition_failed, attempted),
            'conflict_rate_pct': pct(conflict, attempted),
            'busy_rate_pct': pct(busy, attempted),
            'timeout_rate_pct': pct(timeout, attempted),
            'unknown_rate_pct': pct(unknown, attempted),
            'other_error_rate_pct': pct(other_error, attempted),
            'ack_of_offered_pct': pct(ack, offered),
            'normal_rpc_of_offered_pct': pct(normal_completed, offered),
        },
        'ack_latency_ms': _normalize_latency(ack_lat_raw),
        'all_latency_ms': _normalize_latency(all_lat_raw),
        'prometheus_stages': stages,
    }
    if len(operation_breakdown) > 1:
        entry['operation_breakdown'] = operation_breakdown
    if w.get('slices'):
        entry['slices'] = w['slices']
    return entry


def _aggregate_latencies(entries, field, weight_key):
    weighted = [(entry[field], entry['counts'][weight_key])
                for entry in entries if entry.get(field) is not None and entry['counts'][weight_key] > 0]
    if not weighted:
        return None
    total_weight = sum(weight for _, weight in weighted)
    p50 = statistics.mean(lat['p50'] for lat, _ in weighted)
    p95 = statistics.mean(lat['p95'] for lat, _ in weighted)
    p99 = statistics.mean(lat['p99'] for lat, _ in weighted)
    means = [(lat['mean'], weight) for lat, weight in weighted if lat.get('mean') is not None]
    mean = (sum(val * weight for val, weight in means) / sum(weight for _, weight in means)
            if means else None)
    return {
        'p50': round(p50, 4),
        'p95': round(p95, 4),
        'p99': round(p99, 4),
        'mean': round(mean, 4) if mean is not None else None,
        'sample_count': total_weight,
    }


def _weighted_stage(entries, getter):
    total_count = 0
    total_sum_s = 0.0
    for entry in entries:
        stage = getter(entry['prometheus_stages'])
        total_count += stage['count']
        total_sum_s += stage['sum_seconds']
    return {
        'count': total_count,
        'mean_ms': round(1000.0 * total_sum_s / total_count, 4) if total_count > 0 else None,
    }


def aggregate_crud_profiles(window_entries):
    grouped = {}
    order = []
    for entry in window_entries:
        name = entry['profile']
        if name not in grouped:
            grouped[name] = []
            order.append(name)
        grouped[name].append(entry)

    profiles = []
    pct = lambda num, den: round(100.0 * num / den, 4) if den > 0 else 0.0
    for name in order:
        runs = sorted(grouped[name], key=lambda item: item['repetition'])
        first = runs[0]
        total_duration_s = sum(r['duration_ms'] for r in runs) / 1000.0
        sum_count = lambda key: sum(r['counts'][key] for r in runs)

        offered = sum_count('offered')
        attempted = sum_count('attempted')
        skipped_busy = sum_count('skipped_busy')
        skipped_late = sum_count('skipped_late')
        ack = sum_count('ack')
        normal_completed = sum_count('normal_completed')
        condition_failed = sum_count('condition_failed')
        conflict = sum_count('conflict')
        busy = sum_count('busy')
        timeout = sum_count('timeout')
        unknown = sum_count('unknown')
        other_error = sum_count('other_error')
        records = sum_count('records')
        value_bytes = sum_count('logical_value_bytes')

        wal_entries = [r['prometheus_stages']['store_wal_data_sync'] for r in runs]
        wal_journal_count = sum(w['journal_count'] for w in wal_entries)
        wal_journal_sum = sum(w['journal_sum_seconds'] for w in wal_entries)
        wal_cat_count = sum(w['catalog_journal_count'] for w in wal_entries)
        wal_cat_sum = sum(w['catalog_journal_sum_seconds'] for w in wal_entries)
        wal_data_count = sum(w['data_journal_count'] for w in wal_entries)
        wal_data_sum = sum(w['data_journal_sum_seconds'] for w in wal_entries)
        wal_state_count = sum(w['state_count'] for w in wal_entries)
        wal_state_sum = sum(w['state_sum_seconds'] for w in wal_entries)
        wal_total_count = sum(w['total_count'] for w in wal_entries)
        wal_total_sum = sum(w['total_sum_seconds'] for w in wal_entries)
        wal_by_store_agg = {}
        for w in wal_entries:
            for inst, info in w.get('by_store', {}).items():
                slot = wal_by_store_agg.setdefault(inst, {'count': 0, 'sum_seconds': 0.0})
                slot['count'] += info['count']
                slot['sum_seconds'] += info['sum_seconds']
        wal_by_store_summary = {
            inst: {
                'count': slot['count'],
                'syncs_per_sec': round(slot['count'] / total_duration_s, 3) if total_duration_s > 0 else 0.0,
                'mean_ms': round(1000.0 * slot['sum_seconds'] / slot['count'], 4) if slot['count'] > 0 else None,
            }
            for inst, slot in sorted(wal_by_store_agg.items())
        }

        drains = [r['prometheus_stages']['unresolved_intents']['confirmed_zero_seconds']
                  for r in runs if r['prometheus_stages']['unresolved_intents']['confirmed_zero_seconds'] is not None]

        op_breakdown = None
        if any('operation_breakdown' in r for r in runs):
            op_names = sorted({op for r in runs for op in r.get('operation_breakdown', {})})
            op_breakdown = {}
            for op in op_names:
                op_runs = [r['operation_breakdown'][op] for r in runs if op in r.get('operation_breakdown', {})]
                op_offered = sum(item['offered'] for item in op_runs)
                op_attempted = sum(item['attempted'] for item in op_runs)
                op_succ = sum(item['successful'] for item in op_runs)
                op_lat_entries = [
                    {'ack_latency_ms': item['ack_latency_ms'], 'counts': {'ack': item['successful']}}
                    for item in op_runs if item.get('ack_latency_ms') is not None and item['successful'] > 0
                ]
                op_breakdown[op] = {
                    'offered': op_offered,
                    'attempted': op_attempted,
                    'successful': op_succ,
                    'ack_ops_s': round(op_succ / total_duration_s, 3) if total_duration_s > 0 else 0.0,
                    'ack_latency_ms': _aggregate_latencies(op_lat_entries, 'ack_latency_ms', 'ack'),
                }

        profile_entry = {
            'profile': name,
            'category': first['category'],
            'commit_mode': first['commit_mode'],
            'path': first['path'],
            'repetitions': len(runs),
            'workers': first['workers'],
            'offer_rate': first.get('offer_rate', 0),
            'batch_size': first['batch_size'],
            'scan_limit': first['scan_limit'],
            'payload_bytes': first['payload_bytes'],
            'hot_percent': first['hot_percent'],
            'fixed_keys': first['fixed_keys'],
            'total_duration_s': round(total_duration_s, 3),
            'counts': {
                'offered': offered,
                'attempted': attempted,
                'skipped_busy': skipped_busy,
                'skipped_late': skipped_late,
                'ack': ack,
                'normal_completed': normal_completed,
                'condition_failed': condition_failed,
                'conflict': conflict,
                'busy': busy,
                'timeout': timeout,
                'unknown': unknown,
                'other_error': other_error,
                'records': records,
                'logical_value_bytes': value_bytes,
            },
            'throughput': {
                'offered_ops_s': round(offered / total_duration_s, 3),
                'attempted_ops_s': round(attempted / total_duration_s, 3),
                'ack_ops_s': round(ack / total_duration_s, 3),
                'ack_ops_s_by_run': [r['throughput']['ack_ops_s'] for r in runs],
                'completed_ops_s': round(normal_completed / total_duration_s, 3),
                'completed_ops_s_by_run': [r['throughput']['completed_ops_s'] for r in runs],
                'records_s': round(records / total_duration_s, 3),
                'logical_mib_s': round(value_bytes / total_duration_s / (1024 * 1024), 4),
            },
            'rates_pct': {
                'ack_rate_pct': pct(ack, attempted),
                'normal_rpc_rate_pct': pct(normal_completed, attempted),
                'condition_failed_rate_pct': pct(condition_failed, attempted),
                'conflict_rate_pct': pct(conflict, attempted),
                'busy_rate_pct': pct(busy, attempted),
                'timeout_rate_pct': pct(timeout, attempted),
                'unknown_rate_pct': pct(unknown, attempted),
                'other_error_rate_pct': pct(other_error, attempted),
                'ack_of_offered_pct': pct(ack, offered),
                'normal_rpc_of_offered_pct': pct(normal_completed, offered),
            },
            'ack_latency_ms': _aggregate_latencies(runs, 'ack_latency_ms', 'ack'),
            'all_latency_ms': _aggregate_latencies(runs, 'all_latency_ms', 'attempted'),
            'prometheus_stages': {
                'catalog_tso_commit': _weighted_stage(runs, lambda s: s['catalog_tso_commit']),
                'data_raft_commit': _weighted_stage(runs, lambda s: s['data_raft_commit']),
                'tso_allocate': _weighted_stage(runs, lambda s: s['tso_allocate']),
                'read_fence': _weighted_stage(runs, lambda s: s['read_fence']),
                'read_barrier': _weighted_stage(runs, lambda s: s['read_barrier']),
                'read_fallbacks': sum(r['prometheus_stages']['read_fallbacks'] for r in runs),
                'store_wal_data_sync': {
                    'journal_count': wal_journal_count,
                    'journal_mean_ms': round(1000.0 * wal_journal_sum / wal_journal_count, 4) if wal_journal_count > 0 else None,
                    'catalog_journal_mean_ms': round(1000.0 * wal_cat_sum / wal_cat_count, 4) if wal_cat_count > 0 else None,
                    'data_journal_mean_ms': round(1000.0 * wal_data_sum / wal_data_count, 4) if wal_data_count > 0 else None,
                    'state_count': wal_state_count,
                    'state_mean_ms': round(1000.0 * wal_state_sum / wal_state_count, 4) if wal_state_count > 0 else None,
                    'total_count': wal_total_count,
                    'total_mean_ms': round(1000.0 * wal_total_sum / wal_total_count, 4) if wal_total_count > 0 else None,
                    'by_store': wal_by_store_summary,
                },
                'unresolved_intents': {
                    'max_store_gauge': max(r['prometheus_stages']['unresolved_intents']['max_store_gauge'] for r in runs),
                    'max_confirmed_zero_seconds': max(drains) if drains else None,
                },
                'raft_elections_delta': sum(r['prometheus_stages']['raft_elections_delta'] for r in runs),
                'raft_leader_losses_delta': sum(r['prometheus_stages']['raft_leader_losses_delta'] for r in runs),
            },
        }
        if op_breakdown is not None:
            profile_entry['operation_breakdown'] = op_breakdown
        profiles.append(profile_entry)
    return profiles


def build_crud_summary(results, measured_windows=None):
    if measured_windows is None:
        measured_windows = json.loads((results / 'windows.json').read_text())
    config, layout = read_workload_metadata(results / 'workloads.log')
    leader_file = results / 'leader-layout.json'
    leader_placement = json.loads(leader_file.read_text()) if leader_file.exists() else None

    window_entries = [summarize_crud_window_entry(item) for item in measured_windows]
    profiles = aggregate_crud_profiles(window_entries)
    path = window_entries[0]['path'] if window_entries else (config or {}).get('path', 'gateway')
    suite = (config or {}).get('suite') or 'crud'

    summary_obj = {
        'schema_version': 1,
        'suite': suite,
        'path': path,
        'window_count': len(window_entries),
        'profile_count': len(profiles),
        'config': {
            'duration_ms': (config or {}).get('duration_ms'),
            'quiet_ms': (config or {}).get('quiet_ms'),
            'repetitions': (config or {}).get('repetitions'),
            'offer_rate': (config or {}).get('offer_rate', 0),
            'initial_layout': (config or {}).get('initial_layout'),
            'final_layout': (layout or {}).get('final'),
            'layout_changed': (layout or {}).get('changed'),
        },
        'leader_placement': leader_placement,
        'cluster_stability': {
            'window_raft_elections_delta': sum(w['prometheus_stages']['raft_elections_delta'] for w in window_entries),
            'window_raft_leader_losses_delta': sum(w['prometheus_stages']['raft_leader_losses_delta'] for w in window_entries),
        },
        'profiles': profiles,
        'windows': window_entries,
    }
    scaleout_verify = read_scaleout_verification(results / 'workloads.log')
    if scaleout_verify is not None:
        summary_obj['scaleout_verification'] = scaleout_verify
    return summary_obj


def _fmt_ms(val):
    return f'{val:.2f}' if val is not None else '-'


def render_crud_markdown(summary):
    lines = [
        f'# Hitch Basic CRUD Benchmark Summary (`{summary["path"]}`)',
        '',
        f'- **Client path**: `{summary["path"]}`',
        f'- **Profiles**: {summary["profile_count"]} ({summary["window_count"]} measured windows)',
        f'- **Window / Quiet**: `{summary["config"].get("duration_ms")} ms` / `{summary["config"].get("quiet_ms")} ms`'
        f' (`offer_rate={summary["config"].get("offer_rate", 0)}`)',
        f'- **Measured-window Raft elections / leader losses**: '
        f'`{summary["cluster_stability"]["window_raft_elections_delta"]}` / '
        f'`{summary["cluster_stability"]["window_raft_leader_losses_delta"]}`',
    ]
    lp = summary.get('leader_placement')
    if lp and lp.get('before'):
        before = lp['before']
        after = lp.get('after') or {}
        lines.append(
            f'- **Leader placement (before -> after)**: '
            f'Catalog `store-{before.get("catalog_leader_store")}` -> `store-{after.get("catalog_leader_store")}`, '
            f'Lower Shard `store-{before.get("lower_shard_leader_store")}` -> `store-{after.get("lower_shard_leader_store")}`, '
            f'Upper Shard `store-{before.get("upper_shard_leader_store")}` -> `store-{after.get("upper_shard_leader_store")}` '
            f'(`joint_leaders_balanced={lp.get("joint_leaders_balanced")}`)'
        )
    if lp and lp.get('simulated_latency'):
        sim = lp['simulated_latency']
        lines.append(
            f'- **Simulated latency hooks**: `network_rtt={sim.get("network_rtt", "0s")}`, '
            f'`wal_sync_delay={sim.get("wal_sync_delay", "0s")}`'
        )
    has_openloop = any(p.get('offer_rate', 0) > 0 or p['counts'].get('skipped_busy', 0) > 0 for p in summary['profiles'])
    lines.extend([
        '',
        '## Speed & Outcome Breakdown by Profile',
        '',
    ])
    if has_openloop:
        lines.extend([
            '| Category | Profile | Workers | Offer ops/s | Mode | Attempt ops/s | ACK ops/s | SkipBusy | SkipLate | ACK/Offer % | ACK % | Conflict % | Busy % | Timeout % | Unknown % | p50 (ms) | p95 (ms) | p99 (ms) | Mean (ms) |',
            '| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |',
        ])
        for p in summary['profiles']:
            lat = p['ack_latency_ms'] or p['all_latency_ms'] or {}
            r = p['rates_pct']
            t = p['throughput']
            c = p['counts']
            lines.append(
                f'| {p["category"]} | `{p["profile"]}` | {p["workers"]} | {p.get("offer_rate", 0)} | `{p["commit_mode"]}` '
                f'| {t["attempted_ops_s"]:.1f} | {t["ack_ops_s"]:.1f} '
                f'| {c["skipped_busy"]} | {c["skipped_late"]} '
                f'| {r["ack_of_offered_pct"]:.2f}% | {r["ack_rate_pct"]:.2f}% '
                f'| {r["conflict_rate_pct"]:.2f}% | {r["busy_rate_pct"]:.2f}% | {r["timeout_rate_pct"]:.2f}% | {r["unknown_rate_pct"]:.2f}% '
                f'| {_fmt_ms(lat.get("p50"))} | {_fmt_ms(lat.get("p95"))} | {_fmt_ms(lat.get("p99"))} | {_fmt_ms(lat.get("mean"))} |'
            )
    else:
        lines.extend([
            '| Category | Profile | Workers | Mode | ACK ops/s | Completed ops/s | ACK % | Normal RPC % | CondFail % | Conflict % | Busy % | Timeout % | Unknown % | p50 (ms) | p95 (ms) | p99 (ms) | Mean (ms) |',
            '| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |',
        ])
        for p in summary['profiles']:
            lat = p['ack_latency_ms'] or p['all_latency_ms'] or {}
            r = p['rates_pct']
            t = p['throughput']
            lines.append(
                f'| {p["category"]} | `{p["profile"]}` | {p["workers"]} | `{p["commit_mode"]}` '
                f'| {t["ack_ops_s"]:.1f} | {t["completed_ops_s"]:.1f} '
                f'| {r["ack_rate_pct"]:.2f}% | {r["normal_rpc_rate_pct"]:.2f}% '
                f'| {r["condition_failed_rate_pct"]:.2f}% | {r["conflict_rate_pct"]:.2f}% '
                f'| {r["busy_rate_pct"]:.2f}% | {r["timeout_rate_pct"]:.2f}% | {r["unknown_rate_pct"]:.2f}% '
                f'| {_fmt_ms(lat.get("p50"))} | {_fmt_ms(lat.get("p95"))} | {_fmt_ms(lat.get("p99"))} | {_fmt_ms(lat.get("mean"))} |'
            )

    lines.extend([
        '',
        '## Internal Store Stage Timings (Prometheus)',
        '',
        '| Profile | Catalog TSO Commit (ms) | Data Raft Commit (ms) | ReadBarrier (ms) | ReadFence (ms) | StoreWAL Journal `data_sync` (ms) | State `data_sync` (ms) | Max Unresolved Intents |',
        '| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |',
    ])
    for p in summary['profiles']:
        s = p['prometheus_stages']
        wal = s['store_wal_data_sync']
        lines.append(
            f'| `{p["profile"]}` '
            f'| {_fmt_ms(s["catalog_tso_commit"]["mean_ms"])} '
            f'| {_fmt_ms(s["data_raft_commit"]["mean_ms"])} '
            f'| {_fmt_ms(s["read_barrier"]["mean_ms"])} '
            f'| {_fmt_ms(s["read_fence"]["mean_ms"])} '
            f'| {_fmt_ms(wal["journal_mean_ms"])} '
            f'| {_fmt_ms(wal["state_mean_ms"])} '
            f'| {s["unresolved_intents"]["max_store_gauge"]} |'
        )
    lines.append('')
    return '\n'.join(lines)


def write_crud_artifacts(results, measured_windows=None):
    summary = build_crud_summary(results, measured_windows=measured_windows)
    write_json(results / 'crud-summary.json', summary)
    (results / 'crud-summary.md').write_text(render_crud_markdown(summary))
    return summary


def build_crud_comparison(gateway_summary, direct_summary):
    gw_by_profile = {p['profile']: p for p in gateway_summary['profiles']}
    dr_by_profile = {p['profile']: p for p in direct_summary['profiles']}
    ordered = [p['profile'] for p in gateway_summary['profiles']]
    for name in dr_by_profile:
        if name not in gw_by_profile:
            ordered.append(name)

    comparisons = []
    for name in ordered:
        gw = gw_by_profile.get(name)
        dr = dr_by_profile.get(name)
        ratio = None
        mean_delta_ms = None
        if gw and dr and gw['throughput']['ack_ops_s'] > 0:
            ratio = round(dr['throughput']['ack_ops_s'] / gw['throughput']['ack_ops_s'], 4)
        gw_lat = (gw or {}).get('ack_latency_ms') or {}
        dr_lat = (dr or {}).get('ack_latency_ms') or {}
        if gw_lat.get('mean') is not None and dr_lat.get('mean') is not None:
            mean_delta_ms = round(gw_lat['mean'] - dr_lat['mean'], 4)
        base = gw or dr
        comparisons.append({
            'profile': name,
            'category': base['category'],
            'commit_mode': base['commit_mode'],
            'workers': base['workers'],
            'payload_bytes': base['payload_bytes'],
            'gateway': gw,
            'direct': dr,
            'direct_to_gateway_ack_ops_ratio': ratio,
            'gateway_minus_direct_mean_ms': mean_delta_ms,
        })

    return {
        'schema_version': 1,
        'suite': 'crud',
        'paths': {
            'gateway': {
                'window_count': gateway_summary['window_count'],
                'profile_count': gateway_summary['profile_count'],
                'config': gateway_summary['config'],
                'leader_placement': gateway_summary.get('leader_placement'),
                'cluster_stability': gateway_summary['cluster_stability'],
                'windows': gateway_summary['windows'],
            },
            'direct': {
                'window_count': direct_summary['window_count'],
                'profile_count': direct_summary['profile_count'],
                'config': direct_summary['config'],
                'leader_placement': direct_summary.get('leader_placement'),
                'cluster_stability': direct_summary['cluster_stability'],
                'windows': direct_summary['windows'],
            },
        },
        'profiles': comparisons,
    }


def render_crud_comparison_markdown(comp):
    lines = [
        '# Hitch Basic CRUD Benchmark Comparison (`gateway` vs `direct`)',
        '',
        '| Category | Profile | Workers | Mode | Gateway ACK ops/s | Direct ACK ops/s | Direct/GW | GW ACK % | Direct ACK % | GW Normal % | Direct Normal % | GW p50/p95/p99/Mean (ms) | Direct p50/p95/p99/Mean (ms) |',
        '| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |',
    ]
    fmt_lat_quad = lambda lat: (
        f'{_fmt_ms(lat.get("p50"))} / {_fmt_ms(lat.get("p95"))} / {_fmt_ms(lat.get("p99"))} / {_fmt_ms(lat.get("mean"))}'
        if lat else '-'
    )
    for item in comp['profiles']:
        gw = item['gateway']
        dr = item['direct']
        ratio = f'{item["direct_to_gateway_ack_ops_ratio"]:.2f}x' if item['direct_to_gateway_ack_ops_ratio'] is not None else '-'
        gw_ops = f'{gw["throughput"]["ack_ops_s"]:.1f}' if gw else '-'
        dr_ops = f'{dr["throughput"]["ack_ops_s"]:.1f}' if dr else '-'
        gw_ack = f'{gw["rates_pct"]["ack_rate_pct"]:.2f}%' if gw else '-'
        dr_ack = f'{dr["rates_pct"]["ack_rate_pct"]:.2f}%' if dr else '-'
        gw_norm = f'{gw["rates_pct"]["normal_rpc_rate_pct"]:.2f}%' if gw else '-'
        dr_norm = f'{dr["rates_pct"]["normal_rpc_rate_pct"]:.2f}%' if dr else '-'
        lines.append(
            f'| {item["category"]} | `{item["profile"]}` | {item["workers"]} | `{item["commit_mode"]}` '
            f'| {gw_ops} | {dr_ops} | {ratio} | {gw_ack} | {dr_ack} | {gw_norm} | {dr_norm} '
            f'| {fmt_lat_quad((gw or {}).get("ack_latency_ms"))} | {fmt_lat_quad((dr or {}).get("ack_latency_ms"))} |'
        )
    lines.append('')
    return '\n'.join(lines)


def _leader_store_from_route(route):
    leader_replica = str(route.get('leaderReplicaId', '0'))
    if leader_replica == '0':
        return None
    for replica in route.get('replicas', []):
        if str(replica.get('replicaId')) == leader_replica:
            store_id = replica.get('store', {}).get('storeId')
            return int(store_id) if store_id is not None else None
    return None


def inspect_leader_layout(pki, ports=(18441, 18442, 18443)):
    pki = Path(pki)
    base_cmd = [
        'curl', '--noproxy', '*', '--silent', '--show-error', '--max-time', '5',
        '--cacert', str(pki / 'ca.pem'),
        '--cert', str(pki / 'operator/cert.pem'),
        '--key', str(pki / 'operator/key.pem'),
    ]
    # Physical keys in Keyspace "default": b"default\x00\x24" -> 'ZGVmYXVsdAAk', b"default\x00\xa4" -> 'ZGVmYXVsdACk'.
    catalog_leader = None
    lower_route = None
    upper_route = None
    local_leaders = {}
    elections = {}
    losses = {}

    for idx, port in enumerate(ports, start=1):
        metrics_proc = subprocess.run(
            [*base_cmd, '--fail', f'https://localhost:{port}/metrics'],
            capture_output=True, text=True, check=False,
        )
        if metrics_proc.returncode == 0:
            for line in metrics_proc.stdout.splitlines():
                if line.startswith('hitch_store_raft_local_leaders '):
                    local_leaders[idx] = int(float(line.split()[1]))
                elif line.startswith('hitch_store_raft_elections_observed_total '):
                    elections[idx] = int(float(line.split()[1]))
                elif line.startswith('hitch_store_raft_leader_losses_total '):
                    losses[idx] = int(float(line.split()[1]))

        lower_proc = subprocess.run(
            [*base_cmd, '-H', 'Content-Type: application/json',
             '-d', '{"physicalKey":"ZGVmYXVsdAAk"}',
             f'https://localhost:{port}/hitch.cluster.v1.PlacementService/LookupShard'],
            capture_output=True, text=True, check=False,
        )
        if lower_proc.returncode == 0:
            try:
                payload = json.loads(lower_proc.stdout)
            except json.JSONDecodeError:
                payload = {}
            if 'route' in payload:
                catalog_leader = idx
                lower_route = payload['route']
                upper_proc = subprocess.run(
                    [*base_cmd, '-H', 'Content-Type: application/json',
                     '-d', '{"physicalKey":"ZGVmYXVsdACk"}',
                     f'https://localhost:{port}/hitch.cluster.v1.PlacementService/LookupShard'],
                    capture_output=True, text=True, check=False,
                )
                if upper_proc.returncode == 0:
                    upper_route = json.loads(upper_proc.stdout).get('route')

    lower_leader = _leader_store_from_route(lower_route or {})
    upper_leader = _leader_store_from_route(upper_route or {})
    data_balanced = (
        lower_leader is not None and upper_leader is not None and lower_leader != upper_leader
    )
    all_distinct = (
        data_balanced and catalog_leader is not None
        and len({catalog_leader, lower_leader, upper_leader}) == 3
    )
    store_count = len(ports)
    counts = list(local_leaders.values())
    total_groups = sum(counts)
    per_store_bounds_ok = (
        store_count > 0
        and len(counts) == store_count
        and total_groups >= 3
        and min(counts) >= total_groups // store_count
        and max(counts) <= (total_groups + store_count - 1) // store_count
    )
    joint_balanced = bool(data_balanced and all_distinct and per_store_bounds_ok)
    balance_detail = None
    if store_count > 0 and (total_groups != 3 or store_count != 3 or lower_leader is None or upper_leader is None):
        for port in ports:
            bal_proc = subprocess.run(
                [*base_cmd, '--fail', f'https://localhost:{port}/operator/topology/balance-leaders'],
                capture_output=True, text=True, check=False,
            )
            if bal_proc.returncode == 0:
                try:
                    bal = json.loads(bal_proc.stdout)
                except json.JSONDecodeError:
                    bal = {}
                if 'joint_leaders_balanced' in bal:
                    joint_balanced = bool(bal['joint_leaders_balanced'])
                if 'data_shards_balanced' in bal:
                    data_balanced = bool(bal['data_shards_balanced'])
                if 'groups' in bal or 'voter_stores' in bal:
                    groups = bal.get('groups') or []
                    group_leaders = {
                        int(g['group_id']): int(g['leader_store_id'])
                        for g in groups
                        if g.get('group_id') is not None and g.get('leader_store_id')
                    }
                    if catalog_leader is None:
                        catalog_leader = group_leaders.get(1)
                    if lower_leader is None and lower_route and 'target' in lower_route:
                        lower_leader = group_leaders.get(int(lower_route['target']['shardId']))
                    if upper_leader is None and upper_route and 'target' in upper_route:
                        upper_leader = group_leaders.get(int(upper_route['target']['shardId']))
                    if 'data_shards_balanced' not in bal:
                        data_balanced = (
                            lower_leader is not None and upper_leader is not None and lower_leader != upper_leader
                        )
                    balance_detail = {
                        'voter_stores': bal.get('voter_stores') or [],
                        'data_shard_count': sum(1 for g in groups if not g.get('is_catalog')),
                        'groups': groups,
                        'stores': bal.get('stores') or [],
                    }
                break
    result = {
        'catalog_leader_store': catalog_leader,
        'lower_shard_id': int(lower_route['target']['shardId']) if lower_route and 'target' in lower_route else None,
        'lower_shard_leader_store': lower_leader,
        'upper_shard_id': int(upper_route['target']['shardId']) if upper_route and 'target' in upper_route else None,
        'upper_shard_leader_store': upper_leader,
        'local_leaders_by_store': {f'store-{k}': v for k, v in sorted(local_leaders.items())},
        'elections_by_store': {f'store-{k}': v for k, v in sorted(elections.items())},
        'leader_losses_by_store': {f'store-{k}': v for k, v in sorted(losses.items())},
        'data_shards_balanced': data_balanced,
        'all_three_groups_distinct': all_distinct,
        'joint_leaders_balanced': joint_balanced,
    }
    if balance_detail is not None:
        result.update(balance_detail)
    return result


def register_stores(pki, store_ids, seed_ports=(18441, 18442, 18443), timeout=30):
    pki = Path(pki)
    base_cmd = [
        'curl', '--noproxy', '*', '--silent', '--show-error', '--max-time', '5',
        '--cacert', str(pki / 'ca.pem'),
        '--cert', str(pki / 'operator/cert.pem'),
        '--key', str(pki / 'operator/key.pem'),
        '-H', 'Content-Type: application/json',
    ]
    incarnation = None
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and not incarnation:
        for port in seed_ports:
            proc = subprocess.run(
                [*base_cmd, '-d', '{"physicalKey":"AAAAAQ=="}',
                 f'https://localhost:{port}/hitch.cluster.v1.PlacementService/LookupShard'],
                capture_output=True, text=True, check=False,
            )
            if proc.returncode == 0:
                try:
                    incarnation = json.loads(proc.stdout)['route']['target']['clusterIncarnation']
                    break
                except (KeyError, TypeError, json.JSONDecodeError):
                    continue
        if not incarnation:
            time.sleep(0.25)
    if not incarnation:
        raise ValueError('could not discover clusterIncarnation from seed Stores')

    registered = []
    for store_id in store_ids:
        req_id = base64.b64encode(os.urandom(16)).decode('ascii')
        body = json.dumps({
            'id': {'clusterIncarnation': incarnation, 'requestId': req_id},
            'registerStore': {'storeId': str(store_id), 'origin': f'https://store-{store_id}:8443'},
        })
        done = False
        while time.monotonic() < deadline and not done:
            for port in seed_ports:
                proc = subprocess.run(
                    [*base_cmd, '-d', body,
                     f'https://localhost:{port}/hitch.cluster.v1.TopologyAdminService/SubmitTopologyChange'],
                    capture_output=True, text=True, check=False,
                )
                if proc.returncode != 0:
                    continue
                try:
                    op = json.loads(proc.stdout).get('operation', {})
                except json.JSONDecodeError:
                    continue
                state = op.get('state')
                if state == 'TOPOLOGY_CHANGE_STATE_SUCCEEDED':
                    registered.append({'store_id': int(store_id), 'origin': f'https://store-{store_id}:8443'})
                    done = True
                    break
                if state == 'TOPOLOGY_CHANGE_STATE_FAILED':
                    raise ValueError(f'RegisterStore({store_id}) failed: {op}')
            if not done:
                time.sleep(0.25)
        if not done:
            raise ValueError(f'timed out registering store-{store_id}')
    return {'registered': registered}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='action', required=True)
    for action in ('ready', 'collect', 'summarize'):
        command = commands.add_parser(action)
        if action == 'ready':
            command.add_argument('--path', choices=('direct', 'gateway'), default='gateway')
        if action != 'summarize':
            command.add_argument('prometheus')
        if action in ('collect', 'summarize'):
            command.add_argument('--allow-partial', action='store_true')
        command.add_argument('results', type=Path)

    crud_report_cmd = commands.add_parser('crud-report')
    crud_report_cmd.add_argument('results', type=Path)

    crud_compare_cmd = commands.add_parser('crud-compare')
    crud_compare_cmd.add_argument('--gateway', type=Path, required=True)
    crud_compare_cmd.add_argument('--direct', type=Path, required=True)
    crud_compare_cmd.add_argument('--output-json', type=Path, required=True)
    crud_compare_cmd.add_argument('--output-md', type=Path)

    layout_cmd = commands.add_parser('inspect-layout')
    layout_cmd.add_argument('--pki', type=Path, required=True)
    layout_cmd.add_argument('--ports', default='18441,18442,18443')
    layout_cmd.add_argument('--output', type=Path)

    reg_cmd = commands.add_parser('register-stores')
    reg_cmd.add_argument('--pki', type=Path, required=True)
    reg_cmd.add_argument('--stores', required=True)
    reg_cmd.add_argument('--seed-ports', default='18441,18442,18443')

    args = parser.parse_args()
    if args.action == 'ready':
        check_targets(args.prometheus, args.results, args.path)
    elif args.action == 'collect':
        collect(args.prometheus, args.results, allow_partial=args.allow_partial)
    elif args.action == 'summarize':
        with gzip.open(args.results / 'prometheus-samples.json.gz', 'rt') as file:
            captured = json.load(file)
        windows, readback_ms = read_workload_log(args.results / 'workloads.log')
        summarize(args.results, windows, captured['data'], captured['clock_rtt_seconds'],
                  captured['clock_offset_seconds'], args.allow_partial, readback_ms=readback_ms)
    elif args.action == 'crud-report':
        summary = write_crud_artifacts(args.results)
        print(f'Wrote CRUD summary for {summary["profile_count"]} profiles ({summary["window_count"]} windows) in {args.results}.')
    elif args.action == 'crud-compare':
        gw_summary = json.loads((args.gateway / 'crud-summary.json').read_text())
        dr_summary = json.loads((args.direct / 'crud-summary.json').read_text())
        comp = build_crud_comparison(gw_summary, dr_summary)
        write_json(args.output_json, comp)
        if args.output_md:
            args.output_md.write_text(render_crud_comparison_markdown(comp))
    elif args.action == 'inspect-layout':
        ports = tuple(int(p) for p in args.ports.split(',') if p.strip())
        info = inspect_leader_layout(args.pki, ports=ports)
        if args.output:
            write_json(args.output, info)
        else:
            print(json.dumps(info))
    elif args.action == 'register-stores':
        stores = tuple(int(s) for s in args.stores.split(',') if s.strip())
        seeds = tuple(int(p) for p in args.seed_ports.split(',') if p.strip())
        print(json.dumps(register_stores(args.pki, stores, seed_ports=seeds)))


if __name__ == '__main__':
    main()
