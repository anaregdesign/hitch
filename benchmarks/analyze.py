#!/usr/bin/env python3
"""Verify and collect raw Prometheus samples for SDK benchmark windows."""

import argparse
from bisect import bisect_left, bisect_right
import gzip
import json
import math
from pathlib import Path
import statistics
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler


OPENER = build_opener(ProxyHandler({}))
STORE_TARGETS = tuple(('hitch-store', f'store-{i}:8443') for i in (1, 2, 3))
WINDOW_MARKER = 'HITCH_WORKLOAD_WINDOW '
READBACK_MARKER = 'HITCH_WORKLOAD_READBACK_START '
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
            previous = values[left] if left >= 0 else 0
            observed = values[max(0, left):right + 1]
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
        observed = paths.get(mode, {}).get('ok', 0)
        if successful != observed:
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


def collect(base, results):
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
    summarize(results, windows, data, rtt, offset, readback_ms=readback_ms)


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
            if i in measured and any(offer['operation'] == 'reservation_2pc' for offer in window['mix_percent']):
                end = window['ended_unix_ms'] / 1000 + offset
                measured[i]['intent_drain'] = summarize_intent_drain(end, next_write, intents, health, durations, stores)
            next_write = window['started_unix_ms'] / 1000 + offset
    write_json(results / 'windows.json', list(measured.values()))
    write_json(results / 'invalid-windows.json', invalid)
    print(f'Verified {len(measured)} of {len(windows)} {path} windows with {len(expected)} live Prometheus targets.')
    if invalid and (not allow_partial or not measured):
        profiles = ', '.join(f'{window["profile"]}#{window["repetition"]}' for window in invalid)
        raise ValueError(f'Invalid Prometheus windows: {profiles}. See invalid-windows.json.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='action', required=True)
    for action in ('ready', 'collect', 'summarize'):
        command = commands.add_parser(action)
        if action == 'ready':
            command.add_argument('--path', choices=('direct', 'gateway'), default='gateway')
        if action != 'summarize':
            command.add_argument('prometheus')
        else:
            command.add_argument('--allow-partial', action='store_true')
        command.add_argument('results', type=Path)
    args = parser.parse_args()
    if args.action == 'ready':
        check_targets(args.prometheus, args.results, args.path)
    elif args.action == 'collect':
        collect(args.prometheus, args.results)
    else:
        with gzip.open(args.results / 'prometheus-samples.json.gz', 'rt') as file:
            captured = json.load(file)
        windows, readback_ms = read_workload_log(args.results / 'workloads.log')
        summarize(args.results, windows, captured['data'], captured['clock_rtt_seconds'],
                  captured['clock_offset_seconds'], args.allow_partial, readback_ms=readback_ms)


if __name__ == '__main__':
    main()
