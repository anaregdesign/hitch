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
EXPECTED_TARGETS = {
    *(('hitch-gateway', f'gateway-{i}:8443') for i in (1, 2)),
    *(('hitch-store', f'store-{i}:8443') for i in (1, 2, 3)),
}
WINDOW_MARKER = 'HITCH_WORKLOAD_WINDOW '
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


def check_targets(base, results, timeout=30):
    end = time.monotonic() + timeout
    while True:
        try:
            targets = api(base, 'targets', state='active')['activeTargets']
            observed = {target_of(target['labels']) for target in targets if target['health'] == 'up'}
            if len(targets) == len(EXPECTED_TARGETS) and observed == EXPECTED_TARGETS:
                write_json(results / 'targets-ready.json', targets)
                return
            last = [(target['scrapeUrl'], target['health'], target['lastError']) for target in targets]
        except (URLError, TimeoutError) as error:
            last = str(error)
        if time.monotonic() >= end:
            raise ValueError(f'five authenticated scrape targets did not become ready: {last}')
        time.sleep(0.5)


def read_windows(path):
    windows = []
    for line in path.read_text().splitlines():
        if WINDOW_MARKER in line:
            windows.append(json.loads(line.split(WINDOW_MARKER, 1)[1]))
    if not windows:
        raise ValueError('workload log contains no benchmark windows')
    return windows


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


def summarize_window(window, following, offset, indexed, health):
    start = window['started_unix_ms'] / 1000 + offset
    end = window['ended_unix_ms'] / 1000 + offset
    next_start = following['started_unix_ms'] / 1000 + offset if following else math.inf
    if end <= start or next_start < end + 1.5:
        raise ValueError(f'workload windows need a quiet interval: {window}')

    boundaries = {}
    for target in sorted(EXPECTED_TARGETS):
        _, stamps, values = health[target]
        # Leave room for the scrape to read the exporter after its start stamp.
        left = bisect_right(stamps, start - 0.15) - 1
        right = bisect_left(stamps, end + 0.15)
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
    return {
        'workload': window,
        'scrapes': [{'job': job, 'instance': instance, 'before': bounds[0], 'after': bounds[1]}
                    for (job, instance), bounds in boundaries.items()],
        'gateway_rpc_accounting': check_gateway_rpcs(window, deltas),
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
    def by_method(name):
        result = {}
        for row in deltas:
            labels = row['labels']
            if labels['__name__'] == name:
                method = labels['method']
                result[method] = result.get(method, 0) + int(row['delta'])
        return result

    requests = by_method('hitch_gateway_rpc_requests_total')
    if requests != by_method('hitch_gateway_rpc_duration_seconds_count'):
        raise ValueError(f'Gateway request and duration counters differ: {window["profile"]}')
    accounting = {}
    for method in sorted(window['rpc'].keys() | requests.keys()):
        sdk = window['rpc'].get(method, {})
        attempted = sdk.get('attempted', 0)
        successful = sdk.get('successful', 0)
        seen = requests.get(method, 0)
        if seen < successful or attempted == 0:
            raise ValueError(f'Gateway traffic cannot account for SDK {method}: {window["profile"]}')
        # SDK reads may retry and transport failures can occur before a Gateway
        # sees a request. Keep both counts so such windows remain diagnosable.
        accounting[method] = {'sdk_calls': attempted, 'gateway_requests': seen}
    return accounting


def collect(base, results):
    windows = read_windows(results / 'workloads.log')
    rtt, offset = server_offset(base)
    duration = math.ceil(time.time() - windows[0]['started_unix_ms'] / 1000 + 12)
    query = ('{__name__=~"hitch_.*|up|scrape_duration_seconds|scrape_samples_scraped'
             '|process_cpu_seconds_total"}')
    data = api(base, 'query', query=f'{query}[{duration}s]')
    if data['resultType'] != 'matrix':
        raise ValueError('expected raw scraped sample matrix from Prometheus')
    with gzip.open(results / 'prometheus-samples.json.gz', 'wt') as file:
        json.dump({'query': query, 'clock_rtt_seconds': rtt, 'clock_offset_seconds': offset,
                   'data': data}, file, separators=(',', ':'))
    indexed = [index(series) for series in data['result'] if series['values']]
    health = {target_of(labels): (labels, stamps, values) for labels, stamps, values in indexed
              if labels['__name__'] == 'up'}
    if not EXPECTED_TARGETS <= health.keys():
        raise ValueError('Prometheus did not record all five target series')
    measured = [summarize_window(window, windows[i + 1] if i + 1 < len(windows) else None,
                                 offset, indexed, health) for i, window in enumerate(windows)]
    write_json(results / 'windows.json', measured)
    print(f'Verified {len(measured)} workload windows with five live Prometheus targets.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('ready', 'collect'))
    parser.add_argument('prometheus')
    parser.add_argument('results', type=Path)
    args = parser.parse_args()
    if args.action == 'ready':
        check_targets(args.prometheus, args.results)
    else:
        collect(args.prometheus, args.results)


if __name__ == '__main__':
    main()
