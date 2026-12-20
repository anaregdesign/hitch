"""Prepare bootstrap boundaries and optionally match leaders on a local fixture."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import time


def bootstrap(rows):
    groups = {row.get('groups') or 2 for row in rows}
    if len(groups) != 1 or not groups <= {2, 4, 8}:
        raise ValueError('a matrix needs one common group count of 2, 4 or 8')
    n = groups.pop()
    step = 256 // n
    splits = ','.join(f'default:{start:02x}' for start in range(step, 256, step))
    return {'services': {f'store-{i}': {'environment': {'HITCH_STORE_SPLITS': splits}}
                         for i in range(1, 4)}}


def request(pki, store, transfer=None, *, policy=None):
    role = f'store-{store}' if transfer else 'operator'
    endpoint = '/internal/topology/leader-balance' if transfer else '/operator/topology/balance-leaders'
    args = ['curl', '--noproxy', '*', '--silent', '--show-error', '--fail', '--max-time', '3',
            '--cacert', str(pki / 'ca.pem'), '--cert', str(pki / role / 'cert.pem'),
            '--key', str(pki / role / 'key.pem')]
    if transfer:
        if policy is None:
            raise ValueError('missing effective Store policy')
        if policy:
            args.extend(['-H', f'Hitch-Messaging-Policy: {policy}'])
        args.extend(['-H', 'Content-Type: application/json', '-d', json.dumps(transfer)])
    result = subprocess.run([*args, f'https://localhost:{18440 + store}{endpoint}'],
                            text=True, capture_output=True, check=False)
    return json.loads(result.stdout) if result.returncode == 0 else {}


def place(pki, results, placement, rows):
    # Only bootstrap voters on the disposable local fixture. Never register
    # an external host or change placement membership to force a match.
    policy = json.loads((results / 'matrix-policy.json').read_text())['peer_policy']
    uncertainty = os.environ.get('HITCH_MATRIX_CLOCK_UNCERTAINTY_US')
    if uncertainty and not policy.endswith(f'.clock.{int(uncertainty)}'):
        raise ValueError('clock override differs from effective Store policy')
    desired = dict(enumerate(map(int, placement.split(',')), 1))
    if len(desired) != (rows[0].get('groups') or 2) + 1 or set(desired.values()) - {1, 2, 3}:
        raise ValueError('specify one voter (1..3) for Catalog and each data group')
    events = []
    for _ in range(15):
        for store in (1, 2, 3):
            groups = request(pki, store).get('groups')
            if groups:
                break
        current = {g['group_id']: g.get('leader_store_id') for g in (groups or [])}
        if current == desired:
            (results / 'matched-leaders.json').write_text(json.dumps(
                dict(desired=desired, verified=current, transfers=events), indent=2) + '\n')
            return
        if current.keys() == desired.keys():
            for group, store in current.items():
                target = desired[group]
                if store not in (1, 2, 3) or target == store:
                    continue
                reply = request(pki, store, dict(action='transfer', group_id=group,
                                                 target_store_id=target, require_quiet=False), policy=policy)
                events.append(dict(group=group, source=store, target=target, result=reply))
        time.sleep(0.2)
    raise ValueError(f'could not obtain {desired}, last placement {current}')


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('command', choices=['prepare', 'place'])
    cli.add_argument('results', type=Path)
    cli.add_argument('--pki', type=Path)
    args = cli.parse_args()
    rows = json.loads(os.environ['HITCH_WORKLOAD_MATRIX'])
    overlay = bootstrap(rows)
    if args.command == 'prepare':
        (args.results / 'plan.json').write_text(json.dumps(rows, indent=2) + '\n')
        (args.results / 'matrix-compose.json').write_text(json.dumps(overlay, indent=2) + '\n')
    else:
        place(args.pki, args.results, os.environ['HITCH_MATRIX_PLACEMENT'], rows)


if __name__ == '__main__':
    main()
