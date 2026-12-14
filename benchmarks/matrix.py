"""Build replayable Hitch matrix inputs. Keep the exposure ledger outside Git."""

import argparse
import hashlib
import itertools
import json
from pathlib import Path
import random
import secrets


def digest(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def shape(row):
    """Renaming a case or changing its PRNG seed cannot freshen it."""
    args = {k: v for k, v in row.items() if k not in ('name', 'seed')}
    args['groups'] = args.get('groups') or 2
    if not args.get('cold'):
        args.pop('cold', None)
    return digest(args)


def case(name, keys=2, shards=2, mutation='put', **changes):
    return dict(dict(name='matrix-' + name, seed=0, keys=keys, shards=shards, workers=8,
                     mutation=mutation, key_bytes=16, value_bytes=1024, records=512,
                     read_percent=0, scan_percent=0, distribution='uniform', offer_rate=0),
                **changes)


def controls():
    return [case('single', 1, 1), case('pair'), case('checked', mutation='checked')]


def regression():
    return controls() + [
        case('three', 3),
        case('rejected', mutation='reject', offer_rate=180),
        case('shared-cas', 1, 1, 'cas', distribution='hot', value_bytes=128),
        case('churn', 5, 2, 'mixed', distribution='zipf', key_bytes=32, value_bytes=256),
        case('read-write', read_percent=80, scan_percent=10, offer_rate=320),
        case('large', 1, 1, records=64, value_bytes=65536, distribution='sequential'),
        case('paced-pair', offer_rate=200),
        case('paced-checked', mutation='checked', offer_rate=200),
        case('get', 1, 1, read_percent=100, offer_rate=400),
    ]


def sessions():
    return [case('cold' if cold else 'warm', workers=4, offer_rate=25,
                 **({'cold': True} if cold else {})) for cold in (False, True)]


def fanout():
    return [case(f'fanout-{n}', 8, n, groups=8, records=128, value_bytes=256)
            for n in (1, 2, 3, 4, 8)]


# Exact feasible Cartesian space for a small covering suite. Treat the
# participant shape as one axis so that an impossible one-key 2PC never occurs.
AXES = ((1, 8, 32), ((1, 1), (2, 1), (2, 2), (3, 2), (8, 2)),
        ('put', 'checked', 'mixed', 'cas', 'reject', 'delete'),
        ('uniform', 'hot', 'zipf', 'sequential'), (0, 128, 4096), (0, 50), (0, 150))


def pairs(point):
    return set(itertools.combinations(enumerate(point), 2))


def covering_rows(rng):
    candidates = [p for p in itertools.product(*AXES) if p[1][0] > 1 or p[2] != 'mixed']
    rng.shuffle(candidates)
    coverage = [(p, pairs(p)) for p in candidates]
    left = set().union(*(covered for _, covered in coverage))
    rows = []
    while left:
        point, covered = max(coverage, key=lambda spec: len(left & spec[1]))
        left -= covered
        workers, (keys, shards), op, skew, size, read, rate = point
        rows.append(case(f'cover-{len(rows)}', keys, shards, op, workers=workers,
                         value_bytes=size, distribution=skew, read_percent=read, offer_rate=rate))
    return rows


def sample(rng, index):
    keys = rng.choice([1, 2, 2, 3, 5, 8, 13])
    shards = 1 if keys == 1 else rng.choice([1, 2, 2])
    mutation = rng.choice(['put', 'checked', 'cas'] + (['mixed'] if keys > 1 else []))
    read = rng.choice([0, 15, 50, 80, 95])
    return case(f'holdout-{index}', keys, shards, mutation,
                workers=rng.choice([3, 5, 7, 11, 13, 17, 23]),
                distribution=rng.choice(['uniform', 'sequential', 'hot', 'zipf']),
                records=rng.choice([193, 313, 509, 997]), key_bytes=rng.choice([11, 29, 63, 113]),
                value_bytes=rng.choice([73, 317, 777, 1536, 3072, 5120]),
                read_percent=read, scan_percent=rng.choice([0, min(5, read)]),
                offer_rate=rng.choice([0, 80, 133, 211]))


def reserve(registry, row, fresh):
    # Exclusive creation is also the point of retirement. A failed or
    # interrupted campaign can never make an exposed case fresh again.
    path = registry / shape(row)
    try:
        with path.open('x') as file:
            json.dump(row, file, sort_keys=True)
    except FileExistsError:
        if fresh:
            raise ValueError('holdout shape already exposed')


def generate(suite, seed, registry, count=8):
    if not 0 <= seed < 2**63 or not 1 <= count <= 128:
        raise ValueError('require 63-bit seed and 1..128 holdout rows')
    rng = random.Random(seed)
    if suite == 'holdout':
        if not registry.is_dir() or not all((registry / shape(row)).is_file() for row in regression()):
            raise ValueError('use the existing regression exposure ledger')
        # Never silently substitute another set of cases on replay.
        with (registry / f'seed-{seed}').open('x') as file:
            file.write('reserved\n')
        rows = [sample(rng, i) for i in range(count)]
    else:
        registry.mkdir(parents=True, exist_ok=True)
        (registry / f'seed-{seed}').touch(exist_ok=True)
        rows = {'development': controls, 'regression': regression,
                'sessions': sessions, 'fanout': fanout, 'pairwise': lambda: covering_rows(rng)}[suite]()
    for row in rows:
        row['seed'] = rng.getrandbits(63)
        reserve(registry, row, suite == 'holdout')
    return rows


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('suite', choices=['development', 'regression', 'pairwise', 'sessions', 'fanout', 'holdout'])
    cli.add_argument('output', type=Path)
    cli.add_argument('--registry', type=Path, required=True)
    cli.add_argument('--seed', type=int)
    cli.add_argument('--count', type=int, help='number of holdout cases')
    args = cli.parse_args()
    if args.count is not None and args.suite != 'holdout':
        cli.error('--count only applies to holdout')
    seed = args.seed if args.seed is not None else secrets.randbits(63)
    try:
        if args.output.exists():
            raise ValueError('choose a new output path')
        rows = generate(args.suite, seed, args.registry, 8 if args.count is None else args.count)
        with args.output.open('x') as file:
            json.dump(rows, file, indent=2)
            file.write('\n')
    except (ValueError, OSError) as error:
        cli.error(str(error))
    print(json.dumps(dict(suite=args.suite, seed=seed, rows=len(rows), sha256=digest(rows))))


if __name__ == '__main__':
    main()
