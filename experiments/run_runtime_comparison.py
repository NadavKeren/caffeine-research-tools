"""
Runtime comparison: RankMap (latency objective) against the original adaptive pipeline (FGHC,
the full-ghost SampledHillClimber), both at 16 quanta deciding every 10 cache-capacities.

Each run is the simulator's installDist binary in its own JVM with a private config file, run one
at a time so runs do not compete for the CPU. Two times are kept per run:

- Wall Time: the whole JVM process, from launch to exit. This is the number that includes building
  RankMap's tables (the allocation tree, the shadow boards and the estimator state are set up in
  the policy's constructor), trace parsing and JVM start-up, which the simulator's own Time leaves
  out. Trace parsing and start-up are the same for both algorithms.
- Policy Time: the simulator's Time column, the stopwatch around policy.record() only.

RankMap runs with rank-map.precompute.mode = off, so the shadow boards are maintained live inside
the run rather than replayed from a recording, and the decision log and score dump are off so no
extra I/O is timed.

The settings come from run_experiments.py (rankmap_settings, FGHC_SETTINGS, BLOCK_EXTRA_SETTINGS).
Only the launch differs: run_experiments.py goes through gradle and conf.json's caffeine_root,
which would time gradle and point at a checkout without RankMap.
"""
import argparse
import os
import re
import subprocess
import time
from pathlib import Path

import pandas as pd

import run_experiments as rx

CAFFEINE_ROOT = Path('/home/nadav/caching/caffeine-workspace1')
SIMULATOR = CAFFEINE_ROOT / 'simulator' / 'build' / 'install' / 'simulator' / 'bin' / 'simulator'

TRACE_DISTS = '-A-N-99-140-B-N-316-363-C-N-649-700.xz'
ALL_IBM_TRACES = ['ibm010', 'ibm012', 'ibm024', 'ibm029', 'ibm031', 'ibm034']

NUM_OF_QUANTA = 16
DECISION_MULTIPLIER = 10
FGHC_BLOCKS = ["LA-LRU", "LA-LFU", "LBU"]
SEED = 1033096058


def hocon_value(v):
    if isinstance(v, bool):
        return 'true' if v else 'false'
    if isinstance(v, str):
        return f'"{v}"'
    if isinstance(v, list):
        return '[' + ', '.join(hocon_value(x) for x in v) + ']'
    return str(v)


def fghc_settings(cache_size: int) -> dict:
    quotas = rx.even_quotas(NUM_OF_QUANTA, len(FGHC_BLOCKS))
    settings = {"pipeline.num-of-blocks" : len(FGHC_BLOCKS),
                "pipeline.num-of-quanta" : NUM_OF_QUANTA,
                "pipeline.quantum-size" : cache_size // NUM_OF_QUANTA,
                **rx.RANKMAP_BURST_SETTINGS,
                **rx.FGHC_SETTINGS,
                'sampled-hill-climber.adaption-multiplier' : DECISION_MULTIPLIER,
                'sampled-hill-climber.objective' : 'latency'}
    for idx, block_type in enumerate(FGHC_BLOCKS):
        settings[f"pipeline.blocks.{idx}.type"] = block_type
        settings[f"pipeline.blocks.{idx}.quota"] = quotas[idx]
        for key, value in rx.BLOCK_EXTRA_SETTINGS[block_type].items():
            settings[f"pipeline.blocks.{idx}.{key}"] = value
    return settings


def rankmap_settings(cache_size: int, estimator: str, out_dir: Path) -> dict:
    settings = rx.rankmap_settings(cache_size, cache_size // NUM_OF_QUANTA, NUM_OF_QUANTA, 'latency',
                                   DECISION_MULTIPLIER, DECISION_MULTIPLIER * cache_size,
                                   precompute_mode='off', decision_log='')
    settings['rank-map.benefit.estimator'] = estimator
    settings['rank-map.score-dump'] = ''
    settings['rank-map.precompute.directory'] = str(out_dir / 'rank-data')
    return settings


def run_once(trace_path: Path, cache_size: int, policy: str, settings: dict, name: str,
             out_dir: Path, heap: str) -> dict:
    run_dir = out_dir / name
    run_dir.mkdir(parents=True, exist_ok=True)
    csv = run_dir / 'report.csv'
    conf = {"files.paths" : [str(trace_path)], "files.format" : "LATENCY",
            "maximum-size" : cache_size, "policies" : [policy], "admission" : ["Always"],
            "random-seed" : SEED, "report.format" : "csv", "report.output" : str(csv),
            **settings}
    conf_file = run_dir / 'sim.conf'
    conf_file.write_text('caffeine.simulator {\n'
                         + '\n'.join(f'  {k} = {hocon_value(v)}' for k, v in conf.items())
                         + '\n}\n')

    env = {**os.environ, 'JAVA_OPTS' : f'-Xmx{heap} -Dconfig.file={conf_file}'}
    start = time.perf_counter()
    with open(run_dir / 'sim.log', 'w') as log:
        rc = subprocess.call([str(SIMULATOR)], env=env, cwd=run_dir, stdout=log, stderr=subprocess.STDOUT)
    wall = time.perf_counter() - start
    if rc != 0:
        raise RuntimeError(f'{name} failed with exit code {rc}, see {run_dir / "sim.log"}')

    report = pd.read_csv(csv)
    executed = re.findall(r'Executed in (.*)', (run_dir / 'sim.log').read_text())
    return {'Wall Time (s)' : wall,
            'Policy Time (s)' : report['Time'].iloc[0] / 1000,
            'Simulator Reported' : executed[-1] if executed else '',
            'Average Penalty' : report['Average Penalty'].iloc[0],
            'Hit Rate' : report['Hit Rate'].iloc[0],
            'Requests' : report['Requests'].iloc[0],
            'Policy' : report['Policy'].iloc[0]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--traces', default=','.join(ALL_IBM_TRACES))
    parser.add_argument('--repetitions', type=int, default=3)
    parser.add_argument('--estimators', default='item-ewma,fetch-window',
                        help='RankMap latency benefit estimators to time')
    parser.add_argument('--algorithms', default='', help='Comma separated subset of algorithm labels to run (default: all)')
    parser.add_argument('--heap', default='8g')
    parser.add_argument('--out', default=str(Path(rx.RESULTS_DIR) / 'runtime-comparison'))
    args = parser.parse_args()

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    estimators = [e for e in args.estimators.split(',') if e]

    #* Runs already in runs.csv are kept and not repeated, so the sweep can be extended or resumed.
    runs_csv = out_dir / 'runs.csv'
    rows = pd.read_csv(runs_csv).to_dict('records') if runs_csv.is_file() else []
    done = {(r['Trace'], r['Algorithm'], r['Repetition']) for r in rows}

    for trace in args.traces.split(','):
        cache_size = rx.SIZES[trace]
        trace_path = Path(rx.TRACES_DIR) / 'latency' / f'{trace}{TRACE_DISTS}'
        algorithms = [('FGHC', 'latency-aware.SampledHillClimber', fghc_settings(cache_size))]
        algorithms += [(f'RankMap-{e}', 'latency-aware.RankMap', rankmap_settings(cache_size, e, out_dir))
                       for e in estimators]

        if args.algorithms:
            wanted = set(args.algorithms.split(','))
            algorithms = [a for a in algorithms if a[0] in wanted]

        #* Interleave the algorithms within each repetition so drift in machine load hits all alike.
        for rep in range(args.repetitions):
            for label, policy, settings in algorithms:
                if (trace, label, rep) in done:
                    continue
                name = f'{trace}-{cache_size}-{label}-r{rep}'
                rx.console.log(f'[bold #a98467]{name}')
                result = run_once(trace_path, cache_size, policy, settings, name, out_dir, args.heap)
                rx.console.log(f"  wall {result['Wall Time (s)']:.1f}s, policy {result['Policy Time (s)']:.1f}s, "
                               f"avg penalty {result['Average Penalty']:.2f}")
                rows.append({'Trace' : trace, 'Cache Size' : cache_size, 'Algorithm' : label,
                             'Repetition' : rep, **result})
                pd.DataFrame(rows).to_csv(runs_csv, index=False)

    runs = pd.DataFrame(rows)
    summary = (runs.groupby(['Trace', 'Cache Size', 'Algorithm'])
                   .agg(**{'Wall Mean (s)' : ('Wall Time (s)', 'mean'),
                           'Wall Min (s)' : ('Wall Time (s)', 'min'),
                           'Wall Max (s)' : ('Wall Time (s)', 'max'),
                           'Policy Mean (s)' : ('Policy Time (s)', 'mean'),
                           'Policy Min (s)' : ('Policy Time (s)', 'min'),
                           'Average Penalty' : ('Average Penalty', 'first'),
                           'Requests' : ('Requests', 'first')})
                   .reset_index())
    summary.to_csv(out_dir / 'summary.csv', index=False)
    rx.console.print(summary.to_string(index=False))


if __name__ == '__main__':
    main()
