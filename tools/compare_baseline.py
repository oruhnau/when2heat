"""Compare a pipeline run against the frozen Phase 0 baseline.

    python tools/compare_baseline.py <run_output_dir> <baseline_output_dir> [--interim RUN BASELINE]

1. Data files (CSV): identical bytes -> PASS. Otherwise all numeric columns are compared with
   a tolerance and the largest deviations are reported.
2. Optional: interim pickles (spatial demand, spatial COP, population) with pandas equality.

Exit code 0 if everything matches (exactly or within tolerance), 1 otherwise.
"""

import argparse
import hashlib
import os
import sys

import numpy as np
import pandas as pd

DATA_FILES = {
    # file: read_csv kwargs
    'when2heat.csv': dict(sep=';', decimal=',', index_col=0),
    'when2heat_multiindex.csv': dict(header=[0, 1, 2, 3], index_col=[0, 1]),
    'when2heat_stacked.csv': dict(index_col=[0, 1, 2, 3]),
    'when2heat.xlsx.csv': dict(sep=';', decimal=',', header=[0, 1, 2, 3], index_col=[0, 1]),
}
# (file in run interim directory, file in baseline interim directory); the run side lists the
# current cache names first and falls back to the names of the original notebook
INTERIM_FILES = [
    (['population_DE.pkl', 'population_DE'], 'population_DE'),
    (['spatial_space_2008-2008.pkl', 'spatial_space_08'], 'spatial_space_08'),
    (['spatial_water_2008-2008.pkl', 'spatial_water_08'], 'spatial_water_08'),
    (['spatial_cop_2008-2008.pkl', 'spatial_cop'], 'spatial_cop'),
]


def md5(path):
    with open(path, 'rb') as f:
        return hashlib.md5(f.read()).hexdigest()


def compare_frames(new, old, rtol, atol):
    """Return a list of problems (empty if equal within tolerance)."""
    problems = []
    if new.shape != old.shape:
        return ['shape {} != baseline {}'.format(new.shape, old.shape)]
    if not new.index.equals(old.index):
        problems.append('index differs')
    if not new.columns.equals(old.columns):
        return problems + ['columns differ']

    numeric = new.select_dtypes(include='number').columns
    other = [c for c in new.columns if c not in set(numeric)]
    for c in other:
        if not new[c].equals(old[c]):
            problems.append('non-numeric column {} differs'.format(c))

    a = new[numeric].to_numpy(dtype='float64')
    b = old[numeric].to_numpy(dtype='float64')
    nan_mismatch = np.isnan(a) != np.isnan(b)
    if nan_mismatch.any():
        problems.append('NaN pattern differs in {} cells'.format(int(nan_mismatch.sum())))
    close = np.isclose(a, b, rtol=rtol, atol=atol, equal_nan=True)
    if not close.all():
        diff = np.abs(np.nan_to_num(a) - np.nan_to_num(b))
        worst = pd.Series(diff.max(axis=0), index=numeric).sort_values(ascending=False)
        problems.append('{} cells outside tolerance; max abs diff per column:\n{}'.format(
            int((~close).sum()), worst[worst > 0].head(10).to_string()))
    return problems


def compare_outputs(run_dir, base_dir, rtol, atol):
    ok = True
    for name, kwargs in DATA_FILES.items():
        new_path, old_path = os.path.join(run_dir, name), os.path.join(base_dir, name)
        if not os.path.isfile(old_path):
            print('SKIP  {} (not in baseline)'.format(name))
            continue
        if not os.path.isfile(new_path):
            print('FAIL  {} missing in run'.format(name))
            ok = False
            continue
        if md5(new_path) == md5(old_path):
            print('PASS  {} (identical)'.format(name))
            continue
        problems = compare_frames(pd.read_csv(new_path, **kwargs), pd.read_csv(old_path, **kwargs), rtol, atol)
        if problems:
            ok = False
            print('FAIL  {}\n      {}'.format(name, '\n      '.join(problems)))
        else:
            print('PASS  {} (within tolerance, not byte-identical)'.format(name))
    return ok


def compare_interim(run_dir, base_dir):
    ok = True
    for run_names, name in INTERIM_FILES:
        old_path = os.path.join(base_dir, name)
        new_path = next((os.path.join(run_dir, n) for n in run_names
                         if os.path.isfile(os.path.join(run_dir, n))), None)
        if new_path is None or not os.path.isfile(old_path):
            print('SKIP  interim/{} (missing)'.format(name))
            continue
        new, old = pd.read_pickle(new_path), pd.read_pickle(old_path)
        if new.equals(old):
            print('PASS  interim/{} (equal)'.format(name))
        else:
            ok = False
            print('FAIL  interim/{} differs'.format(name))
    return ok


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('run_output')
    p.add_argument('baseline_output')
    p.add_argument('--interim', nargs=2, metavar=('RUN', 'BASELINE'), help='Also compare interim pickles')
    p.add_argument('--rtol', type=float, default=1e-6)
    p.add_argument('--atol', type=float, default=1e-9)
    args = p.parse_args(argv)

    ok = compare_outputs(args.run_output, args.baseline_output, args.rtol, args.atol)
    if args.interim:
        ok = compare_interim(*args.interim) and ok
    print('\nRESULT: {}'.format('PASS' if ok else 'FAIL'))
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
