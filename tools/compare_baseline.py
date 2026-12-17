"""Compare a pipeline run against the frozen Phase 0 baseline.

    python tools/compare_baseline.py <run_output_dir> <baseline_output_dir>
           [--interim RUN BASELINE] [--mode exact|cross-env]

Modes:
  exact      (default) Same software environment as the baseline (legacy env): values must be equal.
  cross-env  Different pandas/numpy versions. Floating point summation differs at float32 rounding
             level (~1e-5 K in daily mean temperatures), which flips some values that are rounded at
             the end. Tolerances therefore follow the output precision:
               - heat demand and profiles (rounded to integers): |diff| <= 1
               - COP (rounded to 2 decimals):                  |diff| <= 0.01
               - annual sums per column:                       relative diff <= 1e-5
               - interim spatial demand:                       rtol 1e-4, atol 0.01 MW
               - population mapping and spatial COP:           equal (no float32 sums involved)

Exit code 0 if everything matches within the tolerances of the mode, 1 otherwise.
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
# (file in run interim directory, file in baseline interim directory, cross-env tolerance);
# the run side lists the current cache names first and falls back to the original notebook names
INTERIM_FILES = [
    (['population_DE.pkl', 'population_DE'], 'population_DE', 'equal'),
    (['spatial_space_2008-2008.pkl', 'spatial_space_08'], 'spatial_space_08', 'spatial'),
    (['spatial_water_2008-2008.pkl', 'spatial_water_08'], 'spatial_water_08', 'spatial'),
    (['spatial_cop_2008-2008.pkl', 'spatial_cop'], 'spatial_cop', 'equal'),
]
OUTPUT_ATOL = {'COP': .01, 'default': 1.}
SUM_RTOL = 1e-5
SPATIAL_TOL = dict(rtol=1e-4, atol=1e-2)


def md5(path):
    with open(path, 'rb') as f:
        return hashlib.md5(f.read()).hexdigest()


def output_atol(df, numeric):
    """Absolute tolerance per cell: COP values are rounded to 2 decimals, all others to integers."""
    def tol(label):
        return OUTPUT_ATOL['COP'] if 'COP' in str(label) else OUTPUT_ATOL['default']

    if 'COP' in set(df.index.get_level_values(1)) if df.index.nlevels > 1 else False:
        # stacked shape: the variable is part of the row index
        per_row = np.array([tol(v) for v in df.index.get_level_values(1)])
        return np.repeat(per_row[:, None], len(numeric), axis=1)
    return np.tile(np.array([tol(c) for c in numeric]), (len(df), 1))


def compare_frames(new, old, rtol, atol, check_sums=False):
    """Return (problems, info): problems is empty if equal within tolerance."""
    problems, info = [], []
    if new.shape != old.shape:
        return ['shape {} != baseline {}'.format(new.shape, old.shape)], info
    if not new.index.equals(old.index):
        problems.append('index differs')
    if not new.columns.equals(old.columns):
        return problems + ['columns differ'], info

    numeric = new.select_dtypes(include='number').columns
    for c in [c for c in new.columns if c not in set(numeric)]:
        if not new[c].equals(old[c]):
            problems.append('non-numeric column {} differs'.format(c))

    a = new[numeric].to_numpy(dtype='float64')
    b = old[numeric].to_numpy(dtype='float64')
    nan_mismatch = np.isnan(a) != np.isnan(b)
    if nan_mismatch.any():
        problems.append('NaN pattern differs in {} cells'.format(int(nan_mismatch.sum())))

    diff = np.abs(np.nan_to_num(a) - np.nan_to_num(b))
    # (small epsilon: e.g. 3.27 - 3.26 = 0.010000000000000231 must count as one rounding step of 0.01)
    close = diff <= atol * (1 + 1e-9) + rtol * np.abs(np.nan_to_num(b))
    n_diff = int((diff > 0).sum())
    if n_diff:
        info.append('{} of {} values differ ({:.2%}), max abs diff {:.3g}'.format(
            n_diff, diff.size, n_diff / diff.size, diff.max()))
    if not close.all():
        worst = pd.Series(diff.max(axis=0), index=numeric).sort_values(ascending=False)
        problems.append('{} cells outside tolerance; max abs diff per column:\n{}'.format(
            int((~close).sum()), worst[worst > 0].head(10).to_string()))

    if check_sums:
        sums_new, sums_old = np.nansum(a, axis=0), np.nansum(b, axis=0)
        rel = np.abs(sums_new - sums_old) / np.maximum(np.abs(sums_old), 1e-12)
        info.append('max relative diff of column sums {:.2e}'.format(rel.max()))
        if rel.max() > SUM_RTOL:
            problems.append('column sums differ by up to {:.2e} (limit {:.0e})'.format(rel.max(), SUM_RTOL))
    return problems, info


def _print(status, name, problems, info):
    print('{:<5} {}'.format(status, name))
    for line in info + problems:
        print('      ' + line.replace('\n', '\n      '))


def compare_outputs(run_dir, base_dir, mode):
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
        new, old = pd.read_csv(new_path, **kwargs), pd.read_csv(old_path, **kwargs)
        if mode == 'exact':
            problems, info = compare_frames(new, old, rtol=0, atol=0)
        else:
            numeric = new.select_dtypes(include='number').columns
            problems, info = compare_frames(new, old, rtol=0, atol=output_atol(new, numeric), check_sums=True)
        ok = ok and not problems
        _print('FAIL' if problems else 'PASS', name + ('' if problems else ' (within tolerance)'), problems, info)
    return ok


def compare_interim(run_dir, base_dir, mode):
    ok = True
    for run_names, name, tolerance in INTERIM_FILES:
        old_path = os.path.join(base_dir, name)
        new_path = next((os.path.join(run_dir, n) for n in run_names
                         if os.path.isfile(os.path.join(run_dir, n))), None)
        if new_path is None or not os.path.isfile(old_path):
            print('SKIP  interim/{} (missing)'.format(name))
            continue
        new, old = pd.read_pickle(new_path), pd.read_pickle(old_path)
        if new.equals(old):
            print('PASS  interim/{} (equal)'.format(name))
            continue
        if isinstance(new, pd.Series):
            new, old = new.to_frame(), old.to_frame()
        tol = SPATIAL_TOL if (mode == 'cross-env' and tolerance == 'spatial') else dict(rtol=0, atol=0)
        problems, info = compare_frames(new, old, **tol)
        ok = ok and not problems
        _print('FAIL' if problems else 'PASS',
               'interim/' + name + ('' if problems else ' (within tolerance)'), problems, info)
    return ok


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('run_output')
    p.add_argument('baseline_output')
    p.add_argument('--interim', nargs=2, metavar=('RUN', 'BASELINE'), help='Also compare interim pickles')
    p.add_argument('--mode', choices=['exact', 'cross-env'], default='exact')
    args = p.parse_args(argv)

    print('Mode: {}\n'.format(args.mode))
    ok = compare_outputs(args.run_output, args.baseline_output, args.mode)
    if args.interim:
        ok = compare_interim(args.interim[0], args.interim[1], args.mode) and ok
    print('\nRESULT: {}'.format('PASS' if ok else 'FAIL'))
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
