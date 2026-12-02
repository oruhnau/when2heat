"""Command line interface.

    python -m when2heat download [--config config.yaml] [--only wind temperature population] [--dry-run]
    python -m when2heat prepare-statistics --excel-dir <unzipped JRC-IDEES 2015 files> [--config ...]
    python -m when2heat run [--config config.yaml] [--countries DE AT] [--years 2008 2010] [--resume]

After ``pip install -e .`` the same is available as ``when2heat run ...``.
"""

import argparse
import logging
import sys
import time

from when2heat import api
from when2heat import config as config_module


def _load_config(args):
    years = None
    if args.years:
        years = {'start': args.years[0], 'end': args.years[-1]}
    return config_module.load(args.config, countries=args.countries, years=years)


def _add_common(parser):
    parser.add_argument('--config', default='config.yaml', help='YAML config file (default: config.yaml)')
    parser.add_argument('--countries', nargs='+', help='Override countries, e.g. DE AT')
    parser.add_argument('--years', type=int, nargs='+', metavar='YEAR',
                        help='Override years: one year or START END')


def build_parser():
    parser = argparse.ArgumentParser(prog='when2heat', description='When2Heat heat demand and COP time series')
    parser.add_argument('-v', '--verbose', action='store_true', help='Debug logging')
    sub = parser.add_subparsers(dest='command')

    p_run = sub.add_parser('run', help='Run the processing pipeline')
    _add_common(p_run)
    p_run.add_argument('--resume', action='store_true',
                       help='Reuse cached spatial demand and COP if computed with the same settings')

    p_dl = sub.add_parser('download', help='Download ERA5 weather and population input data')
    _add_common(p_dl)
    p_dl.add_argument('--only', nargs='+', choices=['wind', 'temperature', 'population'],
                      help='Download only these datasets (default: all)')
    p_dl.add_argument('--data-format', default='netcdf', help='CDS data_format (default: netcdf)')
    p_dl.add_argument('--grid', type=float, default=None,
                      help='ERA5 grid resolution in degrees (default: none, as in the original code)')
    p_dl.add_argument('--dry-run', action='store_true', help='Show requests without downloading')

    p_st = sub.add_parser('prepare-statistics',
                          help='Convert JRC-IDEES 2015 Excel files to the CSV files used for scaling')
    _add_common(p_st)
    p_st.add_argument('--excel-dir', required=True,
                      help='Directory with unzipped JRC-IDEES-2015_<Sector>_<CC>.xlsx files')
    p_st.add_argument('--start', default='2008', help='First year (default: 2008)')
    p_st.add_argument('--end', default='2015', help='Last year (default: 2015)')
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return 1
    if args.years and len(args.years) > 2:
        parser.error('--years takes one year or START END')

    api.setup_logging(args.verbose)

    started = time.time()
    try:
        cfg = _load_config(args)
        if args.command == 'run':
            api.run(cfg, resume=args.resume)
        elif args.command == 'download':
            selected = set(args.only or ['wind', 'temperature', 'population'])
            api.download(cfg, wind='wind' in selected, temperature='temperature' in selected,
                         population='population' in selected, data_format=args.data_format,
                         grid=args.grid, dry_run=args.dry_run)
        elif args.command == 'prepare-statistics':
            api.prepare_statistics(cfg, excel_dir=args.excel_dir, start_year=args.start, end_year=args.end)
    except ValueError as e:
        parser.error(str(e))

    logging.getLogger('when2heat').info('Finished in %.1f min', (time.time() - started) / 60)
    return 0


if __name__ == '__main__':
    sys.exit(main())
