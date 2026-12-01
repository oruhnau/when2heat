"""Command line interface.

    python -m when2heat run [--config config.yaml] [--countries DE AT] [--years 2008 2010]
    python -m when2heat download [--config config.yaml] [--only wind temperature population] [--dry-run]

After ``pip install -e .`` the same is available as ``when2heat run ...``.
"""

import argparse
import logging
import sys
import time

from when2heat import config as config_module
from when2heat import download, pipeline


def _load_config(args):
    years = None
    if args.years:
        start, end = (args.years[0], args.years[-1])
        years = {'start': start, 'end': end}
    return config_module.load(args.config, countries=args.countries, years=years)


def _add_common(parser):
    parser.add_argument('--config', default='config.yaml', help='YAML config file (default: config.yaml)')
    parser.add_argument('--countries', nargs='+', help='Override countries, e.g. DE AT')
    parser.add_argument('--years', type=int, nargs='+', metavar='YEAR',
                        help='Override years: one year or START END')


def main(argv=None):
    parser = argparse.ArgumentParser(prog='when2heat', description='When2Heat heat demand and COP time series')
    sub = parser.add_subparsers(dest='command')

    p_run = sub.add_parser('run', help='Run the processing pipeline')
    _add_common(p_run)

    p_dl = sub.add_parser('download', help='Download ERA5 weather and population input data')
    _add_common(p_dl)
    p_dl.add_argument('--only', nargs='+', choices=['wind', 'temperature', 'population'],
                      help='Download only these datasets (default: all)')
    p_dl.add_argument('--data-format', default='netcdf', help="CDS data_format (default: netcdf)")
    p_dl.add_argument('--grid', type=float, default=None,
                      help='ERA5 grid resolution in degrees (default: none, as in the original code)')
    p_dl.add_argument('--dry-run', action='store_true', help='Show requests without downloading')

    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return 1
    if args.years and len(args.years) > 2:
        parser.error('--years takes one year or START END')

    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s: %(message)s')
    cfg = _load_config(args)

    started = time.time()
    if args.command == 'run':
        pipeline.run(cfg)
    elif args.command == 'download':
        selected = set(args.only or ['wind', 'temperature', 'population'])
        if 'population' in selected:
            download.population(cfg.paths.input, dry_run=args.dry_run)
        if selected & {'wind', 'temperature'}:
            download.weather(cfg.paths.input, cfg.years, wind='wind' in selected,
                             temperature='temperature' in selected, data_format=args.data_format,
                             grid=args.grid, dry_run=args.dry_run)
    logging.getLogger('when2heat').info('Finished in %.1f min', (time.time() - started) / 60)
    return 0


if __name__ == '__main__':
    sys.exit(main())
