"""Simple Python interface for running When2Heat without the command line.

    import when2heat
    when2heat.download('config.yaml')                         # ERA5 weather and population data
    when2heat.prepare_statistics('config.yaml', excel_dir=...) # JRC-IDEES 2015 Excel -> CSV
    when2heat.run('config.yaml')                              # complete pipeline

Each function accepts a config file path or an already loaded config (``when2heat.config.load``),
and optional overrides for countries and years. The command line interface calls the same functions.
"""

import logging

from when2heat import config as config_module
from when2heat import pipeline
from when2heat.io import download as download_module
from when2heat.io import statistics

log = logging.getLogger(__name__)


def setup_logging(verbose=False):
    """Show progress messages (call once, e.g. at the top of a script or notebook)."""
    logging.basicConfig(level=logging.DEBUG if verbose else logging.INFO,
                        format='%(asctime)s %(levelname)s %(name)s: %(message)s')


def _config(cfg, countries=None, years=None):
    if isinstance(cfg, config_module.Config):
        if countries is not None or years is not None:
            raise ValueError('Overrides are only supported when passing a config file path')
        return cfg
    if years is not None:
        if isinstance(years, int):
            years = (years, years)
        years = {'start': years[0], 'end': years[-1]}
    return config_module.load(cfg, countries=countries, years=years)


def run(cfg='config.yaml', countries=None, years=None, resume=False):
    """Run the complete pipeline and return the loaded config.

    years: one year (2008) or (start, end). resume: reuse cached spatial demand and COP.
    """
    cfg = _config(cfg, countries, years)
    pipeline.run(cfg, resume=resume)
    return cfg


def download(cfg='config.yaml', countries=None, years=None, wind=True, temperature=True, population=True,
             data_format='netcdf', grid=None, dry_run=False):
    """Download ERA5 weather and GEOSTAT population data (needs cdsapi>=0.7 and ~/.cdsapirc).

    Temperatures are downloaded for the run years and the normalisation reference years
    (``model.normalisation_years``, default 2011).
    """
    cfg = _config(cfg, countries, years)
    if population:
        download_module.population(cfg.paths.input, dry_run=dry_run)
    if wind or temperature:
        download_module.weather(cfg.paths.input, cfg.weather_years, wind=wind, temperature=temperature,
                                data_format=data_format, grid=grid, area=cfg.download.area,
                                wind_years=cfg.wind_years, dry_run=dry_run)
    return cfg


def prepare_statistics(cfg='config.yaml', excel_dir=None, start_year='2008', end_year='2015', countries=None):
    """Convert the unzipped JRC-IDEES 2015 Excel files into the CSV files used for scaling."""
    if excel_dir is None:
        raise ValueError('excel_dir: directory with the unzipped JRC-IDEES-2015_<Sector>_<CC>.xlsx files')
    cfg = _config(cfg, countries)
    if cfg.statistics.source != 'jrc_idees_2015':
        raise ValueError('prepare_statistics converts JRC-IDEES 2015 only (config source: {})'
                         .format(cfg.statistics.source))
    selected = [c for c in cfg.countries if c not in cfg.model.countries_without_statistics]
    statistics.convert_jrc_idees_2015(excel_dir, selected, cfg.statistics.path,
                                      start_year=str(start_year), end_year=str(end_year))
    return cfg
