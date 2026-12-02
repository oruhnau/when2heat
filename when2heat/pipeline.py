"""The When2Heat processing pipeline, split into stages.

The stages connect file access (``when2heat.io``) with the computation (``when2heat.core``);
the order of calls reproduces the original processing notebook exactly. Each stage takes the
config and the results of earlier stages, so the notebook can run them one by one, while
``run`` executes everything.

Intermediate results are cached in the interim directory (``output.cache``):
- the population mapping per country is always reused if computed with the same settings;
- spatial demand and COP are only reused with ``resume=True`` (``--resume`` on the command line),
  and only if countries, years and model parameters are unchanged.
"""

import logging
import os
import shutil
from dataclasses import dataclass

import pandas as pd

from when2heat import plotting
from when2heat.core import cop, demand, population, weather
from when2heat.io import metadata, read, statistics, write
from when2heat.io.cache import Cache

log = logging.getLogger(__name__)


@dataclass
class Preprocessed:
    mapped_population: dict
    wind: pd.Series
    temperature: pd.DataFrame


@dataclass
class Demand:
    spatial_space: pd.DataFrame
    spatial_water: pd.DataFrame
    final_heat: pd.DataFrame


def _cache(cfg):
    return Cache(cfg.paths.interim, enabled=cfg.output.cache)


def _years_tag(cfg):
    return '{}-{}'.format(cfg.year_start, cfg.year_end)


# ------------------------------------------------------------------------- preprocessing

def map_population(cfg):
    """Population per weather grid point for each country, cached per country."""
    cache = _cache(cfg)
    settings = cfg.cache_settings('population')
    input_path = str(cfg.paths.input)

    population_grid = None
    grid = None
    mapped_population = {}
    for country in cfg.countries:
        name = 'population_{}'.format(country)
        s = cache.load(name, settings)
        if s is None:
            if population_grid is None:
                log.info('Reading population data and building the weather grid')
                population_grid = read.population(input_path)
                grid = population.weather_grid(read.wind(input_path).columns, cfg.model.population_cell_size)
            log.info('Mapping population: %s', country)
            s = population.map_country(population_grid, grid, country)
            cache.save(name, s, settings)
        mapped_population[country] = s
    return mapped_population


def run_preprocessing(cfg):
    """Re-map population to the weather grid, average wind, filter weather data by country."""
    for path in [cfg.paths.input, cfg.paths.interim]:
        os.makedirs(str(path), exist_ok=True)
    input_path = str(cfg.paths.input)

    mapped_population = map_population(cfg)
    if cfg.output.plot:
        plotting.population(mapped_population, cfg.countries[0])

    log.info('Preprocessing: wind')
    wind_average = weather.average_wind(read.wind(input_path))
    if cfg.output.plot:
        plotting.wind(wind_average)
    wind = weather.wind_by_country(wind_average, mapped_population)

    log.info('Preprocessing: temperature')
    temperature = weather.combine_temperatures({
        name: weather.temperature_by_country(read.temperature(input_path, cfg.years, parameter),
                                             mapped_population)
        for name, parameter in [('air', 't2m'), ('soil', 'stl1')]
    })
    return Preprocessed(mapped_population, wind, temperature)


# ------------------------------------------------------------------------------- demand

def compute_spatial_demand(cfg, pre):
    """Spatial hourly space and water heating demand (normalised and scaled)."""
    input_path = str(cfg.paths.input)
    params = cfg.model

    log.info('Demand: reference temperature and heating threshold adjustment')
    reference_temperature = demand.reference_temperature(pre.temperature['air'],
                                                         days=params.reference_temperature_days,
                                                         decay=params.reference_temperature_decay)
    heating_thresholds = read.heating_thresholds(input_path)
    adjusted_temperature = demand.adjust_temperature(reference_temperature, heating_thresholds)

    log.info('Demand: daily demand')
    daily_parameters = read.daily_parameters(input_path)
    daily_heat = demand.daily_heat(adjusted_temperature, pre.wind, daily_parameters,
                                   wind_threshold=params.wind_threshold)
    daily_water = demand.daily_water(adjusted_temperature, pre.wind, daily_parameters,
                                     wind_threshold=params.wind_threshold)

    # Hourly factors use the unadjusted reference temperature, as in the original notebook
    log.info('Demand: hourly demand')
    hourly_parameters = read.hourly_parameters(input_path)
    hourly_heat = demand.hourly_heat(daily_heat, reference_temperature, hourly_parameters)
    hourly_water = demand.hourly_water(daily_water, reference_temperature, hourly_parameters)
    hourly_space = (hourly_heat - hourly_water).clip(lower=0)

    log.info('Demand: weighting and scaling')
    annual = statistics.load(cfg.statistics.source, cfg.statistics.path)
    finishing_kwargs = dict(residential_split=params.residential_split,
                            countries_without_statistics=params.countries_without_statistics)
    spatial_space = demand.finishing(hourly_space, pre.mapped_population, annual['space'], **finishing_kwargs)
    spatial_water = demand.finishing(hourly_water, pre.mapped_population, annual['water'], **finishing_kwargs)
    return spatial_space, spatial_water


def run_demand(cfg, pre, resume=False):
    """Spatial and country-aggregated heat demand time series."""
    cache = _cache(cfg)
    settings = cfg.cache_settings('demand')
    names = ['spatial_space_' + _years_tag(cfg), 'spatial_water_' + _years_tag(cfg)]

    cached = [cache.load(name, settings) for name in names] if resume else [None, None]
    if all(c is not None for c in cached):
        spatial_space, spatial_water = cached
    else:
        spatial_space, spatial_water = compute_spatial_demand(cfg, pre)
        for name, df in zip(names, [spatial_space, spatial_water]):
            cache.save(name, df, settings)

    log.info('Demand: aggregation')
    final_heat = demand.combine(spatial_space, spatial_water)
    return Demand(spatial_space, spatial_water, final_heat)


# ---------------------------------------------------------------------------------- COP

def compute_spatial_cop(cfg, pre):
    """Spatial hourly COP for all source/sink combinations."""
    params = cfg.model
    log.info('COP: source and sink temperatures, COP curves')
    source_temperature = cop.source_temperature(pre.temperature,
                                                source_temperature_difference=params.source_temperature_difference,
                                                groundwater_temperature=params.groundwater_temperature)
    sink_temperature = cop.sink_temperature(pre.temperature, sink_curves=params.sink_curves)
    cop_parameters = read.cop_parameters(str(cfg.paths.input))
    return cop.spatial_cop(source_temperature, sink_temperature, cop_parameters,
                           min_temperature_difference=params.cop_min_temperature_difference)


def run_cop(cfg, pre, dem, resume=False):
    """COP time series, aggregated with the spatial heat demand as weights."""
    cache = _cache(cfg)
    settings = cfg.cache_settings('cop')
    name = 'spatial_cop_' + _years_tag(cfg)

    spatial_cop = cache.load(name, settings) if resume else None
    if spatial_cop is None:
        spatial_cop = compute_spatial_cop(cfg, pre)
        cache.save(name, spatial_cop, settings)

    log.info('COP: aggregation and correction')
    return cop.finishing(spatial_cop, dem.spatial_space, dem.spatial_water,
                         correction=cfg.model.cop_correction)


# ------------------------------------------------------------------------------ writing

def run_writing(cfg, final_heat, final_cop):
    """Write data in all shapes, metadata, optional input copy and checksums."""
    output_path = str(cfg.output_path)
    os.makedirs(output_path, exist_ok=True)

    log.info('Writing: data to %s', output_path)
    shaped_dfs = write.shaping(final_heat, final_cop)
    write.to_sql(shaped_dfs, output_path)
    write.to_csv(shaped_dfs, output_path)

    log.info('Writing: metadata')
    metadata.make_json(shaped_dfs, cfg.version, cfg.changes, cfg.year_start, cfg.year_end, output_path)

    if cfg.output.copy_input_data:
        target = os.path.join(output_path, 'original_data')
        if os.path.exists(target):
            log.warning('%s exists, input data not copied again', target)
        else:
            log.info('Writing: copy of input data')
            shutil.copytree(str(cfg.paths.input), target)

    copy_to = str(cfg.repo_root) if cfg.output.checksums_to_repo_root else None
    metadata.checksums(output_path, copy_to=copy_to)
    return shaped_dfs


def run(cfg, resume=False):
    """Run the complete pipeline (without download)."""
    pre = run_preprocessing(cfg)
    dem = run_demand(cfg, pre, resume=resume)
    final_cop = run_cop(cfg, pre, dem, resume=resume)
    run_writing(cfg, dem.final_heat, final_cop)
    log.info('Done: %s', cfg.output_path)
