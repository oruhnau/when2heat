"""The When2Heat processing pipeline, split into stages.

The order of calls reproduces the original processing notebook exactly. Each stage takes the
config and the results of earlier stages, so the notebook can run them one by one and inspect
intermediate results, while ``run`` executes everything.
"""

import logging
import os
import shutil
from dataclasses import dataclass

import pandas as pd

from when2heat import cop, demand, metadata, preprocess, read, write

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


def _make_dirs(cfg):
    for path in [cfg.paths.input, cfg.paths.interim, cfg.output_path]:
        os.makedirs(str(path), exist_ok=True)


def _safepoint_suffix(cfg):
    # Naming of the original notebook: last two digits of the first year
    return str(cfg.year_start)[-2:]


def run_preprocessing(cfg):
    """Re-map population to the weather grid, filter wind and temperature by country."""
    _make_dirs(cfg)
    input_path, interim_path = str(cfg.paths.input), str(cfg.paths.interim)

    log.info('Preprocessing: population mapping for %s', cfg.countries)
    mapped_population = preprocess.map_population(input_path, cfg.countries, interim_path,
                                                  plot=cfg.output.plot)
    log.info('Preprocessing: wind and temperature')
    wind = preprocess.wind(input_path, mapped_population, plot=cfg.output.plot)
    temperature = preprocess.temperature(input_path, cfg.year_start, cfg.year_end, mapped_population)
    return Preprocessed(mapped_population, wind, temperature)


def run_demand(cfg, pre):
    """Spatial and country-aggregated heat demand time series."""
    input_path = str(cfg.paths.input)
    params = cfg.model

    log.info('Demand: reference temperature and heating threshold adjustment')
    reference_temperature = demand.reference_temperature(pre.temperature['air'])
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
    building_database = read.building_database(input_path)
    finishing_kwargs = dict(residential_split=params.residential_split,
                            countries_without_statistics=params.countries_without_statistics)
    spatial_space = demand.finishing(hourly_space, pre.mapped_population,
                                     building_database['space'], **finishing_kwargs)
    spatial_water = demand.finishing(hourly_water, pre.mapped_population,
                                     building_database['water'], **finishing_kwargs)

    if cfg.output.save_safepoints:
        suffix = _safepoint_suffix(cfg)
        spatial_space.to_pickle(str(cfg.paths.interim / ('spatial_space_' + suffix)))
        spatial_water.to_pickle(str(cfg.paths.interim / ('spatial_water_' + suffix)))

    log.info('Demand: aggregation')
    final_heat = demand.combine(spatial_space, spatial_water)
    return Demand(spatial_space, spatial_water, final_heat)


def load_demand_safepoint(cfg):
    """Reload spatial demand saved by ``run_demand`` (replaces the notebook safepoint cells)."""
    suffix = _safepoint_suffix(cfg)
    spatial_space = pd.read_pickle(str(cfg.paths.interim / ('spatial_space_' + suffix)))[cfg.countries]
    spatial_water = pd.read_pickle(str(cfg.paths.interim / ('spatial_water_' + suffix)))[cfg.countries]
    return Demand(spatial_space, spatial_water, demand.combine(spatial_space, spatial_water))


def run_cop(cfg, pre, dem):
    """Spatial COP time series, aggregated with the spatial heat demand as weights."""
    log.info('COP: source and sink temperatures, COP curves')
    source_temperature = cop.source_temperature(pre.temperature)
    sink_temperature = cop.sink_temperature(pre.temperature)
    cop_parameters = read.cop_parameters(str(cfg.paths.input))
    spatial_cop = cop.spatial_cop(source_temperature, sink_temperature, cop_parameters)

    if cfg.output.save_safepoints:
        spatial_cop.to_pickle(str(cfg.paths.interim / 'spatial_cop'))

    log.info('COP: aggregation and correction')
    return cop.finishing(spatial_cop, dem.spatial_space, dem.spatial_water,
                         correction=cfg.model.cop_correction)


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


def run(cfg):
    """Run the complete pipeline (without download)."""
    pre = run_preprocessing(cfg)
    dem = run_demand(cfg, pre)
    final_cop = run_cop(cfg, pre, dem)
    run_writing(cfg, dem.final_heat, final_cop)
    log.info('Done: %s', cfg.output_path)
