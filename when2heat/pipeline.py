"""The When2Heat processing pipeline, split into stages.

The stages connect file access (``when2heat.io``) with the computation (``when2heat.core``);
the order of calls reproduces the original processing notebook exactly. Each stage takes the
config and the results of earlier stages, so the notebook can run them one by one, while
``run`` executes everything.

Heat demand and COP are computed country by country (``run_countries``), so memory use depends
on the largest country, not on the number of countries.

Intermediate results are cached in the interim directory (``output.cache``):
- the population mapping per country is always reused if computed with the same settings;
- national results per country are only reused with ``resume=True`` (``--resume`` on the command
  line), and only if years and model parameters are unchanged. An interrupted run can thus be
  resumed country by country.
"""

import functools
import logging
import os
import shutil
from dataclasses import dataclass

import pandas as pd

from when2heat import plotting
from when2heat.core import cop, demand, population, weather
from when2heat.core.misc import to_local_time
from when2heat.io import metadata, read, statistics, write
from when2heat.io.cache import Cache

log = logging.getLogger(__name__)


@dataclass
class Preprocessed:
    mapped_population: dict
    wind: pd.Series
    temperature: pd.DataFrame
    # Air temperature of the normalisation reference years (model.normalisation_years); None if these
    # are the years of the run, then the run itself is the reference
    reference_air: pd.DataFrame = None


def deterministic(func=None):
    """Context (or decorator) in which results do not depend on how many countries are computed together.

    pandas evaluates arithmetic on large DataFrames (> 1e6 values) with numexpr and on small ones
    with numpy; both can differ in the last bit, which flips values at rounding boundaries (e.g. the
    spatial COP of a country computed alone or together with other countries). Disabling numexpr
    makes all frame sizes use numpy.
    """
    if func is None:
        return pd.option_context('compute.use_numexpr', False)

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        with pd.option_context('compute.use_numexpr', False):
            return func(*args, **kwargs)
    return wrapper


def _cache(cfg):
    return Cache(cfg.paths.interim, enabled=cfg.output.cache)


def _years_tag(cfg):
    return '{}-{}'.format(cfg.year_start, cfg.year_end)


def _years_label(years):
    return str(years[0]) if len(years) == 1 else '{}-{}'.format(years[0], years[-1])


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


@deterministic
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

    reference_air = None
    if cfg.normalisation_years != cfg.years:
        log.info('Preprocessing: air temperature of the normalisation reference years %s',
                 _years_label(cfg.normalisation_years))
        reference_air = weather.temperature_by_country(read.temperature(input_path, cfg.normalisation_years, 't2m'),
                                                       mapped_population)
    return Preprocessed(mapped_population, wind, temperature, reference_air)


# -------------------------------------------------------------- demand and COP per country

@dataclass
class CountryResult:
    """Spatial results of one country (only kept while the country is processed)."""
    spatial_space: pd.DataFrame
    spatial_water: pd.DataFrame
    spatial_cop: pd.DataFrame


@dataclass
class Results:
    """National results of all countries."""
    final_heat: pd.DataFrame
    final_cop: pd.DataFrame


def _country_inputs(pre, country):
    """Preprocessed data of one country (keeping the 'country' level)."""
    return Preprocessed(
        mapped_population={country: pre.mapped_population[country]},
        wind=pre.wind.xs(country, level='country', drop_level=False),
        temperature=pre.temperature.xs(country, level='country', axis=1, drop_level=False),
        reference_air=(None if pre.reference_air is None else
                       pre.reference_air.xs(country, level='country', axis=1, drop_level=False)),
    )


def check_statistics(cfg, annual):
    """Fail early with a clear message if annual statistics are missing for a country."""
    needed = [c for c in cfg.countries if c not in cfg.model.countries_without_statistics]
    for application, sectors in annual.items():
        for sector, df in sectors.items():
            missing = [c for c in needed if c not in df.index]
            if missing:
                raise ValueError(
                    'No annual statistics ({} {}) for {} in {}. Prepare them (prepare-statistics) or add the '
                    'countries to model.countries_without_statistics.'.format(
                        sector, application, missing, cfg.statistics.path))


def hourly_demand(cfg, air, wind, country, years):
    """Hourly space and water heating demand per grid point (local time, before population weighting).

    air: air temperature [K] of the country on the UTC index of the weather data.
    """
    input_path = str(cfg.paths.input)
    params = cfg.model

    # Heat demand: the BGW/BDEW profiles refer to local days and clock times, so the demand is computed
    # on local time (ERA5 is UTC); hours outside the local years are dropped (bug log #8)
    local_air = to_local_time(air, country, years=years)

    # Reference temperature, heating threshold adjustment
    reference_temperature = demand.reference_temperature(local_air,
                                                         days=params.reference_temperature_days,
                                                         decay=params.reference_temperature_decay)
    heating_thresholds = read.heating_thresholds(input_path)
    adjusted_temperature = demand.adjust_temperature(reference_temperature, heating_thresholds)

    # Daily demand
    daily_parameters = read.daily_parameters(input_path)
    daily_heat = demand.daily_heat(adjusted_temperature, wind, daily_parameters,
                                   wind_threshold=params.wind_threshold)
    daily_water = demand.daily_water(adjusted_temperature, wind, daily_parameters,
                                     wind_threshold=params.wind_threshold)

    # Hourly demand; hourly factors use the unadjusted reference temperature, as in the original notebook
    hourly_parameters = read.hourly_parameters(input_path)
    hourly_heat = demand.hourly_heat(daily_heat, reference_temperature, hourly_parameters)
    hourly_water = demand.hourly_water(daily_water, reference_temperature, hourly_parameters)
    hourly_space = (hourly_heat - hourly_water).clip(lower=0)
    return hourly_space, hourly_water


@deterministic
def compute_country(cfg, pre, country, annual=None):
    """Spatial heat demand and COP of one country.

    Useful in the notebook to inspect spatial results of a single country.
    """
    input_path = str(cfg.paths.input)
    params = cfg.model
    pre = _country_inputs(pre, country)
    if annual is None:
        annual = statistics.load(cfg.statistics.source, cfg.statistics.path)

    hourly_space, hourly_water = hourly_demand(cfg, pre.temperature['air'], pre.wind, country, cfg.years)

    # Demand of the normalisation reference period, computed on its own (independent of the run years)
    if pre.reference_air is None:
        if cfg.normalisation_years != cfg.years:
            raise ValueError('Preprocessed data lacks the air temperature of the normalisation years {}; '
                             'rerun run_preprocessing with this config'.format(cfg.normalisation_years))
        reference_space, reference_water = hourly_space, hourly_water
    else:
        reference_space, reference_water = hourly_demand(cfg, pre.reference_air, pre.wind, country,
                                                         cfg.normalisation_years)

    # Weighting with population, normalisation to the reference period and scaling to annual statistics
    finishing_kwargs = dict(residential_split=params.residential_split,
                            countries_without_statistics=params.countries_without_statistics)
    spatial_space = demand.finishing(hourly_space, pre.mapped_population, annual['space'],
                                     reference=reference_space, **finishing_kwargs)
    spatial_water = demand.finishing(hourly_water, pre.mapped_population, annual['water'],
                                     reference=reference_water, **finishing_kwargs)
    del hourly_space, hourly_water, reference_space, reference_water

    # COP: computed on the UTC index of the weather data (no shift to local time)
    source_temperature = cop.source_temperature(pre.temperature,
                                                source_temperature_difference=params.source_temperature_difference,
                                                groundwater_temperature=params.groundwater_temperature)
    sink_temperature = cop.sink_temperature(pre.temperature, sink_curves=params.sink_curves)
    cop_parameters = read.cop_parameters(input_path)
    spatial_cop = cop.spatial_cop(source_temperature, sink_temperature, cop_parameters,
                                  min_temperature_difference=params.cop_min_temperature_difference)

    return CountryResult(spatial_space, spatial_water, spatial_cop)


@deterministic
def run_countries(cfg, pre, resume=False):
    """Heat demand and COP, computed country by country to limit memory use.

    Only the national (aggregated) results of each country are kept and cached; the spatial
    results are discarded after each country. The final steps (combining space and water heating,
    filling hours missing because of different local times, COP correction) run on the national
    results of all countries together, exactly as when all countries were processed at once.
    """
    cache = _cache(cfg)
    annual = statistics.load(cfg.statistics.source, cfg.statistics.path)
    check_statistics(cfg, annual)

    space, water, cop_ratio = [], [], []
    for i, country in enumerate(cfg.countries, start=1):
        name = 'national_{}_{}'.format(country, _years_tag(cfg))
        settings = cfg.cache_settings('country', country=country)

        national = cache.load(name, settings) if resume else None
        if national is None:
            log.info('Demand and COP: %s (%d/%d)', country, i, len(cfg.countries))
            result = compute_country(cfg, pre, country, annual)
            national = {
                'space': demand.aggregate(result.spatial_space),
                'water': demand.aggregate(result.spatial_water),
                'cop': cop.aggregate(result.spatial_cop, result.spatial_space, result.spatial_water),
            }
            del result
            cache.save(name, national, settings)

        space.append(national['space'])
        water.append(national['water'])
        cop_ratio.append(national['cop'])

    log.info('Combining national results')
    final_heat = demand.combine_aggregated(pd.concat(space, axis=1), pd.concat(water, axis=1))
    final_cop = cop.finish(pd.concat(cop_ratio, axis=1), correction=cfg.model.cop_correction)
    return Results(final_heat, final_cop)


# ------------------------------------------------------------------------------ writing

@deterministic
def run_writing(cfg, final_heat, final_cop):
    """Write data in all shapes, metadata, optional input copy and checksums."""
    output_path = str(cfg.output_path)
    os.makedirs(output_path, exist_ok=True)

    log.info('Writing: data to %s', output_path)
    shaped_dfs = write.shaping(final_heat, final_cop)
    write.to_sql(shaped_dfs, output_path)
    write.to_csv(shaped_dfs, output_path)

    log.info('Writing: metadata')
    metadata.make_json(shaped_dfs, cfg.version, cfg.changes, cfg.year_start, cfg.year_end, output_path,
                       normalisation_years=cfg.normalisation_years)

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
    with deterministic():
        pre = run_preprocessing(cfg)
        results = run_countries(cfg, pre, resume=resume)
        run_writing(cfg, results.final_heat, results.final_cop)
    log.info('Done: %s', cfg.output_path)
