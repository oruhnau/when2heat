"""Download of ERA5 weather data (Copernicus CDS) and GEOSTAT 2011 population data.

Works with the current Climate Data Store (since Sept 2024, ``cdsapi>=0.7``). The requests
reproduce those of the original When2Heat code (same datasets, variables, area, no explicit
grid), and files keep their original names.

CDS credentials: ~/.cdsapirc with
    url: https://cds.climate.copernicus.eu/api
    key: <personal access token>
and the ERA5 licence accepted once in the CDS web portal.

``cdsapi>=0.7`` may not install in the legacy Python 3.7 environment; in that case run
``python -m when2heat download`` from a separate, current environment.

Existing files are skipped. Downloads go to a ``.part`` file first and are renamed only when
complete, so an interrupted run never leaves a file that is mistaken for a finished one.
"""

import logging
import shutil
import urllib.request
import zipfile
from pathlib import Path

log = logging.getLogger(__name__)

# Bounding box of the original code: [north, west, south, east]
AREA = [72, -10.5, 36.75, 25.5]

HOURS = ['{:02d}:00'.format(h) for h in range(24)]
MONTHS = ['{:02d}'.format(m) for m in range(1, 13)]
DAYS = ['{:02d}'.format(d) for d in range(1, 32)]

# The original code averages monthly 10 m wind over 1979-2021 (see bug log #6)
WIND_YEARS = list(range(1979, 2022))
TEMPERATURE_VARIABLES = ['2m_temperature', 'soil_temperature_level_1']

POPULATION_URL = ('https://gisco-services.ec.europa.eu/pub/population-grid/2011/'
                  'GEOSTAT-grid-POP-1K-2011-V2-0-1.zip')
POPULATION_ZIP = 'GEOSTAT-grid-POP-1K-2011-V2-0-1.zip'
# Path expected by read.population, relative to input/population
POPULATION_CSV = Path('Version 2_0_1') / 'GEOSTAT_grid_POP_1K_2011_V2_0_1.csv'


def era5_request(variable, years, hourly, data_format='netcdf', grid=None, area=AREA):
    """Return (dataset, request) for a CDS request in the post-2024 format."""
    if hourly:
        dataset = 'reanalysis-era5-single-levels'
        request = {
            'product_type': ['reanalysis'],
            'variable': [variable],
            'year': [str(y) for y in years],
            'month': MONTHS,
            'day': DAYS,
            'time': HOURS,
        }
    else:
        dataset = 'reanalysis-era5-single-levels-monthly-means'
        request = {
            'product_type': ['monthly_averaged_reanalysis'],
            'variable': [variable],
            'year': [str(y) for y in years],
            'month': MONTHS,
            'time': ['00:00'],
        }
    request.update({'data_format': data_format, 'download_format': 'unarchived', 'area': list(area)})
    if grid is not None:
        request['grid'] = [grid, grid]
    return dataset, request


def weather_jobs(input_path, years, wind=True, temperature=True, data_format='netcdf', grid=None,
                 area=AREA, wind_years=WIND_YEARS):
    """List the (dataset, request, target) jobs for all weather files that are still missing."""
    weather_path = Path(input_path) / 'weather'
    jobs = []
    if wind:
        target = weather_path / 'ERA_wind.nc'
        jobs.append(era5_request('10m_wind_speed', wind_years, hourly=False,
                                 data_format=data_format, grid=grid, area=area) + (target,))
    if temperature:
        for year in years:
            for variable in TEMPERATURE_VARIABLES:
                target = weather_path / 'ERA_temperature_{}_{}.nc'.format(variable, year)
                jobs.append(era5_request(variable, [year], hourly=True,
                                         data_format=data_format, grid=grid, area=area) + (target,))

    missing = []
    for job in jobs:
        if job[2].exists():
            log.info('%s exists, skipped', job[2])
        else:
            missing.append(job)
    return missing


def weather(input_path, years, wind=True, temperature=True, data_format='netcdf', grid=None,
            area=AREA, wind_years=WIND_YEARS, dry_run=False):
    """Download ERA5 wind (monthly means) and hourly air/soil temperatures."""
    jobs = weather_jobs(input_path, years, wind, temperature, data_format, grid, area, wind_years)
    if not jobs:
        return
    (Path(input_path) / 'weather').mkdir(parents=True, exist_ok=True)

    client = None
    if not dry_run:
        import cdsapi  # imported lazily: not needed for population download or dry runs
        client = cdsapi.Client()

    for dataset, request, target in jobs:
        if dry_run:
            log.info('[dry-run] %s -> %s\n%s', dataset, target.name, request)
            continue
        log.info('Requesting %s (%s); CDS queue times can be long', target.name, dataset)
        _retrieve(client, dataset, request, target)


def _retrieve(client, dataset, request, target):
    """Retrieve into a .part file, unpack a zip if the CDS returns one, then rename."""
    part = target.with_name(target.name + '.part')
    client.retrieve(dataset, request, str(part))

    # The CDS may still return a zip (e.g. if a request spans several stream types)
    if zipfile.is_zipfile(str(part)):
        with zipfile.ZipFile(str(part)) as zf:
            members = [m for m in zf.namelist() if m.endswith('.nc')]
            if len(members) != 1:
                raise RuntimeError('Expected exactly one .nc file in CDS archive for {}, got {}'
                                   .format(target.name, members))
            with zf.open(members[0]) as src, open(str(target), 'wb') as dst:
                shutil.copyfileobj(src, dst)
        part.unlink()
    else:
        part.replace(target)
    log.info('Saved %s (%.1f MB)', target, target.stat().st_size / 1e6)


def population(input_path, dry_run=False):
    """Download and unzip the GEOSTAT 2011 1 km population grid."""
    population_path = Path(input_path) / 'population'
    zip_path = population_path / POPULATION_ZIP
    csv_path = population_path / POPULATION_CSV

    if csv_path.exists():
        log.info('%s exists, skipped', csv_path)
        return

    if not zip_path.exists():
        if dry_run:
            log.info('[dry-run] GET %s -> %s', POPULATION_URL, zip_path)
            return
        population_path.mkdir(parents=True, exist_ok=True)
        log.info('Downloading %s', POPULATION_URL)
        part = zip_path.with_name(zip_path.name + '.part')
        urllib.request.urlretrieve(POPULATION_URL, str(part))
        part.replace(zip_path)

    with zipfile.ZipFile(str(zip_path)) as zf:
        zf.extractall(str(population_path))

    if csv_path.exists():
        log.info('Population grid ready: %s', csv_path)
        return

    # Archive layout differs from what read.population expects: report, don't guess
    found = sorted(population_path.rglob('*.csv'))
    log.warning('Expected %s after unzipping, but it is missing. CSV files found:\n  %s\n'
                'Move the population CSV to the expected path or adjust read.population.',
                csv_path, '\n  '.join(str(p) for p in found) or '(none)')
