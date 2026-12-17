"""Readers for input files. No computation beyond converting files to DataFrames."""

import os

import geopandas as gpd
import pandas as pd
import xarray as xr
from shapely.geometry import Point

# ERA5 variable short names in the NetCDF files and the long names used in the file names
TEMPERATURE_FILES = {
    't2m': '2m_temperature',
    'stl1': 'soil_temperature_level_1',
}


def temperature(input_path, years, parameter):
    """Hourly temperature [K] for the given years, columns (latitude, longitude)."""

    return pd.concat(
        [weather(input_path, 'ERA_temperature_{}_{}.nc'.format(TEMPERATURE_FILES[parameter], year), parameter)
         for year in years],
        axis=0
    )


def wind(input_path):

    return weather(input_path, 'ERA_wind.nc', 'si10')


def weather(input_path, filename, variable_name):
    """ERA5 variable as DataFrame: index time (UTC, time zone aware), columns (latitude, longitude)."""

    file = os.path.join(input_path, 'weather', filename)

    # The file is passed as a Python file object: HDF5 cannot open paths with non-ASCII
    # characters on Windows (e.g. 'Universität')
    with open(file, 'rb') as f, xr.open_dataset(f) as ds:
        # The new CDS (since 2024) names the time dimension 'valid_time'
        time_name = 'time' if 'time' in ds.dims else 'valid_time'
        values = ds[variable_name].transpose(time_name, 'latitude', 'longitude').values
        time = ds[time_name].values
        latitude = ds['latitude'].values
        longitude = ds['longitude'].values

    return pd.DataFrame(
        data=values.reshape(len(time), len(latitude) * len(longitude)),
        # ERA5 time stamps are UTC; making this explicit lets each step convert to local time where needed
        index=pd.DatetimeIndex(time, name='time').tz_localize('UTC'),
        columns=pd.MultiIndex.from_product([latitude, longitude], names=('latitude', 'longitude'))
    )


def population(input_path):

    directory = 'population/Version 2_0_1/'
    filename = 'GEOSTAT_grid_POP_1K_2011_V2_0_1.csv'

    # Read population data
    df = pd.read_csv(os.path.join(input_path, directory, filename),
                     usecols=['GRD_ID', 'TOT_P', 'CNTR_CODE'],
                     index_col='GRD_ID')

    # Make GeoDataFrame from the coordinates in the grid cell ID (cell centres, ETRS89-LAEA)
    geometry = df.index.map(lambda i: Point(
        [1000 * float(x) + 500 for x in reversed(i.split('N')[1].split('E'))]
    ))
    return gpd.GeoDataFrame(df, geometry=list(geometry), crs='EPSG:3035')


def daily_parameters(input_path):

    file = os.path.join(input_path, 'bgw_bdew', 'daily_demand.csv')
    return pd.read_csv(file, sep=';', decimal=',', header=[0, 1], index_col=0)


def heating_thresholds(input_path):

    file = os.path.join(input_path, 'heating_thresholds', 'heating_thresholds.csv')
    return pd.read_csv(file, sep=';', decimal=',', index_col=0)['Heating threshold']


def hourly_parameters(input_path):

    def read():
        file = os.path.join(input_path, 'bgw_bdew', filename)
        return pd.read_csv(file, sep=';', decimal=',', index_col=index_col).apply(pd.to_numeric, downcast='float')

    parameters = {}
    for building_type in ['SFH', 'MFH', 'COM']:

        filename = 'hourly_factors_{}.csv'.format(building_type)

        # MultiIndex for commercial heat because of weekday dependency
        index_col = [0, 1] if building_type == 'COM' else 0

        parameters[building_type] = read()

    return parameters


def cop_parameters(input_path):

    file = os.path.join(input_path, 'cop', 'cop_parameters.csv')
    return pd.read_csv(file, sep=';', decimal=',', header=0, index_col=0).apply(pd.to_numeric, downcast='float')
