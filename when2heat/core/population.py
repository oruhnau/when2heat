"""Re-mapping of the 1 km population grid to the weather grid."""

import geopandas as gpd
import pandas as pd
from shapely.geometry import Point

# Eurostat uses different country codes for Greece and the United Kingdom
POPULATION_COUNTRY_CODES = {'GB': 'UK', 'GR': 'EL'}

# For Luxembourg, a single weather grid point is used for lack of population geodata
MANUAL_POPULATION = {'LU': {(49.5, 6): 1}}


def weather_grid(weather_columns, cell_size=.75):
    """Square cells of ``cell_size`` degrees around each (latitude, longitude) weather point.

    Note: ERA5 files from the current CDS have 0.25 deg resolution while cells are 0.75 deg wide,
    so cells overlap (bug log #3). Kept for reproducibility.
    """
    grid = gpd.GeoDataFrame(index=weather_columns)
    grid['geometry'] = grid.index.map(lambda i: Point(reversed(i)))

    # Set coordinate reference system to 'latitude/longitude'
    grid.crs = {'init': 'epsg:4326'}

    # Make polygons around the weather points
    grid['geometry'] = grid.geometry.apply(lambda point: point.buffer(cell_size / 2, cap_style=3))

    # Make list from MultiIndex (this is necessary for the spatial join)
    grid.index = grid.index.tolist()

    return grid


def map_country(population, grid, country):
    """Population per weather grid point for one country (Series indexed by (lat, lon))."""

    if country in MANUAL_POPULATION:
        return pd.Series(MANUAL_POPULATION[country])

    # Filter population data by country to cut processing time
    code = POPULATION_COUNTRY_CODES.get(country, country)
    gdf = population[population['CNTR_CODE'] == code].copy()

    # Align coordinate reference systems
    gdf = gdf.to_crs({'init': 'epsg:4326'})

    # Spatial join
    gdf = gpd.sjoin(gdf, grid, how="left", op='within')

    # Sum up population
    return gdf.groupby('index_right')['TOT_P'].sum()
