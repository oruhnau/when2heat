"""Inspection plots (used by the notebook when ``output.plot`` is set)."""

import geopandas as gpd
from shapely.geometry import Point


def _points(series, column):
    gdf = gpd.GeoDataFrame(series, columns=[column])
    gdf['geometry'] = gdf.index.map(lambda i: Point(reversed(i)))
    return gdf


def population(mapped_population, country):
    """Map of the re-mapped population of one country."""
    return _points(mapped_population[country], 'TOT_P').plot(column='TOT_P')


def wind(wind_average):
    """Map of the average wind speed."""
    return _points(wind_average, 'wind').plot(column='wind')
