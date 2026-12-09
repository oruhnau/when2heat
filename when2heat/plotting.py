"""Inspection plots (used by the notebook when ``output.plot`` is set)."""

import geopandas as gpd
from shapely.geometry import Point


def _points(series, column):
    return gpd.GeoDataFrame(series.rename(column).to_frame(),
                            geometry=[Point(reversed(i)) for i in series.index])


def population(mapped_population, country):
    """Map of the re-mapped population of one country."""
    return _points(mapped_population[country], 'TOT_P').plot(column='TOT_P')


def wind(wind_average):
    """Map of the average wind speed."""
    return _points(wind_average, 'wind').plot(column='wind')
