"""Preparation of weather data: temporal averaging and filtering by country."""

import pandas as pd


def average_wind(wind):
    """Temporal average of the wind speed per grid point (all months, see bug log #6)."""
    return wind.mean(0)


def wind_by_country(wind_average, mapped_population):
    """Average wind speed at the populated grid points of each country."""
    return pd.concat(
        [wind_average[population.index] for population in mapped_population.values()],
        keys=mapped_population.keys(), names=['country', 'latitude', 'longitude'], axis=0
    ).apply(pd.to_numeric, downcast='float')


def temperature_by_country(temperature, mapped_population):
    """Temperature time series at the populated grid points of each country."""
    return pd.concat(
        [temperature[population.index] for population in mapped_population.values()],
        keys=mapped_population.keys(), axis=1, names=['country', 'latitude', 'longitude']
    ).apply(pd.to_numeric, downcast='float')


def combine_temperatures(temperatures):
    """Combine {'air': df, 'soil': df} into one DataFrame with a 'parameter' column level."""
    return pd.concat(
        list(temperatures.values()), keys=list(temperatures.keys()),
        names=['parameter', 'country', 'latitude', 'longitude'], axis=1
    )
