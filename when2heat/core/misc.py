"""Time series helpers: time zones, up-sampling, aggregation over column levels."""

import numpy as np
import pandas as pd

# Time zone per country (as given by pytz.country_timezones[country][0] in the original code)
TIMEZONES = {
    'AT': 'Europe/Vienna', 'BE': 'Europe/Brussels', 'BG': 'Europe/Sofia', 'CZ': 'Europe/Prague',
    'CH': 'Europe/Zurich', 'DE': 'Europe/Berlin', 'DK': 'Europe/Copenhagen', 'EE': 'Europe/Tallinn',
    'ES': 'Europe/Madrid', 'FI': 'Europe/Helsinki', 'FR': 'Europe/Paris', 'GB': 'Europe/London',
    'GR': 'Europe/Athens', 'HR': 'Europe/Zagreb', 'HU': 'Europe/Budapest', 'IE': 'Europe/Dublin',
    'IT': 'Europe/Rome', 'LT': 'Europe/Vilnius', 'LU': 'Europe/Luxembourg', 'LV': 'Europe/Riga',
    'NL': 'Europe/Amsterdam', 'NO': 'Europe/Oslo', 'PL': 'Europe/Warsaw', 'PT': 'Europe/Lisbon',
    'RO': 'Europe/Bucharest', 'SE': 'Europe/Stockholm', 'SI': 'Europe/Ljubljana', 'SK': 'Europe/Bratislava',
}


def localize(df, country):
    """Interpret the naive time index as local time of the country, handling daylight saving time.

    - Local times that do not exist (clock change in spring) are dropped.
    - Local times that exist twice (clock change in autumn) are duplicated: one row for summer
      time and one for winter time, with identical values.
    """
    tz = TIMEZONES[country]
    n = len(df.index)
    as_summer_time = df.index.tz_localize(tz, ambiguous=np.ones(n, dtype=bool), nonexistent='NaT')
    as_winter_time = df.index.tz_localize(tz, ambiguous=np.zeros(n, dtype=bool), nonexistent='NaT')

    exists = ~as_summer_time.isna()
    ambiguous = exists & (as_summer_time != as_winter_time)

    main = df.loc[exists].copy()
    main.index = as_summer_time[exists]
    duplicates = df.loc[ambiguous].copy()
    duplicates.index = as_winter_time[ambiguous]

    return pd.concat([main, duplicates]).sort_index()


def upsample_df(df, resolution):

    # The low-resolution values are applied to all high-resolution values up to the next low-resolution value
    # In particular, the last low-resolution value is extended up to where the next low-resolution value would be

    df = df.copy()

    # Determine the original frequency
    freq = df.index[-1] - df.index[-2]

    # Temporally append the DataFrame by one low-resolution value
    df.loc[df.index[-1] + freq, :] = df.iloc[-1, :]

    # Up-sample
    df = df.resample(resolution).ffill()

    # Drop the temporal low-resolution value
    df = df.drop(df.index[-1])

    return df


def group_df_by_multiple_column_levels(df, column_levels):
    """Sum columns that share the same values in ``column_levels`` (all other levels are aggregated)."""

    keys = df.columns.droplevel(list(set(df.columns.names) - set(column_levels)))
    df = df.T.groupby(keys).sum().T
    df.columns = pd.MultiIndex.from_tuples(df.columns, names=column_levels)

    return df
