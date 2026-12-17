"""Time series helpers: time zones, up-sampling, aggregation over column levels."""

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


def to_local_time(df, country, years=None):
    """Convert a UTC time index (weather data) to the local time of the country.

    Every value stays at the instant it was measured; only the labels change. Daylight saving time
    follows automatically: in spring, local 02:00 does not occur; in autumn, local 02:00 occurs twice,
    with the two different measurements of 00:00 and 01:00 UTC.

    years: if given, keep only hours of these local years. ERA5 files cover UTC years, so the hours
    after local midnight on 1 January of the first year are missing (01:00 CET is the first local
    hour), and the last UTC hours belong to the following local year.
    """
    if str(df.index.tz) != 'UTC':
        raise ValueError('Expected a time index in UTC (as from io.read.weather), got time zone {}'.format(
            df.index.tz))
    df = df.tz_convert(TIMEZONES[country])
    if years is not None:
        df = df.loc[df.index.year.isin(list(years))]
    return df


def upsample_df(df, resolution):

    # The low-resolution values are applied to all high-resolution values up to the next low-resolution value
    # In particular, the last low-resolution value is extended up to where the next low-resolution value would be

    df = df.copy()

    # Determine the original frequency
    freq = df.index[-1] - df.index[-2]
    if df.index.tz is not None and 22 * 3600 <= freq.total_seconds() <= 26 * 3600:
        # Local days have 23 or 25 hours at daylight saving time changes: extend by a calendar day
        freq = pd.DateOffset(days=1)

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
