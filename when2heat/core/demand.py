"""Heat demand: reference temperature, BGW/BDEW daily and hourly profiles, scaling, aggregation."""

import logging

import numpy as np
import pandas as pd

from when2heat.core.misc import TIMEZONES, group_df_by_multiple_column_levels, upsample_df

log = logging.getLogger(__name__)


def reference_temperature(temperature, days=4, decay=.5):
    """Weighted mean of the daily temperature of the current and the preceding days.

    temperature: hourly, with the index in local time (``misc.to_local_time``), so that days are local
    days (23 or 25 hours at daylight saving time changes) as in the BGW/BDEW profiles.
    """

    # Daily average
    daily_average = temperature.groupby(pd.Grouper(freq='D')).mean().copy()

    # Weighted mean of the actual and the (days - 1) preceding days with weights decay ** i
    return sum([decay ** i * daily_average.shift(i).bfill() for i in range(days)]) / \
           sum([decay ** i for i in range(days)])


def adjust_temperature(temperature, heating_thresholds):

    # Difference as compared to Germany
    diff = heating_thresholds - heating_thresholds['DE']

    # Shift reference temperature by this difference
    adjusted = temperature.copy()

    for country in temperature.columns.get_level_values(0).unique():
        adjusted[country] = temperature[country] - diff[country]

    return adjusted


def daily_heat(temperature, wind, all_parameters, wind_threshold=4.4):

    # BDEW et al. 2015 describes the function for the daily heat demand
    # This is implemented in the following and passed to the general daily function

    def heat_function(t, parameters):
        # t: DataFrame of daily temperatures (all locations at once)

        celsius = t - 273.15  # The temperature input is in Kelvin

        sigmoid = parameters['A'] / (
                1 + (parameters['B'] / (celsius - 40)) ** parameters['C']
        ) + parameters['D']

        # Maximum of the two linear terms (NaN-ignoring, like DataFrame.max)
        linear = np.fmax(*[parameters['m_{}'.format(i)] * celsius + parameters['b_{}'.format(i)]
                           for i in ['s', 'w']])

        return sigmoid + linear

    return daily(temperature, wind, all_parameters, heat_function, wind_threshold)


def daily_water(temperature, wind, all_parameters, wind_threshold=4.4):

    # A function for the daily water heating demand is derived from BDEW et al. 2015
    # This is implemented in the following and passed to the general daily function

    def water_function(t, parameters):

        celsius = t - 273.15  # The temperature input is in Kelvin

        # Below 15 °C, the water heating demand is not defined and assumed to stay constant
        celsius = celsius.clip(lower=15)

        return parameters['m_w'] * celsius + parameters['b_w'] + parameters['D']

    return daily(temperature, wind, all_parameters, water_function, wind_threshold)


def daily(temperature, wind, all_parameters, func, wind_threshold=4.4):

    # All locations are separated by the average wind speed (BGW/BDEW threshold: 4.4 m/s)
    windy_locations = {
        'normal': wind[wind <= wind_threshold].index,
        'windy': wind[wind > wind_threshold].index
    }

    buildings = ['SFH', 'MFH', 'COM']

    # func is evaluated on all locations of a wind class at once (element-wise operations)
    return pd.concat(
        [pd.concat(
            [func(temperature[locations], all_parameters[(building, windiness)])
             for windiness, locations in windy_locations.items()],
            axis=1
        ) for building in buildings],
        keys=buildings, names=['building', 'country', 'latitude', 'longitude'], axis=1
    )


def hourly_heat(daily_df, temperature, parameters):

    # According to BGW 2006, temperature classes are derived from the temperature data
    # This is re-sampled to a 60-min-resolution and passed to the general hourly function

    classes = upsample_df(
        (np.ceil(((temperature - 273.15) / 5).astype('float64')) * 5).clip(lower=-15, upper=30),
        '60min'
    ).astype(int)

    return hourly(daily_df, classes, parameters)


def hourly_water(daily_df, temperature, parameters):

    # For water heating, the highest temperature classes '30' is chosen
    # This is re-sampled to a 60-min-resolution and passed to the general hourly function

    classes = upsample_df(
        pd.DataFrame(30, index=temperature.index, columns=temperature.columns),
        '60min'
    ).astype(int)

    return hourly(daily_df, classes, parameters)


def hourly_factors(table, classes, building):
    """Hourly factors from BGW 2006 by time of day (and weekday for COM) and temperature class.

    table: factors with times ('HH:MM', or (weekday, 'HH:MM') for COM) as index and temperature
    classes ('-15' ... '30') as columns. classes: integer temperature classes, hourly index.
    """
    # Rows: time of day; for commercial buildings additionally the weekday (0 = Sunday)
    times = classes.index.strftime('%H:%M')
    if building == 'COM':
        times = list(zip(classes.index.strftime('%w').astype(int), times, strict=True))
    rows = table.index.get_indexer(times)

    # Columns: temperature class, mapped via the few distinct class values
    class_values, codes = np.unique(classes.to_numpy(), return_inverse=True)
    class_columns = table.columns.get_indexer([str(c) for c in class_values])

    if (rows < 0).any() or (class_columns < 0).any():
        raise KeyError('Hourly factor lookup for {}: unknown time or temperature class'.format(building))

    columns = class_columns[codes.reshape(classes.shape)]
    return pd.DataFrame(table.to_numpy()[rows[:, None], columns], index=classes.index, columns=classes.columns)


def hourly(daily_df, classes, parameters):

    country_results = {}
    # Upsample daily_df to 60 minutes
    upsampled = upsample_df(daily_df, '60min')

    countries = daily_df.columns.get_level_values('country').unique()
    buildings = daily_df.columns.get_level_values('building').unique()

    for country in countries:
        log.debug('Hourly factors: %s', country)
        country_results[country] = pd.concat(
            [upsampled[building][country] * hourly_factors(parameters[building], classes[country], building)
                for building in buildings],
            keys=buildings, names=['building', 'latitude', 'longitude'], axis=1
        )

    results = pd.concat(
        country_results.values(), keys=countries, names=['country', 'building', 'latitude', 'longitude'], axis=1
    )

    return results


def finishing(df, mapped_population, building_database, residential_split=None,
              countries_without_statistics=('CH', 'NO'), reference=None):
    """Population weighting, normalisation and scaling; returns the spatial demand on a UTC index.

    df: hourly demand with its index in the local time of the countries in ``mapped_population``
    (as computed from temperatures converted with ``misc.to_local_time``). Annual sums refer to local years.

    reference: hourly demand of the normalisation reference period (same columns and local time as
    ``df``, computed in the same way from the weather of the reference years, ``model.normalisation_years``).
    The normalised profiles (MW/TWh) are scaled so that the reference period has an average annual
    demand of 1 TWh per country and building type; a year colder than the reference thus has more than
    1 TWh. Without ``reference``, ``df`` itself is the reference (average of its years is 1 TWh).
    The absolute profiles (MW) are scaled year by year to the statistics and do not depend on it.
    """
    if reference is None:
        reference = df

    # Residential demand is split into single- and multi-family houses (default ratio 70:30)
    # Transforming to heat demand assuming an average conversion efficiency of 0.9
    # (note: this efficiency is not applied in the code, see bug log #1)
    if residential_split is None:
        residential_split = {'SFH': .7, 'MFH': .3}
    building_database = {
        'SFH': residential_split['SFH'] * building_database['Residential'],
        'MFH': residential_split['MFH'] * building_database['Residential'],
        'COM': building_database['Tertiary']
    }

    results = []
    for country, population in mapped_population.items():

        # The demand profiles refer to local time (see bug log #8)
        for name, frame in [('Hourly demand', df), ('Reference demand', reference)]:
            if str(frame.index.tz) != TIMEZONES[country]:
                raise ValueError('{} of {} must be in local time {}, got time zone {}'.format(
                    name, country, TIMEZONES[country], frame.index.tz))
        df_country = df[country]
        reference_country = reference[country]
        reference_years = len(reference_country.index.year.unique())

        normalized = []
        absolute = []
        for building_type, building_data in building_database.items():

            # Weighting
            df_cb = df_country[building_type] * population

            # Scaling to 1 TWh/a on average over the reference period
            years = df_cb.index.year.unique()
            reference_cb = reference_country[building_type] * population
            factor = 1000000 / reference_cb.sum().sum() * reference_years
            normalized.append(df_cb.multiply(factor))

            # Scaling to building database
            if country not in countries_without_statistics:
                database_years = building_data.columns
                factors = pd.Series([
                    building_data.loc[country, str(year)] * 1000000 / df_cb.loc[df_cb.index.year == year, ].sum().sum()
                    if str(year) in database_years else float('nan')
                    for year in years
                ], index=years)
                absolute.append(df_cb.multiply(
                    pd.Series(factors.loc[df_cb.index.year].values, index=df_cb.index), axis=0, fill_value=None
                ))


        if country not in countries_without_statistics:
            country_results = pd.concat(
                [pd.concat(x, axis=1, keys=building_database.keys()) for x in [normalized, absolute]],
                axis=1, keys=['MW/TWh', 'MW']
            ).apply(pd.to_numeric, downcast='float')
        else:
            country_results = pd.concat(
                [pd.concat(x, axis=1, keys=building_database.keys()) for x in [normalized]],
                axis=1, keys=['MW/TWh']
            ).apply(pd.to_numeric, downcast='float')

        # Change index to UCT
        results.append(country_results.tz_convert('utc'))

    return pd.concat(results, keys=mapped_population.keys(), axis=1,
                     names=['country', 'unit', 'building_type', 'latitude', 'longitude'])


def aggregate(spatial):
    """Spatial aggregation: sum over grid points per country, unit and building type.

    Works per country or for several countries at once (results are identical per country).
    """
    return group_df_by_multiple_column_levels(spatial, ['country', 'unit', 'building_type'])


def combine(space, water):
    """Aggregate spatial space and water heating demand and combine them (all countries at once)."""
    return combine_aggregated(aggregate(space), aggregate(water))


def combine_aggregated(space, water):
    """Combine country-aggregated space and water heating demand into the output format.

    space, water: results of ``aggregate`` for all countries, concatenated along the columns.
    This step must see all countries together: filling the hours at the start and end that are
    missing because of different local times depends on all countries (see dropna below).
    """
    # Same column order as aggregating all countries at once
    space, water = space.sort_index(axis=1), water.sort_index(axis=1)

    # Merge space and water
    df = pd.concat([space, water], axis=1, keys=['space', 'water'],
                   names=['attribute', 'country', 'unit', 'building_type'])

    # Aggregation of building types for absolute values
    dfx = df.loc[:, df.columns.get_level_values('unit') == 'MW']
    dfx = dfx.T.groupby(dfx.columns.droplevel('building_type')).sum().T
    dfx.columns = pd.MultiIndex.from_tuples(dfx.columns)
    dfx = pd.concat([dfx['space'], dfx['water'], dfx['space'] + dfx['water']], axis=1,
                    keys=['space', 'water', 'total'], names=['attribute', 'country', 'unit'])

    # Rename columns
    # (level names must match dfx: pandas >= 2 drops differing names when concatenating)
    df.columns = pd.MultiIndex.from_tuples(
        [('_'.join([level for level in [col_name[0], col_name[3]]]), col_name[1], col_name[2])
         for col_name in df.columns.values],
        names=['attribute', 'country', 'unit']
    )

    # Combine building-specific and aggregated time series, round, restore nan
    df = pd.concat([dfx, df], axis=1).round()
    df = df.replace(0, float('nan'))

    # Fill NA at the end and the beginning of the dataset arising from different local times
    df_short = df.loc[:, df.columns.get_level_values('unit') == 'MW'].copy().dropna(how='all')
    df = df.bfill().ffill()
    df[df_short.columns] = df_short.bfill().ffill()

    # Swap MultiIndex
    df = pd.concat([
        df.loc[:, df.columns.get_level_values('unit') == 'MW'],
        df.loc[:, df.columns.get_level_values('unit') == 'MW/TWh']
    ], axis=1, keys=['heat_demand', 'heat_profile'])
    df = df.swaplevel(i=0, j=2, axis=1)
    df = df.swaplevel(i=1, j=2, axis=1)
    df = df.sort_index(level=0, axis=1)
    df.columns.names = ['country', 'variable', 'attribute', 'unit']

    return df
