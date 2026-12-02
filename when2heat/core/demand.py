"""Heat demand: reference temperature, BGW/BDEW daily and hourly profiles, scaling, aggregation."""

import logging

import numpy as np
import pandas as pd

from when2heat.core.misc import localize, upsample_df, group_df_by_multiple_column_levels

log = logging.getLogger(__name__)


def reference_temperature(temperature, days=4, decay=.5):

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

        celsius = t - 273.15  # The temperature input is in Kelvin

        sigmoid = parameters['A'] / (
                1 + (parameters['B'] / (celsius - 40)) ** parameters['C']
        ) + parameters['D']

        linear = pd.DataFrame(
            [parameters['m_{}'.format(i)] * celsius + parameters['b_{}'.format(i)] for i in ['s', 'w']]
        ).max()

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

    return pd.concat(
        [pd.concat(
            [temperature[locations].apply(func, parameters=all_parameters[(building, windiness)])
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
    ).astype(int).astype(str)

    return hourly(daily_df, classes, parameters)


def hourly_water(daily_df, temperature, parameters):

    # For water heating, the highest temperature classes '30' is chosen
    # This is re-sampled to a 60-min-resolution and passed to the general hourly function

    classes = upsample_df(
        pd.DataFrame(30, index=temperature.index, columns=temperature.columns),
        '60min'
    ).astype(int).astype(str)

    return hourly(daily_df, classes, parameters)


def _lookup(table, row_labels, column_labels):
    """table.loc[row_labels[i], column_labels[i]] for all i (replaces DataFrame.lookup)."""
    rows = table.index.get_indexer(row_labels)
    columns = table.columns.get_indexer(column_labels)
    if (rows < 0).any() or (columns < 0).any():
        raise KeyError('Hourly factor lookup: unknown time or temperature class')
    return table.to_numpy()[rows, columns]


def hourly(daily_df, classes, parameters):

    def hourly_factors(building, country_classes):

        # This function selects hourly factors from BGW 2006 by time and temperature class
        slp = pd.DataFrame(index=country_classes.index, columns=country_classes.columns)

        # Time includes the hour of the day
        times = country_classes.index.map(lambda x: x.strftime('%H:%M'))

        # For commercial buildings, time additionally includes the weekday
        if building == 'COM':
            weekdays = country_classes.index.map(lambda x: int(x.strftime('%w')))
            times = list(zip(weekdays, times))

        for column in country_classes.columns:
            slp[column] = _lookup(parameters[building], times, country_classes.loc[:, column])

        return slp

    country_results = {}
    # Upsample daily_df to 60 minutes
    upsampled = upsample_df(daily_df, '60min')

    countries = daily_df.columns.get_level_values('country').unique()
    buildings = daily_df.columns.get_level_values('building').unique()

    for country in countries:
        log.debug('Hourly factors: %s', country)
        country_results[country] = pd.concat(
            [upsampled[building][country] * hourly_factors(building, classes[country])
                for building in buildings],
            keys=buildings, names=['building', 'latitude', 'longitude'], axis=1
        )

    results = pd.concat(
        country_results.values(), keys=countries, names=['country', 'building', 'latitude', 'longitude'], axis=1
    )

    return results


def finishing(df, mapped_population, building_database, residential_split=None,
              countries_without_statistics=('CH', 'NO')):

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

        # Localize Timestamps (including daylight saving time correction)
        df_country = localize(df[country], country)

        normalized = []
        absolute = []
        for building_type, building_data in building_database.items():

            # Weighting
            df_cb = df_country[building_type] * population

            # Scaling to 1 TWh/a
            years = df_cb.index.year.unique()
            factor = 1000000 / df_cb.sum().sum() * len(years)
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


def combine(space, water):

    # Spatial aggregation
    space = group_df_by_multiple_column_levels(space, ['country', 'unit', 'building_type'])
    water = group_df_by_multiple_column_levels(water, ['country', 'unit', 'building_type'])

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
