"""Heat pump COP: source and sink temperatures, COP curves, demand-weighted aggregation."""

import pandas as pd

from when2heat.core.misc import group_df_by_multiple_column_levels

# Heating curves: sink temperature [°C] = intercept + slope * ambient air temperature [°C]
DEFAULT_SINK_CURVES = {
    'radiator': {'intercept': 40, 'slope': -1},
    'floor': {'intercept': 30, 'slope': -.5},
    'water': {'intercept': 50, 'slope': 0},
}


def source_temperature(temperature, source_temperature_difference=5, groundwater_temperature=10):
    """Heat source temperatures [°C]: ambient air, soil and a constant groundwater temperature.

    Ground and groundwater temperatures are reduced by ``source_temperature_difference`` [K].
    """

    celsius = temperature - 273.15

    return pd.concat(
        [celsius['air'],
         celsius['soil'] - source_temperature_difference,
         0 * celsius['air'] + groundwater_temperature - source_temperature_difference],
        keys=['air', 'ground', 'water'],
        names=['source', 'country', 'latitude', 'longitude'],
        axis=1
    )


def sink_temperature(temperature, sink_curves=None):
    """Heat sink temperatures [°C] from linear heating curves (see DEFAULT_SINK_CURVES)."""

    if sink_curves is None:
        sink_curves = DEFAULT_SINK_CURVES

    celsius = temperature['air'] - 273.15

    return pd.concat(
        [curve['slope'] * celsius + curve['intercept'] for curve in sink_curves.values()],
        keys=list(sink_curves.keys()),
        names=['sink', 'country', 'latitude', 'longitude'],
        axis=1
    )


def spatial_cop(source, sink, cop_parameters, min_temperature_difference=15):

    def cop_curve(delta_t, source_type):
        # The COP curves are not valid for small temperature differences
        delta_t = delta_t.clip(lower=min_temperature_difference)
        return sum(cop_parameters.loc[i, source_type] * delta_t ** i for i in range(3))

    source_types = source.columns.get_level_values('source').unique()
    sink_types = sink.columns.get_level_values('sink').unique()

    return pd.concat(
        [pd.concat(
            [cop_curve(sink[sink_type] - source[source_type], source_type)
             for sink_type in sink_types],
            keys=sink_types,
            axis=1
        ) for source_type in source_types],
        keys=source_types,
        axis=1,
        names=['source', 'sink', 'country', 'latitude', 'longitude']
    ).round(4).swaplevel(0, 2, axis=1)


def finishing(cop, demand_space, demand_water, correction=.85):
    """Aggregate spatial COP with the spatial heat demand as weights and finish (all countries at once)."""
    return finish(aggregate(cop, demand_space, demand_water), correction=correction)


def aggregate(cop, demand_space, demand_water):
    """National COP (heat / electricity) per source, sink and country, weighted with spatial demand.

    Works per country or for several countries at once (results are identical per country).

    cop: spatial COP on the UTC index of the weather data. The COP is a physical property of the
    weather at each instant, so it is not shifted to local time (bug log #8).
    demand_space, demand_water: spatial demand from ``demand.finishing`` (UTC index covering the local
    years of the countries). The COP is aligned to this index, which defines the output period; hours
    without weather data (e.g. 2007-12-31 23:00 UTC = 00:00 CET) stay empty and are filled in ``finish``.
    """
    if str(cop.index.tz) != 'UTC':
        raise ValueError('Expected the spatial COP on a UTC index, got time zone {}'.format(cop.index.tz))

    # Column order (source, sink, country, latitude, longitude) and alignment to the demand period
    cop = cop.swaplevel(0, 2, axis=1)
    cop.columns.names = ['source', 'sink', 'country', 'latitude', 'longitude']
    cop = cop.sort_index(axis=1).reindex(demand_space.index)


    # Prepare demand values
    demand_space = demand_space.loc[:, demand_space.columns.get_level_values('unit') == 'MW/TWh']
    demand_space = group_df_by_multiple_column_levels(demand_space, ['country', 'latitude', 'longitude'])

    demand_water = demand_water.loc[:, demand_water.columns.get_level_values('unit') == 'MW/TWh']
    demand_water = group_df_by_multiple_column_levels(demand_water, ['country', 'latitude', 'longitude'])

    # Spatial aggregation (min_count=1: hours without COP stay empty instead of power 0, i.e. COP inf)
    sources = cop.columns.get_level_values('source').unique()
    sinks = cop.columns.get_level_values('sink').unique()
    power = pd.concat(
        [pd.concat(
            [(demand_water / cop[source][sink]).T.groupby(level=0).sum(min_count=1).T
             if sink == 'water' else
             (demand_space / cop[source][sink]).T.groupby(level=0).sum(min_count=1).T
             for sink in sinks],
            keys=sinks, axis=1
        ) for source in sources],
        keys=sources, axis=1, names=['source', 'sink', 'country']
    )
    heat = pd.concat(
        [pd.concat(
            [demand_water.T.groupby(level=0).sum().T
             if sink == 'water' else
             demand_space.T.groupby(level=0).sum().T
             for sink in sinks], ##
            keys=sinks, axis=1
        ) for source in sources],
        keys=sources, axis=1, names=['source', 'sink', 'country']
    )
    return heat / power


def finish(cop, correction=.85):
    """Correction, rounding, filling and renaming of national COP (all countries at once).

    cop: results of ``aggregate`` for all countries, concatenated along the columns.
    """
    # Same column order and sorted levels as aggregating all countries at once
    # (the renaming below replaces level values by position)
    cop = cop.sort_index(axis=1)
    cop.columns = pd.MultiIndex.from_tuples(cop.columns, names=['source', 'sink', 'country'])

    # Correction and round
    cop = (cop * correction).round(2)

    # Fill NA at the end and the beginning of the dataset arising from different local times
    cop = cop.bfill().ffill()

    # Rename columns
    cop.columns = cop.columns.set_levels(['ASHP', 'GSHP', 'WSHP'], level=0)
    cop.columns = cop.columns.set_levels(['floor', 'radiator', 'water'], level=1)
    cop.columns = pd.MultiIndex.from_tuples(
        [('_'.join([level for level in col_name[0:2]]), col_name[2]) for col_name in cop.columns.values]
    )
    cop = pd.concat([cop], keys=['COP'], axis=1)
    cop = pd.concat([cop], keys=['coefficient'], axis=1)
    cop = cop.swaplevel(i=0, j=3, axis=1)
    cop = cop.sort_index(level=0, axis=1)
    cop.columns.names = ['country', 'variable', 'attribute', 'unit']

    return cop


def validation(cop, heat):
    """Seasonal performance factors for DE in 2011/12 and 2012/13 (hard-coded, bug log #4).

    Returns a DataFrame; write it e.g. with .to_csv(path, sep=';', decimal=',').
    """

    def averages(df):
        return pd.concat(
            [df.loc[(df.index >= pd.Timestamp(year=2011, month=7, day=1, tz='utc'))
                    & (df.index < pd.Timestamp(year=2012, month=7, day=1, tz='utc')), ].sum(),
             df.loc[(df.index >= pd.Timestamp(year=2012, month=7, day=1, tz='utc'))
                    & (df.index < pd.Timestamp(year=2013, month=7, day=1, tz='utc')), ].sum()],
            keys=['2011/2012', '2012/2013'], axis=1
        )

    # Data preparation
    cop = cop['DE']['COP']
    cop.columns = cop.columns.droplevel(1)

    heat = heat['DE']['heat_profile']
    heat.columns = heat.columns.droplevel(1)

    # Power calculation
    power = pd.DataFrame()
    for heat_pump in ['ASHP', 'GSHP', 'WSHP']:
        power[heat_pump] = (
            .8 * .85 * heat['space_SFH'] / cop['{}_{}'.format(heat_pump, 'floor')] +
            .8 * .15 * heat['space_SFH'] / cop['{}_{}'.format(heat_pump, 'radiator')] +
            .2 * heat['water_SFH'] / cop['{}_water'.format(heat_pump)]
        )
    heat = pd.concat([.8 * heat['space_SFH'] + .2 * heat['water_SFH']]*3, axis=1, keys=power.columns)

    # Monthly aggregation
    heat = averages(heat)
    power = averages(power)

    cop = heat/power

    return cop.round(2)
