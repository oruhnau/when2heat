import math

import numpy as np
import pandas as pd
import pytest
from conftest import grid_columns, hourly_frame

from when2heat.core import demand
from when2heat.core.misc import TIMEZONES, to_local_time
from when2heat.io import read

DE_POINTS = [('DE', 50., 8.), ('DE', 51., 9.)]
GB_POINTS = [('GB', 52., -1.)]


@pytest.fixture
def daily_parameters(input_path):
    return read.daily_parameters(input_path)


@pytest.fixture
def hourly_parameters(input_path):
    return read.hourly_parameters(input_path)


# ----------------------------------------------------------------------- reference temperature

def test_reference_temperature_of_constant_temperature_is_constant():
    temperature = hourly_frame(grid_columns(DE_POINTS), end='2008-01-10 23:00')
    temperature[:] = 280.

    reference = demand.reference_temperature(temperature)

    assert len(reference) == 10
    assert np.allclose(reference.to_numpy(), 280.)


def test_reference_temperature_weights_preceding_days():
    index = pd.date_range('2008-01-01', '2008-01-05 23:00', freq='h')
    daily_values = np.repeat([0., 0., 0., 0., 8.], 24)
    temperature = pd.DataFrame({('DE', 50., 8.): daily_values}, index=index)

    reference = demand.reference_temperature(temperature).iloc[:, 0]

    # Day 5: (1 * 8 + 0.5 * 0 + 0.25 * 0 + 0.125 * 0) / (1 + 0.5 + 0.25 + 0.125)
    assert reference.iloc[-1] == pytest.approx(8 / 1.875)
    assert (reference.iloc[:4] == 0).all()


def test_reference_temperature_averages_local_days():
    # Bug #8: the local day 2 Jan 2008 (CET) runs from 1 Jan 23:00 UTC to 2 Jan 22:59 UTC
    utc = pd.date_range('2008-01-01', '2008-01-03 23:00', freq='h', tz='UTC')
    in_local_day = ((utc >= pd.Timestamp('2008-01-01 23:00', tz='UTC'))
                    & (utc < pd.Timestamp('2008-01-02 23:00', tz='UTC')))
    temperature = pd.DataFrame({('DE', 50., 8.): np.where(in_local_day, 1., 0.)}, index=utc)

    reference = demand.reference_temperature(to_local_time(temperature, 'DE'), days=1).iloc[:, 0]

    assert reference.loc[pd.Timestamp('2008-01-02', tz='Europe/Berlin')] == pytest.approx(1.)
    assert reference.loc[pd.Timestamp('2008-01-03', tz='Europe/Berlin')] == pytest.approx(0.)


def test_adjust_temperature_shifts_by_heating_threshold_difference_to_germany():
    temperature = pd.DataFrame([[280., 280.]], columns=grid_columns([('DE', 50., 8.), ('AT', 47., 14.)]))
    thresholds = pd.Series({'DE': 15., 'AT': 14.})

    adjusted = demand.adjust_temperature(temperature, thresholds)

    assert adjusted[('DE', 50., 8.)].iloc[0] == 280.
    assert adjusted[('AT', 47., 14.)].iloc[0] == 281.  # lower threshold: reacts like 1 K warmer in DE


# ----------------------------------------------------------------------------- daily demand

def _bdew_heat(kelvin, p):
    celsius = kelvin - 273.15
    sigmoid = p['A'] / (1 + (p['B'] / (celsius - 40)) ** p['C']) + p['D']
    return sigmoid + max(p['m_s'] * celsius + p['b_s'], p['m_w'] * celsius + p['b_w'])


def _bdew_water(kelvin, p):
    celsius = max(kelvin - 273.15, 15)
    return p['m_w'] * celsius + p['b_w'] + p['D']


def _daily_inputs():
    columns = grid_columns(DE_POINTS)
    temperature = pd.DataFrame([[263.15, 283.15], [273.15, 293.15]], columns=columns,
                               index=pd.date_range('2008-01-01', periods=2, freq='D'), dtype='float32')
    wind = pd.Series([3., 6.], index=columns)  # first point normal, second point windy
    return temperature, wind


@pytest.mark.parametrize('building', ['SFH', 'MFH', 'COM'])
def test_daily_heat_matches_bdew_formula_for_normal_and_windy_locations(daily_parameters, building):
    temperature, wind = _daily_inputs()

    result = demand.daily_heat(temperature, wind, daily_parameters)

    for (country, lat, lon), windiness in [(DE_POINTS[0], 'normal'), (DE_POINTS[1], 'windy')]:
        p = daily_parameters[(building, windiness)]
        expected = [_bdew_heat(t, p) for t in temperature[(country, lat, lon)]]
        assert result[(building, country, lat, lon)].to_numpy() == pytest.approx(expected, rel=1e-5)


def test_daily_heat_wind_threshold_is_configurable(daily_parameters):
    temperature, wind = _daily_inputs()
    p = daily_parameters[('SFH', 'normal')]

    result = demand.daily_heat(temperature, wind, daily_parameters, wind_threshold=10.)

    # With a threshold of 10 m/s, the second point (6 m/s) uses the 'normal' profile
    expected = [_bdew_heat(t, p) for t in temperature[DE_POINTS[1]]]
    assert result[('SFH',) + DE_POINTS[1]].to_numpy() == pytest.approx(expected, rel=1e-5)


def test_daily_water_is_constant_below_15_degrees(daily_parameters):
    temperature, wind = _daily_inputs()

    result = demand.daily_water(temperature, wind, daily_parameters)

    p = daily_parameters[('SFH', 'normal')]
    column = result[('SFH',) + DE_POINTS[0]]
    assert column.to_numpy() == pytest.approx([_bdew_water(263.15, p), _bdew_water(273.15, p)], rel=1e-6)
    assert column.iloc[0] == column.iloc[1]  # -10 and 0 degC are both below 15 degC
    assert not math.isclose(_bdew_water(293.15, p), _bdew_water(283.15, p))


# ---------------------------------------------------------------------------- hourly factors

def test_hourly_factors_select_by_time_and_temperature_class(hourly_parameters):
    index = pd.date_range('2008-01-07 00:00', periods=3, freq='h')  # a Monday
    classes = pd.DataFrame({'a': [-15, 0, 30], 'b': [5, 5, 25]}, index=index)
    table = hourly_parameters['SFH']

    factors = demand.hourly_factors(table, classes, 'SFH')

    assert factors['a'].tolist() == [table.loc['00:00', '-15'], table.loc['01:00', '0'], table.loc['02:00', '30']]
    assert factors['b'].tolist() == [table.loc['00:00', '5'], table.loc['01:00', '5'], table.loc['02:00', '25']]
    assert factors.dtypes.iloc[0] == np.float32


def test_hourly_factors_for_commercial_buildings_depend_on_weekday(hourly_parameters):
    # 2008-01-06 is a Sunday (weekday 0 in BGW tables), 2008-01-07 a Monday (1)
    index = pd.DatetimeIndex(['2008-01-06 12:00', '2008-01-07 12:00'])
    classes = pd.DataFrame({'a': [0, 0]}, index=index)
    table = hourly_parameters['COM']

    factors = demand.hourly_factors(table, classes, 'COM')

    assert factors['a'].tolist() == [table.loc[(0, '12:00'), '0'], table.loc[(1, '12:00'), '0']]


def test_hourly_factors_use_local_clock_time_and_weekday(hourly_parameters):
    # BGW/BDEW profiles refer to local time: 2008-07-15 05:00 UTC is 07:00 CEST;
    # 2008-01-06 23:00 UTC (Sunday) is already Monday 00:00 CET
    index = pd.DatetimeIndex(['2008-07-15 05:00', '2008-01-06 23:00'], tz='UTC').tz_convert('Europe/Berlin')
    classes = pd.DataFrame({'a': [0, 0]}, index=index)

    sfh = demand.hourly_factors(hourly_parameters['SFH'], classes, 'SFH')
    com = demand.hourly_factors(hourly_parameters['COM'], classes, 'COM')

    assert sfh['a'].tolist() == [hourly_parameters['SFH'].loc['07:00', '0'], hourly_parameters['SFH'].loc['00:00', '0']]
    assert com['a'].iloc[1] == hourly_parameters['COM'].loc[(1, '00:00'), '0']


def test_hourly_factors_reject_unknown_temperature_class(hourly_parameters):
    classes = pd.DataFrame({'a': [7]}, index=pd.DatetimeIndex(['2008-01-07 00:00']))
    with pytest.raises(KeyError):
        demand.hourly_factors(hourly_parameters['SFH'], classes, 'SFH')


# ------------------------------------------------------------------- weighting and scaling

def _hourly_demand(points, seed=1):
    """Hourly demand of one country over its local year (index in local time, as from demand.hourly)."""
    (country,) = {c for c, _, _ in points}
    columns = pd.MultiIndex.from_tuples(
        [(c, b, lat, lon) for c, lat, lon in points for b in ['SFH', 'MFH', 'COM']],
        names=['country', 'building', 'latitude', 'longitude'])
    return hourly_frame(columns, seed=seed, low=0., high=1., tz=TIMEZONES[country])


def _population(points, values):
    return {c: pd.Series(v, index=pd.MultiIndex.from_tuples([(lat, lon) for cc, lat, lon in points if cc == c]))
            for c, v in values.items()}


def _statistics(values):
    return {
        'Residential': pd.DataFrame({'2008': {c: v[0] for c, v in values.items()}}),
        'Tertiary': pd.DataFrame({'2008': {c: v[1] for c, v in values.items()}}),
    }


def test_finishing_normalises_to_1_twh_and_scales_to_statistics():
    hourly = _hourly_demand(DE_POINTS)
    population = _population(DE_POINTS, {'DE': [1000., 3000.]})
    statistics = _statistics({'DE': (100., 40.)})  # TWh residential, tertiary

    spatial = demand.finishing(hourly, population, statistics)
    national = demand.aggregate(spatial)

    for building in ['SFH', 'MFH', 'COM']:
        assert national[('DE', 'MW/TWh', building)].sum() == pytest.approx(1e6, rel=1e-5)
    assert national[('DE', 'MW', 'SFH')].sum() == pytest.approx(.7 * 100e6, rel=1e-5)
    assert national[('DE', 'MW', 'MFH')].sum() == pytest.approx(.3 * 100e6, rel=1e-5)
    assert national[('DE', 'MW', 'COM')].sum() == pytest.approx(40e6, rel=1e-5)
    assert str(spatial.index.tz) == 'UTC'
    # Local year 2008 in UTC
    assert spatial.index[0] == pd.Timestamp('2007-12-31 23:00', tz='UTC')
    assert spatial.index[-1] == pd.Timestamp('2008-12-31 22:00', tz='UTC')


def test_finishing_normalises_to_reference_period():
    """MW/TWh: the profile is scaled so that the reference period has 1 TWh per year on average;
    the profiled years themselves need not sum to 1 TWh. MW (statistics) is unaffected."""
    hourly = _hourly_demand(DE_POINTS, seed=1)
    reference = _hourly_demand(DE_POINTS, seed=2)
    reference.index = pd.date_range('2011-01-01', periods=len(reference), freq='h', tz='Europe/Berlin')
    reference = reference.loc[reference.index.year == 2011] * 2  # twice the demand level
    population = _population(DE_POINTS, {'DE': [1000., 3000.]})
    statistics = _statistics({'DE': (100., 40.)})

    plain = demand.aggregate(demand.finishing(hourly, population, statistics))
    national = demand.aggregate(demand.finishing(hourly, population, statistics, reference=reference))

    reference_national = demand.aggregate(demand.finishing(reference, population, _statistics({}),
                                                           countries_without_statistics=['DE'],
                                                           reference=reference))
    for building in ['SFH', 'MFH', 'COM']:
        # Same shape, other level: the reference year is normalised to 1 TWh
        assert reference_national[('DE', 'MW/TWh', building)].sum() == pytest.approx(1e6, rel=1e-5)
        ratio = national[('DE', 'MW/TWh', building)] / plain[('DE', 'MW/TWh', building)]
        expected = (hourly.xs(building, level='building', axis=1) * population['DE'].to_numpy()).sum().sum() / \
            (reference.xs(building, level='building', axis=1) * population['DE'].to_numpy()).sum().sum()
        assert np.allclose(ratio.dropna(), expected, rtol=1e-5)
        assert national[('DE', 'MW', building)].sum() == pytest.approx(plain[('DE', 'MW', building)].sum(),
                                                                       rel=1e-6)


def test_finishing_reference_over_several_years_is_averaged():
    hourly = _hourly_demand(DE_POINTS, seed=1)
    reference = pd.concat([hourly, hourly * 3])
    reference.index = pd.date_range('2010-01-01', periods=len(reference), freq='h', tz='Europe/Berlin')
    reference = reference.loc[reference.index.year.isin([2010, 2011])]
    population = _population(DE_POINTS, {'DE': [1000., 3000.]})

    national = demand.aggregate(demand.finishing(reference, population, _statistics({}),
                                                 countries_without_statistics=['DE'], reference=reference))

    annual = national.groupby(national.index.tz_convert('Europe/Berlin').year).sum()  # local years
    assert len(annual) == 2
    for building in ['SFH', 'MFH', 'COM']:
        assert annual[('DE', 'MW/TWh', building)].mean() == pytest.approx(1e6, rel=1e-4)


def test_finishing_reference_must_be_in_local_time():
    hourly = _hourly_demand(DE_POINTS)
    reference = hourly.tz_convert('UTC')
    population = _population(DE_POINTS, {'DE': [1000., 3000.]})

    with pytest.raises(ValueError, match='Europe/Berlin'):
        demand.finishing(hourly, population, _statistics({'DE': (100., 40.)}), reference=reference)


@pytest.mark.parametrize('tz', [None, 'UTC', 'Europe/London'])
def test_finishing_requires_index_in_local_time_of_the_country(tz):
    hourly = _hourly_demand(DE_POINTS)
    hourly.index = pd.date_range('2008-01-01', periods=len(hourly), freq='h', tz=tz)
    population = _population(DE_POINTS, {'DE': [1000., 3000.]})

    with pytest.raises(ValueError, match='Europe/Berlin'):
        demand.finishing(hourly, population, _statistics({'DE': (100., 40.)}))


def test_finishing_without_statistics_gives_profiles_only():
    hourly = _hourly_demand(DE_POINTS)
    population = _population(DE_POINTS, {'DE': [1000., 3000.]})

    spatial = demand.finishing(hourly, population, _statistics({}), countries_without_statistics=['DE'])

    assert set(spatial.columns.get_level_values('unit')) == {'MW/TWh'}


def test_finishing_residential_split_is_configurable():
    hourly = _hourly_demand(DE_POINTS)
    population = _population(DE_POINTS, {'DE': [1000., 3000.]})

    national = demand.aggregate(demand.finishing(hourly, population, _statistics({'DE': (100., 40.)}),
                                                 residential_split={'SFH': .5, 'MFH': .5}))

    assert national[('DE', 'MW', 'SFH')].sum() == pytest.approx(50e6, rel=1e-5)


# ---------------------------------------------------------------- country-wise processing

def test_combine_country_wise_equals_all_countries_at_once():
    """Invariant of Phase 4: aggregating per country and combining afterwards gives exactly the
    same result as processing all countries together (incl. filling hours missing because of
    different time zones: DE is UTC+1, GB UTC+0)."""
    points = DE_POINTS + GB_POINTS
    population = _population(points, {'DE': [1000., 3000.], 'GB': [500.]})
    statistics = _statistics({'DE': (100., 40.), 'GB': (80., 30.)})
    # Hourly demand is in local time, so each country has its own frame
    hourly = {c: (_hourly_demand([p for p in points if p[0] == c], seed=1),
                  _hourly_demand([p for p in points if p[0] == c], seed=2)) for c in ['DE', 'GB']}

    def spatial(country, i):
        return demand.finishing(hourly[country][i], {country: population[country]}, statistics)

    all_at_once = demand.combine(pd.concat([spatial(c, 0) for c in ['DE', 'GB']], axis=1),
                                 pd.concat([spatial(c, 1) for c in ['DE', 'GB']], axis=1))

    space, water = [], []
    for country in ['GB', 'DE']:  # deliberately not sorted
        space.append(demand.aggregate(spatial(country, 0)))
        water.append(demand.aggregate(spatial(country, 1)))
    country_wise = demand.combine_aggregated(pd.concat(space, axis=1), pd.concat(water, axis=1))

    pd.testing.assert_frame_equal(country_wise, all_at_once)
    assert not country_wise.isna().any().any()  # edge hours are filled
