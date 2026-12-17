import numpy as np
import pandas as pd
import pytest
from conftest import grid_columns, hourly_frame

from when2heat.core import cop, demand
from when2heat.core.misc import TIMEZONES
from when2heat.io import read

POINTS = [('DE', 50., 8.), ('DE', 51., 9.), ('GB', 52., -1.)]


@pytest.fixture
def cop_parameters(input_path):
    return read.cop_parameters(input_path)


def _temperature(points, celsius_air, celsius_soil):
    """Temperature frame (parameter, country, latitude, longitude) with constant values in K."""
    columns = grid_columns(points)
    index = pd.date_range('2008-01-01', periods=2, freq='h', tz='UTC')
    air = pd.DataFrame(celsius_air + 273.15, index=index, columns=columns)
    soil = pd.DataFrame(celsius_soil + 273.15, index=index, columns=columns)
    return pd.concat([air, soil], axis=1, keys=['air', 'soil'],
                     names=['parameter', 'country', 'latitude', 'longitude'])


def test_source_temperatures():
    source = cop.source_temperature(_temperature(POINTS[:1], 2., 8.))

    assert source['air'].iloc[0, 0] == pytest.approx(2.)
    assert source['ground'].iloc[0, 0] == pytest.approx(8. - 5)    # soil minus 5 K
    assert source['water'].iloc[0, 0] == pytest.approx(10. - 5)    # constant groundwater minus 5 K


def test_sink_temperatures_follow_heating_curves():
    sink = cop.sink_temperature(_temperature(POINTS[:1], 10., 10.))

    assert sink['radiator'].iloc[0, 0] == pytest.approx(40 - 10)
    assert sink['floor'].iloc[0, 0] == pytest.approx(30 - .5 * 10)
    assert sink['water'].iloc[0, 0] == pytest.approx(50)


def test_sink_curves_are_configurable():
    curves = {'radiator': {'intercept': 55, 'slope': -1}, 'floor': {'intercept': 35, 'slope': 0},
              'water': {'intercept': 60, 'slope': 0}}
    sink = cop.sink_temperature(_temperature(POINTS[:1], 10., 10.), sink_curves=curves)

    assert sink['radiator'].iloc[0, 0] == pytest.approx(45)
    assert sink['water'].iloc[0, 0] == pytest.approx(60)


def _quadratic(delta_t, coefficients):
    return sum(coefficients[i] * delta_t ** i for i in range(3))


def test_spatial_cop_follows_quadratic_curve_with_minimum_temperature_difference(cop_parameters):
    # Air at 20 degC: radiator sink 20 degC (dT 0 -> clipped to 15), floor 20 degC, water 50 degC (dT 30)
    temperature = _temperature(POINTS[:1], 20., 20.)
    spatial = cop.spatial_cop(cop.source_temperature(temperature), cop.sink_temperature(temperature),
                              cop_parameters)

    air = cop_parameters['air']
    point = spatial['DE'].sort_index(axis=1)
    assert point[('radiator', 'air')].iloc[0, 0] == pytest.approx(_quadratic(15, air), abs=1e-4)
    assert point[('water', 'air')].iloc[0, 0] == pytest.approx(_quadratic(30, air), abs=1e-4)


def test_cop_decreases_with_temperature_difference(cop_parameters):
    cold = _temperature(POINTS[:1], -10., 5.)
    mild = _temperature(POINTS[:1], 10., 5.)
    cop_cold = cop.spatial_cop(cop.source_temperature(cold), cop.sink_temperature(cold), cop_parameters)
    cop_mild = cop.spatial_cop(cop.source_temperature(mild), cop.sink_temperature(mild), cop_parameters)

    cold_cop = cop_cold['DE'].sort_index(axis=1)[('radiator', 'air')].to_numpy()
    mild_cop = cop_mild['DE'].sort_index(axis=1)[('radiator', 'air')].to_numpy()
    assert (cold_cop < mild_cop).all()


# ------------------------------------------------------------------------- aggregation

def _spatial_inputs(cop_parameters, points=POINTS):
    """One year of spatial COP (weather on UTC, like ERA5) and spatial demand (MW/TWh, local year of
    each country, like demand.finishing gives it) for DE (2 points) and GB (1 point)."""
    air = hourly_frame(grid_columns(points), seed=3, low=263., high=293., tz='UTC')
    soil = hourly_frame(grid_columns(points), seed=4, low=275., high=285., tz='UTC')
    temperature = pd.concat([air, soil], axis=1, keys=['air', 'soil'],
                            names=['parameter', 'country', 'latitude', 'longitude'])
    spatial_cop = cop.spatial_cop(cop.source_temperature(temperature), cop.sink_temperature(temperature),
                                  cop_parameters)

    no_data = {'Residential': pd.DataFrame(), 'Tertiary': pd.DataFrame()}
    space, water = [], []
    for country in dict.fromkeys(c for c, _, _ in points):
        country_points = [(lat, lon) for c, lat, lon in points if c == country]
        columns = pd.MultiIndex.from_tuples([(country, b, lat, lon) for lat, lon in country_points
                                             for b in ['SFH', 'MFH', 'COM']],
                                            names=['country', 'building', 'latitude', 'longitude'])
        population = {country: pd.Series(1000. * np.arange(1., len(country_points) + 1),
                                         index=pd.MultiIndex.from_tuples(country_points))}
        for result, seed in [(space, 5), (water, 6)]:
            hourly = hourly_frame(columns, seed=seed, low=0., high=1., tz=TIMEZONES[country])
            result.append(demand.finishing(hourly, population, no_data, countries_without_statistics=[country]))
    return spatial_cop, pd.concat(space, axis=1), pd.concat(water, axis=1)


def test_national_cop_of_single_point_equals_corrected_point_cop(cop_parameters):
    spatial_cop, space, water = _spatial_inputs(cop_parameters)

    national = cop.finishing(spatial_cop, space, water)

    # GB has one grid point: heat / power = COP of that point (times correction, rounded)
    point = spatial_cop[('GB', 'floor', 'air', 52., -1.)]
    expected = (point * .85).round(2)
    result = national[('GB', 'COP', 'ASHP_floor', 'coefficient')].reindex(expected.index)
    assert np.allclose(result, expected, atol=.0100001)


def test_national_cop_uses_temperature_of_the_same_utc_hour(cop_parameters):
    """Bug #8: the COP at a UTC hour must use the weather measured at that UTC hour (before the fix, the
    measurement from t + UTC offset was used, e.g. +2 h in German summer)."""
    spatial_cop, space, water = _spatial_inputs(cop_parameters, points=[('DE', 50., 8.)])

    national = cop.finishing(spatial_cop, space, water, correction=1)[('DE', 'COP', 'ASHP_floor', 'coefficient')]
    point = spatial_cop[('DE', 'floor', 'air', 50., 8.)].round(2)

    # Output period: local year 2008 in UTC; the first local hour has no ERA5 value and is filled
    assert national.index[0] == pd.Timestamp('2007-12-31 23:00', tz='UTC')
    assert national.index[-1] == pd.Timestamp('2008-12-31 22:00', tz='UTC')
    assert national.iloc[0] == national.iloc[1]
    common = national.index[1:]
    assert np.allclose(national.loc[common], point.loc[common], atol=.0100001)  # rounding at different stages
    for hour in ['2008-01-15 11:00', '2008-07-15 11:00']:  # winter (CET) and summer (CEST)
        stamp = pd.Timestamp(hour, tz='UTC')
        assert national.loc[stamp] == pytest.approx(point.loc[stamp], abs=.0100001)


def test_national_cop_lies_between_point_cops(cop_parameters):
    spatial_cop, space, water = _spatial_inputs(cop_parameters)

    national = cop.finishing(spatial_cop, space, water, correction=1)

    points = pd.concat([spatial_cop[('DE', 'floor', 'ground', lat, lon)] for lat, lon in [(50., 8.), (51., 9.)]],
                       axis=1)
    de_hours = space.loc[:, space.columns.get_level_values('country') == 'DE'].dropna(how='all').index
    points = points.loc[points.index.intersection(de_hours)]  # local year of DE, where DE has own values
    result = national[('DE', 'COP', 'GSHP_floor', 'coefficient')].loc[points.index]
    assert (result >= points.min(axis=1).round(2) - .01).all()
    assert (result <= points.max(axis=1).round(2) + .01).all()


def test_cop_country_wise_equals_all_countries_at_once(cop_parameters):
    """Invariant of Phase 4 for the COP (DE: UTC+1, GB: UTC+0)."""
    spatial_cop, space, water = _spatial_inputs(cop_parameters)

    all_at_once = cop.finishing(spatial_cop, space, water)

    ratios = []
    for country in ['GB', 'DE']:  # deliberately not sorted
        def pick(df, country=country):
            return df.loc[:, df.columns.get_level_values('country') == country].dropna(how='all')
        ratios.append(cop.aggregate(pick(spatial_cop), pick(space), pick(water)))
    country_wise = cop.finish(pd.concat(ratios, axis=1))

    pd.testing.assert_frame_equal(country_wise, all_at_once)


def test_finish_labels_sources_and_sinks_correctly(cop_parameters):
    spatial_cop, space, water = _spatial_inputs(cop_parameters)

    national = cop.finishing(spatial_cop, space, water)

    attributes = set(national.columns.get_level_values('attribute'))
    expected = {'{}_{}'.format(s, k) for s in ['ASHP', 'GSHP', 'WSHP'] for k in ['floor', 'radiator', 'water']}
    assert attributes == expected
    # Water heating needs the highest sink temperature, so its COP is the lowest
    de = national['DE']['COP']
    assert (de[('ASHP_water', 'coefficient')] <= de[('ASHP_floor', 'coefficient')]).all()
