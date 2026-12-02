import numpy as np
import pandas as pd
import pytest
from conftest import grid_columns, hourly_frame

from when2heat.core import cop, demand
from when2heat.core.misc import localize
from when2heat.io import read

POINTS = [('DE', 50., 8.), ('DE', 51., 9.), ('GB', 52., -1.)]


@pytest.fixture
def cop_parameters(input_path):
    return read.cop_parameters(input_path)


def _temperature(points, celsius_air, celsius_soil):
    """Temperature frame (parameter, country, latitude, longitude) with constant values in K."""
    columns = grid_columns(points)
    index = pd.date_range('2008-01-01', periods=2, freq='h')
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

def _spatial_inputs(cop_parameters):
    """One year of spatial COP and spatial demand (MW/TWh) for DE (2 points) and GB (1 point)."""
    air = hourly_frame(grid_columns(POINTS), seed=3, low=263., high=293.)
    soil = hourly_frame(grid_columns(POINTS), seed=4, low=275., high=285.)
    temperature = pd.concat([air, soil], axis=1, keys=['air', 'soil'],
                            names=['parameter', 'country', 'latitude', 'longitude'])
    spatial_cop = cop.spatial_cop(cop.source_temperature(temperature), cop.sink_temperature(temperature),
                                  cop_parameters)

    columns = pd.MultiIndex.from_tuples([(c, b, lat, lon) for c, lat, lon in POINTS for b in ['SFH', 'MFH', 'COM']],
                                        names=['country', 'building', 'latitude', 'longitude'])
    population = {'DE': pd.Series([1000., 3000.], index=pd.MultiIndex.from_tuples([(50., 8.), (51., 9.)])),
                  'GB': pd.Series([500.], index=pd.MultiIndex.from_tuples([(52., -1.)]))}
    no_statistics = ['DE', 'GB']
    no_data = {'Residential': pd.DataFrame(), 'Tertiary': pd.DataFrame()}
    space = demand.finishing(hourly_frame(columns, seed=5, low=0., high=1.), population, no_data,
                             countries_without_statistics=no_statistics)
    water = demand.finishing(hourly_frame(columns, seed=6, low=0., high=1.), population, no_data,
                             countries_without_statistics=no_statistics)
    return spatial_cop, space, water


def test_national_cop_of_single_point_equals_corrected_point_cop(cop_parameters):
    spatial_cop, space, water = _spatial_inputs(cop_parameters)

    national = cop.finishing(spatial_cop, space, water)

    # GB has one grid point: heat / power = COP of that point (times correction, rounded)
    point = localize(spatial_cop[[('GB', 'floor', 'air', 52., -1.)]], 'GB').iloc[:, 0]
    point.index = point.index.tz_convert('utc')
    expected = (point * .85).round(2)
    result = national[('GB', 'COP', 'ASHP_floor', 'coefficient')].reindex(expected.index)
    assert np.allclose(result, expected, atol=.0100001)


def test_national_cop_lies_between_point_cops(cop_parameters):
    spatial_cop, space, water = _spatial_inputs(cop_parameters)

    national = cop.finishing(spatial_cop, space, water, correction=1)

    points = pd.concat([spatial_cop[('DE', 'floor', 'ground', lat, lon)] for lat, lon in [(50., 8.), (51., 9.)]],
                       axis=1)
    points.index = points.index.tz_localize('Europe/Berlin', ambiguous='NaT', nonexistent='NaT').tz_convert('utc')
    points = points[points.index.notna()]
    result = national[('DE', 'COP', 'GSHP_floor', 'coefficient')].reindex(points.index)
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
