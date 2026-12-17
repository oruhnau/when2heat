import numpy as np
import pandas as pd
import pytest

from when2heat.core.misc import TIMEZONES, group_df_by_multiple_column_levels, to_local_time, upsample_df


def _hours(start, periods):
    index = pd.date_range(start, periods=periods, freq='h')
    return pd.DataFrame({'value': np.arange(periods, dtype='float32')}, index=index)


def _hourly_steps(index):
    one_hour_ns = 3600 * 10**9
    return bool((np.diff(index.asi8) == one_hour_ns).all())


def _utc_hours(start, periods):
    """ERA5-like hourly frame on a UTC index; the value is the UTC hour of the measurement."""
    index = pd.date_range(start, periods=periods, freq='h', tz='UTC')
    return pd.DataFrame({'utc_hour': index.hour.astype('float32')}, index=index)


def test_to_local_time_keeps_each_measurement_at_its_instant():
    # Bug #8: 12:00 UTC is 13:00 CET in winter and 14:00 CEST in summer
    winter = to_local_time(_utc_hours('2008-01-15 12:00', 1), 'DE')
    summer = to_local_time(_utc_hours('2008-07-15 12:00', 1), 'DE')

    assert winter.index[0] == pd.Timestamp('2008-01-15 13:00', tz='Europe/Berlin')
    assert summer.index[0] == pd.Timestamp('2008-07-15 14:00', tz='Europe/Berlin')
    assert winter['utc_hour'].iloc[0] == summer['utc_hour'].iloc[0] == 12
    assert (winter.index.tz_convert('UTC') == _utc_hours('2008-01-15 12:00', 1).index).all()


def test_to_local_time_handles_daylight_saving_time_without_duplicating_values():
    # Spring: local 02:00 does not exist; autumn: local 02:00 occurs twice with different measurements
    spring = to_local_time(_utc_hours('2008-03-30 00:00', 3), 'DE')
    autumn = to_local_time(_utc_hours('2008-10-26 00:00', 3), 'DE')

    assert list(spring.index.strftime('%H:%M')) == ['01:00', '03:00', '04:00']
    assert list(autumn.index.strftime('%H:%M%z')) == ['02:00+0200', '02:00+0100', '03:00+0100']
    assert list(autumn['utc_hour']) == [0, 1, 2]  # every measurement exactly once


def test_to_local_time_keeps_only_hours_of_the_given_local_years():
    # ERA5 files cover UTC years; the first local hour is missing, the last UTC hour belongs to 2009
    df = to_local_time(_utc_hours('2008-01-01 00:00', 8784), 'DE', years=[2008])

    assert df.index[0] == pd.Timestamp('2008-01-01 01:00', tz='Europe/Berlin')
    assert df.index[-1] == pd.Timestamp('2008-12-31 23:00', tz='Europe/Berlin')
    assert len(df) == 8783


def test_to_local_time_rejects_naive_index():
    with pytest.raises(ValueError, match='UTC'):
        to_local_time(_hours('2008-01-01 00:00', 3), 'DE')


def test_timezones_cover_all_countries():
    from when2heat.config import ALL_COUNTRIES
    assert set(TIMEZONES) == set(ALL_COUNTRIES)


def test_upsample_df_repeats_daily_values_and_extends_last_day():
    daily = pd.DataFrame({'a': [1., 2., 3.]}, index=pd.date_range('2008-01-01', periods=3, freq='D'))
    hourly = upsample_df(daily, '60min')

    assert len(hourly) == 72
    assert hourly.index[0] == pd.Timestamp('2008-01-01 00:00')
    assert hourly.index[-1] == pd.Timestamp('2008-01-03 23:00')
    assert list(hourly['a'].iloc[::24]) == [1., 2., 3.]
    assert (hourly['a'].iloc[48:] == 3.).all()


def test_group_df_by_multiple_column_levels_sums_remaining_levels():
    columns = pd.MultiIndex.from_tuples(
        [('DE', 'MW', 1., 1.), ('DE', 'MW', 1., 2.), ('AT', 'MW', 1., 1.)],
        names=['country', 'unit', 'latitude', 'longitude'])
    df = pd.DataFrame([[1., 2., 4.], [10., 20., 40.]], columns=columns)

    grouped = group_df_by_multiple_column_levels(df, ['country', 'unit'])

    assert list(grouped.columns.names) == ['country', 'unit']
    assert grouped[('DE', 'MW')].tolist() == [3., 30.]
    assert grouped[('AT', 'MW')].tolist() == [4., 40.]


@pytest.mark.parametrize('country', ['DE', 'GB', 'FI', 'PT'])
def test_to_local_time_full_year_has_one_value_per_utc_hour(country):
    df = to_local_time(_utc_hours('2008-01-01 00:00', 8784), country)
    utc = df.index.tz_convert('utc')
    assert utc.is_unique
    assert _hourly_steps(utc)
    assert list(df['utc_hour']) == list(utc.hour)


def test_upsample_df_on_local_days_gives_23_and_25_hours_at_daylight_saving_time_changes():
    index = pd.DatetimeIndex(['2008-03-30', '2008-03-31', '2008-10-26', '2008-10-27'], tz='Europe/Berlin')
    spring = upsample_df(pd.DataFrame({'a': [1., 2.]}, index=index[:2]), '60min')
    autumn = upsample_df(pd.DataFrame({'a': [1., 2.]}, index=index[2:]), '60min')

    assert (spring['a'] == 1.).sum() == 23 and (spring['a'] == 2.).sum() == 24
    assert (autumn['a'] == 1.).sum() == 25 and (autumn['a'] == 2.).sum() == 24


def test_upsample_df_extends_last_local_day_by_a_calendar_day():
    # The step between the last two days is 23 h (spring) but the last day itself has 24 h, and vice versa
    after_spring = pd.DatetimeIndex(['2008-03-30', '2008-03-31'], tz='Europe/Berlin')
    ends_in_autumn = pd.DatetimeIndex(['2008-10-25', '2008-10-26'], tz='Europe/Berlin')

    assert (upsample_df(pd.DataFrame({'a': [1., 2.]}, index=after_spring), '60min')['a'] == 2.).sum() == 24
    assert (upsample_df(pd.DataFrame({'a': [1., 2.]}, index=ends_in_autumn), '60min')['a'] == 2.).sum() == 25
