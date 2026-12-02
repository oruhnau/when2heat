import numpy as np
import pandas as pd
import pytest

from when2heat.core.misc import TIMEZONES, group_df_by_multiple_column_levels, localize, upsample_df


def _hours(start, periods):
    index = pd.date_range(start, periods=periods, freq='h')
    return pd.DataFrame({'value': np.arange(periods, dtype='float32')}, index=index)


def _hourly_steps(index):
    one_hour_ns = 3600 * 10**9
    return bool((np.diff(index.asi8) == one_hour_ns).all())


def test_localize_drops_nonexistent_spring_hour():
    # 30 March 2008: clocks in Germany jump from 02:00 to 03:00
    df = localize(_hours('2008-03-30 00:00', 5), 'DE')

    assert len(df) == 4
    assert list(df['value']) == [0, 1, 3, 4]  # 02:00 (value 2) does not exist
    assert str(df.index.tz) == 'Europe/Berlin'


def test_localize_duplicates_ambiguous_autumn_hour():
    # 26 October 2008: 02:00-03:00 local time exists twice in Germany
    df = localize(_hours('2008-10-26 00:00', 5), 'DE')

    assert len(df) == 6
    assert list(df['value']) == [0, 1, 2, 2, 3, 4]  # 02:00 duplicated with the same value
    utc = df.index.tz_convert('utc')
    assert utc.is_unique and utc.is_monotonic_increasing
    assert _hourly_steps(utc)


def test_localize_without_daylight_saving_time_changes_nothing():
    df = localize(_hours('2008-06-01 00:00', 24), 'GB')
    assert len(df) == 24
    assert list(df['value']) == list(range(24))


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
def test_localize_full_year_has_one_value_per_utc_hour(country):
    df = localize(_hours('2008-01-01 00:00', 8784), country)
    utc = df.index.tz_convert('utc')
    assert utc.is_unique
    assert _hourly_steps(utc)
