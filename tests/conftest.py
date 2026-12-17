"""Shared fixtures: small synthetic grids and the committed parameter files in input/."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

REPO = Path(__file__).resolve().parents[1]
INPUT = REPO / 'input'


def grid_columns(points, names=('country', 'latitude', 'longitude')):
    """MultiIndex of (country, latitude, longitude) for a list of points."""
    return pd.MultiIndex.from_tuples(points, names=list(names))


def hourly_frame(columns, start='2008-01-01', end='2008-12-31 23:00', seed=0, low=260., high=300., tz=None):
    """Hourly DataFrame with reproducible random values (e.g. temperatures in K), float32.

    tz: None (naive), 'UTC' (like ERA5 weather data) or a local time zone (like demand profiles).
    """
    index = pd.date_range(start, end, freq='h', tz=tz)
    rng = np.random.default_rng(seed)
    data = rng.uniform(low, high, size=(len(index), len(columns))).astype('float32')
    return pd.DataFrame(data, index=index, columns=columns)


@pytest.fixture
def input_path():
    return str(INPUT)
