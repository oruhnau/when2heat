"""Cache, annual statistics, readers of the committed parameter files, command line."""

import json

import pandas as pd
import pytest

from when2heat import api, cli, config, pipeline
from when2heat.io import cache, read, statistics

# --------------------------------------------------------------------------------- cache


def test_cache_roundtrip(tmp_path):
    c = cache.Cache(tmp_path)
    df = pd.DataFrame({'a': [1., 2.]})
    c.save('entry', df, {'x': 1})

    pd.testing.assert_frame_equal(c.load('entry', {'x': 1}), df)


def test_cache_ignores_entries_with_other_settings(tmp_path):
    c = cache.Cache(tmp_path)
    c.save('entry', pd.DataFrame({'a': [1.]}), {'x': 1})

    assert c.load('entry', {'x': 2}) is None
    assert c.load('missing', {'x': 1}) is None


def test_cache_ignores_entries_from_other_pandas_version(tmp_path):
    c = cache.Cache(tmp_path)
    c.save('entry', pd.DataFrame({'a': [1.]}), {'x': 1})
    meta_path = tmp_path / 'entry.json'
    meta = json.loads(meta_path.read_text(encoding='utf-8'))
    meta['pandas'] = '1.3.5'
    meta_path.write_text(json.dumps(meta), encoding='utf-8')

    assert c.load('entry', {'x': 1}) is None


def test_disabled_cache_neither_saves_nor_loads(tmp_path):
    c = cache.Cache(tmp_path, enabled=False)
    c.save('entry', pd.DataFrame({'a': [1.]}), {'x': 1})
    assert not (tmp_path / 'entry.pkl').exists()
    assert c.load('entry', {'x': 1}) is None


# ---------------------------------------------------------------------------- statistics

def _write_statistics(directory, countries=('DE',)):
    directory.mkdir(parents=True, exist_ok=True)
    for sector in statistics.SECTORS:
        for application in statistics.APPLICATIONS:
            df = pd.DataFrame({'2008': [100.] * len(countries), '2009': [90.] * len(countries)}, index=list(countries))
            df.to_csv(directory / '{}_{}.csv'.format(sector, application), decimal=',')


def test_jrc_idees_2015_csv_format(tmp_path):
    _write_statistics(tmp_path)

    annual = statistics.load('jrc_idees_2015', tmp_path)

    assert set(annual) == {'space', 'water'}
    assert set(annual['space']) == {'Residential', 'Tertiary'}
    assert annual['space']['Residential'].loc['DE', '2008'] == 100.


def test_unknown_statistics_source():
    with pytest.raises(ValueError, match='Unknown statistics source'):
        statistics.load('nope', '.')


def test_missing_country_in_statistics_gives_clear_error(tmp_path):
    _write_statistics(tmp_path / 'stats', countries=['DE'])
    cfg = config.from_dict({'version': 'x', 'years': {'start': 2008, 'end': 2008}, 'countries': ['DE', 'AT', 'CH'],
                            'statistics': {'path': str(tmp_path / 'stats')}})
    annual = statistics.load(cfg.statistics.source, cfg.statistics.path)

    with pytest.raises(ValueError, match=r"\['AT'\]"):  # CH has no statistics by default and is fine
        pipeline.check_statistics(cfg, annual)


# ------------------------------------------------------------------ committed input files

def test_parameter_files_can_be_read(input_path):
    daily = read.daily_parameters(input_path)
    hourly = read.hourly_parameters(input_path)
    thresholds = read.heating_thresholds(input_path)
    cop_parameters = read.cop_parameters(input_path)

    assert {'A', 'B', 'C', 'D', 'm_s', 'b_s', 'm_w', 'b_w'} <= set(daily.index)
    assert set(hourly) == {'SFH', 'MFH', 'COM'}
    assert hourly['COM'].shape == (7 * 24, 10)
    assert set(config.ALL_COUNTRIES) <= set(thresholds.index)
    assert list(cop_parameters.columns) == ['air', 'ground', 'water']


# --------------------------------------------------------------------------- command line

def test_cli_rejects_more_than_two_years():
    with pytest.raises(SystemExit):
        cli.main(['run', '--years', '2008', '2009', '2010'])


def test_cli_reports_invalid_config_as_usage_error(tmp_path):
    path = tmp_path / 'c.yaml'
    path.write_text("version: x\nyears: {start: 2008, end: 2008}\ncountries: [XX]\n", encoding='utf-8')
    with pytest.raises(SystemExit):
        cli.main(['run', '--config', str(path)])


def test_api_year_override_accepts_single_year(tmp_path):
    path = tmp_path / 'c.yaml'
    path.write_text("version: x\nyears: {start: 2008, end: 2008}\ncountries: [DE]\n", encoding='utf-8')
    assert api._config(str(path), years=2012).years == [2012]
    assert api._config(str(path), years=(2010, 2012)).years == [2010, 2011, 2012]
