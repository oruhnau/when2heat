from pathlib import Path

import pytest

from when2heat import config

MINIMAL = {'version': 'test', 'years': {'start': 2008, 'end': 2009}, 'countries': ['DE']}


def make(**changes):
    raw = dict(MINIMAL)
    raw.update(changes)
    return config.from_dict(raw, base_dir='/project')


def test_defaults_reproduce_published_method():
    cfg = make()
    assert cfg.model.wind_threshold == 4.4
    assert cfg.model.residential_split == {'SFH': .7, 'MFH': .3}
    assert cfg.model.cop_correction == .85
    assert cfg.model.countries_without_statistics == ['CH', 'NO']
    assert cfg.years == [2008, 2009]


def test_normalisation_reference_defaults_to_2011_and_is_configurable():
    assert make().normalisation_years == [2011]
    cfg = make(model={'normalisation_years': {'start': 2010, 'end': 2024}})
    assert cfg.normalisation_years == list(range(2010, 2025))
    # Weather is needed for the run years and the reference years
    assert make().weather_years == [2008, 2009, 2011]


def test_cache_settings_change_with_normalisation_years():
    a = make().cache_settings('country', country='DE')
    b = make(model={'normalisation_years': {'start': 2010, 'end': 2010}}).cache_settings('country', country='DE')
    assert a != b


def test_all_countries():
    assert make(countries='all').countries == config.ALL_COUNTRIES


def test_relative_paths_resolve_against_config_directory(tmp_path):
    (tmp_path / 'sub').mkdir()
    path = tmp_path / 'sub' / 'my.yaml'
    path.write_text("version: x\nyears: {start: 2008, end: 2008}\ncountries: [DE]\n"
                    "paths: {input: ../data}\n", encoding='utf-8')

    cfg = config.load(path)

    assert cfg.paths.input == (tmp_path / 'data').resolve()
    assert cfg.statistics.path == (tmp_path / 'data' / 'JRC_IDEES').resolve()
    assert cfg.output_path == (tmp_path / 'sub' / 'output' / 'x').resolve()


def test_overrides_take_precedence(tmp_path):
    path = tmp_path / 'c.yaml'
    path.write_text("version: x\nyears: {start: 2008, end: 2008}\ncountries: [DE]\n", encoding='utf-8')

    cfg = config.load(path, countries=['AT', 'BE'], years={'start': 2010, 'end': 2011})

    assert cfg.countries == ['AT', 'BE']
    assert cfg.years == [2010, 2011]


def test_unquoted_no_in_yaml_gives_clear_error(tmp_path):
    path = tmp_path / 'c.yaml'
    path.write_text("version: x\nyears: {start: 2008, end: 2008}\ncountries: [DE, NO]\n", encoding='utf-8')
    with pytest.raises(ValueError, match="write 'NO'"):
        config.load(path)


@pytest.mark.parametrize('changes, message', [
    ({'countries': ['XX']}, 'Unknown countries'),
    ({'countries': []}, 'No countries'),
    ({'years': {'start': 2010, 'end': 2008}}, 'year_start'),
    ({'model': {'residential_split': {'SFH': .6, 'MFH': .6}}}, 'residential_split'),
    ({'model': {'sink_curves': {'radiator': {'intercept': 40, 'slope': -1}}}}, 'sink_curves'),
    ({'model': {'reference_temperature_days': 0}}, 'reference_temperature_days'),
    ({'model': {'normalisation_years': {'start': 2012, 'end': 2011}}}, 'normalisation_years'),
    ({'model': {'normalisation_years': {'start': 2011}}}, 'normalisation_years'),
    ({'model': {'unknown_parameter': 1}}, "section 'model'"),
    ({'output': {'save_safepoints': True}}, "section 'output'"),
    ({'statistics': {'source': 'nonexistent'}}, 'statistics source'),
    ({'surprise': 1}, 'Unknown config keys'),
])
def test_invalid_configs_raise_clear_errors(changes, message):
    with pytest.raises(ValueError, match=message):
        make(**changes)


def test_cache_settings_per_country_do_not_depend_on_selection():
    a = make(countries=['DE', 'AT']).cache_settings('country', country='DE')
    b = make(countries=['DE']).cache_settings('country', country='DE')
    assert a == b


def test_cache_settings_change_with_model_parameters():
    a = make().cache_settings('country', country='DE')
    b = make(model={'cop_correction': .9}).cache_settings('country', country='DE')
    assert a != b


def test_repository_config_files_are_valid():
    repo = Path(__file__).resolve().parents[1]
    for path in [repo / 'config.yaml'] + sorted((repo / 'configs').glob('*.yaml')):
        config.load(path)
