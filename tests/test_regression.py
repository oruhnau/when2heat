"""End-to-end regression tests against frozen references in baseline/ (gitignored, local only).

Skipped automatically if the downloaded input data or the reference is missing (e.g. in CI).
Run only these:   python -m pytest -m regression
Skip them:        python -m pytest -m "not regression"
"""

import importlib.util
from pathlib import Path

import pytest

from when2heat import config, pipeline

REPO = Path(__file__).resolve().parents[1]
INPUT = REPO / 'input'
REQUIRED_INPUT = [
    INPUT / 'weather' / 'ERA_wind.nc',
    INPUT / 'weather' / 'ERA_temperature_2m_temperature_2008.nc',
    INPUT / 'weather' / 'ERA_temperature_soil_temperature_level_1_2008.nc',
    INPUT / 'weather' / 'ERA_temperature_2m_temperature_2011.nc',  # normalisation reference year
    INPUT / 'population' / 'Version 2_0_1' / 'GEOSTAT_grid_POP_1K_2011_V2_0_1.csv',
    INPUT / 'JRC_IDEES' / 'Residential_space.csv',
]

pytestmark = pytest.mark.regression


def _compare_module():
    spec = importlib.util.spec_from_file_location('compare_baseline', REPO / 'tools' / 'compare_baseline.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _run(config_file, tmp_path):
    missing = [str(p.relative_to(REPO)) for p in REQUIRED_INPUT if not p.exists()]
    if missing:
        pytest.skip('input data missing: {}'.format(missing))
    cfg = config.load(REPO / 'configs' / config_file)
    cfg.paths.interim = tmp_path / 'interim'
    cfg.paths.output = tmp_path / 'output'
    pipeline.run(cfg)
    return cfg.output_path


def _reference(name):
    path = REPO / 'baseline' / name / 'output'
    if not path.exists():
        pytest.skip('reference missing: baseline/{}'.format(name))
    return path


def test_current_code_reproduces_norm2011_reference_exactly(tmp_path):
    """Exact reference after normalising MW/TWh profiles to the reference year 2011;
    predecessors: fix8_DE-LU-CH_2008 (time zone fix, bug #8), phase4_DE-LU-CH_2008."""
    reference = _reference('norm2011_DE-LU-CH_2008')
    output = _run('regression_DE-LU-CH_2008.yaml', tmp_path)

    assert _compare_module().compare_outputs(str(output), str(reference), mode='exact')


@pytest.mark.xfail(reason='Bug #8 fixed: weather is no longer shifted by the UTC offset, so demand (daily means '
                          'over local days) and COP (UTC hour of the measurement) differ from the original code; '
                          'MW/TWh profiles are normalised to the reference year 2011 instead of the run years',
                   strict=True)
def test_current_code_agrees_with_original_code(tmp_path):
    """Original code (Phase 0, legacy environment) within the cross-environment tolerances."""
    reference = _reference('DE_2008')
    output = _run('regression_DE_2008.yaml', tmp_path)

    assert _compare_module().compare_outputs(str(output), str(reference), mode='cross-env')
