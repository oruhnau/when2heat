"""Run configuration: loaded from a YAML file (see config.yaml in the repository root).

Relative paths in the YAML file are resolved against the directory of that file, so a run
does not depend on the current working directory.
"""

from dataclasses import dataclass, field
from pathlib import Path

import yaml

ALL_COUNTRIES = ['AT', 'BE', 'BG', 'CZ', 'CH', 'DE', 'DK',
                 'EE', 'ES', 'FI', 'FR', 'GB', 'GR', 'HR',
                 'HU', 'IE', 'IT', 'LT', 'LU', 'LV', 'NL',
                 'NO', 'PL', 'PT', 'RO', 'SE', 'SI', 'SK']


@dataclass
class Paths:
    input: Path
    interim: Path
    output: Path  # root; results go to <output>/<version>


@dataclass
class ModelParameters:
    # Locations with average wind speed above this value use the 'windy' BGW/BDEW profiles [m/s]
    wind_threshold: float = 4.4
    # Split of residential demand statistics into single- and multi-family houses
    residential_split: dict = field(default_factory=lambda: {'SFH': .7, 'MFH': .3})
    # Correction factor applied to aggregated COP time series (part-load losses etc.)
    cop_correction: float = .85
    # Countries without annual statistics: only normalised profiles (MW/TWh) are produced
    countries_without_statistics: list = field(default_factory=lambda: ['CH', 'NO'])


@dataclass
class OutputOptions:
    # Copy the complete input directory to <output>/<version>/original_data (large: weather data)
    copy_input_data: bool = True
    # Also write checksums.txt to the repository root (as the original notebook did)
    checksums_to_repo_root: bool = False
    # Save spatial time series to the interim directory (safepoints of the original notebook)
    save_safepoints: bool = True
    # Show plots for visual inspection during preprocessing (notebook use)
    plot: bool = False


@dataclass
class Config:
    version: str
    changes: str
    countries: list
    year_start: int
    year_end: int
    paths: Paths
    model: ModelParameters = field(default_factory=ModelParameters)
    output: OutputOptions = field(default_factory=OutputOptions)
    repo_root: Path = Path(__file__).resolve().parents[1]

    @property
    def output_path(self):
        return self.paths.output / self.version

    @property
    def years(self):
        return list(range(self.year_start, self.year_end + 1))

    def validate(self):
        for name, values in [('countries', self.countries),
                             ('countries_without_statistics', self.model.countries_without_statistics)]:
            if any(not isinstance(v, str) for v in values):
                raise ValueError("{} must be ISO-2 strings, got {}. Note: YAML reads an unquoted NO "
                                 "(Norway) as false, write 'NO'.".format(name, values))
        unknown = sorted(set(self.countries) - set(ALL_COUNTRIES))
        if unknown:
            raise ValueError('Unknown countries {}; available: {}'.format(unknown, ALL_COUNTRIES))
        if not self.countries:
            raise ValueError('No countries selected')
        if self.year_start > self.year_end:
            raise ValueError('year_start ({}) > year_end ({})'.format(self.year_start, self.year_end))
        split = self.model.residential_split
        if set(split) != {'SFH', 'MFH'} or abs(sum(split.values()) - 1) > 1e-9:
            raise ValueError('residential_split needs keys SFH and MFH summing to 1, got {}'.format(split))
        return self


def load(path, **overrides):
    """Load a config file. Keyword overrides (e.g. countries=['DE']) take precedence."""
    path = Path(path).resolve()
    with open(str(path), encoding='utf-8') as f:
        raw = yaml.safe_load(f) or {}
    raw.update({k: v for k, v in overrides.items() if v is not None})
    return from_dict(raw, base_dir=path.parent)


def from_dict(raw, base_dir='.'):
    base_dir = Path(base_dir)
    raw = dict(raw)

    countries = raw.pop('countries', 'all')
    if countries == 'all':
        countries = list(ALL_COUNTRIES)

    years = raw.pop('years')
    paths = raw.pop('paths', {})
    model = raw.pop('model', {}) or {}
    output = raw.pop('output', {}) or {}
    version = str(raw.pop('version'))
    changes = str(raw.pop('changes', ''))
    if raw:
        raise ValueError('Unknown config keys: {}'.format(sorted(raw)))

    def resolve(key, default):
        p = Path(paths.get(key, default))
        return p if p.is_absolute() else (base_dir / p).resolve()

    return Config(
        version=version,
        changes=changes,
        countries=list(countries),
        year_start=int(years['start']),
        year_end=int(years['end']),
        paths=Paths(input=resolve('input', 'input'),
                    interim=resolve('interim', 'interim'),
                    output=resolve('output', 'output')),
        model=ModelParameters(**model),
        output=OutputOptions(**output),
    ).validate()
