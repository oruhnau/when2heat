"""Run configuration: loaded from a YAML file (see config.yaml in the repository root).

Relative paths in the YAML file are resolved against the directory of that file, so a run
does not depend on the current working directory. All model parameters have defaults that
reproduce the published When2Heat method; the YAML file only needs to list deviations.
"""

import copy
from dataclasses import asdict, dataclass, field, fields
from pathlib import Path

import yaml

from when2heat.core.cop import DEFAULT_SINK_CURVES
from when2heat.io.download import AREA as DEFAULT_AREA
from when2heat.io.download import WIND_YEARS as DEFAULT_WIND_YEARS
from when2heat.io.statistics import SOURCES as STATISTICS_SOURCES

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
    # --- Population mapping
    # Width of the square cell around each weather grid point [deg] (see bug log #3)
    population_cell_size: float = .75

    # --- Heat demand
    # Reference temperature: weighted mean of the actual and (days - 1) preceding days, weights decay ** i
    reference_temperature_days: int = 4
    reference_temperature_decay: float = .5
    # Locations with average wind speed above this value use the 'windy' BGW/BDEW profiles [m/s]
    wind_threshold: float = 4.4
    # Split of residential demand statistics into single- and multi-family houses
    residential_split: dict = field(default_factory=lambda: {'SFH': .7, 'MFH': .3})
    # Countries without annual statistics: only normalised profiles (MW/TWh) are produced
    countries_without_statistics: list = field(default_factory=lambda: ['CH', 'NO'])
    # Reference period of the normalised profiles (MW/TWh): its average annual demand is 1 TWh, independent
    # of the years of the run. Default 2011: a typical weather year (mean temperature, heating degree days,
    # hours below the bivalence point of -5 °C); see README, "Normalisation reference period".
    # TODO: this justification has no source yet (see README).
    normalisation_years: dict = field(default_factory=lambda: {'start': 2011, 'end': 2011})

    # --- COP
    # Ground and groundwater source temperatures are reduced by this temperature difference [K]
    source_temperature_difference: float = 5
    # Constant groundwater temperature [°C]
    groundwater_temperature: float = 10
    # Heating curves: sink temperature [°C] = intercept + slope * air temperature [°C]
    sink_curves: dict = field(default_factory=lambda: copy.deepcopy(DEFAULT_SINK_CURVES))
    # COP curves are evaluated with at least this source-sink temperature difference [K]
    cop_min_temperature_difference: float = 15
    # Correction factor applied to aggregated COP time series (part-load losses etc.)
    cop_correction: float = .85


@dataclass
class Statistics:
    # Annual demand statistics for scaling, see when2heat/io/statistics.py
    source: str = 'jrc_idees_2015'
    path: Path = None  # default: <paths.input>/JRC_IDEES


@dataclass
class DownloadOptions:
    # ERA5 bounding box [north, west, south, east]
    area: list = field(default_factory=lambda: list(DEFAULT_AREA))
    # Years of monthly wind data that are averaged
    wind_years: dict = field(default_factory=lambda: {'start': DEFAULT_WIND_YEARS[0],
                                                      'end': DEFAULT_WIND_YEARS[-1]})


@dataclass
class OutputOptions:
    # Copy the complete input directory to <output>/<version>/original_data (large: weather data)
    copy_input_data: bool = True
    # Also write checksums.txt to the repository root (as the original notebook did)
    checksums_to_repo_root: bool = False
    # Save intermediate results (population mapping, spatial demand and COP) to the interim directory
    cache: bool = True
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
    statistics: Statistics = field(default_factory=Statistics)
    download: DownloadOptions = field(default_factory=DownloadOptions)
    output: OutputOptions = field(default_factory=OutputOptions)
    repo_root: Path = Path(__file__).resolve().parents[1]

    @property
    def output_path(self):
        return self.paths.output / self.version

    @property
    def years(self):
        return list(range(self.year_start, self.year_end + 1))

    @property
    def normalisation_years(self):
        years = self.model.normalisation_years
        return list(range(years['start'], years['end'] + 1))

    @property
    def weather_years(self):
        """Years with hourly temperature data needed: run years and normalisation reference years."""
        return sorted(set(self.years) | set(self.normalisation_years))

    @property
    def wind_years(self):
        return list(range(self.download.wind_years['start'], self.download.wind_years['end'] + 1))

    def cache_settings(self, stage, country=None):
        """Settings that determine the result of a stage (used as cache fingerprint).

        With ``country``, the settings of one country's results, which do not depend on the
        other selected countries.
        """
        if stage == 'population':
            return {'input': str(self.paths.input), 'cell_size': self.model.population_cell_size}
        return {
            'stage': stage,
            'countries': [country] if country is not None else self.countries,
            'years': [self.year_start, self.year_end],
            'input': str(self.paths.input),
            'wind_years': self.download.wind_years,
            'statistics': {'source': self.statistics.source, 'path': str(self.statistics.path)},
            'model': asdict(self.model),
        }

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

        model = self.model
        split = model.residential_split
        if set(split) != {'SFH', 'MFH'} or abs(sum(split.values()) - 1) > 1e-9:
            raise ValueError('residential_split needs keys SFH and MFH summing to 1, got {}'.format(split))
        # cop.finishing labels sinks by position in sorted order, so exactly these three are supported
        if set(model.sink_curves) != set(DEFAULT_SINK_CURVES):
            raise ValueError('sink_curves needs exactly the keys {}, got {}'.format(
                sorted(DEFAULT_SINK_CURVES), sorted(model.sink_curves)))
        for sink, curve in model.sink_curves.items():
            if set(curve) != {'intercept', 'slope'}:
                raise ValueError('sink_curves.{} needs intercept and slope, got {}'.format(sink, curve))
        if model.reference_temperature_days < 1:
            raise ValueError('reference_temperature_days must be >= 1')
        norm = model.normalisation_years
        if (not isinstance(norm, dict) or set(norm) != {'start', 'end'}
                or not all(isinstance(v, int) for v in norm.values()) or norm['start'] > norm['end']):
            raise ValueError('normalisation_years needs integer keys start <= end, e.g. {{start: 2011, end: 2011}}, '
                             'got {}'.format(norm))
        if self.statistics.source not in STATISTICS_SOURCES:
            raise ValueError('Unknown statistics source {!r}; available: {}'.format(
                self.statistics.source, sorted(STATISTICS_SOURCES)))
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
    paths = raw.pop('paths', {}) or {}
    model = raw.pop('model', {}) or {}
    statistics = dict(raw.pop('statistics', {}) or {})
    download = raw.pop('download', {}) or {}
    output = raw.pop('output', {}) or {}
    version = str(raw.pop('version'))
    changes = str(raw.pop('changes', ''))
    if raw:
        raise ValueError('Unknown config keys: {}'.format(sorted(raw)))

    def resolve(value):
        p = Path(value)
        return p if p.is_absolute() else (base_dir / p).resolve()

    resolved = Paths(input=resolve(paths.get('input', 'input')),
                     interim=resolve(paths.get('interim', 'interim')),
                     output=resolve(paths.get('output', 'output')))
    statistics['path'] = (resolve(statistics['path']) if statistics.get('path')
                          else resolved.input / 'JRC_IDEES')

    return Config(
        version=version,
        changes=changes,
        countries=list(countries),
        year_start=int(years['start']),
        year_end=int(years['end']),
        paths=resolved,
        model=_section(ModelParameters, 'model', model),
        statistics=_section(Statistics, 'statistics', statistics),
        download=_section(DownloadOptions, 'download', download),
        output=_section(OutputOptions, 'output', output),
    ).validate()


def _section(cls, name, values):
    known = {f.name for f in fields(cls)}
    unknown = sorted(set(values) - known)
    if unknown:
        raise ValueError('Unknown keys in config section {!r}: {}; allowed: {}'.format(name, unknown, sorted(known)))
    return cls(**values)
