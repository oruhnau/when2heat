# When2Heat data package

This repository contains scripts that compile heat demand and COP time series for European countries.

See the [main Jupter notebook](main.ipynb) for further details.

## Installation

Once, with [Miniconda](https://docs.conda.io/en/latest/miniconda.html) installed, in the "Anaconda Prompt"
(Windows) or a terminal, inside this folder:

```
conda env create -f environment.yml
conda activate when2heat
pip install -e . --no-deps
```

In VS Code, select the `when2heat` environment as Python interpreter and as kernel for the notebook.

**Input data:**

* Weather data is downloaded from the Copernicus Climate Data Store. This needs a free CDS account,
  the ERA5 licence accepted once on the CDS website, and a file `.cdsapirc` in your user folder
  (Windows: `C:\Users\<name>\.cdsapirc`) containing
  ```
  url: https://cds.climate.copernicus.eu/api
  key: <your personal access token from your CDS profile page>
  ```
* Annual statistics: download the files "JRC-IDEES-2015_All_xlsx_<COUNTRY>.zip" from
  [JRC-IDEES](https://data.jrc.ec.europa.eu/dataset/jrc-10110-10001) and unzip them into one folder.

`environment-legacy.yml` describes the environment of the original code (Python 3.7); it is only needed to
reproduce old results.

## Usage

All settings (countries, years, paths, model parameters) are in [config.yaml](config.yaml).
There are three equivalent ways to run When2Heat:

1. **Notebook:** open the [processing notebook](processing.ipynb) and run the cells from top to bottom.
   Intermediate results can be inspected after each step.
2. **Script:** choose the steps at the top of [run_when2heat.py](run_when2heat.py) and run the file.
3. **Command line:**
   ```
   python -m when2heat download --config config.yaml   # ERA5 weather and population data
   python -m when2heat prepare-statistics --config config.yaml --excel-dir <unzipped JRC-IDEES 2015 files>
   python -m when2heat run --config config.yaml        # complete pipeline (--resume reuses cached results)
   ```

From Python, the same steps are available as `when2heat.download()`, `when2heat.prepare_statistics()`
and `when2heat.run()`.

## Configuration

All three ways of running When2Heat read their settings from a YAML file, by default [config.yaml](config.yaml).
Relative paths in the file are resolved against the folder of the config file. To keep several setups
(e.g. a quick test run next to a full run), copy the file and pass the copy with `--config <file>`
or set `CONFIG_FILE` in [run_when2heat.py](run_when2heat.py); [configs/](configs/) contains examples.

| Key | Meaning |
|---|---|
| `version`, `changes` | Version label and change note written to the metadata; results go to `<output>/<version>/` |
| `countries` | `all` or a list of ISO-2 codes, e.g. `[DE, AT]` |
| `years.start`, `years.end` | First and last year of the time series |
| `paths.input`, `paths.interim`, `paths.output` | Folders for input data, cached intermediate results and results |
| `model` | Method parameters (see below) |
| `statistics.source`, `statistics.path` | Source of the annual statistics used for scaling (currently `jrc_idees_2015`) and folder of the CSV files created by `prepare-statistics` |
| `download.area` | ERA5 bounding box `[north, west, south, east]` |
| `download.wind_years` | Years over which the average wind speed is computed |
| `output.copy_input_data` | Copy `input/` to `<output>/<version>/original_data` (large) |
| `output.checksums_to_repo_root` | Also write `checksums.txt` to the repository root, as the original notebook did |
| `output.cache` | Save population mapping and national results to `interim/` |
| `output.plot` | Show inspection plots during preprocessing (notebook) |

**Model parameters.** The values in `config.yaml` are the defaults and reproduce the published method
([Data Descriptor](https://doi.org/10.1038/s41597-019-0199-y)); keys left out of the file use these defaults.
Changing them changes the results.

| Key | Default | Meaning |
|---|---|---|
| `population_cell_size` | 0.75 | Size (degrees) of the cell around each weather point to which population is assigned |
| `reference_temperature_days` | 4 | Days in the reference temperature (current day and the preceding days) |
| `reference_temperature_decay` | 0.5 | Weight of day *i* in the reference temperature: `decay ** i` |
| `wind_threshold` | 4.4 | Wind speed (m/s) above which a location counts as windy (BGW/BDEW profiles) |
| `residential_split` | SFH 0.7, MFH 0.3 | Split of residential statistics between single- and multi-family houses |
| `countries_without_statistics` | CH, NO | Countries without annual statistics: only normalised profiles (MW/TWh) are computed |
| `normalisation_years` | start 2011, end 2011 | Reference period of the normalised profiles (MW/TWh): the average annual demand of these years is 1 TWh (see below) |
| `source_temperature_difference` | 5 | Difference (K) subtracted from ground and groundwater temperature |
| `groundwater_temperature` | 10 | Groundwater temperature (°C) |
| `sink_curves` | see file | Heat sink temperature as `intercept + slope * air temperature` for radiator, floor and water heating |
| `cop_min_temperature_difference` | 15 | Lower bound (K) of the temperature difference in the COP curves |
| `cop_correction` | 0.85 | Correction factor applied to the aggregated COP |

**Normalisation reference period.** The normalised heat demand profiles (unit MW/TWh) are scaled with one
factor per country and building type so that the average annual demand of a fixed reference period is 1 TWh.
The default reference period is the year 2011. All other years keep their weather-driven level relative to
this reference: a year colder than 2011 has more than 1 TWh, a warmer year less. The profiles of a given year
are therefore identical, whichever years a run covers. (Before, each run was normalised to the average of its
own years, so the same year got a different level in runs over different periods.)

2011 was chosen because it is a commonly used reference year and a typical weather year in terms of mean
temperature, heating degree days and hours below the bivalence point of heat pumps (−5 °C). A typical
reference year makes the MW/TWh profiles easy to interpret: 1 TWh corresponds to the demand in a typical year.

<!-- TODO: The statements on 2011 (commonly used reference year; typical weather year in mean temperature,
heating degree days and hours below -5 °C) are not yet backed by a source or an own analysis. Add a
reference or the figures (data set, region, definition of heating degree days) before publication. -->
> **TODO:** The statements on 2011 above are not yet backed by a source or an own analysis; add a reference or
> the underlying figures (data set, region, definition of heating degree days).

The reference period can be changed with `model.normalisation_years`, e.g. `{start: 2010, end: 2024}` to use
the multi-year average directly. Its hourly temperature data must be available (`download` fetches it
together with the run years). The demand of the reference period is computed separately from the run years,
from the weather of the reference years alone; as at the start of every run, the reference temperature of
the first days of January uses only the days available from 1 January. The absolute profiles (unit MW) are
scaled year by year to the annual statistics and do not depend on the reference period. The COP is weighted
with the normalised profiles, so it can change slightly with the reference period.

**Command-line overrides.** `--countries` and `--years` overwrite the values from the file for one run
(`--years` takes one year or a start and an end year), e.g.
`python -m when2heat run --config config.yaml --countries DE AT --years 2010 2012`.

**Checks.** The file is validated when it is loaded: misspelled or unknown keys, unknown countries and
inconsistent values (e.g. `years.start` after `years.end`) stop the run with an error message. Write Norway
as `'NO'` in quotes, because YAML reads an unquoted `NO` as `false`.

When `--resume` (or `RESUME = True`) is used, cached results are only reused if the relevant settings are
unchanged.

## Development

```
python -m pytest -m "not regression"   # unit tests, a few seconds
python -m pytest -m regression         # end-to-end runs against local references in baseline/ (~1 min, needs input data)
ruff check .                           # linter
```

The regression tests compare complete runs with frozen reference outputs that are kept locally in `baseline/`
(not in git); they are skipped if the input data or the references are missing. GitHub Actions runs the linter
and the unit tests on every push.

## License

This repository is published under the [MIT License](LICENSE.md).
