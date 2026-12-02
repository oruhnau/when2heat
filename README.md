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

In VS Code, select the `when2heat` environment as Python interpreter (bottom right, or
"Python: Select Interpreter") and as kernel for the notebook (top right of the notebook).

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
2. **Script:** choose the steps at the top of [run_when2heat.py](run_when2heat.py) and run the file
   (in VS Code: the ▶ "Run Python File" button).
3. **Command line:**
   ```
   python -m when2heat download --config config.yaml   # ERA5 weather and population data
   python -m when2heat prepare-statistics --config config.yaml --excel-dir <unzipped JRC-IDEES 2015 files>
   python -m when2heat run --config config.yaml        # complete pipeline (--resume reuses cached results)
   ```

From Python, the same steps are available as `when2heat.download()`, `when2heat.prepare_statistics()`
and `when2heat.run()`.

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
