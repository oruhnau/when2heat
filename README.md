# When2Heat data package

This repository contains scripts that compile heat demand and COP time series for European countries.

See the [main Jupter notebook](main.ipynb) for further details.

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

## Preparation

To work on the Notebooks locally see the installation instructions in the
[wiki](https://github.com/Open-Power-System-Data/common/wiki/Tutorial-to-run-OPSD-scripts). 
Note that the requirements can be found in the environment.yml file.

## License

This repository is published under the [MIT License](LICENSE.md).
