# When2Heat data package

This repository contains scripts that compile heat demand and COP time series for European countries.

See the [main Jupter notebook](main.ipynb) for further details.

## Usage

All settings (countries, years, paths, model parameters) are in [config.yaml](config.yaml).

```
python -m when2heat download --config config.yaml   # ERA5 weather and population data
python -m when2heat run --config config.yaml        # complete pipeline
```

The [processing notebook](processing.ipynb) runs the same pipeline step by step for inspection.
Annual statistics from JRC-IDEES are prepared with the [preprocessing notebook](preprocessing/preprocessing_JRC_IDEES.ipynb).

## Preparation

To work on the Notebooks locally see the installation instructions in the
[wiki](https://github.com/Open-Power-System-Data/common/wiki/Tutorial-to-run-OPSD-scripts). 
Note that the requirements can be found in the environment.yml file.

## License

This repository is published under the [MIT License](LICENSE.md).
