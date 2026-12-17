"""When2Heat: hourly heat demand and heat pump COP time series for European countries.

    import when2heat
    when2heat.setup_logging()
    when2heat.run('config.yaml')
"""

from when2heat.api import download, prepare_statistics, run, setup_logging  # noqa: F401
