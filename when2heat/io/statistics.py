"""Annual heat demand statistics used to scale the normalised profiles to absolute values.

A statistics source provides, for each application ('space', 'water') and sector
('Residential', 'Tertiary'), a DataFrame with countries as index, years (as strings) as
columns and annual final energy demand in TWh as values. ``demand.finishing`` scales each
country-year for which a value exists; other years get NaN in the absolute (MW) series.

New sources (e.g. newer JRC-IDEES releases or Eurostat energy balances for recent years) are
added by implementing ``load()`` with this structure and registering the class in ``SOURCES``.
"""

import logging
import os

import pandas as pd

log = logging.getLogger(__name__)

SECTORS = ['Residential', 'Tertiary']
APPLICATIONS = ['space', 'water']

# ktoe -> TWh
KTOE_TO_TWH = 1.163e-2


class JrcIdees2015:
    """JRC-IDEES 2015 (years 2000-2015), as CSV files prepared by ``convert_jrc_idees_2015``.

    Files: <directory>/{Residential,Tertiary}_{space,water}.csv (comma-separated, decimal comma).
    """

    name = 'jrc_idees_2015'

    def __init__(self, directory):
        self.directory = str(directory)

    def load(self):
        return {
            application: {
                sector: pd.read_csv(
                    os.path.join(self.directory, '{}_{}.csv'.format(sector, application)),
                    decimal=',', index_col=0
                ).apply(pd.to_numeric, downcast='float')
                for sector in SECTORS
            }
            for application in APPLICATIONS
        }


SOURCES = {cls.name: cls for cls in [JrcIdees2015]}


def load(source, directory):
    """Load annual statistics from a registered source."""
    try:
        cls = SOURCES[source]
    except KeyError:
        raise ValueError('Unknown statistics source {!r}; available: {}'.format(source, sorted(SOURCES))) from None
    log.info('Loading annual statistics: %s from %s', source, directory)
    return cls(directory).load()


# ------------------------------------------------------------------ JRC-IDEES 2015 conversion

# JRC-IDEES uses different country codes for Greece and the United Kingdom
JRC_COUNTRY_CODES = {'GB': 'UK', 'GR': 'EL'}
JRC_SHEETS = {'Residential': 'RES_hh_tes', 'Tertiary': 'SER_hh_tes'}
JRC_ROWS = {
    ('Residential', 'space'): 'Space heating',
    ('Residential', 'water'): 'Water heating',
    ('Tertiary', 'space'): 'Space heating',
    ('Tertiary', 'water'): 'Hot water',
}


def read_jrc_idees_2015(excel_dir, sector, application, country, start_year='2008', end_year='2015'):
    """Annual demand [TWh] of one country from the JRC-IDEES 2015 Excel file, as one-row DataFrame.

    Expects the unzipped files JRC-IDEES-2015_<sector>_<JRC country code>.xlsx in ``excel_dir``.
    """
    code = JRC_COUNTRY_CODES.get(country, country)
    filename = os.path.join(str(excel_dir), 'JRC-IDEES-2015_{}_{}.xlsx'.format(sector, code))
    raw = pd.read_excel(filename, header=0, sheet_name=JRC_SHEETS[sector], index_col=0)

    row = JRC_ROWS[(sector, application)]
    df = raw.loc[row, start_year:end_year].to_frame().rename(columns={row: country})
    return df.transpose() * KTOE_TO_TWH


def convert_jrc_idees_2015(excel_dir, countries, output_dir, start_year='2008', end_year='2015'):
    """Write the CSV files read by ``JrcIdees2015`` from the JRC-IDEES 2015 Excel files.

    Replaces preprocessing/preprocessing_JRC_IDEES.ipynb. JRC-IDEES 2015 has no data for CH and NO.
    """
    os.makedirs(str(output_dir), exist_ok=True)
    for sector in SECTORS:
        for application in APPLICATIONS:
            df = pd.concat([
                read_jrc_idees_2015(excel_dir, sector, application, country, start_year, end_year)
                for country in countries
            ], axis=0)
            file = os.path.join(str(output_dir), '{}_{}.csv'.format(sector, application))
            df.to_csv(file, decimal=',')
            log.info('Wrote %s (%d countries)', file, len(df))
