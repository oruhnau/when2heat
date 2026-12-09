"""Run When2Heat without the command line.

How to use:
  1. Adjust countries, years and other settings in config.yaml.
  2. Choose below which steps to run (True / False).
  3. Run this file: in VS Code with the ▶ button "Run Python File" (top right),
     or in any Python environment with the When2Heat dependencies.

Progress messages appear in the terminal. Results are written to output/<version>/.
"""

import os

import when2heat

# ---------------------------------------------------------------------------- settings

CONFIG_FILE = 'config.yaml'

# Step 1: download weather and population data (only needed once; existing files are skipped).
# Needs a Copernicus CDS account, see when2heat/io/download.py.
DOWNLOAD = False

# Step 2: convert the JRC-IDEES 2015 Excel files to the CSV files used for scaling (only needed once).
PREPARE_STATISTICS = False
JRC_IDEES_EXCEL_DIR = r''   # folder with the unzipped JRC-IDEES-2015_<Sector>_<Country>.xlsx files

# Step 3: compute heat demand and COP time series and write the results.
RUN = True
RESUME = False   # True: reuse cached intermediate results from a previous run with the same settings

# ----------------------------------------------------------------------------- run

if __name__ == '__main__':
    # Config file relative to this script, so it works from any working directory
    config_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), CONFIG_FILE)
    when2heat.setup_logging()

    if DOWNLOAD:
        when2heat.download(config_path)
    if PREPARE_STATISTICS:
        when2heat.prepare_statistics(config_path, excel_dir=JRC_IDEES_EXCEL_DIR)
    if RUN:
        cfg = when2heat.run(config_path, resume=RESUME)
        print('\nDone. Results: {}'.format(cfg.output_path))
