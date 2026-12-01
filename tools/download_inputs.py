"""Download When2Heat input data (ERA5 weather, GEOSTAT 2011 population).

Standalone replacement for ``scripts/download.py`` that works with the current
Copernicus Climate Data Store (CDS, since Sept 2024). It reproduces the requests
of the old code (same datasets, variables, area, years, no explicit grid) and
writes files with the same names to the same places, so the old pipeline can
read them for the Phase 0 baseline.

Requirements (use a separate, current Python env, not the old py3.7 env):
    pip install "cdsapi>=0.7"

CDS credentials: ~/.cdsapirc (Windows: %USERPROFILE%\\.cdsapirc) with
    url: https://cds.climate.copernicus.eu/api
    key: <your personal access token>
and the ERA5 licence accepted once on the dataset page in the CDS web portal.

Examples:
    python tools/download_inputs.py --years 2008                # everything for 2008
    python tools/download_inputs.py --only temperature --years 2008 2009
    python tools/download_inputs.py --only population
    python tools/download_inputs.py --only wind --dry-run       # print requests only

Existing files are skipped. Downloads go to a ``.part`` file first and are only
renamed when complete, so an interrupted run never leaves a file that is
mistaken for a finished download.
"""

from __future__ import annotations

import argparse
import logging
import shutil
import sys
import urllib.request
import zipfile
from pathlib import Path

log = logging.getLogger("download_inputs")

REPO_ROOT = Path(__file__).resolve().parents[1]

# Same bounding box as the old code: [north, west, south, east]
AREA = [72, -10.5, 36.75, 25.5]

HOURS = [f"{h:02d}:00" for h in range(24)]
MONTHS = [f"{m:02d}" for m in range(1, 13)]
DAYS = [f"{d:02d}" for d in range(1, 32)]

# Old code averages monthly 10 m wind over 1979-2021 (see bug log #6)
WIND_YEARS = range(1979, 2022)
TEMPERATURE_VARIABLES = ["2m_temperature", "soil_temperature_level_1"]

POPULATION_URL = (
    "https://gisco-services.ec.europa.eu/pub/population-grid/2011/"
    "GEOSTAT-grid-POP-1K-2011-V2-0-1.zip"
)
POPULATION_ZIP = "GEOSTAT-grid-POP-1K-2011-V2-0-1.zip"
# Path the old reader (scripts/read.py::population) expects, relative to input/population
POPULATION_CSV = Path("Version 2_0_1") / "GEOSTAT_grid_POP_1K_2011_V2_0_1.csv"


# --------------------------------------------------------------------------- ERA5

def era5_request(variable: str, years: list[str], hourly: bool, data_format: str,
                 grid: float | None) -> tuple[str, dict]:
    """Build a CDS request in the post-2024 format."""
    if hourly:
        dataset = "reanalysis-era5-single-levels"
        request = {
            "product_type": ["reanalysis"],
            "variable": [variable],
            "year": years,
            "month": MONTHS,
            "day": DAYS,
            "time": HOURS,
        }
    else:
        dataset = "reanalysis-era5-single-levels-monthly-means"
        request = {
            "product_type": ["monthly_averaged_reanalysis"],
            "variable": [variable],
            "year": years,
            "month": MONTHS,
            "time": ["00:00"],
        }
    request.update({
        "data_format": data_format,
        "download_format": "unarchived",
        "area": AREA,
    })
    if grid is not None:
        request["grid"] = [grid, grid]
    return dataset, request


def retrieve(client, dataset: str, request: dict, target: Path) -> None:
    """Retrieve into a .part file, unpack a zip if CDS returns one, then rename."""
    part = target.with_name(target.name + ".part")
    client.retrieve(dataset, request, str(part))

    # CDS may still return a zip (e.g. if the request spans several stream types)
    if zipfile.is_zipfile(part):
        with zipfile.ZipFile(part) as zf:
            members = [m for m in zf.namelist() if m.endswith(".nc")]
            if len(members) != 1:
                raise RuntimeError(
                    f"Expected exactly one .nc file in CDS archive for {target.name}, got {members}"
                )
            with zf.open(members[0]) as src, open(target, "wb") as dst:
                shutil.copyfileobj(src, dst)
        part.unlink()
    else:
        part.replace(target)
    log.info("Saved %s (%.1f MB)", target, target.stat().st_size / 1e6)


def download_wind(weather_dir: Path, client, args) -> None:
    target = weather_dir / "ERA_wind.nc"
    if target.exists():
        log.info("%s exists, skipped", target)
        return
    dataset, request = era5_request(
        "10m_wind_speed", [str(y) for y in WIND_YEARS], hourly=False,
        data_format=args.data_format, grid=args.grid,
    )
    _run(client, dataset, request, target, args.dry_run)


def download_temperature(weather_dir: Path, client, args) -> None:
    for year in args.years:
        for variable in TEMPERATURE_VARIABLES:
            target = weather_dir / f"ERA_temperature_{variable}_{year}.nc"
            if target.exists():
                log.info("%s exists, skipped", target)
                continue
            dataset, request = era5_request(
                variable, [str(year)], hourly=True,
                data_format=args.data_format, grid=args.grid,
            )
            _run(client, dataset, request, target, args.dry_run)


def _run(client, dataset: str, request: dict, target: Path, dry_run: bool) -> None:
    if dry_run:
        log.info("[dry-run] %s -> %s\n%s", dataset, target.name, request)
        return
    log.info("Requesting %s (%s); CDS queue times can be long", target.name, dataset)
    retrieve(client, dataset, request, target)


# --------------------------------------------------------------------- population

def download_population(population_dir: Path, args) -> None:
    zip_path = population_dir / POPULATION_ZIP
    csv_path = population_dir / POPULATION_CSV

    if csv_path.exists():
        log.info("%s exists, skipped", csv_path)
        return

    if not zip_path.exists():
        if args.dry_run:
            log.info("[dry-run] GET %s -> %s", POPULATION_URL, zip_path)
            return
        log.info("Downloading %s", POPULATION_URL)
        part = zip_path.with_name(zip_path.name + ".part")
        urllib.request.urlretrieve(POPULATION_URL, part)
        part.replace(zip_path)

    with zipfile.ZipFile(zip_path) as zf:
        zf.extractall(population_dir)

    if csv_path.exists():
        log.info("Population grid ready: %s", csv_path)
        return

    # Archive layout differs from what the old reader expects: report, don't guess
    found = sorted(population_dir.rglob("*.csv"))
    log.warning(
        "Expected %s after unzipping, but it is missing. CSV files found:\n  %s\n"
        "Move the population CSV to the expected path or adjust scripts/read.py.",
        csv_path, "\n  ".join(str(p) for p in found) or "(none)",
    )


# --------------------------------------------------------------------------- main

def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input-path", type=Path, default=REPO_ROOT / "input",
                   help="Input directory (default: <repo>/input)")
    p.add_argument("--years", type=int, nargs="+", default=[2008],
                   help="Years for hourly temperature data (default: 2008)")
    p.add_argument("--only", choices=["wind", "temperature", "population"], nargs="+",
                   help="Download only these datasets (default: all)")
    p.add_argument("--data-format", default="netcdf",
                   help="CDS data_format, e.g. 'netcdf' (default) or 'grib'")
    p.add_argument("--grid", type=float, default=None,
                   help="Optional ERA5 grid resolution in degrees. Default: none, as in the old code")
    p.add_argument("--dry-run", action="store_true", help="Print requests without downloading")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)
    selected = set(args.only or ["wind", "temperature", "population"])

    weather_dir = args.input_path / "weather"
    population_dir = args.input_path / "population"
    weather_dir.mkdir(parents=True, exist_ok=True)
    population_dir.mkdir(parents=True, exist_ok=True)

    client = None
    if selected & {"wind", "temperature"} and not args.dry_run:
        import cdsapi  # imported lazily so --only population works without cdsapi
        client = cdsapi.Client()

    if "population" in selected:
        download_population(population_dir, args)
    if "wind" in selected:
        download_wind(weather_dir, client, args)
    if "temperature" in selected:
        download_temperature(weather_dir, client, args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
