# AGENTS.md

This file provides guidance to AI Agents when working with code in this repository.

## What this is

Digital Earth Pacific deployment of the DEA WOfS algorithm (Mueller et al. 2016), using Landsat Collection 2 Level 2 and the Copernicus GLO-30 DEM. Most logic lives in external packages (`dep-tools`, `wofs` (upstream GeoscienceAustralia release from PyPI), `odc-stats`, `cloud-logger`); this repo is mostly thin CLI wiring around them.

## Commands

- Format check (CI): `black --check dep_wofs`
- Dependencies: managed with uv. Use `uv add`/`uv remove` and commit `uv.lock`; `uv sync` sets up a local environment. `gdal` is dropped via `override-dependencies` in `pyproject.toml` because nothing we run imports `osgeo`.
- CI builds the Docker image that Argo runs. There is no test suite.
- Run scripts as files from the repo root (they use sibling imports like `from config import ...`, so `python -m` fails), e.g. `python dep_wofs/process_wofls_recent.py list`. Needs AWS credentials.

## Architecture

Three products, each with an entry script and an Argo workflow in `.argo/`:

1. **WOfL** (per-scene, Landsat path/row): `process_wofl_item.py` is the core per-item pipeline. It skips existing outputs and writes errors to S3 instead of raising. `process_wofls_recent.py` (daily cron, `.argo/wofl-fc-cron.yaml`) and `process_wofls_annual.py` (given years, `.argo/wofls.yaml`) call it.
2. **Annual summary** (DEP grid, column/row): `process_wofs_tile.py`, reducing WOfLs with `WofsProcessor`.
3. **All-time summary**: `process_wofs_full_history_tile.py`, reducing annual summaries with `WofsFullHistoryProcessor`.

- `processors.py`: `DepWOfSClassifier` renames Landsat C2 bands to the DEA names `wofs` expects and overrides `_load_dsm` to load the DEM from STAC (the `dsm_path` placeholder is needed for that override to run). Summary processors add `frequency_masked`, masked to GADM land, because ocean water is poorly classified.
- `print_tasks.py`: emits JSON task lists for Argo `withParam` fan-out, skipping tiles already completed according to the S3 CSV log each run writes.

## Gotchas

- Argo workflow arguments can drift from the script CLIs. Check both when changing either.
- `validation/` needs the untracked `data/validation/` folder (labelled points, about 16 GB) and the `validation` dependency group (`uv sync --group validation`). CI only runs black on `dep_wofs`, not `validation/`.
