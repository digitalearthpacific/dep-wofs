# Digital Earth Pacific Water Observations from Space (WOfS)

This is a deployment of the Digital Earth Australia (DEA) WOfS algorithm for
Digital Earth Pacific. Primary changes to the DEA algorithm are utilization of
Landsat Collection 2 Level 2 and Copernicus Global 30-meter DEM for source data.

For a description of the WOfS algorithm, please see:

> Mueller, N., Lewis, A., Roberts, D., Ring, S., Melrose, R., Sixsmith, J.,
> Lymburner, L., McIntyre, A., Tan, P., Curnow, S., Ip, A., 2016. Water
> observations from space: Mapping surface water from 25 years of Landsat
> imagery across Australia. Remote Sensing of Environment 174, 341–352.
> https://doi.org/10.1016/j.rse.2015.11.003

This repository contains workflows to produce daily WOfS data (aka
WOFL) as well as annual and all-time summaries.

## Project Structure

### [dep_wofs/](dep_wofs/)

The subfolder contains code to process individual tiles.

The most relevant files are:

- [process_wofl_item.py](dep_wofs/process_wofl_item.py)
  Creates the WOFL for a single Landsat STAC item. `process_wofls_annual.py`
  and `process_wofls_recent.py` call its `process_wofl_item` function, which
  can also be imported and called directly with a STAC item (from within
  `dep_wofs/`).

- [process_wofls_annual.py](dep_wofs/process_wofls_annual.py)
  Use to create WOFLs for all Landsat scenes in a particular pathrow
  for an entire year.

- [process_wofls_recent.py](dep_wofs/process_wofls_recent.py)
  Use to create WOFLs for recent Landsat scenes in a particular pathrow.

- [process_wofs_full_history_tile.py](dep_wofs/process_wofs_full_history_tile.py)
  Use to create WOFS summaries across all WOFL scenes in a particular pathrow
  across all years.

- [process_wofs_tile.py](dep_wofs/process_wofs_tile.py)
  Use to create annual WOFS summaries for a particular pathrow.

### [validation/](validation/)

This folder contains an independent accuracy assessment of WOfL, comparing
WOfL classes to manually labelled points, along with the labelled data. WOfL
is much less accurate over ocean than on land, which is why the summaries
include a land-masked `frequency_masked` band. See the
[validation README](validation/README.md) for methods and results.

### [.argo/](.argo/)

Processing at scale was accomplished using [Argo workflows](https://argoproj.github.io/).
This folder contains workflows used to produce all data outputs.

- [wofls.yaml](.argo/wofls.yaml)
  For creating WOFL (scene-level) data.

- [wofs.yaml](.argo/wofs.yaml)
  For creating WOFS annual summaries.

- [wofs_full_history.yml](.argo/wofs_full_history.yml)
  For creating all-time WOFS summaries.

- [wofl-fc-cron-yaml](.argo/wofl-fc-cron.yaml)
  Cron-based workflow to process and index recent Landsat scenes, creating
  WOFL _and_ fractional cover.

## Installation

Dependencies are managed with [uv](https://docs.astral.sh/uv/). To set up a
local environment:

```
uv sync
```

The code can also be installed with pip, e.g.

```
pip install git+https://github.com/digitalearthpacific/dep-wofs.git
```

## Usage

You could create WOFL data for a single Landsat scene doing something like this

```python
import odc.stac
import pystac
import rioxarray
from dep_wofs.processors import wofl

odc.stac.configure_s3_access(requester_pays=True, cloud_defaults=True)

item = pystac.Item.from_file("https://earth-search.aws.element84.com/v1/collections/landsat-c2-l2/items/LC09_L2SR_081072_20251208_02_T1")
landsat_ds = odc.stac.load([item])
wofl_for_scene = wofl(landsat_ds)
```

WOFS summaries could be created for data produced using `wofl` at multiple times:

```python
from dep_wofs.processors import wofs

# ... first produce WOFL for multiple times in the same place

wofs = wofs(wofls_for_scenes)
```

## Versions in production

The STAC collections and OWS layers mix output versions. The version only
appears in the file paths (for example `.../dep_ls_wofs_summary_annual/0-2-1/...`),
not in the STAC metadata. As of December 2026:

| Dataset | Years | Version |
| --- | --- | --- |
| WOfL (`dep_ls_wofl`) | 1984–2026 | 0.2.0 |
| Annual summary (`dep_ls_wofs_summary_annual`) | 1984–2019 | 0.2.0 |
| Annual summary (`dep_ls_wofs_summary_annual`) | 2020–2025 | 0.2.1 |
| All-time summary (`dep_ls_wofs_summary_alltime`) | 1984–2025 | 0.2.1 |

The 2020–2025 annual summaries were remade at 0.2.1 in November 2026, after
WOfLs missed by the daily cron were backfilled. The 0.2.0 files for 2020–2024
and the 1984–2023 all-time summary are still on S3, but are no longer in STAC
or OWS. Update this table when versions change.

## Annual updates

The following steps will update the three datasets for a new year. They
must be run in order. "Index" means the three steps under
[Indexing](#indexing).

1. **Fill in missing WOfLs** with [wofls.yaml](.argo/wofls.yaml). The daily cron
   only looks back a few days, so it's possible to miss scenes. In the workflow, 
    set `years` to `"2026"` and run. (Existing WOfLs are skipped, so this only 
    processes the missing scenes.)
2. **Index the WOfLs** from `dep_ls_wofl/0-2-0` (or the current version).
3. **Make the annual summary** with [wofs.yaml](.argo/wofs.yaml). Set `years` to
   `"2026"` and run.
4. **Index the annual summaries** from `dep_ls_wofs_summary_annual/0-2-1` (or
   the current version).
5. **Make the all-time summary** with
   [wofs_full_history.yml](.argo/wofs_full_history.yml). Set `years` to
   `"1984/2026"` and bump `version` (e.g. `0.2.1` to `0.2.2`), then run. A
   new version is required for this workflow because the data are being replaced,
   not supplemented like for WOfL and annual WOfS.
6. **Index the all-time summary** from `dep_ls_wofs_summary_alltime/0-2-2` (the
   new version). The new items have a new period in their IDs (`..._1984_2026`),
   so they are added next to the previous year's items.
7. **Remove the previous all-time summary** (`..._1984_2025` items) from STAC
   and the datacube. In the STAC database, call `pgstac.delete_item(id,
   'dep_ls_wofs_summary_alltime')` for each old item ID. In the datacube,
   archive and then purge the old datasets. Leave the files on S3. Then run
   `ows-update` for `wofs_ls_summary_alltime` again. Doing this after step 6
   means the all-time layer is never empty.

### Indexing

New outputs reach STAC and OWS in three steps, using the shared workflow
templates in `dep-flux`:

1. **STAC:** submit `stac-items-ingest` with `bucket` set to `dep-public-data`
   and `prefix` set to the output folder, e.g. `dep_ls_wofl/0-2-0`.
2. **Datacube:** submit `datacube-stac-indexer` with `collections` set to the
   STAC collection and `datetime` set to the years added, e.g. `"2026"`. Keep
   the date range short: one run over 2020–2030 ran out of memory. When
   existing years were reprocessed under a new version, set `arguments` to
   `--update-if-exists --allow-unsafe`. Without it, dc-tools refuses to change
   the file paths of datasets that are already indexed.
3. **OWS:** submit `datacube-ows-update` with `products` set to the OWS layer
   name, not the product name:

   | Product | OWS layer |
   | --- | --- |
   | `dep_ls_wofl` | `dep_ls_wofl` |
   | `dep_ls_wofs_summary_annual` | `wofs_ls_summary_annual` |
   | `dep_ls_wofs_summary_alltime` | `wofs_ls_summary_alltime` |

   The OWS service may keep showing the old date range until its pods restart.

In every workflow, also check that:

- `image-tag` is the latest released image. If you make any changes in this 
    repo, this will need to be updated with the new tag.
- `version` is unchanged for WOfL and annual WOfS, unless existing years are
  being reprocessed. New years are added to the same STAC collection whatever
  version they were written under, so one collection can hold several versions.
  WOfL workflows use `VERSION` in [config.py](dep_wofs/config.py), and
  `wofs_full_history.yml` is bumped every year (step 5). The prefixes above use
  the version with dots replaced by dashes.
- Don't re-index an older prefix after a newer one for the same years. Item IDs
  don't include the version, so indexing replaces matching items and the last
  load wins.
- The `dnsConfig` block setting `ndots` to `"2"` is still there. Without it,
  hundreds of pods starting at once overwhelm cluster DNS, and pods fail to
  reach AWS before doing any work.
- To find tiles still to do after a run, check for STAC item files on S3, not
  the run's log. Many pods write the same log file at once and entries get
  lost, so a rerun based on the log redoes finished tiles.
