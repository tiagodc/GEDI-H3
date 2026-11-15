# A newer release narrows a 2-D variable: update merges fail
> L4A 02_005_00 stores xvar with 3 columns, not 4; a plain update's fragments lack `xvar*_003` and every merge into an existing file raises
updated: 2026-11-13T18:38:59-05:00

**Status:** open (workaround: `--allow-missing-products`; no gedih3 fix yet)

## Symptom
Found before the 2026-11 V3 update (L2A 02_005_02, L2B 02_005_01, L4A 02_005_00, L4C 02_003_00), read-only.
L4A 02_005_00 stores `xvar` and `agbd_prediction/xvar_a{1,2,5,10}` as (n, 3); 02_004_02 stored (n, 4). A database
built from the older release holds the five `*xvar*_003_l4a` columns. They carry only padding (`0` / `-9999`; the models
use 2 predictors), so no information is lost, but the schema changes.

## Cause
A 2-D variable is split into one column per index, so the column set follows the source file. The Stage 1 write schema
(`_stage1_write_schema` → `_align_schema_to_db`, `src/gedih3/gh3builder.py`) comes from a source sample. It is completed
from the database (`_complete_schema_from_db`, null-filled leaves via `_conform_table_to_schema`) only when
`allow_missing_products` is on. Without it, the fragments lack the five columns. `parquet_merge_files` (`src/gedih3/utils.py`)
then raises `ArrowInvalid: Schema at index 0 was different` on every merge into an existing year file (reproduced on
a 2-file toy). New cell-years would start with a narrower schema.

## Fix
- Workaround: run the update with `--allow-missing-products`. The release-dropped columns are stored as null for new rows.
  The flag is remembered in the build log, and later updates (and `--replace-granules` of these granules) need it too.
  Side effect: it also admits granules that have L2A but lack later products. Count them first; there was one at the time.
- Proper fix (owner's call): complete the write schema from the database on every update, not only with the flag, and
  warn with the column list.

## Evidence
`load_h5_merged` with the database's stored var lists on 14 new granules: 0 missing columns except these 5. h5py shapes
were compared on one granule of each release.
Real-data rehearsal (2026-11-13; one 02_004_02 granule as the base, three new-release granules, the database's var lists):
without the flag, 6/6 overlapping cell-year merges failed with `ArrowInvalid` and 135 new files were written narrow (exit 4).
With `--allow-missing-products`: exit 0, one 1,450-column schema across 311 files, old rows identical in every column, and new
rows' `xvar*_003` null. A following `-l4a lat_lowestmode lon_lowestmode elev_lowestmode` add kept every old column identical.
