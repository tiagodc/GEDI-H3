# DuckLake rebuild: main's CLI registers one file per call
> `gh3_build_ducklake` on main runs one `ducklake_add_data_files` per file (~1 file/s on a large DB); the unmerged glob-batch version is ~7-10x faster
updated: 2026-11-15T13:17:24-05:00

**Status:** open (glob-batch version exists only on a colleague's unmerged branch `ducklake-glob-batches`)

## Symptom
On a continental V3 database main's `gh3_build_ducklake` ran at ~1 file/s, i.e. a day
or more. Grouping the per-file CALLs into one transaction per 100 files, or one glob CALL per cell, was no faster (measured):
the cost is footer and stats reading per file, not the commit.

## Fix
- The glob-batch CLI (`make_batches` H3-prefix globs, `register_batches` with K cursors and serialized commits,
  `check_registered`, `mark_index_coordinates_never_nan`, `AtomicFileWriter` output, `-o/-j/--batch-size`) did the
  same database in ~3.4 h at 7-10 files/s. It is self-contained and runs against main's gedih3. Worth merging.
- `sqlutils.init_duckdb` defaults: threads = cpus/4, memory_limit = 75 % of RAM, `parquet_metadata_cache = true`.
  The build process RSS grew by ~2 MB per registered file. Pick a node with headroom or pass limits.
- DuckDB installs extensions under `~/.duckdb`; on a node whose home is full it fails before writing anything.
  Run where the extensions are cached, or set `extension_directory`.
- Main's CLI writes the catalog to the current directory, then `shutil.move`s it: run it from a directory on the
  database's fileset so the move is a rename.
