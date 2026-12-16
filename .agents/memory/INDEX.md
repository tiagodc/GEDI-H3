# Project index
<!-- protocol-version: 5 · mode: shared · rules: .agents/memory/PROTOCOL.md -->

## Summary
gedih3: Python library + CLI turning NASA GEDI lidar HDF5 granules into H3/EGI-indexed parquet databases, queryable and rasterizable.
Delivers via PyPI and the conda-forge feedstock; mature 0.x, small focused fix/feature PRs onto a review-protected main.
Invariants, architecture and design priorities live in `AGENTS.md`; this memory holds process facts and past traps.

## Routes
- any task → `AGENTS.md` (Invariants, Design priorities, "Where the details live" table)
- writing a helper → find-existing-helper skill, `.claude/skills/find-existing-helper/SKILL.md`
- granule replacement (#47) → [[decisions/0001-granule-release-replacement]], [[gotchas/replace-granules-silent-paths]], [[procedures/replace-granules-real-data-test]]
- update with a new NASA release → [[gotchas/release-narrows-2d-variable]]
- build / merge / resume / update → `.claude/rules/build-pipeline.md`, `src/gedih3/gh3builder.py`, `src/gedih3/logger.py`, [[concepts/build-log-resume-state]]
- query / load / pushdown → `.claude/rules/query-engine.md`, `src/gedih3/gh3driver.py`, `src/gedih3/sqlutils.py`
- DuckLake rebuild → [[gotchas/ducklake-rebuild-serial-cli]]
- H3/EGI math, rasters → `.claude/rules/spatial-indexing.md`, `src/gedih3/h3utils.py`, `src/gedih3/egi/`, `src/gedih3/raster/`
- CLI tools → `.claude/rules/cli.md`, `src/gedih3/cli/`, entry points in `pyproject.toml [project.scripts]`
- doctor diagnoses → `.claude/rules/doctor.md`, `src/gedih3/doctor/`
- tests → `tests/TESTING.md`, `.claude/rules/tests.md`, [[procedures/testing-a-worktree]]
- editing AGENTS.md or `.claude/**` → `tests/test_agent_docs.py` (no counts, no machine paths, size caps)
- opening / landing a PR → [[procedures/landing-prs-on-main]]
- CI checks → `.github/workflows/`, monitor-ci skill; review bot → [[gotchas/claude-review-check-noop]]
- release → bump-version then release skills in `.claude/skills/`, `CHANGELOG.md`
- user docs → `docs/` (Sphinx, `docs/conf.py`), `README.md`

## Memory
- [[concepts/build-log-resume-state]] — how gh3_build resumes an interrupted update: _pending_update, _pending_variable_update, update_ran
- [[concepts/l4a-coordinates-vs-l2a]] — L4A lat/lon/elev_lowestmode mostly equal L2A's, but regional algorithm settings make some shots differ; don't QA them as equal
- [[decisions/0001-granule-release-replacement]] — owner calls for #47: release ranking, opt-in replacement, identity in S3 mode
- [[gotchas/claude-review-check-noop]] — claude-review CI check passed without reviewing until #43; how to test workflow changes
- [[gotchas/ducklake-rebuild-serial-cli]] — `gh3_build_ducklake` on main runs one `ducklake_add_data_files` per file (~1 file/s on a large DB); the unmerged glob-batch version is ~7-10x faster
- [[gotchas/read-timeout-misses-trickle]] — a download that trickles never trips the HTTP read timeout; telling it from silence in logs; retries multiply to 9 connections
- [[gotchas/release-narrows-2d-variable]] — L4A 02_005_00 stores xvar with 3 columns, not 4; a plain update's fragments lack `xvar*_003` and every merge into an existing file raises
- [[gotchas/replace-granules-silent-paths]] — replace-granules gaps found on real data: pre-0.20.10 logs, products added later, --exclude not persisted
- [[gotchas/variable-add-scope]] — a var add with no -r/-t skips Stage 1; it used to read a product's whole stored var list (fixed by #77)
- [[procedures/landing-prs-on-main]] — main is review-protected: owner admin-squash-merges; agents open PRs, never merge unasked
- [[procedures/replace-granules-real-data-test]] — battle-test granule replacement on a small real-data DB: oracle compare, SIGKILL at every phase, resume
- [[procedures/testing-a-worktree]] — run the suite against a worktree: PYTHONPATH=src, env bin on PATH, known order-dependent test
