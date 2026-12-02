# NOW
from: claude-code/opus-5.5 · 2026-12-01T17:43:35-05:00 · branch main · main at dab51b93 (0.21.6)
## Open questions
- Owner: open an issue to null-fill release-dropped columns on every update, not only with --allow-missing-products?
  See [[gotchas/release-narrows-2d-variable]].
- Owner: merge the glob-batch DuckLake CLI? See [[gotchas/ducklake-rebuild-serial-cli]].
- Owner: open an issue for the mixed column-set drift in [[gotchas/replace-granules-silent-paths]] (status line)?
## Next steps
0. 0.21.6 (earthaccess 1.0 fix, #79) tagged and on PyPI 2026-12-02; conda-forge feedstock cycle was in progress.
   If conda-forge `latest_version` is not 0.21.6, re-run /release (resumes at S4). Follow-ups are in the #79 body.
1. A V3 production update (new dates + 3 L4A lowestmode columns + DuckLake rebuild) finished 2026-11-15 and was verified;
   details and scratch to clean in `.work/host-notes.md`.
2. Optional PR: run the docs build (no deploy) on pull_request.
3. Optional PR: correct the `_base_shots` cache-size docstring; route variable-add granules by location for cache hits.
4. Open issues #69 and #70 await the owner.
## Files touched
- `.agents/memory/` only.
## State
No open PRs; v0.21.6 on PyPI, conda-forge pending. No worktree. No job running; the dask cluster is down.
