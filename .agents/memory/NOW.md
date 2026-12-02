# NOW
from: claude-code/opus-5.5 · 2026-12-01T17:43:35-05:00 · branch main · main at 22a84dbb (0.21.6, unreleased)
## Open questions
- Owner: open an issue to null-fill release-dropped columns on every update, not only with --allow-missing-products?
  See [[gotchas/release-narrows-2d-variable]].
- Owner: merge the glob-batch DuckLake CLI? See [[gotchas/ducklake-rebuild-serial-cli]].
- Owner: open an issue for the mixed column-set drift in [[gotchas/replace-granules-silent-paths]] (status line)?
## Next steps
0. #79 (earthaccess 1.0) merged as 72f4957a; `bump version to 0.21.6` committed on main (22a84dbb). Push it, then
   /release soon: earthaccess 1.0 breaks every granule search on 0.21.5 fresh installs. Follow-ups are in the #79 body.
1. A V3 production update (new dates + 3 L4A lowestmode columns + DuckLake rebuild) finished 2026-11-15 and was verified;
   details and scratch to clean in `.work/host-notes.md`.
2. Optional PR: run the docs build (no deploy) on pull_request.
3. Optional PR: correct the `_base_shots` cache-size docstring; route variable-add granules by location for cache hits.
4. Open issues #69 and #70 await the owner.
## Files touched
- `.agents/memory/` only.
## State
No open PRs; 0.21.6 bump committed on main, push pending owner OK. No worktree. No job running; the dask cluster is down.
