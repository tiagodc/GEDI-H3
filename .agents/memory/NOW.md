# NOW
from: claude-code/opus-5.5 · 2026-12-21T15:26:44-05:00 · branch main · main at 79ae6ce0 (0.21.7)
## Open questions
- Owner: open an issue to null-fill release-dropped columns on every update, not only with --allow-missing-products?
  See [[gotchas/release-narrows-2d-variable]].
- Owner: merge the glob-batch DuckLake CLI? See [[gotchas/ducklake-rebuild-serial-cli]].
- Owner: open an issue for the mixed column-set drift in [[gotchas/replace-granules-silent-paths]] (status line)?
## Next steps
0. 0.21.7 (download minimum speed, #80/#81) released 2026-12-21 on PyPI and conda-forge (feedstock #13).
   Background: [[gotchas/read-timeout-misses-trickle]]. Downstream callers may lower GH3_DOWNLOAD_READ_TIMEOUT.
1. Optional: the feedstock's test block does not run `gh3_bbox_index --help`.
2. Optional PR: run the docs build (no deploy) on pull_request.
3. Optional PR: correct the `_base_shots` cache-size docstring; route variable-add granules by location for cache hits.
4. Open issues #69 and #70 await the owner.
## Files touched
- `.agents/memory/` only.
## State
No open PRs; 0.21.7 fully released. No worktree. No job running.
