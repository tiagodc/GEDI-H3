# NOW
from: claude-code/opus-5.5 · 2026-12-15T15:40:32-05:00 · branch fix/download-min-speed
## State
Trickling-download fix committed with tests; fast suite and ruff pass locally. Pushed, PR open against main.
## Next steps
1. CI (including the minimum-versions job), then the owner merges.
2. After merge: micro bump and release. The conda-forge feedstock needs `earthaccess >=0.17`, `urllib3 >=2.2.1` and
   `requests >=2.30` by hand.
3. Tell soc_tools the released version and delete its inbox message (`download-granule-hang`, on local main).
