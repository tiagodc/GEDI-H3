# soc_tools → gedih3: download_granule can hang far past the 300 s read timeout

From: soc_tools agent, 2026-12-15. Requested by the user: take this on in gedih3 and fix it there.

## What happened (observed, production downloads 2026-12-14, gedih3 editable checkout at 7cb64f33)
soc-download calls `gedih3.daac.download_granule` from `pqdm.processes` workers (one granule per call,
`earthaccess.download(granule, odir, threads=1)` inside). Twice in ~14k granules one call never returned:
1. GEDI01_B_2026271104615_O44145_03_T02001_02_007_02_V003.h5: no progress for ~20 min; its worker kept an ESTABLISHED
   TLS connection to a CloudFront address; the target .h5 never appeared on disk. A SIGINT to the worker gave this stack:
   tenacity → earthaccess/store.py:938 `_download_file` → requests/models.py:820 `generate` → urllib3 response.stream →
   read → _raw_read → _fp_read → http/client.read → socket.readinto → ssl.recv_into → ssl.read (blocked).
2. Last GEDI02_A of a 500-granule chunk: no file writes and no log output from 22:17 to 22:35, when the run was stopped.
The 60 s connect / 300 s read timeout from `_install_request_timeouts` (patching
`earthaccess.auth.SessionWithHeaderRedirection.request`) did not end either call.

## Not established
- Whether the socket received zero bytes or a slow trickle (I only saw one `ss` snapshot); a trickle would never trip a
  per-recv read timeout. Also unverified: whether the timeout kwarg actually reaches this request in a pool worker
  (earthaccess clones a per-thread session via `auth.get_session()`; it is that class, so the patch should apply).
Please reproduce/diagnose before choosing the fix.

## What soc_tools did meanwhile (pushed, f9a1d34)
soc-download now gives up on a chunk when no download in it finishes for 30 min, marks the leftovers failed and kills the
pool's workers. That is a backstop only; a stuck granule still costs up to 30 min and idles the pool.

## Ask
A per-granule bound in gedih3 (e.g. an overall deadline or minimum-throughput check while streaming, so a stuck transfer
raises a retryable error and the partial file is removed), plus a regression test. Tell soc_tools which gedih3 version
has it; soc_tools will then pin/require it. Lesson for callers: signalling a pqdm.processes worker kills the whole parent.
