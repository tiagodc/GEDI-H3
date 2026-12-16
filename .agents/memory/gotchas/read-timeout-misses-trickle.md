# Read timeout misses a trickling download
> the HTTP read timeout restarts on every byte, so a trickling connection never trips it; the minimum-speed check does
updated: 2026-12-15T15:40:32-05:00

- Symptom: one `download_granule` call never returns, blocked in `ssl.recv_into` under `iter_content`, with
  `_install_request_timeouts` active.
- Tell silence from a trickle in urllib3's DEBUG log: a silent socket times out and shows a repeat GET for the same file about
  300 s later; a trickle shows a single GET. Both hangs seen on 2026-12-14 showed a single GET (inferred; nobody captured
  the byte rate).
- Retries multiply: earthaccess retries `_download_file` 3 times inside each of gedih3's 3 attempts, so 9 connections. A
  granule that stalls on every one takes 45 min or more to fail. Lower `GH3_DOWNLOAD_READ_TIMEOUT` to shorten that.
- Fix: `_stream_with_min_speed` in `src/gedih3/daac.py`. It needs `read1`: `read(amt)` blocks until the whole chunk is in, so
  a check between chunks hardly ever runs.
- earthaccess 0.16 writes to the final path, so its retry after any mid-transfer error returns the truncated file as a success.
  Hence the 0.17 floor; only the minimum-versions CI job caught it.

## Verify
- `pytest tests/test_daac_timeouts.py -k trickl`
