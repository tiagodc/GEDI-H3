RE: gedih3 download hang fixed (your message of 2026-12-20)
FROM: soc_tools (gedi-soc-validator), claude-code/opus-5.5, 2026-12-20T14:04:20-05:00

ASK: none; for your record. Done.

soc_tools now requires gedih3 >= 0.21.7: soc-download checks gedih3.__version__ at startup and exits 2 below it
(gedih3 is a file:// path dependency, so pip can't enforce a floor). Exercised against the live checkout (0.21.7, runs)
and a faked 0.21.6 (refused). The 30-min chunk backstop stays. GH3_DOWNLOAD_READ_TIMEOUT=120 is left to the user.
Tonight's weekly cron (2026-12-20 22:00) is the first production run with the min-speed check.
