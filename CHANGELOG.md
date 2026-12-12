# Changelog

## 0.2.0 (stable release)

- Fix the remaining XDM cache-retention case: track each exact byte slice emitted from the verified cache into the HTTP response body, rather than recording coverage only when an entire requested Range reaches EOF. This preserves useful data from XDM-style partial, overlapping, cancelled, and retried Range requests.
- Merge incremental slices into a unique-byte coverage map; duplicate and overlapping responses cannot inflate coverage or hide missing intervals.
- Start cache cleanup as soon as the verified file's unique-byte coverage becomes complete. Require two seconds without further HTTP body activity, but do not wait for every redundant response/connection object to close.
- Add regression coverage proving that separate partial responses can complete the file coverage and allow cleanup while a response guard remains alive; incomplete coverage still keeps the cache.

## 0.2.0-dev.4.2 (development snapshot)

- Fix an HTTP body-stream bug that aborted a valid range after each 64 KiB yield whenever the Telegram transfer had already reached its terminal state. The stream now reports an error only when the specific Telegram chunk needed by the current range is unavailable; completed chunks continue streaming until the requested HTTP range is fully emitted.
- Add a regression test for the completed-transfer/multi-chunk HTTP streaming state. This addresses repeated downloader retries, inflated `Sent` counters, incomplete served-range coverage, and cache files remaining after XDM reports completion.
- Preserve the dev.4.1 compile fix: cache-cleanup idle checks and cleanup claims remain in a synchronous helper, so the spawned cleanup future does not hold a non-`Send` `MutexGuard` across an `await`.

## 0.2.0-dev.4 (development snapshot)

- Replace the cache cleanup dependency on HTTP response closure with a two-second quiet-body-activity window after verified full unique byte-range coverage. Retained completed response bodies no longer block cleanup; genuinely incomplete ranges still do. New GET/body activity restarts the quiet window.
- Keep byte coverage as a merged union of unique ranges, so retries and overlapping XDM/Motrix requests cannot inflate completion progress. Preserve prior coverage only when re-fetched chunk digests still match the bytes already delivered.
- Make cleanup scheduling race-safe against new GET requests and retry temporary filesystem removal failures.
- Apply the same cancelled/removed/cleanup-started checks to GET and HEAD; cancelled completed transfers can no longer be reopened.
- Invalidate response streams from failed transfer attempts. Preserve already-delivered byte coverage only when the corresponding Telegram chunks are re-fetched with matching SHA-256 digests.
- Read each written Telegram chunk back from the cache and verify its SHA-256 before making that chunk available to HTTP responses. Snapshot a chunk digest before yielding any of its bytes so interrupted HTTP ranges are also protected across retries. Count `Sent` bytes only after a chunk is yielded to the HTTP body, including bytes from an earlier attempt.
- Fall back to a normal full-file HTTP 200 response when a downloader asks for multiple byte ranges, rather than returning 416 for a valid but unsupported multi-range request.
- Recover cleanly when a worker task ends unexpectedly without publishing a terminal progress state.

## 0.2.0-dev.3 (development snapshot)

- Record the final requested HTTP byte range immediately before yielding its last response chunk. This avoided missing the completion marker when an HTTP body was dropped immediately after its final chunk was consumed.
- At this development stage, cache cleanup still waited for every tracked HTTP response to close; this was later replaced in dev.4 by verified content, complete unique-range coverage, and a two-second idle window.
- Remove protocol, concurrency, and control-endpoint implementation notes from ordinary startup output; keep the useful server address, download links, and dashboard.
- Remove an unused per-file dashboard formatter argument.

## 0.2.0-dev.2 (development snapshot)

- Record the final HTTP byte range immediately before yielding its last response chunk. This avoids missing the completion marker when an HTTP body is dropped immediately after its final chunk is consumed.
- Keep cache cleanup independent per file: remove each cache only after the file is verified, all byte ranges have been served, and all tracked response bodies for that file have closed.
- Make terminal dashboard states readable (Waiting, Downloading, Checking, Ready, Delivering, Completed, Paused, Failed, and Cancelled), and remove low-level request counters from ordinary status rows.
- Leave the interactive search input empty to display up to 50 recent document files from Saved Messages, newest first.

## 0.2.0-dev.1 (development snapshot)

- Begin the 0.2.0 download-integrity work: verify that the fetched Telegram document size matches the search metadata.
- Require every expected Telegram chunk to be marked complete before a transfer can be reported as verified.
- Record a SHA-256 digest for every received chunk, flush the cache, read it back, and compare each stored chunk against its recorded digest before reporting success. Also calculate a whole-file SHA-256 fingerprint for diagnostics.
- Retry a failed transfer when the download manager opens a fresh GET using the same local URL; a retry resets the previous attempt's chunk map and digest records.
- Remove a verified cache after HTTP response bodies have emitted byte ranges whose union covers the complete file and all tracked response bodies have closed; this does not acknowledge the external download manager's final disk write.
- Group terminal dashboard rows for large selections (5/10/50/100 files per row), while keeping the aggregate file count, total size, downloaded size, remaining size, and combined speeds visible.
- This is an early development snapshot. Persistent cache recovery after restarting TeliFetch, automatic reconnection after network loss, and the full standalone Download Manager module are not implemented yet.

## 0.1.18

- Prepare a Linux source distribution for sharing with new users.
- Add an installer that checks Rust and native build prerequisites, runs the test suite, builds the release binary, and installs it under `~/.local/bin`.
- Clarify first-run account selection: users without a saved TeliFetch session and without a local `tdata` copy sign in with their own phone number, Telegram login code, and (if enabled) two-step verification password.
- Document per-user session storage and warn not to share `session.sqlite` or Telegram Desktop `tdata`.
- No download-engine behavior changes from 0.1.17.

## 0.1.17

- Improved Telegram transfer scheduling: each worker reuses one `DownloadIter` for batches of up to four chunks, then claims more work dynamically. The batch size drops to one for short files to preserve parallelism. This reduces repeated iterator setup while keeping chunk allocation balanced across workers.
- Shortened Ctrl+C shutdown: HTTP graceful-drain, cache-worker cleanup, and Telegram sender shutdown use bounded, shorter wait periods. Active transfers are signaled to stop before cache files are removed.
- Simplified first-time sign-in: the optional Telegram 2FA password and login code are read through hidden terminal prompts; direct phone-number login is available when no Telegram Desktop `tdata` copy is found. Existing dedicated sessions continue without another login prompt.
- Seeded a new dedicated session with the account's home data center before QR authorization.


## 0.1.16

- Fix the generic session bounds used by the shared Telegram client factory to satisfy Grammers 0.11 `SenderPool::with_configuration` requirements (`Error + Send + Sync + 'static`).

## 0.1.15

- Display complete filenames in the live dashboard; wrap long rows to the current terminal width instead of truncating the filename.
- Escape terminal control characters in remote filenames so names cannot inject cursor-control sequences into the dashboard.
- Add a dedicated persistent SQLite Telegram session for TeliFetch.
- Use a copy of Telegram Desktop `tdata` only once to approve a fresh authorization; do not copy the existing desktop auth key into the TeliFetch session.
- Store the new session under the user's private data directory with restrictive file permissions, and add a process lock to prevent concurrent use of the same session database.
- Add optional `--session` and first-run `--tdata` arguments, plus two-step verification password support through `TELIFETCH_2FA_PASSWORD`.

## 0.1.14

- Remove the file-level `--parallel-downloads` semaphore and CLI option; every file requested by the download manager can now fetch from Telegram concurrently.
- Let Motrix, XDM, aria2, or another HTTP download manager control how many file URLs are actively requested.
- Keep a global cap of 16 simultaneous Telegram chunk requests to avoid unbounded MTProto request concurrency.
- Remove the stale two-file queue state that kept paused transfers occupying file slots and could prevent later files from starting.

# Changelog

## 0.1.13

- Detect automatic pause from Hyper response-body polling rather than open HTTP request lifetime.
- Do not let an idle or newly opened HTTP request alone restart Telegram fetching.
- Start Telegram fetching when the HTTP response body is first consumed, and wake it again when the still-open response is polled after resume.
- Keep manual per-link pause authoritative even when HTTP activity is recent.
- Add regression tests for idle-request pause, active body demand, and manual pause precedence.

## 0.1.12

- Render one stable, updating terminal row per selected file instead of one aggregated row.
- Keep each progress row compact to reduce terminal wrapping and visual log noise.
- Cancel unfinished transfers before graceful HTTP shutdown so active response streams can close.
- Wait for per-file download tasks and chunk workers to stop before removing temporary cache files.
- Handle Ctrl+C and SIGTERM for graceful cleanup on Unix-like systems.
- Remove a newly created cache file if its initial size allocation fails.
- Avoid unlinking cache files while workers or HTTP responses may still be using them; perform final cleanup during server shutdown.

## 0.1.11

- Increase the default per-file Telegram chunk worker count from 4 to 16.
- Allow `--workers-per-file` values from 1 to 16.
- Keep the global in-flight Telegram request cap at 16.
- Replace periodic per-file progress output with one aggregated, in-place terminal status line refreshed once per second.
- Disable periodic dashboard output when stdout is redirected or piped.

## 0.1.10

- Download each Telegram document as parallel 512 KiB chunks using independent `iter_download` offsets.
- Add a configurable per-file worker count (`--workers-per-file`, default 4).
- Cap total in-flight Telegram file requests to avoid unbounded connection growth.
- Track completed chunks individually and serve HTTP ranges only after the relevant chunks are fully written to cache.
- Automatically pause fetching after all HTTP download requests have been closed for about one second; a new request resumes it.
- Add manual per-link pause, resume, and cancel control endpoints.
- Add HTTP DELETE cancellation for clients that support it.
- Respect Telegram `FLOOD_WAIT` retry delays and use exponential backoff for other temporary chunk failures.
- Add separate live Telegram download and local HTTP serving speeds, active Telegram request counts, and worker counts.
- Retain the interactive search, clipboard integration, and Saved Messages workflow from 0.1.9.

## 0.1.9

- Added a temporary disk cache so multiple HTTP Range requests do not restart Telegram downloads.
- Added live terminal progress for Telegram-to-cache and cache-to-download-manager transfers.
- Added editable terminal input using `rustyline`.
- Added search and selection improvements and configurable file-level concurrency.
