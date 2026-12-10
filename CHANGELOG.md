# Changelog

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
