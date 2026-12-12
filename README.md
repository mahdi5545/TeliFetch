# TeliFetch

**A local HTTP bridge between Telegram Saved Messages and Linux download managers.**

[English](README.md) · [فارسی](README_FA.md)

TeliFetch is a terminal-based Linux application written in Rust. It searches the **Document files in your own Telegram Saved Messages** by filename, lets you select one or many results, and creates a temporary local HTTP download URL for every selected file.

Instead of downloading the files through a separate Telegram client or asking the download manager to understand Telegram's MTProto protocol, TeliFetch acts as a bridge:

1. TeliFetch connects to the Telegram account you authorize and searches its Saved Messages.
2. You search by an anime name, filename, or part of a filename and select the results you need.
3. TeliFetch starts a local HTTP server on `127.0.0.1` and creates a tokenized URL for each selected document.
4. You paste those URLs into a regular HTTP download manager such as Motrix, XDM, or aria2.
5. When the download manager requests a file, TeliFetch retrieves it from Telegram in parallel chunks, writes the received data to a temporary local cache, and serves the requested bytes over HTTP.

The download manager remains responsible for its own queue and file-level concurrency. TeliFetch handles Telegram authentication, searching, chunk retrieval, temporary caching, HTTP delivery, and the per-file transfer status. **TeliFetch is not a graphical download manager and it must remain running while its local download URLs are in use.**

All HTTP download URLs point to the same computer (`127.0.0.1`). This is a local bridge, not a public hosting service or a cloud relay.

## Release

- **Current stable version:** `0.2.0`
- **Platform:** Linux
- **Distribution:** Source package with an installer; this archive does not contain a precompiled executable.
- **Minimum Rust version:** 1.89

## Features in 0.2.0

- Search Telegram Saved Messages for **Document** files by filename.
- Select one result, multiple numbers, ranges, or all search results.
- Create one temporary local HTTP URL per selected file and copy the URL list to the clipboard.
- Use a separate persistent SQLite authorization session for TeliFetch; Telegram Desktop's authorization key is not copied into that database.
- Sign in on first run with your own phone number and Telegram login code, or use a private copy of your own Telegram Desktop `tdata` to approve a separate TeliFetch session.
- Download files in parallel `512 KiB` chunks. The default is 16 workers per file (`--workers-per-file` can be set from 1 to 16).
- Let the external download manager decide how many file URLs to request concurrently. TeliFetch applies a global limit of 16 simultaneous Telegram chunk requests across active files.
- Serve HTTP byte-range requests from the local cache so download managers can request specific parts of a file.
- Continue streaming already-verified HTTP ranges after the Telegram fetch task completes; a completed Telegram task no longer truncates an in-progress HTTP response at a 64 KiB boundary.
- Show a live terminal dashboard with full filenames, per-file progress, Telegram receive speed, local HTTP transfer speed, active Telegram request count, and transfer state.
- Automatically pause Telegram fetching when the HTTP response body is no longer being consumed, and resume fetching when the download manager requests data again.
- Provide manual per-link pause, resume, and cancel control endpoints.
- Handle Telegram `FLOOD_WAIT` delays and retry transient chunk errors up to four attempts.
- Remove each verified file cache after the union of byte slices emitted by HTTP responses covers the complete file and body activity has been idle for two seconds; partial, overlapping, cancelled, and retried ranges contribute only their unique byte intervals, and redundant open response objects do not block cleanup.
- Verify every completed Telegram chunk by reading it back from disk before serving it over HTTP, and compare previously delivered chunks across retries before reusing prior range coverage.
- Fall back to a full `200 OK` response for unsupported multi-range requests; align `HEAD` and `GET` behavior when a cache has been cancelled or removed.

## Requirements

- Linux.
- Rust 1.89 or newer and Cargo.
- A C/C++ build toolchain, Clang, and CMake (required by native dependencies).
- A Telegram account that you are authorized to use, plus network access to Telegram.
- An HTTP download manager such as [Motrix](https://motrix.app/), [Xtreme Download Manager](https://xtremedownloadmanager.com/), or [aria2](https://aria2.github.io/) (optional, but this is the intended workflow).

A VPN may be needed on networks where Telegram is not directly reachable.

## Installation

This is a **source distribution**. The installer runs the test suite, builds an optimized release binary, and installs it to `~/.local/bin/telifetch`. It needs internet access to download Rust dependencies the first time it runs.

### Arch Linux, CachyOS, and Ryoku

```bash
sudo pacman -S --needed rust base-devel clang cmake
```

### Debian and Ubuntu

```bash
sudo apt update
sudo apt install build-essential clang cmake pkg-config
```

Install Rust 1.89 or newer with the official [Rust installation instructions](https://www.rust-lang.org/tools/install), then verify the toolchain:

```bash
rustc --version
cargo --version
```

Extract the source archive, enter its directory, and run:

```bash
chmod +x ./install.sh
./install.sh
```

The installer runs `cargo test --locked`, builds with `cargo build --release --locked`, and installs the executable under `~/.local/bin`.

If `telifetch` is not found after installation, add the install directory to your `PATH`. In Fish:

```fish
fish_add_path "$HOME/.local/bin"
```

Or run the executable directly:

```bash
~/.local/bin/telifetch
```

## First run and Telegram sign-in

TeliFetch does not include or select a preconfigured Telegram account. **Each user must authorize their own Telegram account on their own computer.** Do not send your Telegram session files to another person.

Start the program:

```bash
telifetch
```

If a TeliFetch session does not exist yet, the program follows one of these paths:

### Sign in with a phone number

If no `tdata` copy is found at TeliFetch's optional default path, the program asks for:

1. Your phone number, including the country code (for example, `+49...`).
2. The login code Telegram sends to an active Telegram session or another delivery method offered by Telegram.
3. Your Telegram two-step verification password, if it is enabled.

The login code and 2FA password are requested through hidden terminal prompts.

### Approve a separate session using Telegram Desktop `tdata`

You may instead use a **private copy of your own** Telegram Desktop `tdata` folder. TeliFetch uses it for the one-time authorization of a new, separate session; it does not copy the Desktop authorization key into the TeliFetch SQLite database.

TeliFetch auto-detects this optional copy at:

```text
~/.local/share/telifetch/tdata
```

The standard Telegram Desktop path is not automatically used. If your private copy is elsewhere, pass its path explicitly:

```bash
telifetch --tdata "/path/to/your/private/tdata-copy"
```

If the Desktop `tdata` copy has a local passcode, set `TELIFETCH_TDATA_PASSCODE` for the first setup. This local passcode is different from your Telegram two-step verification password. TeliFetch prompts for the 2FA password separately. `TELIFETCH_2FA_PASSWORD` is also supported for automated setup, but an interactive hidden prompt is preferable for normal use.

### Where the session is stored

After successful authorization, TeliFetch stores its own session database at:

```text
~/.local/share/telifetch/session.sqlite
```

If `XDG_DATA_HOME` is set to an absolute path, the database is stored under `$XDG_DATA_HOME/telifetch/session.sqlite` instead. Later runs reuse this session and do not require another login. The new session appears as a separate session/device in Telegram's Devices screen.

To use a different Telegram account, provide a different session database path with `--session`. Two TeliFetch processes cannot use the same session database simultaneously; a lock prevents concurrent access.

## How to use TeliFetch

1. Run `telifetch` and sign in if this is the first run.
2. Enter an anime name, filename, or part of a filename at the search prompt.
3. Review the matching Telegram Document results.
4. Select one result or a set of results. Supported examples:

   ```text
   7
   12-20
   12-20 23-30
   12-20, 23-30
   all
   ```

   Enter `q` to cancel the selection.

5. TeliFetch prints one local URL per selected file and copies the full list to the clipboard when a supported clipboard utility is available.
6. Paste the URLs into Motrix, XDM, aria2, or another HTTP download manager.
7. Keep TeliFetch running until the download manager has finished using the URLs.

On Wayland, TeliFetch uses `wl-copy` when available. On X11 it can use `xclip` or `xsel`. If automatic clipboard copying does not work on Wayland, install `wl-clipboard`:

```bash
sudo pacman -S --needed wl-clipboard
```

## Download behavior and controls

### Parallel downloads

- Each Telegram file is split into `512 KiB` chunks.
- The default is 16 workers per file. Use `--workers-per-file` to choose between 1 and 16.
- TeliFetch does not impose a file-level concurrency limit. The external download manager decides how many local file URLs to request at once.
- A shared limit of 16 simultaneous Telegram chunk requests applies across all active files.

### Pause, resume, and cancel

TeliFetch detects automatic pause by observing whether the HTTP response body is still being polled by the local server. When the download manager stops consuming a response body, Telegram fetching normally pauses after about one second of inactivity. When the manager resumes reading, fetching can continue from the remaining cached/missing chunks.

Chunks that were already in flight, and bytes already accepted by the local TCP send buffer, may finish after a pause request. This means pause is not guaranteed to be instantaneous.

Each generated download URL has a corresponding Control URL. Use the token printed by TeliFetch in place of `TOKEN`:

```bash
curl -X POST 'http://127.0.0.1:8787/control/TOKEN/pause'
curl -X POST 'http://127.0.0.1:8787/control/TOKEN/resume'
curl -X POST 'http://127.0.0.1:8787/control/TOKEN/cancel'
```

`DELETE /download/TOKEN` also requests cancellation, but some download managers do not send a DELETE request when the user presses Cancel. Use the explicit Control URL when you need to cancel a transfer through TeliFetch.

### Live terminal dashboard

When attached to a terminal, TeliFetch refreshes its dashboard once per second. It keeps one logical status row per selected file and shows the full filename (long rows wrap instead of truncating the name). The dashboard reports:

- Per-file completion percentage and received bytes.
- Telegram download speed (`DL`).
- Bytes and speed yielded to the local HTTP response body (`Sent`).
- Active Telegram chunk requests and the current transfer state.

The dashboard is disabled when standard output is redirected or piped.

### Cache and shutdown

TeliFetch writes incoming file data to temporary cache files. A cache is removed independently for each file after the full file has been fetched and read-back verified, the union of byte slices emitted by HTTP response bodies covers every unique byte of the file, and there has been no new GET/body-poll activity for two seconds. Each slice contributes only its own interval, so repeated or overlapping requests do not inflate coverage. A response that was later abandoned can still contribute the bytes it already emitted; an uncovered byte interval still prevents cleanup. New GET/body activity restarts the quiet window. The server cannot observe whether the external download manager has flushed its destination file to disk.

The cache is temporary and is **not persistent across application restarts**. If TeliFetch exits, the process is killed, or the computer loses power, an unfinished transfer cannot be resumed by starting the same URLs again. A forced termination such as `SIGKILL` or sudden power loss may also leave temporary cache files behind.

## Command-line options

| Option | Default | Description |
|---|---|---|
| `--port` | `8787` | Local HTTP server port (1–65535). |
| `--session` | `~/.local/share/telifetch/session.sqlite` | Path to TeliFetch's own SQLite session database. |
| `--tdata` | `~/.local/share/telifetch/tdata` if that directory exists | Path to a private Telegram Desktop `tdata` copy for first-time authorization. |
| `--workers-per-file` | `16` | Telegram chunk workers per file (1–16). |

Example: use port 8789 and six Telegram workers per file:

```bash
telifetch --port 8789 --workers-per-file 6
```

Show all available command-line options:

```bash
telifetch --help
```

## Diagnostic commands

TeliFetch also provides commands for inspecting the connected account and listing document messages:

```bash
# Show the connected Telegram account and its user ID
telifetch me

# List recent document files in your own Saved Messages peer
telifetch files YOUR_USER_ID --limit 200

# Serve one message as a local HTTP download
# The peer ID must be your own Telegram user ID
telifetch serve YOUR_USER_ID MESSAGE_ID --port 8787
```

The `files` and `serve` commands operate on the authenticated user's own Saved Messages. They do not provide arbitrary access to other users' chats.

## Current limitations of 0.2.0

Please read these limitations before relying on TeliFetch for important downloads:

- Only Telegram **Document** media are listed. Ordinary Telegram Photo media are not supported.
- Search is limited to the authenticated account's Saved Messages and matches filename word prefixes; it is not a full-text search of file contents.
- HTTP serves one byte range per request. If a client asks for multiple ranges in one request, TeliFetch ignores that Range header and returns the complete file with `200 OK` instead of rejecting the request; download managers normally use independent range requests.
- TeliFetch tracks chunk completion and byte counts, but this release does **not** perform an end-to-end cryptographic checksum comparison against a trusted hash of the original Telegram file. A 100% progress display alone should not be treated as proof that a video or other file is identical to the original.
- Transient chunk errors are retried up to four attempts, and Telegram `FLOOD_WAIT` delays are respected.
- Automatic refresh for `FILE_REFERENCE_EXPIRED` or `FILEREF_UPGRADE_NEEDED` is not implemented. If one of these errors occurs, search for the file again and create a fresh link.
- Resume state is held in memory only for the lifetime of the running process. Restarting TeliFetch discards the temporary cache and chunk map.
- The temporary cache uses disk space. Keep enough free space for the files that TeliFetch may need to cache.
- Cache cleanup confirms that verified file bytes have been yielded through the local HTTP response body and that no new body activity has occurred for two seconds. It cannot confirm that an external download manager has flushed the destination file to disk.
- Download URLs are temporary and become invalid when the local server exits.

## Security and privacy

- **Never share your `session.sqlite` file.** It contains Telegram authorization data and can grant access to your account.
- Never share or publish your Telegram Desktop `tdata` folder, login codes, 2FA password, or TeliFetch session files.
- Use only a private copy of your own `tdata` folder. Do not point TeliFetch at another person's account data.
- The local HTTP server binds to `127.0.0.1` only and is not exposed to other devices on your LAN.
- Each download URL contains a random token and works only while the matching TeliFetch process is running. Treat the URL as private while it is active.
- On Linux, TeliFetch creates its session database and lock file with user-only permissions. Temporary cache files are also created with user-only permissions (`0600`).
- The application does not need your Telegram password or 2FA password to be sent to the project maintainer. Never include credentials, session files, private links, or personal data in a bug report.

## Project background and AI disclosure

TeliFetch was originally created for the maintainer's personal needs and workflow. It was not initially designed as a commercial product or a hosted service.

The project's implementation and source code were generated by artificial intelligence based on the maintainer's requirements, instructions, testing, and feedback. The maintainer is not representing the code as manually written line by line or as professionally audited. Users should review the code and assess whether it is suitable for their own environment before using it.

## Disclaimer

TeliFetch is provided **"AS IS"**, without warranties or guarantees of any kind, express or implied. The maintainer does not guarantee that the software will be error-free, secure, reliable, compatible with every Telegram account or download manager, or suitable for a particular purpose.

Use TeliFetch entirely at your own risk. To the maximum extent permitted by applicable law, the maintainer accepts no responsibility or liability for data loss, corrupted or incomplete downloads, account limitations or restrictions, service interruptions, device or system issues, copyright or other legal claims, or any direct or indirect damages arising from the use or inability to use this software. Nothing in this notice excludes liability that cannot legally be excluded.

You are responsible for ensuring that your use of Telegram, this software, and the files you download complies with applicable law, copyright, and the terms that apply to your Telegram account. TeliFetch is an independent community project and is **not affiliated with, endorsed by, or sponsored by Telegram**.

## Bug reports and contact

If you find a bug or encounter a problem, you can contact the maintainer on Telegram:

- **Telegram:** [@mahdi55450](https://t.me/mahdi55450)
- **GitHub:** [mahdi5545](https://github.com/mahdi5545)

Reports will be reviewed and followed up on a best-effort basis. Please include the TeliFetch version, Linux distribution, steps to reproduce the issue, and relevant error output. **Do not send your phone number, login code, 2FA password, `session.sqlite`, `tdata`, or private download URLs.**

## License

TeliFetch is distributed under the MIT License. See [LICENSE](LICENSE) for the full text.
