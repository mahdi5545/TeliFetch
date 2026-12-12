use std::{
    cmp::min,
    collections::HashMap,
    io::{self, IsTerminal, Write},
    net::SocketAddr,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context as TaskContext, Poll},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use futures_core::Stream;
use axum::{
    Router,
    body::Body,
    extract::{Path as AxumPath, State},
    http::{HeaderMap, HeaderValue, Response, StatusCode, header},
    response::IntoResponse,
    routing::get,
};
use bytes::Bytes;
use grammers_client::{Client, peer::Peer};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use sha2::{Digest, Sha256};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    net::TcpListener,
    sync::{Mutex as AsyncMutex, Notify, Semaphore, watch},
    task::JoinSet,
    time,
};
use unicode_width::UnicodeWidthChar;
use uuid::Uuid;

use crate::telegram::{self, SearchResult};

const TELEGRAM_CHUNK_SIZE: u64 = 512 * 1024;
const CACHE_READ_CHUNK: usize = 64 * 1024;
const IDLE_PAUSE_AFTER: Duration = Duration::from_secs(1);
const CACHE_CLEANUP_IDLE: Duration = Duration::from_secs(2);
const MAX_CONCURRENT_TELEGRAM_REQUESTS: usize = 16;
const MAX_CHUNK_RETRIES: usize = 4;
const TELEGRAM_CHUNK_BATCH_SIZE: usize = 4;
const CHUNK_PENDING: u8 = 0;
const CHUNK_IN_PROGRESS: u8 = 1;
const CHUNK_COMPLETE: u8 = 2;

#[derive(Clone)]
struct DownloadState {
    client: Client,
    peer: Peer,
    downloads: Arc<HashMap<String, Arc<DownloadEntry>>>,
    telegram_request_slots: Arc<Semaphore>,
    workers_per_file: usize,
}

#[derive(Clone)]
struct DownloadEntry {
    message_id: i32,
    file_name: String,
    size: u64,
    cache: Arc<TransferCache>,
}

struct TransferCache {
    path: PathBuf,
    size: u64,
    progress: watch::Sender<TransferProgress>,
    task: StdMutex<Option<tokio::task::JoinHandle<()>>>,
    chunks: Vec<AtomicU8>,
    chunk_digests: StdMutex<Vec<Option<[u8; 32]>>>,
    notify: Notify,
    manual_paused: AtomicBool,
    cancelled: AtomicBool,
    stop_workers: AtomicBool,
    last_request_activity: StdMutex<Instant>,
    served_ranges: StdMutex<Vec<ByteRange>>,
    // Snapshot the digest of every chunk that has contributed bytes to a
    // completed HTTP response. These digests survive a Telegram retry so
    // already-downloaded client data can be checked against the new attempt.
    delivered_chunk_digests: StdMutex<Vec<Option<[u8; 32]>>>,
    cache_cleanup_scheduled: AtomicBool,
    cache_cleanup_started: AtomicBool,
    cache_removed: AtomicBool,
    generation: AtomicU64,
}

#[derive(Clone, Debug, Default)]
struct TransferProgress {
    fetching: bool,
    paused: bool,
    cancelled: bool,
    bytes_downloaded: u64,
    bytes_served: u64,
    active_requests: usize,
    active_workers: usize,
    active_telegram_requests: usize,
    verifying: bool,
    verified: bool,
    completed: bool,
    sha256: Option<String>,
    error: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ByteRange {
    start: u64,
    end: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChunkWaitAction {
    /// The current Telegram chunk is available; continue serving the range.
    Ready,
    /// The current chunk is not ready yet; wait for another progress update.
    Wait,
    /// The transfer ended without producing the chunk requested by this range.
    Failed,
}

fn chunk_wait_action(chunk_complete: bool, transfer_completed: bool) -> ChunkWaitAction {
    if chunk_complete {
        ChunkWaitAction::Ready
    } else if transfer_completed {
        ChunkWaitAction::Failed
    } else {
        ChunkWaitAction::Wait
    }
}

impl Drop for TransferCache {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

impl TransferCache {
    fn new(size: u64) -> Result<Self> {
        let path = std::env::temp_dir().join(format!("telifetch-{}.cache", Uuid::new_v4()));
        let mut options = std::fs::OpenOptions::new();
        options.read(true).write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options
            .open(&path)
            .with_context(|| format!("Could not create temporary download cache at {}", path.display()))?;
        if let Err(error) = file.set_len(size) {
            drop(file);
            let _ = std::fs::remove_file(&path);
            return Err(error)
                .with_context(|| format!("Could not allocate {} bytes for the download cache", size));
        }

        let chunk_count = chunk_count(size);
        let chunks = (0..chunk_count)
            .map(|_| AtomicU8::new(CHUNK_PENDING))
            .collect();
        let (progress, _) = watch::channel(TransferProgress::default());

        Ok(Self {
            path,
            size,
            progress,
            task: StdMutex::new(None),
            chunk_digests: StdMutex::new(vec![None; chunk_count]),
            chunks,
            notify: Notify::new(),
            manual_paused: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            stop_workers: AtomicBool::new(false),
            last_request_activity: StdMutex::new(Instant::now()),
            served_ranges: StdMutex::new(Vec::new()),
            delivered_chunk_digests: StdMutex::new(vec![None; chunk_count]),
            cache_cleanup_scheduled: AtomicBool::new(false),
            cache_cleanup_started: AtomicBool::new(false),
            cache_removed: AtomicBool::new(false),
            generation: AtomicU64::new(0),
        })
    }

    fn update(&self, update: impl FnOnce(&mut TransferProgress)) {
        self.progress.send_modify(update);
    }

    fn is_chunk_complete(&self, index: usize) -> bool {
        self.chunks
            .get(index)
            .is_some_and(|chunk| chunk.load(Ordering::Acquire) == CHUNK_COMPLETE)
    }

    fn all_chunks_complete(&self) -> bool {
        !self.chunks.is_empty()
            && self
                .chunks
                .iter()
                .all(|chunk| chunk.load(Ordering::Acquire) == CHUNK_COMPLETE)
    }

    #[cfg(test)]
    fn record_served_range(&self, range: ByteRange) {
        // Unit tests can seed synthetic chunk digests; production reaches this
        // path only after the actual Telegram chunks have been read back.
        if self.size > 0 && range.start <= range.end && range.start < self.size {
            let first = (range.start / TELEGRAM_CHUNK_SIZE) as usize;
            let last = (range.end.min(self.size - 1) / TELEGRAM_CHUNK_SIZE) as usize;
            let mut digests = self
                .chunk_digests
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for digest in digests.iter_mut().take(last + 1).skip(first) {
                if digest.is_none() {
                    *digest = Some([0; 32]);
                }
            }
        }
        let generation = self.generation.load(Ordering::Acquire);
        let _ = self.record_served_range_for_generation(range, generation);
    }

    fn record_served_range_for_generation(&self, range: ByteRange, generation: u64) -> bool {
        if self.size == 0 || range.start > range.end || range.start >= self.size {
            return false;
        }
        let range = ByteRange {
            start: range.start,
            end: range.end.min(self.size - 1),
        };
        // Lock the range map before checking generation. Retry takes this same
        // lock while advancing generation, so an old response either snapshots
        // all relevant digests and records its range, or is rejected entirely.
        let mut ranges = self
            .served_ranges
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.generation.load(Ordering::Acquire) != generation {
            return false;
        }

        let current_digests = self
            .chunk_digests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let first_chunk = (range.start / TELEGRAM_CHUNK_SIZE) as usize;
        let last_chunk = (range.end / TELEGRAM_CHUNK_SIZE) as usize;
        let mut covered_digests = Vec::with_capacity(last_chunk - first_chunk + 1);
        for index in first_chunk..=last_chunk {
            let Some(digest) = current_digests.get(index).copied().flatten() else {
                return false;
            };
            covered_digests.push((index, digest));
        }

        let mut delivered = self
            .delivered_chunk_digests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for (index, digest) in covered_digests {
            let Some(saved) = delivered.get_mut(index) else {
                return false;
            };
            if saved.is_none() {
                *saved = Some(digest);
            }
        }
        drop(delivered);

        ranges.push(range);
        ranges.sort_unstable_by_key(|item| item.start);

        // Merge overlaps and adjacent ranges so duplicate/retried HTTP requests
        // never inflate coverage beyond the number of unique file bytes.
        let mut merged: Vec<ByteRange> = Vec::with_capacity(ranges.len());
        for current in ranges.iter().copied() {
            if let Some(last) = merged.last_mut() {
                if current.start <= last.end.saturating_add(1) {
                    last.end = last.end.max(current.end);
                    continue;
                }
            }
            merged.push(current);
        }
        *ranges = merged;
        true
    }

    fn record_delivered_chunk_digest_for_generation(&self, index: usize, generation: u64) -> bool {
        // Use the range-map mutex as the generation fence shared with retry.
        // A byte chunk can be yielded even when its enclosing HTTP range is
        // later interrupted, so capture its digest before yielding any bytes.
        let _ranges = self
            .served_ranges
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.generation.load(Ordering::Acquire) != generation {
            return false;
        }

        let digest = self
            .chunk_digests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(index)
            .copied()
            .flatten();
        let Some(digest) = digest else {
            return false;
        };

        let mut delivered = self
            .delivered_chunk_digests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(saved) = delivered.get_mut(index) else {
            return false;
        };
        if saved.is_none() {
            *saved = Some(digest);
        }
        true
    }

    fn delivered_chunk_digest(&self, index: usize) -> Option<[u8; 32]> {
        self.delivered_chunk_digests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(index)
            .copied()
            .flatten()
    }

    fn has_been_fully_served(&self) -> bool {
        if self.size == 0 {
            return false;
        }
        let ranges = self
            .served_ranges
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        ranges.first().is_some_and(|range| range.start == 0 && range.end >= self.size - 1)
    }

    fn is_ready_for_cache_cleanup(&self) -> bool {
        // Do not hold a watch borrow while acquiring other mutexes: retry
        // updates the progress channel after advancing the range generation.
        let progress = self.progress.borrow().clone();
        progress.completed
            && progress.verified
            && progress.bytes_downloaded == self.size
            && self.all_chunks_complete()
            // HTTP body slices are recorded incrementally as they are emitted.
            // Once their merged union covers the file, an outstanding duplicate
            // or overlapping response is no longer needed to obtain the file.
            // Do not wait for every client response object/connection to close:
            // the two-second body-activity window below is the quiescence gate.
            && !progress.cancelled
            && !self.cancelled.load(Ordering::Acquire)
            && self.has_been_fully_served()
    }

    fn is_unavailable(&self, progress: &TransferProgress) -> bool {
        progress.cancelled
            || self.cancelled.load(Ordering::Acquire)
            || self.cache_removed.load(Ordering::Acquire)
            || self.cache_cleanup_started.load(Ordering::Acquire)
    }

    fn touch_request_activity(&self) {
        *self
            .last_request_activity
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Instant::now();
        self.notify.notify_waiters();
    }
}

struct ActiveRequestGuard(Arc<TransferCache>);

impl ActiveRequestGuard {
    fn new(cache: Arc<TransferCache>) -> Self {
        // Track an HTTP range until it finishes or is abandoned. finish_range
        // releases this guard before yielding the final body chunk, so retaining
        // an already-completed body object does not keep the range active.
        cache.update(|state| state.active_requests += 1);
        Self(cache)
    }

    fn finish_range(self, range: ByteRange, generation: u64) -> bool {
        // The final range completion is itself HTTP activity and starts a fresh
        // quiet window, including when a body implementation drops immediately.
        self.0.touch_request_activity();
        // Commit the completed range and all chunk digests under the retry
        // generation fence before the final response chunk is yielded.
        let committed = self.0.record_served_range_for_generation(range, generation);
        // `self` is dropped on return; its Drop implementation decrements the
        // active-request count and schedules per-file cache cleanup if eligible.
        committed
    }
}

impl Drop for ActiveRequestGuard {
    fn drop(&mut self) {
        self.0.update(|state| {
            state.active_requests = state.active_requests.saturating_sub(1);
        });
        // Deliberately do not refresh last_request_activity here. Closing a
        // request is not demand for more Telegram data.
        schedule_cache_cleanup(Arc::clone(&self.0));
    }
}

// Track actual polls from Hyper, not merely the lifetime of an HTTP request.
// This also lets a still-open response resume fetching when the socket becomes
// writable again after a download manager is resumed.
struct DemandStream {
    inner: Pin<Box<dyn Stream<Item = Result<Bytes, io::Error>> + Send>>,
    cache: Arc<TransferCache>,
}

impl Stream for DemandStream {
    type Item = Result<Bytes, io::Error>;

    fn poll_next(
        self: Pin<&mut Self>,
        context: &mut TaskContext<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.cache.touch_request_activity();
        this.inner.as_mut().poll_next(context)
    }
}

struct ActiveTelegramRequestGuard(Arc<TransferCache>);

impl ActiveTelegramRequestGuard {
    fn new(cache: Arc<TransferCache>) -> Self {
        cache.update(|state| state.active_telegram_requests += 1);
        Self(cache)
    }
}

impl Drop for ActiveTelegramRequestGuard {
    fn drop(&mut self) {
        self.0.update(|state| {
            state.active_telegram_requests = state.active_telegram_requests.saturating_sub(1);
        });
    }
}

struct ActiveWorkerGuard(Arc<TransferCache>);

impl ActiveWorkerGuard {
    fn new(cache: Arc<TransferCache>) -> Self {
        cache.update(|state| state.active_workers += 1);
        Self(cache)
    }
}

impl Drop for ActiveWorkerGuard {
    fn drop(&mut self) {
        self.0.update(|state| {
            state.active_workers = state.active_workers.saturating_sub(1);
        });
    }
}

pub async fn serve_many(
    client: Client,
    peer: Peer,
    selected_files: Vec<SearchResult>,
    port: u16,
    workers_per_file: usize,
) -> Result<()> {
    if selected_files.is_empty() {
        bail!("No files were selected");
    }

    let address = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("Could not bind to http://{address}; is the port already in use?"))?;

    let mut downloads = HashMap::with_capacity(selected_files.len());
    let mut links = Vec::with_capacity(selected_files.len());
    let mut by_message_id: HashMap<i32, Arc<DownloadEntry>> = HashMap::new();
    let mut status_entries = Vec::new();

    for file in selected_files {
        if file.size == 0 {
            bail!(
                "Telegram returned no file size for '{}'; refusing to publish an incomplete download link",
                file.file_name
            );
        }

        let entry = if let Some(existing) = by_message_id.get(&file.message_id) {
            Arc::clone(existing)
        } else {
            let entry = Arc::new(DownloadEntry {
                message_id: file.message_id,
                file_name: file.file_name.clone(),
                size: file.size,
                cache: Arc::new(TransferCache::new(file.size)?),
            });
            by_message_id.insert(file.message_id, Arc::clone(&entry));
            status_entries.push(Arc::clone(&entry));
            entry
        };

        let token = Uuid::new_v4().simple().to_string();
        let url = format!("http://127.0.0.1:{port}/download/{token}");
        let control_url = format!("http://127.0.0.1:{port}/control/{token}");
        downloads.insert(token, entry);
        links.push((file.file_name, file.size, url, control_url));
    }

    let workers_per_file = workers_per_file.clamp(1, 16);

    let state = DownloadState {
        client,
        peer,
        downloads: Arc::new(downloads),
        // HTTP download managers decide how many files to fetch concurrently.
        // TeliFetch only bounds the aggregate number of in-flight Telegram chunks.
        telegram_request_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_TELEGRAM_REQUESTS)),
        workers_per_file,
    };

    let app = Router::new()
        .route("/download/{token}", get(download_get).head(download_head).delete(download_delete))
        .route("/control/{token}/{action}", axum::routing::post(download_control))
        .with_state(state.clone());

    // Deliberately bind to loopback only. These URLs are for download managers
    // running on this same machine, not for public access from the LAN.
    println!();
    println!("Selected files: {}", links.len());
    println!("Download links:");
    for (index, (file_name, size, url, control_url)) in links.iter().enumerate() {
        println!(
            "{:>3}. {} ({:.2} MiB)",
            index + 1,
            file_name,
            *size as f64 / 1_048_576.0
        );
        println!("     {url}");
        println!("     Controls: {control_url}/pause | /resume | /cancel");
    }

    let urls = links
        .iter()
        .map(|(_, _, url, _)| url.clone())
        .collect::<Vec<_>>();
    match crate::clipboard::copy_urls(&urls) {
        Ok(method) => {
            println!();
            println!("Copied all {} URL(s) to clipboard ({method}).", urls.len());
            println!("Paste once into your download manager to add the whole batch.");
        }
        Err(error) => {
            eprintln!();
            eprintln!("Could not copy URLs automatically: {error}");
            eprintln!("The URLs are still listed above and can be copied manually.");
            eprintln!("On Hyprland/Wayland, install the clipboard utility with: sudo pacman -S wl-clipboard");
        }
    }

    println!();
    println!("Server is running at http://{address}. Press Ctrl+C to stop it.");
    io::stdout().flush().ok();

    let dashboard_entries = status_entries.clone();
    let (dashboard_shutdown_tx, dashboard_shutdown_rx) = watch::channel(false);
    let dashboard = tokio::spawn(async move {
        status_dashboard(dashboard_entries, dashboard_shutdown_rx).await;
    });

    let (server_shutdown_tx, mut server_shutdown_rx) = watch::channel(false);
    let graceful_shutdown = async move {
        let _ = server_shutdown_rx.changed().await;
    };
    let mut server = Box::pin(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(graceful_shutdown)
            .await
    });

    let mut server_error = None;
    tokio::select! {
        result = &mut server => {
            if let Err(error) = result {
                server_error = Some(anyhow::anyhow!("HTTP server stopped unexpectedly: {error}"));
            }
        }
        _ = shutdown_signal() => {
            // Stop the response streams immediately so the downloader's sockets
            // close and no new Telegram chunks are requested after Ctrl+C.
            for entry in &status_entries {
                cancel_transfer(entry);
            }
            let _ = dashboard_shutdown_tx.send(true);
            let _ = server_shutdown_tx.send(true);

            // HTTP clients sometimes keep idle keep-alive connections open.
            // Do not let graceful connection draining delay Ctrl+C indefinitely.
            if time::timeout(Duration::from_millis(350), &mut server)
                .await
                .is_err()
            {
                eprintln!("HTTP shutdown grace period expired; forcing shutdown.");
                // Dropping the pinned Serve future closes the listener and
                // drops its connection set instead of leaving it draining.
                drop(server);
            }
        }
    }

    // Also cover an unexpected HTTP server exit. Stop the dashboard before
    // cleanup messages are printed so the terminal cursor remains predictable.
    for entry in &status_entries {
        cancel_transfer(entry);
    }
    let _ = dashboard_shutdown_tx.send(true);
    let _ = dashboard.await;
    cleanup_caches(&state).await;

    if let Some(error) = server_error {
        return Err(error);
    }
    Ok(())
}

async fn download_get(
    AxumPath(token): AxumPath<String>,
    State(state): State<DownloadState>,
    request_headers: HeaderMap,
) -> Response<Body> {
    let Some(entry) = state.downloads.get(&token).cloned() else {
        return StatusCode::NOT_FOUND.into_response();
    };

    let snapshot = entry.cache.progress.borrow().clone();
    if entry.cache.is_unavailable(&snapshot) {
        return StatusCode::GONE.into_response();
    }
    // A new GET is activity even before Hyper starts polling its response body.
    // This closes the race where a cleanup timer could delete the cache between
    // request acceptance and the first body poll.
    entry.cache.touch_request_activity();
    let snapshot = entry.cache.progress.borrow().clone();
    if entry.cache.is_unavailable(&snapshot) {
        return StatusCode::GONE.into_response();
    }

    let size = entry.size;
    if size == 0 {
        return StatusCode::NOT_FOUND.into_response();
    }

    let selected_range = match request_headers.get(header::RANGE) {
        Some(value) => {
            let Ok(value) = value.to_str() else {
                return range_not_satisfiable(size);
            };
            match select_http_range(value, size) {
                Ok(range) => range,
                Err(()) => return range_not_satisfiable(size),
            }
        }
        None => None,
    };

    let (status, start, end) = match selected_range {
        Some(range) => (StatusCode::PARTIAL_CONTENT, range.start, range.end),
        None => (StatusCode::OK, 0, size - 1),
    };

    let filename = safe_filename(&entry.file_name);
    let content_type = mime_guess::from_path(&filename)
        .first_or_octet_stream()
        .to_string();
    let content_length = end - start + 1;
    let cache = Arc::clone(&entry.cache);
    // Register the response before cleanup can decide that no HTTP consumers
    // remain. Recheck after registration to close the race with a cleanup task
    // that may have started between the initial token check and this point.
    let active_guard = ActiveRequestGuard::new(Arc::clone(&cache));
    if cache.cache_removed.load(Ordering::Acquire)
        || cache.cache_cleanup_started.load(Ordering::Acquire)
        || cache.cancelled.load(Ordering::Acquire)
    {
        drop(active_guard);
        return StatusCode::GONE.into_response();
    }

    let mut progress_rx = cache.progress.subscribe();
    let cache_path = cache.path.clone();
    let demand_cache = Arc::clone(&cache);
    let transfer_state = state.clone();
    let transfer_entry = Arc::clone(&entry);

    let stream = async_stream::stream! {
        let mut active_guard = Some(active_guard);
        // Start fetching only when the HTTP response body is first polled.
        // DemandStream refreshes the activity timestamp on every Hyper poll.
        ensure_transfer_started(&transfer_state, Arc::clone(&transfer_entry));
        let request_generation = cache.generation.load(Ordering::Acquire);

        let mut file = match File::open(&cache_path).await {
            Ok(file) => file,
            Err(error) => {
                yield Err::<Bytes, io::Error>(io::Error::other(format!("Could not open download cache: {error}")));
                return;
            }
        };

        let mut position = start;
        let mut remaining = content_length;
        let mut buffer = vec![0u8; CACHE_READ_CHUNK];

        while remaining > 0 {
            if cache.generation.load(Ordering::Acquire) != request_generation {
                yield Err::<Bytes, io::Error>(io::Error::other("The transfer was restarted after an earlier failure; retry the download request"));
                break;
            }
            let snapshot = progress_rx.borrow().clone();
            if snapshot.cancelled {
                yield Err::<Bytes, io::Error>(io::Error::other("Download was cancelled"));
                break;
            }

            let chunk_index = (position / TELEGRAM_CHUNK_SIZE) as usize;
            if cache.is_chunk_complete(chunk_index) {
                let offset_in_chunk = position % TELEGRAM_CHUNK_SIZE;
                let until_chunk_end = TELEGRAM_CHUNK_SIZE - offset_in_chunk;
                let requested = min(
                    min(remaining, until_chunk_end),
                    CACHE_READ_CHUNK as u64,
                ) as usize;

                if let Err(error) = file.seek(std::io::SeekFrom::Start(position)).await {
                    yield Err::<Bytes, io::Error>(io::Error::other(format!("Could not seek in download cache: {error}")));
                    break;
                }

                let read = match file.read(&mut buffer[..requested]).await {
                    Ok(read) if read > 0 => read,
                    Ok(_) => {
                        yield Err::<Bytes, io::Error>(io::Error::other("Download cache returned no data for a completed chunk"));
                        break;
                    }
                    Err(error) => {
                        yield Err::<Bytes, io::Error>(io::Error::other(format!("Could not read download cache: {error}")));
                        break;
                    }
                };

                if cache.generation.load(Ordering::Acquire) != request_generation {
                    yield Err::<Bytes, io::Error>(io::Error::other("The transfer was restarted while reading the cache; retry the download request"));
                    break;
                }

                // Record each exact byte slice before yielding it. XDM and
                // similar download managers may abandon/retry an individual
                // Range after already consuming useful data from that response.
                // Recording only the whole Range at EOF loses those bytes and
                // can leave permanent holes in the server's coverage map even
                // after the downloader has assembled the complete file.
                let slice_start = position;
                let slice_end = position + read as u64 - 1;
                if !cache.record_delivered_chunk_digest_for_generation(
                    chunk_index,
                    request_generation,
                ) {
                    yield Err::<Bytes, io::Error>(io::Error::other("The transfer was restarted before the HTTP chunk could be delivered; retry the download request"));
                    break;
                }
                if !cache.record_served_range_for_generation(
                    ByteRange { start: slice_start, end: slice_end },
                    request_generation,
                ) {
                    yield Err::<Bytes, io::Error>(io::Error::other("The transfer was restarted before the HTTP byte slice could be recorded; retry the download request"));
                    break;
                }

                position += read as u64;
                remaining -= read as u64;
                let response_chunk = Bytes::copy_from_slice(&buffer[..read]);
                cache.update(|progress| {
                    progress.bytes_served = progress.bytes_served.saturating_add(read as u64);
                });

                // Coverage may become complete across multiple partial,
                // overlapping, or retried HTTP requests. Start the idle-window
                // cleanup as soon as the last unique slice is emitted; it must
                // not depend on one response reaching EOF.
                schedule_cache_cleanup(Arc::clone(&cache));

                if remaining == 0 {
                    // Release the cache file descriptor before yielding the
                    // final bytes. Existing open descriptors remain readable
                    // after unlink on Unix, and a retained body object must not
                    // keep the cache pathname alive indefinitely.
                    drop(file);
                    let Some(guard) = active_guard.take() else {
                        yield Err::<Bytes, io::Error>(io::Error::other("HTTP response range was already finalized"));
                        break;
                    };
                    if !guard.finish_range(ByteRange { start, end }, request_generation) {
                        yield Err::<Bytes, io::Error>(io::Error::other("The transfer was restarted before the HTTP range completed; retry the download request"));
                        break;
                    }
                    yield Ok::<Bytes, io::Error>(response_chunk);
                    break;
                }

                yield Ok::<Bytes, io::Error>(response_chunk);
            }

            // A completed Telegram transfer is not an error while the chunk
            // currently being served is already complete. The old unconditional
            // snapshot.completed check ran after every 64 KiB yield and aborted
            // otherwise-valid HTTP ranges as soon as Telegram finished fetching
            // the whole file. Some download managers then retried those ranges,
            // inflating Sent bytes while leaving served-range coverage incomplete.
            match chunk_wait_action(cache.is_chunk_complete(chunk_index), snapshot.completed) {
                ChunkWaitAction::Ready => {
                    // The current chunk was served (or remains available); move
                    // on to the next read/Telegram chunk without waiting.
                }
                ChunkWaitAction::Wait => {
                    if progress_rx.changed().await.is_err() {
                        break;
                    }
                }
                ChunkWaitAction::Failed => {
                    let message = snapshot.error.unwrap_or_else(|| {
                        "Telegram download finished before the requested range became available".to_owned()
                    });
                    yield Err::<Bytes, io::Error>(io::Error::other(message));
                    break;
                }
            }
        }

    };

    let stream = DemandStream {
        inner: Box::pin(stream),
        cache: demand_cache,
    };
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = status;
    add_download_headers(response.headers_mut(), &filename, &content_type, content_length);
    if let Some(sha256) = snapshot.sha256.as_deref() {
        if let Ok(value) = HeaderValue::from_str(sha256) {
            response.headers_mut().insert("x-telifetch-sha256", value);
        }
    }

    if status == StatusCode::PARTIAL_CONTENT {
        let content_range = format!("bytes {start}-{end}/{size}");
        if let Ok(value) = content_range.parse::<HeaderValue>() {
            response.headers_mut().insert(header::CONTENT_RANGE, value);
        }
    }

    response
}

async fn download_head(
    AxumPath(token): AxumPath<String>,
    State(state): State<DownloadState>,
) -> Response<Body> {
    let Some(entry) = state.downloads.get(&token) else {
        return StatusCode::NOT_FOUND.into_response();
    };

    let progress = entry.cache.progress.borrow().clone();
    if entry.cache.is_unavailable(&progress) {
        return StatusCode::GONE.into_response();
    }
    // HEAD is commonly used by download managers to probe the resource before
    // opening GET ranges. Treat it as activity so cleanup cannot race that flow.
    entry.cache.touch_request_activity();
    let progress = entry.cache.progress.borrow().clone();
    if entry.cache.is_unavailable(&progress) {
        return StatusCode::GONE.into_response();
    }

    let filename = safe_filename(&entry.file_name);
    let content_type = mime_guess::from_path(&filename)
        .first_or_octet_stream()
        .to_string();

    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::OK;
    add_download_headers(response.headers_mut(), &filename, &content_type, entry.size);
    if let Some(sha256) = progress.sha256 {
        if let Ok(value) = HeaderValue::from_str(&sha256) {
            response.headers_mut().insert("x-telifetch-sha256", value);
        }
    }
    response
}

async fn download_delete(
    AxumPath(token): AxumPath<String>,
    State(state): State<DownloadState>,
) -> Response<Body> {
    let Some(entry) = state.downloads.get(&token) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    cancel_transfer(entry);
    (StatusCode::ACCEPTED, "Download cancellation requested").into_response()
}

async fn download_control(
    AxumPath((token, action)): AxumPath<(String, String)>,
    State(state): State<DownloadState>,
) -> Response<Body> {
    let Some(entry) = state.downloads.get(&token) else {
        return StatusCode::NOT_FOUND.into_response();
    };

    match action.as_str() {
        "pause" => {
            let progress = entry.cache.progress.borrow().clone();
            if entry.cache.is_unavailable(&progress) {
                return StatusCode::GONE.into_response();
            }
            entry.cache.manual_paused.store(true, Ordering::Release);
            entry.cache.notify.notify_waiters();
            (StatusCode::OK, "Pause requested; in-flight Telegram chunks will finish before workers pause").into_response()
        }
        "resume" => {
            let progress = entry.cache.progress.borrow().clone();
            if entry.cache.is_unavailable(&progress) {
                return StatusCode::GONE.into_response();
            }
            entry.cache.manual_paused.store(false, Ordering::Release);
            entry.cache.notify.notify_waiters();
            entry.cache.update(|progress| progress.paused = false);
            (StatusCode::OK, "Resume accepted; Telegram fetching continues when the download manager requests data").into_response()
        }
        "cancel" => {
            cancel_transfer(entry);
            (StatusCode::ACCEPTED, "Download cancellation requested").into_response()
        }
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
}

fn cancel_transfer(entry: &DownloadEntry) {
    entry.cache.cancelled.store(true, Ordering::Release);
    entry.cache.stop_workers.store(true, Ordering::Release);
    entry.cache.update(|progress| {
        // Preserve DONE/ERROR when idle, but close an in-flight HTTP stream
        // even if the Telegram-to-cache stage had already completed.
        if !progress.completed || progress.active_requests > 0 {
            progress.cancelled = true;
        }
        progress.paused = false;
    });
    entry.cache.notify.notify_waiters();
}

fn ensure_transfer_started(state: &DownloadState, entry: Arc<DownloadEntry>) {
    let mut task = entry
        .cache
        .task
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    if entry.cache.cancelled.load(Ordering::Acquire)
        || entry.cache.cache_removed.load(Ordering::Acquire)
        || entry.cache.cache_cleanup_started.load(Ordering::Acquire)
    {
        return;
    }

    if let Some(existing) = task.as_ref() {
        if !existing.is_finished() {
            return;
        }

        // A successful transfer remains available for additional HTTP Range
        // requests. A failed transfer can be retried when the download manager
        // opens a fresh GET using the same URL. Also recover if the task ended
        // unexpectedly (for example, because a worker task panicked) before it
        // could publish a terminal progress state.
        let finished = entry.cache.progress.borrow().clone();
        if finished.completed && finished.error.is_none() {
            return;
        }
        if finished.error.is_none() {
            entry.cache.update(|progress| {
                progress.completed = true;
                progress.fetching = false;
                progress.paused = false;
                progress.verifying = false;
                progress.verified = false;
                progress.error = Some("Telegram transfer task stopped unexpectedly".to_owned());
            });
        }

        task.take();
        reset_failed_transfer_for_retry(&entry.cache);
    }

    let state = state.clone();
    let worker_entry = Arc::clone(&entry);
    *task = Some(tokio::spawn(async move {
        let result = fetch_file_to_cache(&state, &worker_entry).await;
        if worker_entry.cache.cancelled.load(Ordering::Acquire) {
            return;
        }
        match result {
            Ok(sha256) => worker_entry.cache.update(|progress| {
                progress.completed = true;
                progress.fetching = false;
                progress.paused = false;
                progress.verifying = false;
                progress.verified = true;
                progress.sha256 = Some(sha256);
            }),
            Err(error) => worker_entry.cache.update(|progress| {
                progress.completed = true;
                progress.fetching = false;
                progress.paused = false;
                progress.verifying = false;
                progress.verified = false;
                progress.error = Some(format!("{error:#}"));
            }),
        }
        schedule_cache_cleanup(Arc::clone(&worker_entry.cache));
    }));
}

fn reset_failed_transfer_for_retry(cache: &TransferCache) {
    // Invalidate response streams from the failed attempt. Previously completed
    // ranges stay recorded, but their saved chunk digests must match the retry.
    {
        let _served_ranges = cache
            .served_ranges
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        cache.generation.fetch_add(1, Ordering::AcqRel);
    }
    for chunk in &cache.chunks {
        chunk.store(CHUNK_PENDING, Ordering::Release);
    }
    cache
        .chunk_digests
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .fill(None);
    // Keep previously delivered byte ranges and their digest snapshots. The
    // external downloader may already have those bytes; the new Telegram
    // attempt must prove that every previously delivered chunk is identical.
    cache.stop_workers.store(false, Ordering::Release);
    cache.manual_paused.store(false, Ordering::Release);
    cache.touch_request_activity();
    cache.update(|progress| {
        progress.fetching = false;
        progress.paused = false;
        progress.verifying = false;
        progress.verified = false;
        progress.completed = false;
        progress.bytes_downloaded = 0;
        // bytes_served is cumulative across attempts because those bytes were
        // already handed to the external downloader in an earlier attempt.
        progress.sha256 = None;
        progress.error = None;
    });
}

async fn fetch_file_to_cache(state: &DownloadState, entry: &DownloadEntry) -> Result<String> {
    if entry.cache.cancelled.load(Ordering::Acquire) {
        return Ok(String::new());
    }
    entry.cache.update(|progress| {
        progress.fetching = true;
        progress.paused = false;
    });

    let document = Arc::new(
        telegram::get_document(&state.client, state.peer.clone(), entry.message_id)
            .await
            .with_context(|| format!("Could not retrieve Telegram document {}", entry.message_id))?,
    );
    let actual_document_size = document.size().unwrap_or_default() as u64;
    if actual_document_size != entry.size {
        bail!(
            "Telegram document size changed: search metadata says {} bytes, fetched document says {} bytes",
            entry.size,
            actual_document_size
        );
    }
    if entry.cache.cancelled.load(Ordering::Acquire) {
        return Ok(String::new());
    }

    let cache_file = tokio::fs::OpenOptions::new()
        .write(true)
        .read(true)
        .open(&entry.cache.path)
        .await
        .with_context(|| format!("Could not open cache file {}", entry.cache.path.display()))?;
    let cache_file = Arc::new(AsyncMutex::new(cache_file));
    let chunk_total = entry.cache.chunks.len();
    let worker_count = state.workers_per_file.min(chunk_total).max(1);
    // Keep one chunk per assignment for short files so every worker can be
    // active; use larger batches only when there is enough work for all workers.
    let batch_size = recommended_batch_size(chunk_total, worker_count);
    let next_chunk = Arc::new(AtomicUsize::new(0));
    let mut workers = JoinSet::new();

    for _ in 0..worker_count {
        let client = state.client.clone();
        let document = Arc::clone(&document);
        let cache = Arc::clone(&entry.cache);
        let cache_file = Arc::clone(&cache_file);
        let request_slots = Arc::clone(&state.telegram_request_slots);
        let next_chunk = Arc::clone(&next_chunk);
        workers.spawn(async move {
            download_chunk_worker(
                client,
                document,
                cache,
                cache_file,
                request_slots,
                next_chunk,
                chunk_total,
                batch_size,
            )
            .await
        });
    }

    let mut first_error: Option<anyhow::Error> = None;
    while let Some(joined) = workers.join_next().await {
        match joined {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
                entry.cache.stop_workers.store(true, Ordering::Release);
                entry.cache.notify.notify_waiters();
            }
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(anyhow::anyhow!("Telegram download worker failed: {error}"));
                }
                entry.cache.stop_workers.store(true, Ordering::Release);
                entry.cache.notify.notify_waiters();
            }
        }
    }

    if entry.cache.cancelled.load(Ordering::Acquire) {
        return Ok(String::new());
    }
    if let Some(error) = first_error {
        return Err(error);
    }

    let downloaded = entry.cache.progress.borrow().bytes_downloaded;
    if downloaded != entry.size {
        bail!(
            "Telegram chunk download ended early: received {} of {} bytes",
            downloaded,
            entry.size
        );
    }
    if !entry.cache.all_chunks_complete() {
        let completed = entry
            .cache
            .chunks
            .iter()
            .filter(|chunk| chunk.load(Ordering::Acquire) == CHUNK_COMPLETE)
            .count();
        bail!(
            "Telegram download is incomplete: only {completed} of {} chunks are marked complete",
            entry.cache.chunks.len()
        );
    }

    entry.cache.update(|progress| {
        progress.fetching = false;
        progress.verifying = true;
    });

    {
        let file = cache_file.lock().await;
        file.sync_all()
            .await
            .context("Could not flush the completed download cache to disk")?;
        let metadata = file
            .metadata()
            .await
            .context("Could not inspect the completed download cache")?;
        if metadata.len() != entry.size {
            bail!(
                "Download cache has an unexpected length: expected {} bytes, found {} bytes",
                entry.size,
                metadata.len()
            );
        }
    }

    verify_cache_file(&entry.cache, &cache_file).await
}

async fn verify_cache_file(
    cache: &TransferCache,
    cache_file: &Arc<AsyncMutex<File>>,
) -> Result<String> {
    let expected_digests = cache
        .chunk_digests
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    if expected_digests.len() != cache.chunks.len()
        || expected_digests.iter().any(Option::is_none)
    {
        bail!("Download integrity check failed: one or more chunks have no recorded digest");
    }

    let mut file = cache_file.lock().await;
    file.seek(std::io::SeekFrom::Start(0))
        .await
        .context("Could not rewind the download cache for integrity verification")?;

    let mut whole_file_hasher = Sha256::new();
    let mut buffer = vec![0u8; TELEGRAM_CHUNK_SIZE as usize];
    let mut verified_bytes = 0u64;

    for (index, expected_digest) in expected_digests.iter().enumerate() {
        let offset = index as u64 * TELEGRAM_CHUNK_SIZE;
        let expected_len = min(TELEGRAM_CHUNK_SIZE, cache.size.saturating_sub(offset)) as usize;
        file.read_exact(&mut buffer[..expected_len])
            .await
            .with_context(|| format!("Could not read cache chunk {} during integrity verification", index + 1))?;

        let actual_digest: [u8; 32] = Sha256::digest(&buffer[..expected_len]).into();
        if expected_digest.as_ref() != Some(&actual_digest) {
            bail!("Download integrity check failed for chunk {}", index + 1);
        }

        whole_file_hasher.update(&buffer[..expected_len]);
        verified_bytes = verified_bytes.saturating_add(expected_len as u64);
    }

    if verified_bytes != cache.size {
        bail!(
            "Download integrity check read {} bytes, expected {} bytes",
            verified_bytes,
            cache.size
        );
    }

    let digest = whole_file_hasher.finalize();
    let mut hash = String::with_capacity(digest.len() * 2);
    for &byte in digest.iter() {
        hash.push(b"0123456789abcdef"[(byte >> 4) as usize] as char);
        hash.push(b"0123456789abcdef"[(byte & 0x0f) as usize] as char);
    }
    Ok(hash)
}

async fn download_chunk_worker(
    client: Client,
    document: Arc<grammers_client::media::Document>,
    cache: Arc<TransferCache>,
    cache_file: Arc<AsyncMutex<File>>,
    request_slots: Arc<Semaphore>,
    next_chunk: Arc<AtomicUsize>,
    chunk_total: usize,
    batch_size: usize,
) -> Result<()> {
    let _active_worker = ActiveWorkerGuard::new(Arc::clone(&cache));

    loop {
        if cache.cancelled.load(Ordering::Acquire)
            || cache.stop_workers.load(Ordering::Acquire)
        {
            return Ok(());
        }
        if !wait_until_download_is_active(&cache).await {
            return Ok(());
        }

        // Claim a small contiguous batch. This amortizes DownloadIter setup
        // across several chunks while still letting faster workers claim more
        // work dynamically instead of being stuck with one large fixed range.
        let batch_start = next_chunk.fetch_add(batch_size, Ordering::Relaxed);
        let Some(batch_end) = chunk_batch_end(chunk_total, batch_start, batch_size) else {
            return Ok(());
        };

        let mut chunk_index = batch_start;
        let mut download = client
            .iter_download(document.as_ref())
            .chunk_size(TELEGRAM_CHUNK_SIZE as i32)
            .skip_chunks(i32::try_from(batch_start).context("File has too many chunks")?);

        while chunk_index < batch_end {
            if cache.cancelled.load(Ordering::Acquire)
                || cache.stop_workers.load(Ordering::Acquire)
            {
                return Ok(());
            }
            if !wait_until_download_is_active(&cache).await {
                return Ok(());
            }

            if let Some(chunk_state) = cache.chunks.get(chunk_index) {
                chunk_state.store(CHUNK_IN_PROGRESS, Ordering::Release);
            }

            let offset = chunk_index as u64 * TELEGRAM_CHUNK_SIZE;
            let expected_len = min(TELEGRAM_CHUNK_SIZE, cache.size.saturating_sub(offset)) as usize;
            let mut last_error: Option<anyhow::Error> = None;
            let mut chunk_data: Option<Vec<u8>> = None;

            for attempt in 0..MAX_CHUNK_RETRIES {
                if cache.cancelled.load(Ordering::Acquire)
                    || cache.stop_workers.load(Ordering::Acquire)
                {
                    return Ok(());
                }

                let request_result = {
                    let _request_slot = loop {
                        if cache.cancelled.load(Ordering::Acquire)
                            || cache.stop_workers.load(Ordering::Acquire)
                        {
                            return Ok(());
                        }
                        if !wait_until_download_is_active(&cache).await {
                            return Ok(());
                        }

                        let permit = tokio::select! {
                            permit = Arc::clone(&request_slots).acquire_owned() => {
                                permit.context("Telegram request queue was closed")?
                            }
                            _ = cache.notify.notified() => {
                                continue;
                            }
                        };

                        if cache.cancelled.load(Ordering::Acquire)
                            || cache.stop_workers.load(Ordering::Acquire)
                        {
                            drop(permit);
                            return Ok(());
                        }

                        let idle_for = cache
                            .last_request_activity
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .elapsed();
                        let manually_paused = cache.manual_paused.load(Ordering::Acquire);
                        if has_recent_http_demand(idle_for, manually_paused) {
                            break permit;
                        }
                        drop(permit);
                    };

                    let _telegram_request_guard =
                        ActiveTelegramRequestGuard::new(Arc::clone(&cache));
                    download.next().await
                };

                match request_result {
                    Ok(Some(bytes)) if bytes.len() == expected_len => {
                        chunk_data = Some(bytes);
                        break;
                    }
                    Ok(Some(bytes)) => {
                        last_error = Some(anyhow::anyhow!(
                            "Telegram returned an unexpected chunk size at offset {offset}: expected {expected_len}, received {}",
                            bytes.len()
                        ));
                    }
                    Ok(None) => {
                        last_error = Some(anyhow::anyhow!(
                            "Telegram returned an empty chunk at offset {offset}"
                        ));
                    }
                    Err(error) => {
                        last_error = Some(anyhow::anyhow!(
                            "Telegram request failed at offset {offset}: {error}"
                        ));
                    }
                }

                if attempt + 1 < MAX_CHUNK_RETRIES {
                    let delay = retry_delay(last_error.as_ref(), attempt);
                    tokio::select! {
                        _ = time::sleep(delay) => {},
                        _ = cache.notify.notified() => {
                            if cache.cancelled.load(Ordering::Acquire)
                                || cache.stop_workers.load(Ordering::Acquire)
                            {
                                return Ok(());
                            }
                        }
                    }

                    // A failed DownloadIter may have advanced internally.
                    // Restart precisely at this chunk before retrying it.
                    download = client
                        .iter_download(document.as_ref())
                        .chunk_size(TELEGRAM_CHUNK_SIZE as i32)
                        .skip_chunks(i32::try_from(chunk_index).context("File has too many chunks")?);
                }
            }

            let Some(bytes) = chunk_data else {
                if let Some(chunk_state) = cache.chunks.get(chunk_index) {
                    chunk_state.store(CHUNK_PENDING, Ordering::Release);
                }
                cache.stop_workers.store(true, Ordering::Release);
                cache.notify.notify_waiters();
                return Err(last_error.unwrap_or_else(|| {
                    anyhow::anyhow!("Could not download file chunk at offset {offset}")
                }));
            };

            if cache.cancelled.load(Ordering::Acquire) {
                return Ok(());
            }

            let chunk_digest: [u8; 32] = Sha256::digest(&bytes).into();
            if let Some(previous_digest) = cache.delivered_chunk_digest(chunk_index) {
                if previous_digest != chunk_digest {
                    bail!(
                        "Telegram file content changed during retry in chunk {}; previously delivered bytes cannot be safely resumed. Remove the partial output and start a fresh download",
                        chunk_index + 1
                    );
                }
            }
            {
                let mut file = cache_file.lock().await;
                file.seek(std::io::SeekFrom::Start(offset))
                    .await
                    .context("Could not seek to the Telegram chunk position in the cache")?;
                file.write_all(&bytes)
                    .await
                    .context("Could not write Telegram chunk to the local cache")?;
                file.flush()
                    .await
                    .context("Could not flush a Telegram chunk to the local cache")?;

                // Do not expose a chunk to an HTTP client until the bytes can be
                // read back from disk and match the received Telegram payload.
                file.seek(std::io::SeekFrom::Start(offset))
                    .await
                    .context("Could not rewind a cache chunk for readback verification")?;
                let mut readback = vec![0u8; expected_len];
                file.read_exact(&mut readback)
                    .await
                    .context("Could not read back a written Telegram chunk")?;
                let readback_digest: [u8; 32] = Sha256::digest(&readback).into();
                if readback_digest != chunk_digest {
                    bail!("Download cache readback verification failed for chunk {}", chunk_index + 1);
                }
            }

            if let Some(saved_digest) = cache
                .chunk_digests
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get_mut(chunk_index)
            {
                *saved_digest = Some(chunk_digest);
            }

            if let Some(chunk_state) = cache.chunks.get(chunk_index) {
                chunk_state.store(CHUNK_COMPLETE, Ordering::Release);
            }
            cache.update(|progress| {
                progress.bytes_downloaded = progress
                    .bytes_downloaded
                    .saturating_add(bytes.len() as u64);
            });

            chunk_index += 1;
        }
    }
}

fn recommended_batch_size(total_chunks: usize, worker_count: usize) -> usize {
    if total_chunks < worker_count.saturating_mul(TELEGRAM_CHUNK_BATCH_SIZE) {
        1
    } else {
        TELEGRAM_CHUNK_BATCH_SIZE
    }
}

fn chunk_batch_end(total_chunks: usize, batch_start: usize, batch_size: usize) -> Option<usize> {
    if batch_size == 0 || batch_start >= total_chunks {
        return None;
    }
    Some(batch_start.saturating_add(batch_size).min(total_chunks))
}

fn has_recent_http_demand(idle_for: Duration, manually_paused: bool) -> bool {
    !manually_paused && idle_for < IDLE_PAUSE_AFTER
}

async fn wait_until_download_is_active(cache: &TransferCache) -> bool {
    loop {
        if cache.cancelled.load(Ordering::Acquire)
            || cache.stop_workers.load(Ordering::Acquire)
        {
            return false;
        }

        let snapshot = cache.progress.borrow().clone();
        let idle_for = cache
            .last_request_activity
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .elapsed();
        let manually_paused = cache.manual_paused.load(Ordering::Acquire);
        // An HTTP request may remain open while a download manager is paused.
        // Only recent body polling counts as demand; active_requests is retained
        // for cancellation and cleanup bookkeeping, not for auto-resume.
        let demand_is_active = has_recent_http_demand(idle_for, manually_paused);

        if demand_is_active {
            if snapshot.paused {
                cache.update(|progress| progress.paused = false);
            }
            return true;
        }

        if !snapshot.paused {
            cache.update(|progress| progress.paused = true);
        }

        let notified = cache.notify.notified();
        tokio::select! {
            _ = notified => {},
            _ = time::sleep(Duration::from_millis(250)) => {},
        }
    }
}

fn add_download_headers(
    headers: &mut HeaderMap,
    filename: &str,
    content_type: &str,
    content_length: u64,
) {
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));

    if let Ok(value) = content_length.to_string().parse::<HeaderValue>() {
        headers.insert(header::CONTENT_LENGTH, value);
    }
    if let Ok(value) = content_type.parse::<HeaderValue>() {
        headers.insert(header::CONTENT_TYPE, value);
    }

    let encoded = utf8_percent_encode(filename, NON_ALPHANUMERIC).to_string();
    let disposition = format!("attachment; filename=\"download\"; filename*=UTF-8''{encoded}");
    if let Ok(value) = disposition.parse::<HeaderValue>() {
        headers.insert(header::CONTENT_DISPOSITION, value);
    }
}

fn select_http_range(header_value: &str, size: u64) -> Result<Option<ByteRange>, ()> {
    let Some((unit, ranges)) = header_value.split_once('=') else {
        return Err(());
    };
    if !unit.trim().eq_ignore_ascii_case("bytes") || ranges.contains(',') {
        // Unknown range units and unsupported multi-range requests are ignored.
        return Ok(None);
    }
    let normalized = format!("bytes={}", ranges.trim());
    parse_range(&normalized, size).map(Some).ok_or(())
}

fn parse_range(header_value: &str, size: u64) -> Option<ByteRange> {
    let value = header_value.strip_prefix("bytes=")?;
    if value.contains(',') || size == 0 {
        return None;
    }

    let (start_text, end_text) = value.split_once('-')?;

    if start_text.is_empty() {
        let suffix_length: u64 = end_text.parse().ok()?;
        if suffix_length == 0 {
            return None;
        }
        let start = size.saturating_sub(suffix_length);
        return Some(ByteRange { start, end: size - 1 });
    }

    let start: u64 = start_text.parse().ok()?;
    if start >= size {
        return None;
    }

    let end = if end_text.is_empty() {
        size - 1
    } else {
        end_text.parse::<u64>().ok()?.min(size - 1)
    };

    if end < start {
        return None;
    }

    Some(ByteRange { start, end })
}

fn range_not_satisfiable(size: u64) -> Response<Body> {
    let mut response = StatusCode::RANGE_NOT_SATISFIABLE.into_response();
    let value = format!("bytes */{size}");
    if let Ok(value) = value.parse::<HeaderValue>() {
        response.headers_mut().insert(header::CONTENT_RANGE, value);
    }
    response
}

fn safe_filename(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|character| {
            if character.is_control() || matches!(character, '/' | '\\' | '\0') {
                '_'
            } else {
                character
            }
        })
        .collect();

    let trimmed = cleaned.trim().trim_matches('.');
    if trimmed.is_empty() || trimmed == ".." {
        "telegram-file".to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn status_line(entry: &DownloadEntry, download_speed: f64) -> String {
    let progress = entry.cache.progress.borrow().clone();
    let percentage = if entry.size == 0 {
        0
    } else {
        ((progress.bytes_downloaded.saturating_mul(100) / entry.size).min(100)) as usize
    };
    let filled = percentage * 8 / 100;
    let bar = format!("{}{}", "#".repeat(filled), ".".repeat(8 - filled));

    let state = entry_state(entry, &progress);

    format!(
        "[{bar}] {percentage:>3}% {}/{} | {state} | Telegram {} | Sent {} | {}",
        format_size_compact(progress.bytes_downloaded),
        format_size_compact(entry.size),
        format_rate_compact(download_speed),
        format_size_compact(progress.bytes_served),
        terminal_safe_text(&entry.file_name),
    )
}

fn progress_state(progress: &TransferProgress) -> &'static str {
    if progress.error.is_some() {
        "Failed"
    } else if progress.cancelled {
        "Cancelled"
    } else if progress.verifying {
        "Checking"
    } else if progress.paused {
        "Paused"
    } else if progress.fetching {
        "Downloading"
    } else {
        "Waiting"
    }
}

fn entry_state(entry: &DownloadEntry, progress: &TransferProgress) -> &'static str {
    if progress.error.is_some() || progress.cancelled {
        return progress_state(progress);
    }

    if progress.completed && progress.verified {
        if entry.cache.has_been_fully_served() {
            "Completed"
        } else if progress.bytes_served > 0 {
            "Delivering"
        } else {
            "Ready"
        }
    } else {
        progress_state(progress)
    }
}

fn dashboard_group_size(file_count: usize) -> usize {
    match file_count {
        0..=49 => 1,
        50..=100 => 5,
        101..=500 => 10,
        501..=1000 => 50,
        _ => 100,
    }
}

fn dashboard_group_line(
    entries: &[Arc<DownloadEntry>],
    first_index: usize,
    download_speeds: &[f64],
    served_speeds: &[f64],
) -> String {
    let mut total_size = 0u64;
    let mut total_downloaded = 0u64;
    let mut download_speed = 0.0;
    let mut served_speed = 0.0;
    let mut counts = [0usize; 9];

    for (offset, entry) in entries.iter().enumerate() {
        let progress = entry.cache.progress.borrow().clone();
        total_size = total_size.saturating_add(entry.size);
        total_downloaded = total_downloaded.saturating_add(progress.bytes_downloaded.min(entry.size));
        download_speed += download_speeds.get(first_index + offset).copied().unwrap_or_default();
        served_speed += served_speeds.get(first_index + offset).copied().unwrap_or_default();

        let bucket = match entry_state(entry, &progress) {
            "Completed" => 0,
            "Delivering" => 1,
            "Ready" => 2,
            "Downloading" => 3,
            "Paused" => 4,
            "Waiting" => 5,
            "Checking" => 6,
            "Failed" => 7,
            "Cancelled" => 8,
            _ => unreachable!("entry_state returned an unsupported dashboard state"),
        };
        counts[bucket] += 1;
    }

    let percentage = if total_size == 0 {
        0
    } else {
        (total_downloaded.saturating_mul(100) / total_size).min(100) as usize
    };
    let filled = percentage * 8 / 100;
    let bar = format!("{}{}", "#".repeat(filled), ".".repeat(8 - filled));
    let last_index = first_index + entries.len();
    let mut summary = Vec::new();
    for (label, count) in [
        ("Completed", counts[0]),
        ("Delivering", counts[1]),
        ("Ready", counts[2]),
        ("Downloading", counts[3]),
        ("Paused", counts[4]),
        ("Waiting", counts[5]),
        ("Checking", counts[6]),
        ("Failed", counts[7]),
        ("Cancelled", counts[8]),
    ] {
        if count > 0 {
            summary.push(format!("{count} {label}"));
        }
    }

    format!(
        "Files {:03}-{:03} [{bar}] {:>3}% {}/{} | {} | Telegram {} | Sent {}",
        first_index + 1,
        last_index,
        percentage,
        format_size_compact(total_downloaded),
        format_size_compact(total_size),
        summary.join(" "),
        format_rate_compact(download_speed),
        format_rate_compact(served_speed),
    )
}

async fn status_dashboard(
    entries: Vec<Arc<DownloadEntry>>,
    mut shutdown: watch::Receiver<bool>,
) {
    // Avoid emitting periodic progress output when stdout is redirected or captured.
    if !io::stdout().is_terminal() || entries.is_empty() {
        return;
    }

    let mut interval = time::interval(Duration::from_secs(1));
    let mut previous_downloaded = entries
        .iter()
        .map(|entry| entry.cache.progress.borrow().bytes_downloaded)
        .collect::<Vec<_>>();
    let mut previous_served = entries
        .iter()
        .map(|entry| entry.cache.progress.borrow().bytes_served)
        .collect::<Vec<_>>();
    let mut previous_at = Instant::now();
    let mut previous_rows = 0usize;

    loop {
        let stopping = tokio::select! {
            _ = interval.tick() => false,
            changed = shutdown.changed() => changed.is_err() || *shutdown.borrow(),
        };

        let now = Instant::now();
        let elapsed = now.duration_since(previous_at).as_secs_f64().max(0.001);
        let columns = terminal_columns().saturating_sub(1).max(20);
        let mut download_speeds = vec![0.0; entries.len()];
        let mut served_speeds = vec![0.0; entries.len()];
        let mut total_size = 0u64;
        let mut total_downloaded = 0u64;
        let mut total_done = 0usize;
        let mut total_error = 0usize;
        let mut total_paused = 0usize;
        let mut total_fetching = 0usize;
        let mut total_checking = 0usize;
        let mut total_delivering = 0usize;
        let mut total_telegram_speed = 0.0;
        let mut total_http_speed = 0.0;

        for (index, entry) in entries.iter().enumerate() {
            let progress = entry.cache.progress.borrow().clone();
            download_speeds[index] = progress
                .bytes_downloaded
                .saturating_sub(previous_downloaded[index]) as f64
                / elapsed;
            served_speeds[index] = progress
                .bytes_served
                .saturating_sub(previous_served[index]) as f64
                / elapsed;
            previous_downloaded[index] = progress.bytes_downloaded;
            previous_served[index] = progress.bytes_served;

            total_size = total_size.saturating_add(entry.size);
            total_downloaded = total_downloaded.saturating_add(progress.bytes_downloaded.min(entry.size));
            total_telegram_speed += download_speeds[index];
            total_http_speed += served_speeds[index];
            match entry_state(entry, &progress) {
                "Completed" => total_done += 1,
                "Failed" | "Cancelled" => total_error += 1,
                "Paused" => total_paused += 1,
                "Downloading" => total_fetching += 1,
                "Checking" => total_checking += 1,
                "Delivering" => total_delivering += 1,
                _ => {}
            }
        }

        let total_percentage = if total_size == 0 {
            0
        } else {
            (total_downloaded.saturating_mul(100) / total_size).min(100)
        };
        let mut rows = Vec::new();
        rows.push(format!(
            "TeliFetch | Files: {} | Completed: {} | Downloading: {} | Checking: {} | Sending: {} | Paused: {} | Failed/Cancelled: {}",
            entries.len(),
            total_done,
            total_fetching,
            total_checking,
            total_delivering,
            total_paused,
            total_error,
        ));
        rows.push(format!(
            "Total: {} | Downloaded: {} | Remaining: {} | Progress: {}% | Telegram: {} | Sent: {}",
            format_size_compact(total_size),
            format_size_compact(total_downloaded),
            format_size_compact(total_size.saturating_sub(total_downloaded)),
            total_percentage,
            format_rate_compact(total_telegram_speed),
            format_rate_compact(total_http_speed),
        ));

        let group_size = dashboard_group_size(entries.len());
        for start in (0..entries.len()).step_by(group_size) {
            let end = (start + group_size).min(entries.len());
            let group = &entries[start..end];
            if group_size == 1 {
                rows.push(status_line(&group[0], download_speeds[start]));
            } else {
                rows.push(dashboard_group_line(
                    group,
                    start,
                    &download_speeds,
                    &served_speeds,
                ));
            }
        }

        let rows = rows
            .iter()
            .flat_map(|row| wrap_display_line(row, columns))
            .collect::<Vec<_>>();
        let mut output = String::new();

        // The dashboard may occupy multiple physical terminal rows per logical row.
        // Clear the old block before drawing the newly wrapped rows.
        if previous_rows > 0 {
            for _ in 0..previous_rows {
                output.push_str("\r\x1b[2K\n");
            }
            output.push_str(&format!("\x1b[{previous_rows}A\r"));
        }

        for row in &rows {
            output.push_str("\r\x1b[2K");
            output.push_str(row);
            output.push('\n');
        }

        if !rows.is_empty() {
            output.push_str(&format!("\x1b[{}A\r", rows.len()));
            if stopping {
                output.push_str(&format!("\x1b[{}B\r", rows.len()));
            }
        }

        print!("{output}");
        let _ = io::stdout().flush();
        previous_at = now;
        previous_rows = rows.len();

        if stopping {
            break;
        }
    }
}

fn terminal_safe_text(value: &str) -> String {
    let mut safe = String::with_capacity(value.len());
    for character in value.chars() {
        if character.is_control() {
            safe.extend(character.escape_default());
        } else {
            safe.push(character);
        }
    }
    safe
}

fn wrap_display_line(line: &str, max_columns: usize) -> Vec<String> {
    let max_columns = max_columns.max(1);
    let mut rows = Vec::new();
    let mut current = String::new();
    let mut current_width = 0usize;

    for character in line.chars() {
        let character_width = UnicodeWidthChar::width(character).unwrap_or(0);
        if !current.is_empty() && current_width + character_width > max_columns {
            rows.push(std::mem::take(&mut current));
            current_width = 0;
        }
        current.push(character);
        current_width += character_width;
    }

    if !current.is_empty() || rows.is_empty() {
        rows.push(current);
    }
    rows
}

fn terminal_columns() -> usize {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        let stdout = io::stdout();
        let mut size: libc::winsize = unsafe { std::mem::zeroed() };
        let result = unsafe { libc::ioctl(stdout.as_raw_fd(), libc::TIOCGWINSZ, &mut size) };
        if result == 0 && size.ws_col > 0 {
            return size.ws_col as usize;
        }
    }

    std::env::var("COLUMNS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(100)
}


#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CacheCleanupDecision {
    NotIdle,
    NotReady,
    AlreadyClaimed,
    Claimed,
}

// Keep the std::sync::MutexGuard entirely inside this synchronous helper.
// A guard must never become part of the future passed to tokio::spawn,
// because MutexGuard is not Send on this platform/toolchain.
fn claim_cache_cleanup_if_idle(cache: &TransferCache) -> CacheCleanupDecision {
    let last_activity = cache
        .last_request_activity
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    if last_activity.elapsed() < CACHE_CLEANUP_IDLE {
        return CacheCleanupDecision::NotIdle;
    }
    if !cache.is_ready_for_cache_cleanup() {
        return CacheCleanupDecision::NotReady;
    }

    match cache.cache_cleanup_started.compare_exchange(
        false,
        true,
        Ordering::AcqRel,
        Ordering::Acquire,
    ) {
        Ok(_) => CacheCleanupDecision::Claimed,
        Err(_) => CacheCleanupDecision::AlreadyClaimed,
    }
}

fn schedule_cache_cleanup(cache: Arc<TransferCache>) {
    if !cache.is_ready_for_cache_cleanup()
        || cache.cache_cleanup_scheduled.swap(true, Ordering::AcqRel)
    {
        return;
    }

    tokio::spawn(async move {
        loop {
            if cache.cache_removed.load(Ordering::Acquire)
                || cache.cache_cleanup_started.load(Ordering::Acquire)
                || !cache.is_ready_for_cache_cleanup()
            {
                break;
            }

            // The coverage map is updated for every byte slice emitted to the
            // HTTP body, including slices from a Range later abandoned by XDM.
            // Once the union covers the complete verified file, an outstanding
            // duplicate/overlap body is not required for file completeness.
            // Require a quiet body-poll window before unlinking the cache.
            let notified = cache.notify.notified();
            let idle_for = cache
                .last_request_activity
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .elapsed();
            if idle_for < CACHE_CLEANUP_IDLE {
                tokio::select! {
                    _ = time::sleep(CACHE_CLEANUP_IDLE.saturating_sub(idle_for)) => {},
                    _ = notified => {},
                }
                continue;
            }

            // Serialize the final idle check with touch_request_activity(). The
            // synchronous helper owns and drops its MutexGuard before this async
            // task reaches any await point, keeping the spawned future Send.
            match claim_cache_cleanup_if_idle(&cache) {
                CacheCleanupDecision::NotIdle => continue,
                CacheCleanupDecision::NotReady
                | CacheCleanupDecision::AlreadyClaimed => break,
                CacheCleanupDecision::Claimed => {}
            }

            let mut attempt = 0u64;
            let removal_result: io::Result<()> = loop {
                match tokio::fs::remove_file(&cache.path).await {
                    Ok(()) => break Ok(()),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => break Ok(()),
                    Err(_) if attempt < 4 => {
                        attempt += 1;
                        time::sleep(Duration::from_millis(100 * attempt)).await;
                    }
                    Err(error) => break Err(error),
                }
            };

            match removal_result {
                Ok(()) => {
                    cache.cache_removed.store(true, Ordering::Release);
                }
                Err(error) => {
                    cache.cache_cleanup_started.store(false, Ordering::Release);
                    eprintln!("Warning: could not remove completed download cache; will retry: {error}");
                    // A transient filesystem error must not defer cleanup until
                    // application shutdown. Re-enter the quiet-window check.
                    time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            }
            break;
        }

        cache.cache_cleanup_scheduled.store(false, Ordering::Release);

        // A Retry can make the cache temporarily unverified while this task is
        // sleeping. If the new attempt completed just as this task was exiting,
        // re-check after clearing the scheduled flag so the completion event is
        // not lost to a compare-and-swap race.
        if !cache.cache_removed.load(Ordering::Acquire)
            && !cache.cache_cleanup_started.load(Ordering::Acquire)
            && cache.is_ready_for_cache_cleanup()
        {
            schedule_cache_cleanup(cache);
        }
    });
}

async fn cleanup_caches(state: &DownloadState) {
    let mut entries = Vec::new();
    let mut seen_message_ids = std::collections::HashSet::new();
    for entry in state.downloads.values() {
        if seen_message_ids.insert(entry.message_id) {
            entries.push(Arc::clone(entry));
        }
    }

    // Signal all transfers first, then abort their parent tasks together.
    // Dropping each parent's JoinSet aborts all child Telegram workers.
    let mut tasks = Vec::new();
    for entry in &entries {
        cancel_transfer(entry);
        if let Some(task) = entry
            .cache
            .task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            tasks.push(task);
        }
    }

    for task in &tasks {
        task.abort();
    }
    for task in tasks {
        let _ = task.await;
    }

    // Task cancellation is cooperative. Wait once for all worker guards to
    // drop, instead of waiting several seconds separately for every file.
    let deadline = Instant::now() + Duration::from_millis(150);
    loop {
        let active = entries.iter().any(|entry| {
            let progress = entry.cache.progress.borrow();
            progress.active_workers > 0 || progress.active_telegram_requests > 0
        });
        if !active || Instant::now() >= deadline {
            break;
        }
        time::sleep(Duration::from_millis(10)).await;
    }

    let mut removed = 0usize;
    for entry in &entries {
        match tokio::fs::remove_file(&entry.cache.path).await {
            Ok(()) => removed += 1,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => eprintln!(
                "Warning: could not remove temporary cache for '{}': {error}",
                entry.file_name
            ),
        }
    }

    if removed > 0 {
        println!("Removed {removed} temporary download cache file(s).");
    }
}


fn chunk_count(size: u64) -> usize {
    size.div_ceil(TELEGRAM_CHUNK_SIZE) as usize
}

fn retry_delay(error: Option<&anyhow::Error>, attempt: usize) -> Duration {
    if let Some(error) = error {
        let message = format!("{error:#}");
        for marker in ["FLOOD_WAIT_", "FLOOD_PREMIUM_WAIT_"] {
            if let Some((_, suffix)) = message.split_once(marker) {
                let digits: String = suffix
                    .chars()
                    .take_while(char::is_ascii_digit)
                    .collect();
                if let Ok(seconds) = digits.parse::<u64>() {
                    return Duration::from_secs(seconds.max(1));
                }
            }
        }
    }

    Duration::from_millis(300 * (1u64 << attempt.min(4)))
}

fn format_size_compact(bytes: u64) -> String {
    if bytes >= 1_073_741_824 {
        format!("{:.1}G", bytes as f64 / 1_073_741_824.0)
    } else if bytes >= 1_048_576 {
        format!("{:.0}M", bytes as f64 / 1_048_576.0)
    } else if bytes >= 1024 {
        format!("{:.0}K", bytes as f64 / 1024.0)
    } else {
        format!("{bytes}B")
    }
}

fn format_rate_compact(bytes_per_second: f64) -> String {
    if bytes_per_second >= 1_000_000.0 {
        format!("{:.1}M/s", bytes_per_second / 1_000_000.0)
    } else if bytes_per_second >= 1_000.0 {
        format!("{:.0}K/s", bytes_per_second / 1_000.0)
    } else {
        format!("{:.0}B/s", bytes_per_second)
    }
}

#[cfg(unix)]
async fn shutdown_signal() {
    let mut terminate = match tokio::signal::unix::signal(
        tokio::signal::unix::SignalKind::terminate(),
    ) {
        Ok(signal) => signal,
        Err(_) => {
            let _ = tokio::signal::ctrl_c().await;
            return;
        }
    };

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {},
        _ = terminate.recv() => {},
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::{
        ByteRange, DownloadEntry, TELEGRAM_CHUNK_SIZE, TransferCache, cancel_transfer,
        chunk_count, dashboard_group_size, format_rate_compact, format_size_compact,
        has_recent_http_demand, chunk_batch_end, chunk_wait_action, ChunkWaitAction, parse_range, recommended_batch_size,
        reset_failed_transfer_for_retry, select_http_range,
        retry_delay, safe_filename, status_line, terminal_safe_text, wrap_display_line,
        IDLE_PAUSE_AFTER, CACHE_CLEANUP_IDLE,
        MAX_CONCURRENT_TELEGRAM_REQUESTS, TELEGRAM_CHUNK_BATCH_SIZE,
    };
    use std::{sync::Arc, time::Duration};

    fn mark_cache_verified(cache: &TransferCache) {
        for chunk in &cache.chunks {
            chunk.store(super::CHUNK_COMPLETE, std::sync::atomic::Ordering::Release);
        }
        let mut digests = cache.chunk_digests.lock().unwrap();
        for digest in digests.iter_mut() {
            if digest.is_none() {
                *digest = Some([0; 32]);
            }
        }
        drop(digests);
        cache.update(|progress| {
            progress.completed = true;
            progress.verified = true;
            progress.bytes_downloaded = cache.size;
        });
    }

    #[test]
    fn completed_transfer_keeps_serving_chunks_that_are_already_complete() {
        // Regression for XDM/Motrix retries: Telegram may finish the whole
        // cache while an HTTP range still has more than one 64 KiB response
        // chunk to emit. Completion is an error only when the *current*
        // requested Telegram chunk is unavailable.
        assert_eq!(
            chunk_wait_action(true, true),
            ChunkWaitAction::Ready,
            "a completed transfer must not abort an already-complete HTTP chunk",
        );
        assert_eq!(chunk_wait_action(true, false), ChunkWaitAction::Ready);
        assert_eq!(chunk_wait_action(false, false), ChunkWaitAction::Wait);
        assert_eq!(chunk_wait_action(false, true), ChunkWaitAction::Failed);
    }

    #[test]
    fn dashboard_groups_many_files_without_pagination() {
        assert_eq!(dashboard_group_size(1), 1);
        assert_eq!(dashboard_group_size(49), 1);
        assert_eq!(dashboard_group_size(50), 5);
        assert_eq!(dashboard_group_size(100), 5);
        assert_eq!(dashboard_group_size(101), 10);
        assert_eq!(dashboard_group_size(500), 10);
        assert_eq!(dashboard_group_size(501), 50);
        assert_eq!(dashboard_group_size(1000), 50);
        assert_eq!(dashboard_group_size(1001), 100);
    }

    #[test]
    fn all_chunks_must_be_complete_before_transfer_verification() {
        let cache = TransferCache::new(TELEGRAM_CHUNK_SIZE + 1).unwrap();
        assert!(!cache.all_chunks_complete());
        cache.chunks[0].store(super::CHUNK_COMPLETE, std::sync::atomic::Ordering::Release);
        assert!(!cache.all_chunks_complete());
        cache.chunks[1].store(super::CHUNK_COMPLETE, std::sync::atomic::Ordering::Release);
        assert!(cache.all_chunks_complete());
    }

    #[test]
    fn delivered_ranges_merge_out_of_order_and_cover_the_file() {
        let cache = TransferCache::new(100).unwrap();
        cache.record_served_range(ByteRange { start: 50, end: 99 });
        assert!(!cache.has_been_fully_served());
        cache.record_served_range(ByteRange { start: 0, end: 24 });
        assert!(!cache.has_been_fully_served());
        cache.record_served_range(ByteRange { start: 25, end: 49 });
        assert!(cache.has_been_fully_served());
    }

    #[test]
    fn delivered_ranges_do_not_claim_missing_bytes() {
        let cache = TransferCache::new(100).unwrap();
        cache.record_served_range(ByteRange { start: 0, end: 48 });
        cache.record_served_range(ByteRange { start: 50, end: 99 });
        assert!(!cache.has_been_fully_served());
    }

    #[test]
    fn cache_cleanup_requires_the_exact_verified_telegram_size() {
        let cache = TransferCache::new(100).unwrap();
        cache.record_served_range(ByteRange { start: 0, end: 99 });
        for chunk in &cache.chunks {
            chunk.store(super::CHUNK_COMPLETE, std::sync::atomic::Ordering::Release);
        }
        cache.update(|progress| {
            progress.completed = true;
            progress.verified = true;
            progress.bytes_downloaded = 99;
        });
        assert!(!cache.is_ready_for_cache_cleanup());

        cache.update(|progress| progress.bytes_downloaded = 100);
        assert!(cache.is_ready_for_cache_cleanup());
    }

    #[test]
    fn cache_cleanup_requires_verified_unique_coverage_not_response_drop() {
        let cache = TransferCache::new(100).unwrap();
        cache.record_served_range(ByteRange { start: 0, end: 99 });

        assert!(!cache.is_ready_for_cache_cleanup());
        mark_cache_verified(&cache);
        // A downloader may retain a completed/duplicate body object. Once the
        // entire unique byte range has been emitted, that object is not a gate.
        cache.update(|progress| progress.active_requests = 7);
        assert!(cache.is_ready_for_cache_cleanup());

        cache.update(|progress| progress.cancelled = true);
        assert!(!cache.is_ready_for_cache_cleanup());
    }

    #[tokio::test]
    async fn cache_cleanup_uses_idle_window_not_http_response_drop() {
        use super::{ActiveRequestGuard, schedule_cache_cleanup};

        let cache = Arc::new(TransferCache::new(100).unwrap());
        let path = cache.path.clone();
        cache.record_served_range(ByteRange { start: 0, end: 99 });
        mark_cache_verified(&cache);
        cache.touch_request_activity();
        let generation = cache.generation.load(std::sync::atomic::Ordering::Acquire);
        let guard = ActiveRequestGuard::new(Arc::clone(&cache));
        assert_eq!(cache.progress.borrow().active_requests, 1);
        guard.finish_range(ByteRange { start: 0, end: 99 }, generation);
        assert_eq!(cache.progress.borrow().active_requests, 0);
        schedule_cache_cleanup(Arc::clone(&cache));

        // XDM-like behavior: the response body object can remain allocated
        // after its requested range is complete. finish_range has already
        // released the guard, so this must not block cache cleanup.
        tokio::time::sleep(CACHE_CLEANUP_IDLE + Duration::from_millis(150)).await;
        assert!(cache.cache_removed.load(std::sync::atomic::Ordering::Acquire));
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn partial_ranges_from_multiple_requests_complete_coverage_without_waiting_for_eof() {
        use super::{ActiveRequestGuard, schedule_cache_cleanup};

        let cache = Arc::new(TransferCache::new(100).unwrap());
        let path = cache.path.clone();
        mark_cache_verified(&cache);
        cache.touch_request_activity();

        // Keep a request guard alive to model an XDM response that has not
        // reached the end of its originally requested HTTP Range.
        let guard = ActiveRequestGuard::new(Arc::clone(&cache));
        cache.record_served_range(ByteRange { start: 0, end: 48 });
        schedule_cache_cleanup(Arc::clone(&cache));
        tokio::time::sleep(CACHE_CLEANUP_IDLE + Duration::from_millis(100)).await;
        assert!(path.exists());

        // Another response supplies the missing interval. The union now covers
        // the complete file, so a lingering response object is no longer a
        // reason to retain the cache pathname.
        cache.touch_request_activity();
        cache.record_served_range(ByteRange { start: 49, end: 99 });
        schedule_cache_cleanup(Arc::clone(&cache));
        tokio::time::timeout(CACHE_CLEANUP_IDLE + Duration::from_secs(1), async {
            while !cache.cache_removed.load(std::sync::atomic::Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("cache cleanup did not run after multi-request byte coverage completed");
        assert!(cache.progress.borrow().active_requests > 0);
        assert!(!path.exists());
        drop(guard);
    }

    #[tokio::test]
    async fn new_http_activity_restarts_the_cleanup_idle_window() {
        use super::schedule_cache_cleanup;

        let cache = Arc::new(TransferCache::new(100).unwrap());
        let path = cache.path.clone();
        cache.record_served_range(ByteRange { start: 0, end: 99 });
        mark_cache_verified(&cache);
        cache.touch_request_activity();
        schedule_cache_cleanup(Arc::clone(&cache));

        tokio::time::sleep(Duration::from_millis(1200)).await;
        cache.touch_request_activity();
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert!(!cache.cache_removed.load(std::sync::atomic::Ordering::Acquire));
        assert!(path.exists());

        tokio::time::timeout(CACHE_CLEANUP_IDLE + Duration::from_secs(1), async {
            while !cache.cache_removed.load(std::sync::atomic::Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("cache cleanup did not resume after the idle window");
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn completed_file_caches_are_removed_independently() {
        use super::schedule_cache_cleanup;

        let first = Arc::new(TransferCache::new(100).unwrap());
        let second = Arc::new(TransferCache::new(100).unwrap());
        let first_path = first.path.clone();
        let second_path = second.path.clone();

        for cache in [&first, &second] {
            cache.record_served_range(ByteRange { start: 0, end: 99 });
            mark_cache_verified(cache);
        }
        // A retained completed response object is not counted as an active
        // range; the final-range guard is released before its final body yield.
        schedule_cache_cleanup(Arc::clone(&first));
        schedule_cache_cleanup(Arc::clone(&second));

        tokio::time::timeout(CACHE_CLEANUP_IDLE + Duration::from_secs(1), async {
            while !first.cache_removed.load(std::sync::atomic::Ordering::Acquire)
                || !second.cache_removed.load(std::sync::atomic::Ordering::Acquire)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("per-file cache cleanup did not finish independently");

        assert!(!first_path.exists());
        assert!(!second_path.exists());
    }

    #[tokio::test]
    async fn incomplete_or_unverified_cache_is_not_removed() {
        use super::schedule_cache_cleanup;

        let cache = Arc::new(TransferCache::new(100).unwrap());
        let path = cache.path.clone();
        cache.record_served_range(ByteRange { start: 0, end: 48 });
        mark_cache_verified(&cache);

        schedule_cache_cleanup(Arc::clone(&cache));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(path.exists());
        assert!(!cache.cache_removed.load(std::sync::atomic::Ordering::Acquire));

        cache.record_served_range(ByteRange { start: 49, end: 99 });
        cache.update(|progress| progress.verified = false);
        schedule_cache_cleanup(Arc::clone(&cache));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(path.exists());
        assert!(!cache.cache_removed.load(std::sync::atomic::Ordering::Acquire));
    }

    #[tokio::test]
    async fn cache_readback_verification_checks_each_chunk_digest() {
        use super::verify_cache_file;
        use sha2::{Digest, Sha256};
        use tokio::io::AsyncWriteExt;
        use tokio::sync::Mutex as AsyncMutex;

        let cache = TransferCache::new(5).unwrap();
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .read(true)
            .open(&cache.path)
            .await
            .unwrap();
        let file = Arc::new(AsyncMutex::new(file));
        {
            let mut handle = file.lock().await;
            handle.write_all(b"hello").await.unwrap();
            handle.sync_all().await.unwrap();
        }
        let digest: [u8; 32] = Sha256::digest(b"hello").into();
        cache.chunk_digests.lock().unwrap()[0] = Some(digest);

        let whole_hash = verify_cache_file(&cache, &file).await.unwrap();
        assert_eq!(whole_hash, "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824");
    }

    #[tokio::test]
    async fn cache_readback_verification_rejects_modified_chunk_data() {
        use super::verify_cache_file;
        use sha2::{Digest, Sha256};
        use tokio::io::AsyncWriteExt;
        use tokio::sync::Mutex as AsyncMutex;

        let cache = TransferCache::new(5).unwrap();
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .read(true)
            .open(&cache.path)
            .await
            .unwrap();
        let file = Arc::new(AsyncMutex::new(file));
        {
            let mut handle = file.lock().await;
            handle.write_all(b"jello").await.unwrap();
            handle.sync_all().await.unwrap();
        }
        cache.chunk_digests.lock().unwrap()[0] = Some(Sha256::digest(b"hello").into());

        assert!(verify_cache_file(&cache, &file).await.is_err());
    }

    #[test]
    fn global_telegram_request_limit_is_independent_of_file_count() {
        // File-level concurrency is intentionally not limited in DownloadState.
        // Only the aggregate Telegram chunk-request count has a fixed ceiling.
        assert_eq!(MAX_CONCURRENT_TELEGRAM_REQUESTS, 16);
    }

    #[test]
    fn parses_open_ended_range() {
        assert_eq!(parse_range("bytes=100-", 1000), Some(ByteRange { start: 100, end: 999 }));
    }

    #[test]
    fn parses_suffix_range() {
        assert_eq!(parse_range("bytes=-100", 1000), Some(ByteRange { start: 900, end: 999 }));
    }

    #[test]
    fn clamps_range_end_to_file_size() {
        assert_eq!(parse_range("bytes=900-1200", 1000), Some(ByteRange { start: 900, end: 999 }));
    }

    #[test]
    fn rejects_invalid_and_unsatisfiable_single_ranges() {
        assert_eq!(parse_range("bytes=1000-1001", 1000), None);
        assert_eq!(parse_range("bytes=5-4", 1000), None);
    }

    #[test]
    fn unsupported_multi_ranges_fall_back_to_full_response() {
        assert_eq!(select_http_range("bytes=0-9,20-29", 100), Ok(None));
        assert_eq!(select_http_range("Bytes=0-9,20-29", 100), Ok(None));
        assert_eq!(select_http_range("items=0-9", 100), Ok(None));
        assert_eq!(select_http_range("bytes=0-9", 100), Ok(Some(ByteRange { start: 0, end: 9 })));
        assert_eq!(select_http_range("bytes=1000-1001", 100), Err(()));
    }

    #[test]
    fn retry_preserves_digest_for_partially_delivered_http_range() {
        use sha2::{Digest, Sha256};

        let cache = TransferCache::new(100).unwrap();
        let digest: [u8; 32] = Sha256::digest(b"verified chunk bytes").into();
        cache.chunk_digests.lock().unwrap()[0] = Some(digest);
        let generation = cache.generation.load(std::sync::atomic::Ordering::Acquire);

        // The enclosing HTTP range never completed, so there is no range
        // coverage to retain. The first yielded chunk still has to be protected.
        assert!(cache.record_delivered_chunk_digest_for_generation(0, generation));
        assert!(!cache.has_been_fully_served());

        reset_failed_transfer_for_retry(&cache);
        assert_eq!(cache.delivered_chunk_digest(0), Some(digest));
    }

    #[test]
    fn retry_preserves_delivered_coverage_and_invalidates_old_response_generation() {
        use sha2::{Digest, Sha256};

        let cache = TransferCache::new(100).unwrap();
        let delivered_digest: [u8; 32] = Sha256::digest(b"previous-chunk").into();
        cache.chunk_digests.lock().unwrap()[0] = Some(delivered_digest);
        cache.record_served_range(ByteRange { start: 0, end: 99 });
        cache.update(|progress| {
            progress.bytes_downloaded = 100;
            progress.bytes_served = 100;
            progress.verified = false;
        });
        let previous_generation = cache.generation.load(std::sync::atomic::Ordering::Acquire);

        reset_failed_transfer_for_retry(&cache);

        assert_eq!(cache.generation.load(std::sync::atomic::Ordering::Acquire), previous_generation + 1);
        assert!(cache.has_been_fully_served());
        assert_eq!(cache.delivered_chunk_digest(0), Some(delivered_digest));
        let progress = cache.progress.borrow().clone();
        assert_eq!(progress.bytes_downloaded, 0);
        assert_eq!(progress.bytes_served, 100);
        assert!(!progress.verified);
    }

    #[test]
    fn completed_or_removed_cache_is_unavailable_to_get_and_head() {
        let cache = TransferCache::new(100).unwrap();
        let mut progress = cache.progress.borrow().clone();
        assert!(!cache.is_unavailable(&progress));

        cache.cancelled.store(true, std::sync::atomic::Ordering::Release);
        assert!(cache.is_unavailable(&progress));
        cache.cancelled.store(false, std::sync::atomic::Ordering::Release);
        progress.cancelled = true;
        assert!(cache.is_unavailable(&progress));
        progress.cancelled = false;

        cache.cache_cleanup_started.store(true, std::sync::atomic::Ordering::Release);
        assert!(cache.is_unavailable(&progress));
        cache.cache_cleanup_started.store(false, std::sync::atomic::Ordering::Release);

        cache.cache_removed.store(true, std::sync::atomic::Ordering::Release);
        assert!(cache.is_unavailable(&progress));
    }

    #[test]
    fn sanitizes_path_separators() {
        assert_eq!(safe_filename("../../secret.zip"), "_.._secret.zip");
    }

    #[test]
    fn chunk_batches_cover_every_chunk_once() {
        let total = 17;
        let ranges = (0..)
            .map(|batch| batch * TELEGRAM_CHUNK_BATCH_SIZE)
            .map_while(|start| chunk_batch_end(total, start, TELEGRAM_CHUNK_BATCH_SIZE).map(|end| (start, end)))
            .collect::<Vec<_>>();
        let assigned = ranges
            .iter()
            .flat_map(|(start, end)| *start..*end)
            .collect::<Vec<_>>();

        assert_eq!(assigned, (0..total).collect::<Vec<_>>());
        assert!(ranges.iter().all(|(start, end)| *end - *start <= TELEGRAM_CHUNK_BATCH_SIZE));
    }

    #[test]
    fn short_files_use_single_chunk_batches_to_preserve_parallelism() {
        assert_eq!(recommended_batch_size(12, 4), 1);
        assert_eq!(recommended_batch_size(16, 4), 4);
        assert_eq!(recommended_batch_size(17, 16), 1);
    }

    #[test]
    fn chunk_batch_end_handles_final_partial_batch_and_empty_file() {
        assert_eq!(chunk_batch_end(10, 8, 4), Some(10));
        assert_eq!(chunk_batch_end(10, 10, 4), None);
        assert_eq!(chunk_batch_end(0, 0, 4), None);
        assert_eq!(chunk_batch_end(10, 0, 0), None);
        assert_eq!(chunk_batch_end(10, 0, 1), Some(1));
    }

    #[test]
    fn calculates_chunk_count_at_boundaries() {
        assert_eq!(chunk_count(1), 1);
        assert_eq!(chunk_count(TELEGRAM_CHUNK_SIZE), 1);
        assert_eq!(chunk_count(TELEGRAM_CHUNK_SIZE + 1), 2);
    }

    #[test]
    fn respects_telegram_flood_wait_errors() {
        let error = anyhow::anyhow!("RPC error: FLOOD_WAIT_17");
        assert_eq!(retry_delay(Some(&error), 0), std::time::Duration::from_secs(17));
    }

    #[test]
    fn uses_exponential_backoff_for_other_errors() {
        let error = anyhow::anyhow!("temporary network failure");
        assert_eq!(retry_delay(Some(&error), 0), std::time::Duration::from_millis(300));
        assert_eq!(retry_delay(Some(&error), 1), std::time::Duration::from_millis(600));
    }

    #[test]
    fn formats_compact_dashboard_values() {
        assert_eq!(format_size_compact(1_048_576), "1M");
        assert_eq!(format_size_compact(1024), "1K");
        assert_eq!(format_rate_compact(10_500_000.0), "10.5M/s");
    }

    #[test]
    fn renders_a_single_compact_status_row_for_a_file() {
        let cache = Arc::new(TransferCache::new(1024).unwrap());
        let file_name = "[@AniPlus] Jujutsu Kaisen - 720p هاردساب - Ep1.mkv";
        let entry = DownloadEntry {
            message_id: 1,
            file_name: file_name.to_owned(),
            size: 1024,
            cache,
        };

        let line = status_line(&entry, 10_500_000.0);
        assert!(!line.contains('\n'));
        assert!(line.contains("Waiting"));
        assert!(line.contains("Telegram 10.5M/s"));
        assert!(!line.contains("tg"));
        assert!(!line.contains("TX:"));
        assert!(line.contains(file_name));
        assert!(!line.contains('…'));
    }

    #[test]
    fn dashboard_distinguishes_ready_delivering_and_completed_files() {
        let cache = Arc::new(TransferCache::new(100).unwrap());
        let entry = DownloadEntry {
            message_id: 3,
            file_name: "status-test.bin".to_owned(),
            size: 100,
            cache: Arc::clone(&cache),
        };

        cache.update(|progress| {
            progress.completed = true;
            progress.verified = true;
        });
        assert!(status_line(&entry, 0.0).contains("Ready"));

        cache.update(|progress| progress.bytes_served = 50);
        assert!(status_line(&entry, 0.0).contains("Delivering"));

        cache.record_served_range(ByteRange { start: 0, end: 99 });
        assert!(status_line(&entry, 0.0).contains("Completed"));
    }

    #[test]
    fn wraps_long_status_rows_without_losing_filename_characters() {
        let value = "movie - 1080p هاردساب - episode 01.mkv";
        let rows = wrap_display_line(value, 12);
        assert!(rows.len() > 1);
        assert_eq!(rows.concat(), value);
    }

    #[test]
    fn escapes_terminal_control_characters_in_filenames() {
        let safe = terminal_safe_text("movie\n\x1b[31m.mkv");
        assert!(!safe.contains('\n'));
        assert!(!safe.contains('\x1b'));
        assert!(safe.contains("\\n"));
    }

    #[test]
    fn cancellation_keeps_cache_until_cleanup_runs() {
        let cache = Arc::new(TransferCache::new(1024).unwrap());
        let cache_path = cache.path.clone();
        let entry = DownloadEntry {
            message_id: 2,
            file_name: "cancelled-file.bin".to_owned(),
            size: 1024,
            cache: Arc::clone(&cache),
        };

        cancel_transfer(&entry);

        assert!(cache_path.exists());
        assert!(cache.progress.borrow().cancelled);
    }

    #[test]
    fn an_open_but_idle_http_request_does_not_count_as_download_demand() {
        // The number of open HTTP requests is intentionally not an input to
        // this policy: a paused manager may keep its response connection open.
        assert!(!has_recent_http_demand(IDLE_PAUSE_AFTER + Duration::from_millis(1), false));
    }

    #[test]
    fn recent_http_body_polling_counts_as_download_demand() {
        assert!(has_recent_http_demand(Duration::from_millis(100), false));
    }

    #[test]
    fn manual_pause_overrides_recent_http_body_polling() {
        assert!(!has_recent_http_demand(Duration::from_millis(100), true));
    }
}
