use std::{
    cmp::min,
    collections::HashMap,
    io::{self, IsTerminal, Write},
    net::SocketAddr,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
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
    cache_cleanup_started: AtomicBool,
    cache_removed: AtomicBool,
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
            cache_cleanup_started: AtomicBool::new(false),
            cache_removed: AtomicBool::new(false),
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

    fn record_served_range(&self, range: ByteRange) {
        let mut ranges = self
            .served_ranges
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        ranges.push(range);
        ranges.sort_unstable_by_key(|item| item.start);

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
        let progress = self.progress.borrow();
        progress.verified
            && !progress.cancelled
            && progress.active_requests == 0
            && self.has_been_fully_served()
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
        // Track the lifetime for cancellation/cleanup, but do not treat an
        // open HTTP request as proof that the download manager is still
        // consuming the response body. Some managers keep paused requests open.
        cache.update(|state| state.active_requests += 1);
        Self(cache)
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
    println!("All requested files can download concurrently; the download manager controls file-level concurrency.");
    println!("Telegram downloads use parallel 512 KiB chunks (up to {workers_per_file} workers per file, with {MAX_CONCURRENT_TELEGRAM_REQUESTS} requests globally).");
    println!("Pausing the download manager should pause Telegram fetching after its HTTP requests close (about 1 second idle).");
    println!("For explicit manual control, POST to the per-file Control URL with /pause, /resume, or /cancel.");
    println!("When attached to a terminal, the dashboard groups large selections to keep status output compact.");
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
    if snapshot.cancelled
        || entry.cache.cache_removed.load(Ordering::Acquire)
        || entry.cache.cache_cleanup_started.load(Ordering::Acquire)
    {
        return StatusCode::GONE.into_response();
    }

    let size = entry.size;
    if size == 0 {
        return StatusCode::NOT_FOUND.into_response();
    }

    let selected_range = match request_headers.get(header::RANGE) {
        Some(value) => match value.to_str().ok().and_then(|value| parse_range(value, size)) {
            Some(range) => Some(range),
            None => return range_not_satisfiable(size),
        },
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
    let progress_tx = cache.progress.clone();
    let cache_path = cache.path.clone();
    let demand_cache = Arc::clone(&cache);
    let transfer_state = state.clone();
    let transfer_entry = Arc::clone(&entry);

    let stream = async_stream::stream! {
        let _active_guard = active_guard;
        // Start fetching only when the HTTP response body is first polled.
        // DemandStream refreshes the activity timestamp on every Hyper poll.
        ensure_transfer_started(&transfer_state, Arc::clone(&transfer_entry));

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

                position += read as u64;
                remaining -= read as u64;
                progress_tx.send_modify(|progress| progress.bytes_served += read as u64);
                yield Ok::<Bytes, io::Error>(Bytes::copy_from_slice(&buffer[..read]));
                continue;
            }

            if snapshot.completed {
                let message = snapshot.error.unwrap_or_else(|| "Telegram download finished before the requested range became available".to_owned());
                yield Err::<Bytes, io::Error>(io::Error::other(message));
                break;
            }

            if progress_rx.changed().await.is_err() {
                break;
            }
        }

        // Mark a byte range as delivered only after the body stream has emitted
        // every byte in it. If the client disconnects early, this point is not reached.
        if remaining == 0 {
            cache.record_served_range(ByteRange { start, end });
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
    if progress.cancelled {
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
            if entry.cache.cancelled.load(Ordering::Acquire) {
                return StatusCode::GONE.into_response();
            }
            entry.cache.manual_paused.store(true, Ordering::Release);
            entry.cache.notify.notify_waiters();
            (StatusCode::OK, "Pause requested; in-flight Telegram chunks will finish before workers pause").into_response()
        }
        "resume" => {
            if entry.cache.cancelled.load(Ordering::Acquire) {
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
    {
        return;
    }

    if let Some(existing) = task.as_ref() {
        if !existing.is_finished() {
            return;
        }

        // A successful transfer remains available for additional HTTP Range
        // requests. A failed transfer can be retried when the download manager
        // opens a fresh GET using the same URL.
        if entry.cache.progress.borrow().error.is_none() {
            return;
        }

        task.take();
        for chunk in &entry.cache.chunks {
            chunk.store(CHUNK_PENDING, Ordering::Release);
        }
        entry
            .cache
            .chunk_digests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .fill(None);
        entry.cache.stop_workers.store(false, Ordering::Release);
        entry.cache.manual_paused.store(false, Ordering::Release);
        entry.cache.update(|progress| {
            progress.fetching = false;
            progress.paused = false;
            progress.verifying = false;
            progress.verified = false;
            progress.completed = false;
            progress.bytes_downloaded = 0;
            progress.sha256 = None;
            progress.error = None;
        });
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

            {
                let mut file = cache_file.lock().await;
                file.seek(std::io::SeekFrom::Start(offset))
                    .await
                    .context("Could not seek to the Telegram chunk position in the cache")?;
                file.write_all(&bytes)
                    .await
                    .context("Could not write Telegram chunk to the local cache")?;
            }

            let chunk_digest: [u8; 32] = Sha256::digest(&bytes).into();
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

fn status_line(entry: &DownloadEntry, download_speed: f64, served_speed: f64) -> String {
    let progress = entry.cache.progress.borrow().clone();
    let percentage = if entry.size == 0 {
        0
    } else {
        ((progress.bytes_downloaded.saturating_mul(100) / entry.size).min(100)) as usize
    };
    let filled = percentage * 8 / 100;
    let bar = format!("{}{}", "#".repeat(filled), ".".repeat(8 - filled));

    let state = progress_state(&progress);

    format!(
        "[{bar}] {percentage:>3}% {}/{} {} TX:{} {} {}tg {state} | {}",
        format_size_compact(progress.bytes_downloaded),
        format_size_compact(entry.size),
        format_rate_compact(download_speed),
        format_size_compact(progress.bytes_served),
        format_rate_compact(served_speed),
        progress.active_telegram_requests,
        terminal_safe_text(&entry.file_name),
    )
}

fn progress_state(progress: &TransferProgress) -> &'static str {
    if progress.error.is_some() {
        "ERROR"
    } else if progress.cancelled {
        "CANCEL"
    } else if progress.completed && progress.verified {
        "DONE"
    } else if progress.verifying {
        "VERIFY"
    } else if progress.paused {
        "PAUSE"
    } else if progress.fetching {
        "FETCH"
    } else {
        "WAIT"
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
    let mut counts = [0usize; 6]; // DONE, FETCH, PAUSE, WAIT, VERIFY, ERROR/CANCEL

    for (offset, entry) in entries.iter().enumerate() {
        let progress = entry.cache.progress.borrow().clone();
        total_size = total_size.saturating_add(entry.size);
        total_downloaded = total_downloaded.saturating_add(progress.bytes_downloaded.min(entry.size));
        download_speed += download_speeds.get(first_index + offset).copied().unwrap_or_default();
        served_speed += served_speeds.get(first_index + offset).copied().unwrap_or_default();

        let bucket = match progress_state(&progress) {
            "DONE" => 0,
            "FETCH" => 1,
            "PAUSE" => 2,
            "WAIT" => 3,
            "VERIFY" => 4,
            _ => 5,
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
        ("DONE", counts[0]),
        ("FETCH", counts[1]),
        ("PAUSE", counts[2]),
        ("WAIT", counts[3]),
        ("VERIFY", counts[4]),
        ("ERR/CANCEL", counts[5]),
    ] {
        if count > 0 {
            summary.push(format!("{count} {label}"));
        }
    }

    format!(
        "FILES {:03}-{:03} [{bar}] {:>3}% {}/{} DL:{} TX:{} | {}",
        first_index + 1,
        last_index,
        percentage,
        format_size_compact(total_downloaded),
        format_size_compact(total_size),
        format_rate_compact(download_speed),
        format_rate_compact(served_speed),
        summary.join(" "),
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
            match progress_state(&progress) {
                "DONE" => total_done += 1,
                "ERROR" | "CANCEL" => total_error += 1,
                "PAUSE" => total_paused += 1,
                "FETCH" | "VERIFY" => total_fetching += 1,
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
            "TeliFetch | FILES:{} DONE:{} PAUSE:{} ERROR:{} | TOTAL:{} DOWNLOADED:{} REMAINING:{} | {}%",
            entries.len(),
            total_done,
            total_paused,
            total_error,
            format_size_compact(total_size),
            format_size_compact(total_downloaded),
            format_size_compact(total_size.saturating_sub(total_downloaded)),
            total_percentage,
        ));
        rows.push(format!(
            "TELEGRAM:{} | HTTP:{} | ACTIVE:{}",
            format_rate_compact(total_telegram_speed),
            format_rate_compact(total_http_speed),
            total_fetching,
        ));

        let group_size = dashboard_group_size(entries.len());
        for start in (0..entries.len()).step_by(group_size) {
            let end = (start + group_size).min(entries.len());
            let group = &entries[start..end];
            if group_size == 1 {
                rows.push(status_line(
                    &group[0],
                    download_speeds[start],
                    served_speeds[start],
                ));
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


fn schedule_cache_cleanup(cache: Arc<TransferCache>) {
    if !cache.is_ready_for_cache_cleanup()
        || cache.cache_cleanup_started.swap(true, Ordering::AcqRel)
    {
        return;
    }

    tokio::spawn(async move {
        match tokio::fs::remove_file(&cache.path).await {
            Ok(()) => {
                cache.cache_removed.store(true, Ordering::Release);
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                cache.cache_removed.store(true, Ordering::Release);
            }
            Err(error) => {
                cache.cache_cleanup_started.store(false, Ordering::Release);
                eprintln!("Warning: could not remove completed download cache: {error}");
            }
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
        has_recent_http_demand, chunk_batch_end, parse_range, recommended_batch_size,
        retry_delay, safe_filename, status_line, terminal_safe_text, wrap_display_line,
        IDLE_PAUSE_AFTER,
        MAX_CONCURRENT_TELEGRAM_REQUESTS, TELEGRAM_CHUNK_BATCH_SIZE,
    };
    use std::{sync::Arc, time::Duration};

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
    fn cache_cleanup_requires_verified_full_delivery_and_no_active_requests() {
        let cache = TransferCache::new(100).unwrap();
        cache.record_served_range(ByteRange { start: 0, end: 99 });

        assert!(!cache.is_ready_for_cache_cleanup());
        cache.update(|progress| {
            progress.verified = true;
            progress.active_requests = 1;
        });
        assert!(!cache.is_ready_for_cache_cleanup());

        cache.update(|progress| progress.active_requests = 0);
        assert!(cache.is_ready_for_cache_cleanup());

        cache.update(|progress| progress.cancelled = true);
        assert!(!cache.is_ready_for_cache_cleanup());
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
    fn rejects_invalid_and_multi_ranges() {
        assert_eq!(parse_range("bytes=1000-1001", 1000), None);
        assert_eq!(parse_range("bytes=1-2,4-5", 1000), None);
        assert_eq!(parse_range("bytes=5-4", 1000), None);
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

        let line = status_line(&entry, 10_500_000.0, 8_000_000.0);
        assert!(!line.contains('\n'));
        assert!(line.contains("WAIT"));
        assert!(line.contains(file_name));
        assert!(!line.contains('…'));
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
