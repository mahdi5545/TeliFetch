mod clipboard;
mod http_server;
mod selection;
mod telegram;

use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use grammers_client::Client;
use rustyline::{DefaultEditor, error::ReadlineError};

#[derive(Debug, Parser)]
#[command(
    name = "telifetch",
    version,
    about = "Search Telegram Saved Messages and create local download links",
    long_about = "Run without a subcommand to search Telegram Saved Messages or browse recent document files. The diagnostic commands remain available as subcommands."
)]
struct Cli {
    /// Path to a COPY of Telegram Desktop's tdata folder (needed only for the first run).
    #[arg(long, global = true)]
    tdata: Option<PathBuf>,

    /// Path to TeliFetch's own persistent Telegram session database.
    #[arg(long, global = true)]
    session: Option<PathBuf>,

    /// Local HTTP server port (default: 8787).
    #[arg(long, global = true, default_value_t = 8787)]
    port: u16,

    /// Number of parallel Telegram chunks per file (1-16, default: 16).
    #[arg(long, global = true, default_value_t = 16)]
    workers_per_file: usize,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Show the Telegram account used by TeliFetch.
    Me,

    /// List recent document files in a dialog selected by Peer ID.
    Files {
        /// Your own Telegram User ID, shown by the `me` command.
        #[arg(value_name = "PEER_ID", allow_hyphen_values = true)]
        peer_id: i64,

        /// Maximum number of recent messages to inspect (1-1000).
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },

    /// Start a local HTTP server for one Telegram document message.
    Serve {
        /// Your own Telegram User ID, shown by the `me` command.
        #[arg(value_name = "PEER_ID", allow_hyphen_values = true)]
        peer_id: i64,

        /// Message ID shown by `telifetch files` for this same Peer ID.
        #[arg(value_name = "MESSAGE_ID")]
        message: i32,
    },
}

fn default_tdata_path() -> Option<PathBuf> {
    let home = std::env::var_os("HOME")?;
    let copy = PathBuf::from(home).join(".local/share/telifetch/tdata");
    copy.is_dir().then_some(copy)
}

fn default_session_path() -> Result<PathBuf> {
    let data_home = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute());
    let base = match data_home {
        Some(path) => path,
        None => {
            let home = std::env::var_os("HOME")
                .context("HOME environment variable is not set")?;
            PathBuf::from(home).join(".local/share")
        }
    };
    Ok(base.join("telifetch/session.sqlite"))
}

fn acquire_session_lock(session_path: &Path) -> Result<File> {
    let mut lock_name = session_path.as_os_str().to_os_string();
    lock_name.push(".lock");
    let lock_path = PathBuf::from(lock_name);

    let mut options = OpenOptions::new();
    options.create(true).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options
        .open(&lock_path)
        .with_context(|| format!("Could not open session lock {}", lock_path.display()))?;

    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("Could not secure session lock {}", lock_path.display()))?;
        let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if result != 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::WouldBlock {
                bail!("Another TeliFetch process is already using this session: {}", session_path.display());
            }
            return Err(error).with_context(|| {
                format!("Could not lock TeliFetch session {}", session_path.display())
            });
        }
    }

    Ok(file)
}

fn prompt_line(editor: &mut DefaultEditor, prompt: &str) -> Result<String> {
    let input = editor.readline(prompt).map_err(|error| match error {
        ReadlineError::Interrupted => anyhow::anyhow!("Input interrupted"),
        ReadlineError::Eof => anyhow::anyhow!("Input ended before a selection was entered"),
        other => anyhow::anyhow!("Could not read terminal input: {other}"),
    })?;

    if !input.trim().is_empty() {
        let _ = editor.add_history_entry(input.as_str());
    }

    Ok(input.trim().to_owned())
}

async fn run_interactive(
    client: Client,
    port: u16,
    workers_per_file: usize,
) -> Result<()> {
    println!();
    println!("TeliFetch — Telegram file search");
    println!("--------------------------------");

    let mut editor = DefaultEditor::new()
        .context("Could not initialize the interactive line editor")?;
    let query = prompt_line(
        &mut editor,
        "Search Saved Messages (leave blank to show recent files): ",
    )?;
    let show_recent = query.is_empty();

    let saved_messages = telegram::saved_messages_peer(&client).await?;
    println!();

    let results = if show_recent {
        println!("Loading recent document files from Saved Messages...");
        telegram::recent_files(&client, saved_messages.clone(), 50).await?
    } else {
        println!("Searching Saved Messages for '{query}'...");
        telegram::search_files(&client, saved_messages.clone(), &query).await?
    };

    if results.is_empty() {
        println!();
        if show_recent {
            println!("No recent document files were found in Saved Messages.");
        } else {
            println!("No document filenames matched '{query}'.");
        }
        return Ok(());
    }

    println!();
    if show_recent {
        println!("Showing {} recent document file(s), newest first:", results.len());
    } else {
        println!("Found {} matching file(s):", results.len());
    }
    println!("{:<6} {:<12} FILE NAME", "NO.", "SIZE");
    println!("{}", "-".repeat(100));

    for (index, item) in results.iter().enumerate() {
        println!(
            "{:<6} {:<12} {}",
            index + 1,
            format_size(item.size),
            item.file_name
        );
    }

    let selected_indexes = loop {
        let input = prompt_line(
            &mut editor,
            "\nSelect result ranges (e.g. 12-20 23-30, all, or 7): ",
        )?;
        if input.eq_ignore_ascii_case("q") || input.eq_ignore_ascii_case("quit") {
            println!("Cancelled.");
            return Ok(());
        }
        if input == "*" || input.eq_ignore_ascii_case("all") {
            break (0..results.len()).collect();
        }

        match selection::parse_ranges(&input, results.len()) {
            Ok(indexes) => break indexes,
            Err(error) => println!("Invalid selection: {error}"),
        }
    };

    let selected_files = selected_indexes
        .into_iter()
        .map(|index| results[index].clone())
        .collect::<Vec<_>>();

    println!();
    println!("Preparing {} download link(s)...", selected_files.len());
    http_server::serve_many(
        client,
        saved_messages,
        selected_files,
        port,
        workers_per_file,
    )
    .await
}

fn format_size(bytes: u64) -> String {
    if bytes >= 1_073_741_824 {
        format!("{:.2} GiB", bytes as f64 / 1_073_741_824.0)
    } else {
        format!("{:.2} MiB", bytes as f64 / 1_048_576.0)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    if cli.port == 0 {
        bail!("The HTTP port must be between 1 and 65535");
    }
    if !(1..=16).contains(&cli.workers_per_file) {
        bail!("--workers-per-file must be between 1 and 16");
    }

    let session_path = match cli.session {
        Some(path) => path,
        None => default_session_path()?,
    };
    if let Some(parent) = session_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("Could not create session directory {}", parent.display()))?;
        if parent.file_name().is_some_and(|name| name == std::ffi::OsStr::new("telifetch")) {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(parent, fs::Permissions::from_mode(0o700))
                    .with_context(|| format!("Could not secure session directory {}", parent.display()))?;
            }
        }
    }
    let _session_lock = acquire_session_lock(&session_path)?;
    let tdata_path = cli.tdata.or_else(default_tdata_path);

    let (client, runner) = telegram::connect(&session_path, tdata_path.as_deref()).await?;
    let port = cli.port;
    let workers_per_file = cli.workers_per_file;

    // Keep the main client handle so the sender pool can be explicitly stopped
    // after each command, including after Ctrl+C in the HTTP server.
    let result: Result<()> = match cli.command {
        None => run_interactive(client.clone(), port, workers_per_file).await,
        Some(Command::Me) => async {
            let me = client
                .get_me()
                .await
                .context("Could not read the Telegram account")?;
            let first = me.first_name().unwrap_or("(no first name)");
            let last = me.last_name().unwrap_or("");
            let username = me.username().unwrap_or("");
            println!("Account: {first} {last}");
            if !username.is_empty() {
                println!("Username: @{username}");
            }
            println!("User ID: {}", me.id());
            Ok(())
        }.await,
        Some(Command::Files { peer_id, limit }) => async {
            let peer = telegram::dialog_by_id(&client, peer_id).await?;
            telegram::list_files(&client, peer, limit).await
        }.await,
        Some(Command::Serve { peer_id, message }) => async {
            let peer = telegram::dialog_by_id(&client, peer_id).await?;
            let document = telegram::get_document(&client, peer.clone(), message).await?;
            let name = document.name().unwrap_or("telegram-file").to_owned();
            let size = document.size().unwrap_or_default() as u64;
            let item = telegram::SearchResult {
                message_id: message,
                file_name: name,
                size,
            };
            http_server::serve_many(
                client.clone(),
                peer,
                vec![item],
                port,
                workers_per_file,
            )
            .await
        }.await,
    };

    telegram::shutdown_client(client, runner).await;
    result
}
