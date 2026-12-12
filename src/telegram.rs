use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use grammers_client::{Client, SignInError, media::Media, peer::Peer};
use grammers_mtsender::SenderPool;
use grammers_session::Session;
use grammers_session::storages::{MemorySession, SqliteSession};
use opentele2_core::api::{self, ApiProfile, Client as ApiClient, Versions};
use opentele2_core::tdata::TData;
use tokio::task::JoinHandle;

#[derive(Debug, Clone)]
pub struct SearchResult {
    pub message_id: i32,
    pub file_name: String,
    pub size: u64,
}

/// Opens TeliFetch's own persistent session. If it has not been authorized yet,
/// the supplied Telegram Desktop tdata copy is used once to approve a new login.
/// The tdata auth key is never copied into the persistent TeliFetch database.
pub async fn connect(
    session_path: &Path,
    tdata_path: Option<&Path>,
) -> Result<(Client, JoinHandle<()>)> {
    if let Some(parent) = session_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("Could not create session directory {}", parent.display()))?;
    }
    prepare_session_file(session_path)?;

    let session = Arc::new(
        SqliteSession::open(session_path)
            .await
            .with_context(|| format!("Could not open TeliFetch session at {}", session_path.display()))?,
    );
    let profile = api::generate_desktop(
        Some("linux"),
        Some("telifetch-session"),
        &Versions::offline(),
    )
    .context("Could not create the TeliFetch Telegram client profile")?;

    let (client, runner) = spawn_client(Arc::clone(&session), &profile);
    let authorized = client
        .is_authorized()
        .await
        .context("Could not check the saved TeliFetch Telegram session")?;

    if !authorized {
        println!("No saved TeliFetch login was found. Starting one-time setup...");

        if let Some(tdata_path) = tdata_path {
            if !tdata_path.is_dir() {
                bail!(
                    "Telegram Desktop tdata folder was not found at {}. Correct --tdata or omit it to sign in with your phone number",
                    tdata_path.display()
                );
            }

            println!("Using the Telegram Desktop tdata copy to approve a separate TeliFetch login...");
            let (authorizer, authorizer_runner, main_dc) = connect_from_tdata(tdata_path).await?;

            // Seed the fresh session with the account's home data center before QR login.
            // This avoids starting the dedicated session on an unrelated default DC.
            if let Err(error) = session.set_home_dc_id(main_dc).await {
                stop_client(authorizer, authorizer_runner).await;
                return Err(error).context("Could not initialize the TeliFetch session data center");
            }

            let password = read_optional_2fa_password()?;
            let login_result = opentele2_grammers::client::qr_login(
                &authorizer,
                &client,
                &*session,
                profile.api_id,
                &profile.api_hash,
                password.as_deref(),
            )
            .await;

            stop_client(authorizer, authorizer_runner).await;
            login_result.context("Could not create the dedicated TeliFetch session")?;
        } else {
            phone_login(&client, &profile).await?;
        }

        let newly_authorized = client
            .is_authorized()
            .await
            .context("Could not verify the new TeliFetch session")?;
        if !newly_authorized {
            bail!("Telegram did not authorize the new TeliFetch session");
        }

        println!("Dedicated TeliFetch session created and saved.");
    }

    let me = client
        .get_me()
        .await
        .context("Telegram connection failed. Check the TeliFetch session and network connection")?;

    println!(
        "Connected to Telegram as {} (dedicated TeliFetch session).",
        me.first_name().unwrap_or("(unknown user)")
    );

    Ok((client, runner))
}

fn spawn_client<S>(session: Arc<S>, profile: &ApiProfile) -> (Client, JoinHandle<()>)
where
    S: Session + 'static,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    let connection = opentele2_grammers::connection_params(profile);
    let SenderPool { runner, handle, .. } = SenderPool::with_configuration(
        Arc::clone(&session),
        profile.api_id,
        connection,
    );
    let client = Client::new(handle);
    let runner = tokio::spawn(runner.run());
    (client, runner)
}

/// Starts a short-lived client from the user's tdata copy. This client only
/// approves the one-time login; it is disconnected immediately afterwards.
async fn connect_from_tdata(path: &Path) -> Result<(Client, JoinHandle<()>, i32)> {
    let passcode = std::env::var("TELIFETCH_TDATA_PASSCODE").unwrap_or_default();
    let tdata = TData::load(path, passcode.as_bytes(), None)
        .with_context(|| format!("Could not read Telegram Desktop tdata at {}", path.display()))?;
    let account = tdata
        .main_account()
        .context("No Telegram account was found in this tdata folder")?;
    let main_dc = account.main_dc;
    let profile = api::profile(ApiClient::Desktop, &Versions::offline());
    let session = Arc::new(MemorySession::from(opentele2_grammers::session_data(account)));
    let (client, runner) = spawn_client(session, &profile);

    if let Err(error) = client.get_me().await {
        stop_client(client, runner).await;
        return Err(error).context(
            "The Telegram Desktop tdata copy could not authorize the one-time TeliFetch login. Check the tdata copy and network connection",
        );
    }

    Ok((client, runner, main_dc))
}

fn read_optional_2fa_password() -> Result<Option<String>> {
    if let Some(password) = std::env::var("TELIFETCH_2FA_PASSWORD")
        .or_else(|_| std::env::var("TELIFETCH_TFA_PASSWORD"))
        .ok()
        .filter(|value| !value.is_empty())
    {
        return Ok(Some(password));
    }

    println!("If your Telegram account has Two-Step Verification, enter its password. Leave it empty if it is disabled.");
    let password = rpassword::prompt_password("Telegram 2FA password: ")
        .context("Could not read the Telegram two-step verification password")?;
    Ok((!password.is_empty()).then_some(password))
}

async fn phone_login(client: &Client, profile: &ApiProfile) -> Result<()> {
    use std::io::{self, Write};

    println!("No Telegram Desktop tdata copy was found.");
    println!("You can sign in directly with your phone number; Telegram will send a login code to your active Telegram app.");
    print!("Phone number (include country code, e.g. +49...): ");
    io::stdout().flush().context("Could not display the phone-number prompt")?;

    let mut phone = String::new();
    io::stdin()
        .read_line(&mut phone)
        .context("Could not read the phone number")?;
    let phone = phone.trim();
    if phone.is_empty() {
        bail!("The phone number cannot be empty");
    }

    let token = client
        .request_login_code(phone, &profile.api_hash)
        .await
        .context("Could not request a Telegram login code. Check the phone number and network connection")?;

    let code = rpassword::prompt_password("Telegram login code: ")
        .context("Could not read the Telegram login code")?;
    if code.trim().is_empty() {
        bail!("The Telegram login code cannot be empty");
    }

    match client.sign_in(&token, code.trim()).await {
        Ok(user) => {
            println!("Telegram login completed for {}.", user.first_name().unwrap_or("your account"));
        }
        Err(SignInError::PasswordRequired(password_token)) => {
            let password = rpassword::prompt_password("Telegram 2FA password: ")
                .context("Could not read the Telegram two-step verification password")?;
            let user = client
                .check_password(password_token, password.as_bytes())
                .await
                .context("Telegram rejected the two-step verification password")?;
            println!("Telegram login completed for {}.", user.first_name().unwrap_or("your account"));
        }
        Err(error) => return Err(error).context("Telegram sign-in failed"),
    }

    Ok(())
}

async fn stop_client(client: Client, mut runner: JoinHandle<()>) {
    client.disconnect();
    if tokio::time::timeout(Duration::from_secs(3), &mut runner)
        .await
        .is_err()
    {
        runner.abort();
        let _ = runner.await;
    }
}

/// Stops the long-lived Telegram sender runner before the Tokio runtime exits.
pub async fn shutdown_client(client: Client, mut runner: JoinHandle<()>) {
    client.disconnect();
    if tokio::time::timeout(Duration::from_millis(250), &mut runner)
        .await
        .is_err()
    {
        runner.abort();
        let _ = runner.await;
    }
}

fn prepare_session_file(path: &Path) -> Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.create(true).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options
        .open(path)
        .with_context(|| format!("Could not create TeliFetch session file {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("Could not secure TeliFetch session file {}", path.display()))?;
    }
    Ok(())
}

/// Resolve the current account's Saved Messages peer without requesting the dialogs list.
/// Telegram has introduced newer dialog response constructors than those understood by
/// the currently pinned Grammers schema, so the authenticated self-user is used directly.
pub async fn dialog_by_id(client: &Client, wanted_id: i64) -> Result<Peer> {
    let me = client
        .get_me()
        .await
        .context("Could not identify the Telegram account")?;
    let own_id = me
        .id()
        .to_string()
        .parse::<i64>()
        .context("Telegram returned an account ID that is not numeric")?;

    if wanted_id != own_id {
        bail!(
            "This version supports Saved Messages only. Expected your account Peer ID {own_id}, received {wanted_id}."
        );
    }

    Ok(Peer::User(me))
}

/// Find the Saved Messages peer belonging to the currently authenticated account.
pub async fn saved_messages_peer(client: &Client) -> Result<Peer> {
    let me = client
        .get_me()
        .await
        .context("Could not identify the Telegram account")?;

    Ok(Peer::User(me))
}

/// Search Telegram's document index in Saved Messages for matching filenames.
/// Telegram performs the broad search; the filename is checked locally as well.
/// Results are ordered by Telegram message ID from oldest to newest for stable numbering.
pub async fn search_files(client: &Client, peer: Peer, query: &str) -> Result<Vec<SearchResult>> {
    let query_words = normalized_words(query);
    if query_words.is_empty() {
        bail!("The search term must contain at least one letter or number");
    }

    let peer_ref = peer
        .to_ref()
        .await
        .map_err(|error| anyhow::anyhow!("Could not resolve Saved Messages: {error}"))?
        .context("Saved Messages has no usable peer reference")?;

    // Use Telegram's server-side document search instead of walking every message
    // with messages.getHistory. This avoids scanning unrelated text and media, and
    // avoids the MSGID_DECREASE_RETRY failures seen on deep history pagination.
    let mut messages = client
        .search_messages(peer_ref)
        .query(query)
        .filter(grammers_client::tl::enums::MessagesFilter::InputMessagesFilterDocument);

    let mut results = Vec::new();

    while let Some(message) = messages
        .next()
        .await
        .context("Could not search Saved Messages documents")?
    {
        if let Some(Media::Document(document)) = message.media() {
            let file_name = document
                .name()
                .filter(|value| !value.is_empty())
                .unwrap_or("unnamed-file");

            if filename_matches(file_name, &query_words) {
                results.push(SearchResult {
                    message_id: message.id(),
                    file_name: file_name.to_owned(),
                    size: document.size().unwrap_or_default() as u64,
                });
            }
        }
    }

    results.sort_by_key(|item| item.message_id);
    Ok(results)
}

/// Return recent document files from Saved Messages, newest first.
/// The scan is bounded to avoid walking an unbounded message history when a
/// user's recent messages contain mostly text, photos, or other media.
pub async fn recent_files(client: &Client, peer: Peer, limit: usize) -> Result<Vec<SearchResult>> {
    let safe_limit = limit.clamp(1, 100);
    let scan_limit = safe_limit.saturating_mul(40).clamp(safe_limit, 5000);
    let peer_ref = peer
        .to_ref()
        .await
        .map_err(|error| anyhow::anyhow!("Could not resolve Saved Messages: {error}"))?
        .context("Saved Messages has no usable peer reference")?;

    let mut messages = client.iter_messages(peer_ref).limit(scan_limit);
    let mut results = Vec::with_capacity(safe_limit);

    while results.len() < safe_limit {
        let Some(message) = messages
            .next()
            .await
            .context("Could not read recent Saved Messages")?
        else {
            break;
        };

        if let Some(Media::Document(document)) = message.media() {
            let file_name = document
                .name()
                .filter(|value| !value.is_empty())
                .unwrap_or("unnamed-file");
            results.push(SearchResult {
                message_id: message.id(),
                file_name: file_name.to_owned(),
                size: document.size().unwrap_or_default() as u64,
            });
        }
    }

    // Keep the advertised newest-first order even if iterator ordering changes.
    results.sort_by(|left, right| right.message_id.cmp(&left.message_id));
    Ok(results)
}

pub async fn list_files(client: &Client, peer: Peer, limit: usize) -> Result<()> {
    let safe_limit = limit.clamp(1, 1000);
    let peer_ref = peer
        .to_ref()
        .await
        .map_err(|error| anyhow::anyhow!("Could not resolve the selected Telegram dialog: {error}"))?
        .context("The selected dialog has no usable peer reference")?;
    let mut messages = client.iter_messages(peer_ref).limit(safe_limit);
    let mut found = 0usize;

    println!("{:<12} {:<48} {}", "MESSAGE ID", "FILE NAME", "SIZE (BYTES)");
    println!("{}", "-".repeat(78));

    while let Some(message) = messages.next().await.context("Could not read message history")? {
        if let Some(Media::Document(document)) = message.media() {
            found += 1;
            let name = document.name().filter(|value| !value.is_empty()).unwrap_or("unnamed-file");
            let size = document.size().unwrap_or_default();
            println!("{:<12} {:<48} {}", message.id(), truncate(name, 46), size);
        }
    }

    if found == 0 {
        println!("No document files found in the last {safe_limit} messages.");
    }

    Ok(())
}

/// Fetches one message by ID in the explicitly selected Peer.
/// Use the message ID from `files` or `search_files` for the same Peer ID.
pub async fn get_document(
    client: &Client,
    peer: Peer,
    message_id: i32,
) -> Result<grammers_client::media::Document> {
    let peer_id = peer.id().to_string();
    let peer_ref = peer
        .to_ref()
        .await
        .map_err(|error| anyhow::anyhow!("Could not resolve Telegram Peer ID {peer_id}: {error}"))?
        .with_context(|| format!("Telegram Peer ID {peer_id} has no usable peer reference"))?;

    let mut messages = client
        .get_messages_by_id(peer_ref, &[message_id])
        .await
        .with_context(|| format!("Could not fetch message #{message_id} from Peer ID {peer_id}"))?;

    let message = messages
        .pop()
        .flatten()
        .with_context(|| {
            format!(
                "Message #{message_id} was not found in Peer ID {peer_id}. Run `files {peer_id}` and use a MESSAGE_ID from that output"
            )
        })?;

    if message.id() != message_id {
        bail!(
            "Telegram returned message #{} instead of requested message #{message_id} in Peer ID {peer_id}",
            message.id()
        );
    }

    match message.media() {
        Some(Media::Document(document)) => Ok(document),
        _ => bail!(
            "Message #{message_id} in Peer ID {peer_id} does not contain a downloadable document. Use a MESSAGE_ID listed by `files {peer_id}`"
        ),
    }
}

fn normalized_words(value: &str) -> Vec<String> {
    value
        .to_lowercase()
        .split(|character: char| !character.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_owned)
        .collect()
}

fn truncate(value: &str, max_chars: usize) -> String {
    let mut chars = value.chars();
    let mut result: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        result.push('…');
    }
    result
}


fn filename_matches(file_name: &str, query_words: &[String]) -> bool {
    let name_words = normalized_words(file_name);
    // Match query words against filename word prefixes. This keeps useful
    // partial searches ("monst" -> "Monster") without matching arbitrary
    // characters in the middle of unrelated words.
    query_words.iter().all(|query_word| {
        name_words
            .iter()
            .any(|name_word| name_word.starts_with(query_word))
    })
}

#[cfg(test)]
mod search_tests {
    use super::filename_matches;

    #[test]
    fn matches_partial_word_prefixes() {
        assert!(filename_matches("Monster - 01 [1080p].mkv", &["monst".to_owned()]));
    }

    #[test]
    fn does_not_match_arbitrary_mid_word_substrings() {
        assert!(!filename_matches("Monster - 01.mkv", &["ster".to_owned()]));
    }

    #[test]
    fn all_query_words_must_match_some_filename_word() {
        assert!(filename_matches(
            "Tensai Ouji no Akaji Kokka",
            &["tens".to_owned(), "ouji".to_owned()]
        ));
        assert!(!filename_matches(
            "Tensai Ouji no Akaji Kokka",
            &["tens".to_owned(), "dragon".to_owned()]
        ));
    }
}
