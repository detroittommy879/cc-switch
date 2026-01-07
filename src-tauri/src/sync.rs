use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, RwLock};

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use reqwest::Client;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use ssh2::ErrorCode;
use tempfile::NamedTempFile;
use tokio::sync::Mutex;

use crate::config::atomic_write;
use crate::database::Database;
use crate::error::AppError;

static GLOBAL_MANAGER: OnceLock<Arc<SyncManager>> = OnceLock::new();

const DEFAULT_GITHUB_BRANCH: &str = "main";
const DEFAULT_GITHUB_RAW_PATH: &str = "state/cc-switch.db";
const DEFAULT_GITHUB_DUMP_PATH: &str = "state/cc-switch.sql";
const DEFAULT_SSH_RAW_PATH: &str = ".cc-switch/cc-switch.db";
const DEFAULT_SSH_DUMP_PATH: &str = ".cc-switch/cc-switch.sql";

/// Access the global sync manager instance
pub fn global_manager() -> Option<Arc<SyncManager>> {
    GLOBAL_MANAGER.get().cloned()
}

/// Initialize the global sync manager (reuses existing instance if present)
pub fn init_global_manager(settings: SyncSettings) -> Arc<SyncManager> {
    GLOBAL_MANAGER
        .get_or_init(|| Arc::new(SyncManager::new(settings)))
        .clone()
}

/// Attach a database handle so SQL dumps can use a live snapshot
pub fn attach_database(db: Arc<Database>) {
    if let Some(manager) = global_manager() {
        manager.attach_database(db);
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SyncProviderKind {
    None,
    Github,
    Ssh,
    Http,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SyncMode {
    Raw,
    Dump,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct GithubSyncConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// Remote path reused for both raw and dump modes (defaults differ per mode)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SshSyncConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// Remote path reused for both raw and dump modes (defaults differ per mode)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_key_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passphrase: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct HttpSyncConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upload_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_header: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_header_env: Option<String>,
}

/// Device-level sync settings (stored in ~/.cc-switch/settings.json)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncSettings {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_provider")]
    pub provider: SyncProviderKind,
    /// When omitted: GitHub defaults to dump mode, other providers default to raw.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<SyncMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github: Option<GithubSyncConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssh: Option<SshSyncConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpSyncConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_path: Option<String>,
}

impl Default for SyncSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            provider: SyncProviderKind::None,
            mode: None,
            github: None,
            ssh: None,
            http: None,
            local_path: None,
        }
    }
}

fn default_provider() -> SyncProviderKind {
    SyncProviderKind::None
}

#[async_trait]
trait SyncProvider: Send + Sync {
    async fn init(&self) -> Result<(), AppError> {
        Ok(())
    }
    async fn pull(&self, mode: SyncMode) -> Result<Option<Vec<u8>>, AppError>;
    async fn push(&self, mode: SyncMode, data: Vec<u8>) -> Result<(), AppError>;
    fn is_configured(&self) -> bool;
    fn name(&self) -> &'static str;
}

pub struct SyncManager {
    enabled: bool,
    mode: Option<SyncMode>,
    provider_kind: SyncProviderKind,
    provider: Box<dyn SyncProvider>,
    db_path: PathBuf,
    db_handle: RwLock<Option<Arc<Database>>>,
}

impl SyncManager {
    pub fn new(settings: SyncSettings) -> Self {
        let db_path = settings
            .local_path
            .as_ref()
            .map(PathBuf::from)
            .unwrap_or_else(|| crate::config::get_app_config_dir().join("cc-switch.db"));
        let provider_kind = settings.provider.clone();
        let provider: Box<dyn SyncProvider> = match provider_kind {
            SyncProviderKind::Github => {
                Box::new(GithubSyncProvider::new(settings.github.unwrap_or_default()))
            }
            SyncProviderKind::Ssh => {
                Box::new(SshSyncProvider::new(settings.ssh.unwrap_or_default()))
            }
            SyncProviderKind::Http => {
                Box::new(HttpSyncProvider::new(settings.http.unwrap_or_default()))
            }
            SyncProviderKind::None => Box::new(NoopSyncProvider {}),
        };

        Self {
            enabled: settings.enabled,
            mode: settings.mode,
            provider_kind,
            provider,
            db_path,
            db_handle: RwLock::new(None),
        }
    }

    pub fn attach_database(&self, db: Arc<Database>) {
        if let Ok(mut guard) = self.db_handle.write() {
            *guard = Some(db);
        }
    }

    fn effective_mode(&self) -> SyncMode {
        self.mode
            .clone()
            .unwrap_or_else(|| match self.provider_kind {
                SyncProviderKind::Github => SyncMode::Dump,
                _ => SyncMode::Raw,
            })
    }

    pub async fn pull_startup(&self) -> Result<(), AppError> {
        if !self.enabled || !self.provider.is_configured() {
            return Ok(());
        }

        if let Err(err) = self.provider.init().await {
            log::warn!(
                "Sync provider init failed ({}): {}",
                self.provider.name(),
                err
            );
        }

        match self.provider.pull(self.effective_mode()).await {
            Ok(Some(bytes)) => {
                if let Err(err) = self.apply_remote_bytes(self.effective_mode(), &bytes) {
                    log::warn!("Sync pull applied but failed to write locally: {err}");
                } else {
                    log::info!("✓ Synced state from remote ({})", self.provider.name());
                }
            }
            Ok(None) => {}
            Err(err) => {
                log::warn!("Sync pull failed ({}): {}", self.provider.name(), err);
            }
        }
        Ok(())
    }

    pub async fn push_on_shutdown(&self) -> Result<(), AppError> {
        if !self.enabled || !self.provider.is_configured() {
            return Ok(());
        }

        let mode = self.effective_mode();
        let payload = match self.prepare_payload(mode).await {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return Ok(()),
            Err(err) => {
                log::warn!("Skip sync push due to payload error: {err}");
                return Ok(());
            }
        };

        if let Err(err) = self.provider.push(mode, payload).await {
            log::warn!("Sync push failed ({}): {}", self.provider.name(), err);
        } else {
            log::info!("✓ Synced state to remote ({})", self.provider.name());
        }
        Ok(())
    }

    async fn prepare_payload(&self, mode: SyncMode) -> Result<Option<Vec<u8>>, AppError> {
        if !self.db_path.exists() {
            log::warn!("Local database not found, skipping sync push");
            return Ok(None);
        }

        match mode {
            SyncMode::Raw => {
                let data = fs::read(&self.db_path).map_err(|e| AppError::io(&self.db_path, e))?;
                Ok(Some(data))
            }
            SyncMode::Dump => {
                let dump = self.export_dump().await?;
                Ok(Some(dump.into_bytes()))
            }
        }
    }

    async fn export_dump(&self) -> Result<String, AppError> {
        if let Ok(guard) = self.db_handle.read() {
            if let Some(db) = guard.as_ref() {
                let snapshot = db.snapshot_to_memory()?;
                return Database::dump_sql(&snapshot);
            }
        }

        // Fallback: export directly from the on-disk database
        let conn =
            Connection::open(&self.db_path).map_err(|e| AppError::Database(e.to_string()))?;
        Database::dump_sql(&conn)
    }

    fn apply_remote_bytes(&self, mode: SyncMode, bytes: &[u8]) -> Result<(), AppError> {
        match mode {
            SyncMode::Raw => self.write_raw(bytes),
            SyncMode::Dump => {
                let content = String::from_utf8_lossy(bytes);
                self.write_dump(&content)
            }
        }
    }

    fn write_raw(&self, data: &[u8]) -> Result<(), AppError> {
        atomic_write(&self.db_path, data)
    }

    fn write_dump(&self, dump: &str) -> Result<(), AppError> {
        let parent = self
            .db_path
            .parent()
            .ok_or_else(|| AppError::Config("Invalid database path".to_string()))?;
        fs::create_dir_all(parent).map_err(|e| AppError::io(parent, e))?;

        let tmp = NamedTempFile::new_in(parent).map_err(|e| AppError::io(parent, e))?;
        let tmp_path = tmp.path().to_path_buf();
        {
            let conn =
                Connection::open(&tmp_path).map_err(|e| AppError::Database(e.to_string()))?;
            conn.execute_batch(dump)
                .map_err(|e| AppError::Database(format!("Failed to import SQL dump: {e}")))?;
        }

        let data = fs::read(&tmp_path).map_err(|e| AppError::io(&tmp_path, e))?;
        atomic_write(&self.db_path, &data)?;
        Ok(())
    }
}

struct NoopSyncProvider;

#[async_trait]
impl SyncProvider for NoopSyncProvider {
    async fn pull(&self, _mode: SyncMode) -> Result<Option<Vec<u8>>, AppError> {
        Ok(None)
    }

    async fn push(&self, _mode: SyncMode, _data: Vec<u8>) -> Result<(), AppError> {
        Ok(())
    }

    fn is_configured(&self) -> bool {
        false
    }

    fn name(&self) -> &'static str {
        "noop"
    }
}

struct GithubSyncProvider {
    client: Client,
    repo: Option<String>,
    branch: String,
    path_raw: String,
    path_dump: String,
    token: Option<String>,
    last_sha: Mutex<Option<String>>,
}

impl GithubSyncProvider {
    fn new(cfg: GithubSyncConfig) -> Self {
        let client = Client::builder()
            .user_agent("cc-switch-sync")
            .build()
            .unwrap_or_else(|e| {
                log::warn!("Falling back to default GitHub client: {e}");
                Client::new()
            });

        let token = cfg
            .token
            .clone()
            .or_else(|| cfg.token_env.as_deref().and_then(|k| std::env::var(k).ok()))
            .or_else(|| std::env::var("GITHUB_TOKEN").ok());

        let repo = cfg.repo.clone();
        let branch = cfg
            .branch
            .unwrap_or_else(|| DEFAULT_GITHUB_BRANCH.to_string());
        let path_raw = cfg
            .path
            .clone()
            .unwrap_or_else(|| DEFAULT_GITHUB_RAW_PATH.to_string());
        let path_dump = cfg
            .path
            .clone()
            .unwrap_or_else(|| DEFAULT_GITHUB_DUMP_PATH.to_string());

        Self {
            client,
            repo,
            branch,
            path_raw,
            path_dump,
            token,
            last_sha: Mutex::new(None),
        }
    }

    fn path_for_mode(&self, mode: SyncMode) -> &str {
        match mode {
            SyncMode::Raw => &self.path_raw,
            SyncMode::Dump => &self.path_dump,
        }
    }

    fn with_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if let Some(token) = &self.token {
            req.bearer_auth(token)
        } else {
            req
        }
    }

    fn remote_diverged(current: &Option<String>, last: &Option<String>) -> bool {
        matches!(current.as_ref(), Some(cur) if Some(cur) != last.as_ref())
    }

    async fn fetch_remote_sha(&self, path: &str) -> Result<Option<String>, AppError> {
        let repo = match &self.repo {
            Some(r) => r,
            None => return Ok(None),
        };
        let url = format!(
            "https://api.github.com/repos/{repo}/contents/{path}?ref={}",
            self.branch
        );
        let resp = self
            .with_auth(self.client.get(url))
            .send()
            .await
            .map_err(|e| AppError::Network(format!("GitHub sha fetch failed: {e}")))?;

        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            return Err(AppError::Network(format!(
                "GitHub sha fetch failed with status {}",
                resp.status()
            )));
        }
        let body: GithubContentResponse = resp
            .json()
            .await
            .map_err(|e| AppError::Network(format!("GitHub sha parse failed: {e}")))?;
        Ok(body.sha)
    }
}

#[derive(Deserialize)]
struct GithubContentResponse {
    content: Option<String>,
    encoding: Option<String>,
    sha: Option<String>,
}

#[derive(Serialize)]
struct GithubPutRequest<'a> {
    message: &'a str,
    content: String,
    branch: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    sha: Option<String>,
}

#[async_trait]
impl SyncProvider for GithubSyncProvider {
    async fn pull(&self, mode: SyncMode) -> Result<Option<Vec<u8>>, AppError> {
        let repo = match &self.repo {
            Some(r) => r,
            None => return Ok(None),
        };
        let path = self.path_for_mode(mode);
        let url = format!(
            "https://api.github.com/repos/{repo}/contents/{path}?ref={}",
            self.branch
        );

        let resp = self
            .with_auth(self.client.get(url))
            .send()
            .await
            .map_err(|e| AppError::Network(format!("GitHub pull failed: {e}")))?;

        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }

        if !resp.status().is_success() {
            return Err(AppError::Network(format!(
                "GitHub pull failed with status {}",
                resp.status()
            )));
        }

        let body: GithubContentResponse = resp
            .json()
            .await
            .map_err(|e| AppError::Network(format!("GitHub body parse failed: {e}")))?;

        let content = match body.content {
            Some(c) => c,
            None => return Ok(None),
        };
        let encoding = body.encoding.unwrap_or_default();
        if encoding != "base64" {
            return Err(AppError::Network("Unsupported GitHub encoding".to_string()));
        }
        let data = BASE64
            .decode(content.replace('\n', ""))
            .map_err(|e| AppError::Network(format!("GitHub base64 decode failed: {e}")))?;

        if let Some(sha) = body.sha {
            if let Ok(mut guard) = self.last_sha.lock().await {
                *guard = Some(sha);
            }
        }

        Ok(Some(data))
    }

    async fn push(&self, mode: SyncMode, data: Vec<u8>) -> Result<(), AppError> {
        let repo = self
            .repo
            .as_ref()
            .ok_or_else(|| AppError::Config("GitHub repo is not configured".to_string()))?;

        let path = self.path_for_mode(mode);
        let url = format!("https://api.github.com/repos/{repo}/contents/{path}");
        let encoded = BASE64.encode(&data);

        let mut sha_to_use = self.fetch_remote_sha(path).await?;
        if let Ok(last) = self.last_sha.lock().await {
            if Self::remote_diverged(&sha_to_use, &last) {
                log::warn!("GitHub remote has changed since last pull; applying last-write-wins.");
            }
        }

        let body = GithubPutRequest {
            message: "Update cc-switch state",
            content: encoded,
            branch: &self.branch,
            sha: sha_to_use.take(),
        };

        let resp = self
            .with_auth(self.client.put(url).json(&body))
            .send()
            .await
            .map_err(|e| AppError::Network(format!("GitHub push failed: {e}")))?;

        if !resp.status().is_success() {
            return Err(AppError::Network(format!(
                "GitHub push failed with status {}",
                resp.status()
            )));
        }

        let updated: GithubContentResponse = match resp.json().await {
            Ok(body) => body,
            Err(e) => {
                log::warn!("GitHub push response parse failed: {e}");
                GithubContentResponse {
                    content: None,
                    encoding: None,
                    sha: None,
                }
            }
        };
        if let Some(sha) = updated.sha {
            if let Ok(mut guard) = self.last_sha.lock().await {
                *guard = Some(sha);
            }
        }

        Ok(())
    }

    fn is_configured(&self) -> bool {
        self.repo.is_some()
    }

    fn name(&self) -> &'static str {
        "github"
    }
}

struct SshSyncProvider {
    host: Option<String>,
    username: Option<String>,
    path_raw: String,
    path_dump: String,
    port: u16,
    private_key: Option<String>,
    passphrase: Option<String>,
}

// ssh2 error code indicating a missing file during SFTP operations
const SSH_NO_SUCH_FILE: i32 = -31;

impl SshSyncProvider {
    fn new(cfg: SshSyncConfig) -> Self {
        let path_raw = cfg
            .path
            .clone()
            .unwrap_or_else(|| DEFAULT_SSH_RAW_PATH.to_string());
        let path_dump = cfg
            .path
            .clone()
            .unwrap_or_else(|| DEFAULT_SSH_DUMP_PATH.to_string());
        let private_key = cfg.private_key.clone().or_else(|| {
            cfg.private_key_env
                .as_deref()
                .and_then(|k| std::env::var(k).ok())
        });

        Self {
            host: cfg.host.clone(),
            username: cfg.username.clone(),
            path_raw,
            path_dump,
            port: cfg.port.unwrap_or(22),
            private_key,
            passphrase: cfg.passphrase.clone(),
        }
    }

    fn path_for_mode(&self, mode: SyncMode) -> &str {
        match mode {
            SyncMode::Raw => &self.path_raw,
            SyncMode::Dump => &self.path_dump,
        }
    }
}

#[async_trait]
impl SyncProvider for SshSyncProvider {
    async fn pull(&self, mode: SyncMode) -> Result<Option<Vec<u8>>, AppError> {
        let path = self.path_for_mode(mode).to_string();
        let host = self.host.clone();
        let username = self.username.clone();
        let key = self.private_key.clone();
        let passphrase = self.passphrase.clone();
        let port = self.port;

        let join_result =
            tokio::task::spawn_blocking(move || -> Result<Option<Vec<u8>>, AppError> {
                let host =
                    host.ok_or_else(|| AppError::Config("SSH host not configured".to_string()))?;
                let username = username
                    .ok_or_else(|| AppError::Config("SSH username not configured".to_string()))?;
                let key =
                    key.ok_or_else(|| AppError::Config("SSH key not configured".to_string()))?;

                let address = format!("{host}:{port}");
                let tcp = std::net::TcpStream::connect(address.clone()).map_err(|e| {
                    AppError::Network(format!("SSH connection to {address} failed: {e}"))
                })?;
                let mut session = ssh2::Session::new()
                    .ok_or_else(|| AppError::Network("Failed to create SSH session".to_string()))?;
                session.set_tcp_stream(tcp);
                session
                    .handshake()
                    .map_err(|e| AppError::Network(format!("SSH handshake failed: {e}")))?;
                session
                    .userauth_pubkey_memory(&username, None, &key, passphrase.as_deref())
                    .map_err(|e| AppError::Network(format!("SSH authentication failed: {e}")))?;

                let sftp = session
                    .sftp()
                    .map_err(|e| AppError::Network(format!("SFTP init failed: {e}")))?;
                match sftp.open(Path::new(&path)) {
                    Ok(mut file) => {
                        let mut buf = Vec::new();
                        file.read_to_end(&mut buf)
                            .map_err(|e| AppError::Network(format!("SFTP read failed: {e}")))?;
                        Ok(Some(buf))
                    }
                    Err(e)
                        if e.code() == ErrorCode::Session(SSH_NO_SUCH_FILE)
                            || e.message().contains("No such") =>
                    {
                        Ok(None)
                    }
                    Err(e) => Err(AppError::Network(format!("SFTP open failed: {e}"))),
                }
            })
            .await
            .map_err(|e| AppError::Network(format!("SSH task join failed: {e}")))?;

        join_result
    }

    async fn push(&self, mode: SyncMode, data: Vec<u8>) -> Result<(), AppError> {
        let path = self.path_for_mode(mode).to_string();
        let host = self.host.clone();
        let username = self.username.clone();
        let key = self.private_key.clone();
        let passphrase = self.passphrase.clone();
        let port = self.port;
        let join_result = tokio::task::spawn_blocking(move || -> Result<(), AppError> {
            let host =
                host.ok_or_else(|| AppError::Config("SSH host not configured".to_string()))?;
            let username = username
                .ok_or_else(|| AppError::Config("SSH username not configured".to_string()))?;
            let key = key.ok_or_else(|| AppError::Config("SSH key not configured".to_string()))?;

            let address = format!("{host}:{port}");
            let tcp = std::net::TcpStream::connect(address.clone()).map_err(|e| {
                AppError::Network(format!("SSH connection to {address} failed: {e}"))
            })?;
            let mut session = ssh2::Session::new()
                .ok_or_else(|| AppError::Network("Failed to create SSH session".to_string()))?;
            session.set_tcp_stream(tcp);
            session
                .handshake()
                .map_err(|e| AppError::Network(format!("SSH handshake failed: {e}")))?;
            session
                .userauth_pubkey_memory(&username, None, &key, passphrase.as_deref())
                .map_err(|e| AppError::Network(format!("SSH authentication failed: {e}")))?;

            let sftp = session
                .sftp()
                .map_err(|e| AppError::Network(format!("SFTP init failed: {e}")))?;
            let mut file = sftp
                .create(Path::new(&path))
                .map_err(|e| AppError::Network(format!("SFTP create failed: {e}")))?;
            file.write_all(&data)
                .map_err(|e| AppError::Network(format!("SFTP write failed: {e}")))?;
            file.flush()
                .map_err(|e| AppError::Network(format!("SFTP flush failed: {e}")))?;
            Ok(())
        })
        .await
        .map_err(|e| AppError::Network(format!("SSH task join failed: {e}")))?;

        join_result
    }

    fn is_configured(&self) -> bool {
        self.host.is_some() && self.username.is_some() && self.private_key.is_some()
    }

    fn name(&self) -> &'static str {
        "ssh"
    }
}

struct HttpSyncProvider {
    client: Client,
    download_url: Option<String>,
    upload_url: Option<String>,
    auth_header: Option<String>,
}

impl HttpSyncProvider {
    fn new(cfg: HttpSyncConfig) -> Self {
        let client = Client::new();
        let auth_header = cfg.auth_header.clone().or_else(|| {
            cfg.auth_header_env
                .as_deref()
                .and_then(|k| std::env::var(k).ok())
        });

        Self {
            client,
            download_url: cfg.download_url.clone(),
            upload_url: cfg.upload_url.clone(),
            auth_header,
        }
    }

    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if let Some(header) = &self.auth_header {
            req.header("Authorization", header)
        } else {
            req
        }
    }
}

#[async_trait]
impl SyncProvider for HttpSyncProvider {
    async fn pull(&self, _mode: SyncMode) -> Result<Option<Vec<u8>>, AppError> {
        let url = match &self.download_url {
            Some(u) => u,
            None => return Ok(None),
        };
        let resp = self
            .apply_auth(self.client.get(url))
            .send()
            .await
            .map_err(|e| AppError::Network(format!("HTTP pull failed: {e}")))?;

        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            return Err(AppError::Network(format!(
                "HTTP pull failed with status {}",
                resp.status()
            )));
        }

        let bytes = resp
            .bytes()
            .await
            .map_err(|e| AppError::Network(format!("HTTP pull read failed: {e}")))?;
        Ok(Some(bytes.to_vec()))
    }

    async fn push(&self, _mode: SyncMode, data: Vec<u8>) -> Result<(), AppError> {
        let url = self
            .upload_url
            .as_ref()
            .ok_or_else(|| AppError::Config("HTTP upload_url not configured".to_string()))?;
        let resp = self
            .apply_auth(self.client.put(url))
            .header("Content-Type", "application/octet-stream")
            .body(data)
            .send()
            .await
            .map_err(|e| AppError::Network(format!("HTTP push failed: {e}")))?;

        if !resp.status().is_success() {
            return Err(AppError::Network(format!(
                "HTTP push failed with status {}",
                resp.status()
            )));
        }
        Ok(())
    }

    fn is_configured(&self) -> bool {
        self.download_url.is_some() && self.upload_url.is_some()
    }

    fn name(&self) -> &'static str {
        "http"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::get_app_config_dir;
    use tempfile::TempDir;

    struct MockProvider {
        pub pulls: Arc<Mutex<usize>>,
        pub pushes: Arc<Mutex<Option<Vec<u8>>>>,
        pub pull_payload: Option<Vec<u8>>,
    }

    #[async_trait]
    impl SyncProvider for MockProvider {
        async fn pull(&self, _mode: SyncMode) -> Result<Option<Vec<u8>>, AppError> {
            if let Ok(mut guard) = self.pulls.lock().await {
                *guard += 1;
            }
            Ok(self.pull_payload.clone())
        }

        async fn push(&self, _mode: SyncMode, data: Vec<u8>) -> Result<(), AppError> {
            if let Ok(mut guard) = self.pushes.lock().await {
                *guard = Some(data);
            }
            Ok(())
        }

        fn is_configured(&self) -> bool {
            true
        }

        fn name(&self) -> &'static str {
            "mock"
        }
    }

    fn manager_with_provider(
        enabled: bool,
        provider: Box<dyn SyncProvider>,
        db_path: &Path,
        mode: SyncMode,
    ) -> SyncManager {
        SyncManager {
            enabled,
            mode: Some(mode),
            provider_kind: SyncProviderKind::None,
            provider,
            db_path: db_path.to_path_buf(),
            db_handle: RwLock::new(None),
        }
    }

    #[tokio::test]
    async fn disabled_sync_noops() {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("cc-switch.db");

        let pulls = Arc::new(Mutex::new(0usize));
        let pushes = Arc::new(Mutex::new(None));
        let provider = MockProvider {
            pulls: pulls.clone(),
            pushes: pushes.clone(),
            pull_payload: None,
        };
        let manager = manager_with_provider(false, Box::new(provider), &db_path, SyncMode::Raw);

        manager.pull_startup().await.unwrap();
        manager.push_on_shutdown().await.unwrap();

        assert_eq!(*pulls.lock().await, 0);
        assert!(pushes.lock().await.is_none());
    }

    #[tokio::test]
    async fn pull_raw_updates_file() {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("cc-switch.db");
        let payload = b"hello-world".to_vec();

        let provider = MockProvider {
            pulls: Arc::new(Mutex::new(0)),
            pushes: Arc::new(Mutex::new(None)),
            pull_payload: Some(payload.clone()),
        };
        let manager = manager_with_provider(true, Box::new(provider), &db_path, SyncMode::Raw);

        manager.pull_startup().await.unwrap();

        let stored = fs::read(&db_path).unwrap();
        assert_eq!(stored, payload);
    }

    #[tokio::test]
    async fn push_dump_exports_sql() {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("cc-switch.db");

        // create small sqlite db
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)", [])
                .unwrap();
            conn.execute("INSERT INTO t (name) VALUES ('alice')", [])
                .unwrap();
        }

        let pushes = Arc::new(Mutex::new(None));
        let provider = MockProvider {
            pulls: Arc::new(Mutex::new(0)),
            pushes: pushes.clone(),
            pull_payload: None,
        };
        let manager = manager_with_provider(true, Box::new(provider), &db_path, SyncMode::Dump);

        manager.push_on_shutdown().await.unwrap();

        let pushed = pushes.lock().await.clone().unwrap();
        let dumped = String::from_utf8(pushed).unwrap();
        assert!(dumped.contains("CREATE TABLE"));
        assert!(dumped.contains("INSERT INTO \"t\""));
    }
}
