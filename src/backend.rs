/*
 * Part of xfer.
 * Copyright (C) Grzegorz Antoniak <xfer@anadoxin.org>
 *
 * SPDX-License-Identifier: GPL-3.0-only
 */

//! Transport-independent backend and connection interfaces.
use crate::{bookmarks::Bookmark, core::Settings, error::NonRetryableError, listing::ListingSink};
use anyhow::{bail, Result};
use async_trait::async_trait;

pub use crate::{s3::S3, sftp::Sftp, smb::Smb, webdav::Webdav};

#[derive(Clone)]
pub struct ConnectOptions {
    pub target: String,
    pub bookmark: Option<Bookmark>,
    pub settings: Settings,
    pub password: Option<crate::credentials::Password>,
}

/// Storage capacity reported by the remote endpoint, in bytes.
pub struct SpaceInfo {
    pub path: String,
    pub total: Option<u64>,
    pub available: Option<u64>,
    pub read_only: bool,
}

#[async_trait]
pub trait Connection: Send + Sync {
    fn protocol(&self) -> &'static str;
    /// Non-secret display identity only; never return credentials or full URLs.
    fn prompt_user(&self) -> String {
        String::new()
    }
    fn prompt_host(&self) -> String {
        String::new()
    }
    async fn list(&self, _path: &str, _output: &mut dyn ListingSink) -> Result<u64> {
        bail!("listing is not implemented for {}", self.protocol())
    }
    async fn space(&self, _path: &str) -> Result<Vec<SpaceInfo>> {
        Err(NonRetryableError(format!(
            "{} does not report available storage",
            self.protocol()
        ))
        .into())
    }
    async fn stat_file(&self, _path: &str) -> Result<crate::transfer::RemoteFile> {
        Err(NonRetryableError(format!(
            "file reads are not implemented for {}",
            self.protocol()
        ))
        .into())
    }
    async fn upload(&self, _local: &std::path::Path, _path: &str, _overwrite: bool) -> Result<()> {
        Err(NonRetryableError(format!(
            "file uploads are not implemented for {}",
            self.protocol()
        ))
        .into())
    }
    /// Upload with byte-level progress when supported by the transport.
    async fn upload_with_progress(
        &self,
        local: &std::path::Path,
        path: &str,
        overwrite: bool,
        _progress: crate::transfer::UploadProgress,
    ) -> Result<()> {
        self.upload(local, path, overwrite).await
    }
    async fn download(
        &self,
        _path: &str,
        _offset: u64,
        _expected: &crate::transfer::RemoteFile,
        _sink: &mut dyn crate::transfer::DownloadSink,
    ) -> Result<()> {
        Err(NonRetryableError(format!(
            "file reads are not implemented for {}",
            self.protocol()
        ))
        .into())
    }
    /// Canonicalize a directory against this connection's current location.
    /// None selects the connection's initial directory (shell-style `cd`).
    fn resolve_directory(&self, path: Option<&str>) -> Result<String> {
        Ok(path.unwrap_or("/").to_owned())
    }
    fn resolve_listing_path(&self, path: &str) -> Result<String> {
        self.resolve_directory(Some(path))
    }
    fn pwd(&self) -> Result<String> {
        bail!("pwd is not implemented for {}", self.protocol())
    }
    async fn change_directory(&mut self, _path: &str) -> Result<()> {
        Err(NonRetryableError(format!("cd is not implemented for {}", self.protocol())).into())
    }
    /// Create a remote directory; parents allows existing directories and creates
    /// missing ancestors. Implementations must not change the working directory.
    async fn create_directory(&self, _path: &str, _parents: bool) -> Result<()> {
        Err(NonRetryableError(format!("mkdir is not implemented for {}", self.protocol())).into())
    }
    /// Rename one regular file to an exact filename. No directory expansion or
    /// automatic replay: a lost reply may mean the mutation already succeeded.
    async fn rename_file(&self, _source: &str, _destination: &str, _overwrite: bool) -> Result<()> {
        Err(NonRetryableError(format!("mv is not implemented for {}", self.protocol())).into())
    }
    /// Delete one exact path with a device-native recursive operation. Only
    /// called for explicit recursive removal. Return false without modifying
    /// anything to let xfer walk the tree instead.
    async fn remove_tree(&self, _path: &str, _directory_hint: bool) -> Result<bool> {
        Ok(false)
    }
    /// Select an exact path without following a final symlink for recursive removal.
    /// Backends must opt in only when directory deletion is non-recursive.
    async fn select_for_removal(
        &self,
        _path: &str,
        _directory_hint: bool,
    ) -> Result<crate::walker::Selection> {
        Err(NonRetryableError(format!(
            "recursive rm is not supported for {}",
            self.protocol()
        ))
        .into())
    }
    /// Remove an empty directory only, never recursively.
    async fn remove_empty_directory(&self, _path: &str) -> Result<()> {
        Err(NonRetryableError(format!(
            "recursive rm is not supported for {}",
            self.protocol()
        ))
        .into())
    }
    /// Remove a single exact non-directory path, with no implicit retry.
    async fn remove_file(&self, _path: &str) -> Result<()> {
        Err(NonRetryableError(format!("rm is not implemented for {}", self.protocol())).into())
    }
    async fn complete_directories(&self, _input: &str) -> Result<crate::cache::PathCompletion> {
        bail!(
            "directory completion is not available for {}",
            self.protocol()
        )
    }
    async fn complete_paths(&self, _input: &str) -> Result<crate::cache::PathCompletion> {
        bail!("path completion is not available for {}", self.protocol())
    }
    async fn disconnect(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
pub trait Backend: Send + Sync {
    fn protocol(&self) -> &'static str;
    fn register_settings(&self, settings: &mut Settings);
    fn initialize(&self, _settings: &Settings) -> Result<()> {
        Ok(())
    }
    async fn connect(&self, _options: ConnectOptions) -> Result<Box<dyn Connection>> {
        bail!("{} backend is not implemented yet", self.protocol())
    }
    async fn connect_with_output(
        &self,
        options: ConnectOptions,
        _output: &mut crate::core::OutputStore,
    ) -> Result<Box<dyn Connection>> {
        self.connect(options).await
    }
}

/// Shared exact-file syntax, also enforced by backends used without the CLI.
pub(crate) fn validate_rename_paths(source: &str, destination: &str) -> Result<()> {
    for path in [source, destination] {
        if path.is_empty()
            || path.len() > 64 * 1024
            || path.chars().any(char::is_control)
            || matches!(path.rsplit('/').next(), Some("" | "." | ".."))
        {
            return Err(NonRetryableError(
                "mv requires two exact file paths (at most 64 KiB each), not directories (no trailing slash)".into(),
            )
            .into());
        }
    }
    Ok(())
}

pub(crate) fn validate_file_path(path: &str) -> Result<()> {
    if path.is_empty()
        || path.len() > 64 * 1024
        || path.chars().any(char::is_control)
        || matches!(path.rsplit('/').next(), Some("" | "." | ".."))
    {
        return Err(NonRetryableError(
            "rm requires an exact file path (at most 64 KiB), not a directory".into(),
        )
        .into());
    }
    Ok(())
}
