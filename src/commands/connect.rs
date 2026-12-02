/*
 * Part of xfer.
 * Copyright (C) Grzegorz Antoniak <xfer@anadoxin.org>
 *
 * SPDX-License-Identifier: GPL-3.0-only
 */

//! Connection setup, bookmarks, credentials and retried backend initialization.
use super::{Command, CommandContext, CommandResult, Completion, Handler, ParserContext};
use crate::{
    core::JobId,
    daemon::{Daemon, SessionInfo},
};
use anyhow::{bail, Result};

pub(super) struct Connect;
impl Command for Connect {
    fn names(&self) -> &'static [&'static str] {
        &["connect", "open"]
    }
    fn handler(&self) -> Handler {
        execute
    }
    fn completion(&self) -> Completion {
        Completion::RemotePath {
            kind: crate::ipc::pb::CompletionKind::Bookmark,
            multiple_arguments: false,
        }
    }
    fn record_history_for(&self, parser: &ParserContext<'_>) -> bool {
        !parser.words().any(crate::credentials::sensitive_url)
    }
    fn help(&self) -> Option<(&'static str, &'static str)> {
        Some(("connect <url|name>", "connect using a protocol or bookmark"))
    }
}
fn execute(context: &mut CommandContext<'_>, parser: &ParserContext<'_>) -> Result<CommandResult> {
    let CommandContext::Daemon { app, password } = context else {
        bail!("connect must run in the daemon");
    };
    let Some(target) = parser.words().next() else {
        return Ok(vec!["usage: connect <protocol://target | bookmark>".into()].into());
    };
    match start(app, target, password.take()) {
        Ok(id) => Ok(CommandResult::JobStarted(id)),
        Err(error) if error.is::<crate::credentials::PasswordRequired>() => {
            Ok(CommandResult::PasswordRequired(target.to_owned()))
        }
        Err(error) => Err(error),
    }
}

fn start(
    app: &mut Daemon,
    target: &str,
    password: Option<crate::credentials::Password>,
) -> Result<JobId> {
    let bookmark = if target.contains("://") {
        None
    } else {
        Some(
            crate::bookmarks::load(std::path::Path::new(
                app.settings.text("bookmarks:file").unwrap(),
            ))?
            .remove(target)
            .ok_or_else(|| anyhow::anyhow!("unknown bookmark: {target}"))?,
        )
    };
    let token = bookmark
        .as_ref()
        .map(|value| value.protocol.as_str())
        .or_else(|| target.split_once("://").map(|(token, _)| token))
        .unwrap_or("");
    let token = match token {
        "http" | "https" | "dav" | "davs" | "webdavs" => "webdav",
        token => token,
    };
    if token == "webdav" {
        crate::webdav::validate_target(
            bookmark
                .as_ref()
                .map(|bookmark| bookmark.url.as_str())
                .unwrap_or(target),
            &app.settings,
            bookmark.as_ref(),
        )?;
    }
    if token == "sftp" {
        crate::sftp::request_window(&app.settings)?;
    }
    if token == "smb" {
        crate::smb::validate_target(
            bookmark
                .as_ref()
                .map(|bookmark| bookmark.url.as_str())
                .unwrap_or(target),
            &app.settings,
            bookmark.as_ref(),
        )?;
    }
    if password.is_some() && !matches!(token, "sftp" | "smb" | "webdav") {
        anyhow::bail!("interactive passwords are only supported for sftp, smb or webdav");
    }
    let backend = app
        .backends
        .get(token)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("no backend for protocol: {token}"))?;
    if bookmark
        .as_ref()
        .is_some_and(|bookmark| bookmark.password_interactive)
        && password.is_none()
    {
        return Err(crate::credentials::PasswordRequired.into());
    }
    let password = password.or_else(|| {
        bookmark
            .as_ref()
            .and_then(|bookmark| bookmark.password.clone())
    });
    let cache_options = crate::cache::CacheOptions::from_settings(&app.settings)?;
    let options = crate::backend::ConnectOptions {
        target: target.to_owned(),
        bookmark,
        settings: app.settings.clone(),
        password,
    };
    let connection = app.connection.clone();
    let session = app.session.clone();
    Ok(app.jobs.start_retrying_operation(
        format!("connect {}", crate::credentials::connection_label(target)),
        move |mut output| {
            let connection = connection.clone();
            let backend = backend.clone();
            let options = options.clone();
            let cache_options = cache_options.clone();
            let session = session.clone();
            async move {
                // Serialize changes per attempt; the lock is released during backoff.
                let mut active = connection.lock().await;
                let new = backend.connect_with_output(options, &mut output).await?;
                let message = format!("connected {}", new.protocol());
                let info = SessionInfo::connected(new.as_ref());
                *active = Some(Box::new(crate::cache::CachedConnection::new(
                    new,
                    cache_options,
                )));
                *session.lock().expect("session state poisoned") = info;
                Ok(message)
            }
        },
    ))
}
