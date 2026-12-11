/*
 * Part of xfer.
 * Copyright (C) Grzegorz Antoniak <xfer@anadoxin.org>
 *
 * SPDX-License-Identifier: GPL-3.0-only
 */

use super::{Command, CommandContext, CommandResult, Completion, Handler, ParserContext};
use anyhow::Result;

pub(super) struct Devices;
impl Command for Devices {
    fn names(&self) -> &'static [&'static str] {
        &["devices"]
    }
    fn handler(&self) -> Handler {
        execute
    }
    fn completion(&self) -> Completion {
        Completion::None
    }
    fn help(&self) -> Option<(&'static str, &'static str)> {
        Some(("devices", "list connected AFC and MTP devices"))
    }
}
async fn afc_rows() -> Result<Vec<String>> {
    Ok(crate::afc::devices()
        .await?
        .into_iter()
        .map(|(udid, connection)| format!("afc  {udid}  {connection}  afc://{udid}"))
        .collect())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
async fn mtp_rows() -> Result<Vec<String>> {
    Ok(crate::mtp::devices()
        .await?
        .into_iter()
        .map(|(id, model)| format!("mtp  {id}  USB  mtp://{id}  {model}"))
        .collect())
}

fn execute(context: &mut CommandContext<'_>, parser: &ParserContext<'_>) -> Result<CommandResult> {
    if parser.words().next().is_some() {
        return Ok(vec!["usage: devices".into()].into());
    }
    let app = context.daemon()?;
    let id = app
        .jobs
        .start_output_operation("devices".into(), |mut output| async move {
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            let results = {
                let (afc, mtp) = tokio::join!(afc_rows(), mtp_rows());
                [afc, mtp]
            };
            #[cfg(not(any(target_os = "linux", target_os = "macos")))]
            let results = [afc_rows().await];

            let mut succeeded = false;
            let mut found = false;
            for result in results {
                match result {
                    Ok(rows) => {
                        succeeded = true;
                        found |= !rows.is_empty();
                        for row in rows {
                            output.write_line(&row)?;
                        }
                    }
                    Err(error) => output.write_line(&format!("warning: {error}"))?,
                }
            }
            if !succeeded {
                anyhow::bail!("device discovery failed");
            }
            if !found {
                output.write_line("no devices found")?;
            }
            Ok("device discovery complete".into())
        });
    Ok(CommandResult::JobStarted(id))
}
