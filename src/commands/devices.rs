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
        Some(("devices", "list connected AFC devices"))
    }
}
fn execute(context: &mut CommandContext<'_>, parser: &ParserContext<'_>) -> Result<CommandResult> {
    if parser.words().next().is_some() {
        return Ok(vec!["usage: devices".into()].into());
    }
    let app = context.daemon()?;
    let id = app
        .jobs
        .start_output_operation("devices".into(), |mut output| async move {
            let devices = crate::afc::devices().await?;
            if devices.is_empty() {
                output.write_line("no AFC devices found")?;
            }
            for (udid, connection) in devices {
                output.write_line(&format!("afc  {udid}  {connection}  afc://{udid}"))?;
            }
            Ok("device discovery complete".into())
        });
    Ok(CommandResult::JobStarted(id))
}
