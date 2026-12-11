/*
 * Part of xfer.
 * Copyright (C) Grzegorz Antoniak <xfer@anadoxin.org>
 *
 * SPDX-License-Identifier: GPL-3.0-only
 */

use super::{Command, CommandContext, CommandResult, Completion, Handler, ParserContext};
use crate::{error::NonRetryableError, listing::human_size, transfer::safe_name};
use anyhow::{bail, Result};

const USAGE: &str = "df [-h] [--] [path]";

pub(super) struct Df;
impl Command for Df {
    fn names(&self) -> &'static [&'static str] {
        &["df"]
    }

    fn handler(&self) -> Handler {
        execute
    }

    fn help(&self) -> Option<(&'static str, &'static str)> {
        Some((USAGE, "show available remote storage"))
    }

    fn completion(&self) -> Completion {
        Completion::RemotePath {
            kind: crate::ipc::pb::CompletionKind::RemotePath,
            multiple_arguments: false,
        }
    }

    fn accepts_path_completion(&self, arguments: &[String], path: &str) -> bool {
        parse(arguments.iter().map(String::as_str)).is_ok_and(|(_, operand)| operand.is_none())
            && (!path.starts_with('-') || arguments.iter().any(|arg| arg == "--"))
    }
}

fn parse<'a>(words: impl Iterator<Item = &'a str>) -> Result<(bool, Option<&'a str>)> {
    let mut human = false;
    let mut path = None;
    let mut options = true;
    for word in words {
        match word {
            "--" if options => options = false,
            "-h" if options => human = true,
            flag if options && flag.starts_with('-') => bail!("unknown option {flag}: {USAGE}"),
            operand if !operand.is_empty() && path.is_none() => path = Some(operand),
            _ => bail!("usage: {USAGE}"),
        }
    }
    Ok((human, path))
}

fn execute(context: &mut CommandContext<'_>, parser: &ParserContext<'_>) -> Result<CommandResult> {
    let (human, path) = parse(parser.words())?;
    let path = path.unwrap_or(".").to_owned();
    let app = context.daemon()?;
    let connection = app.connection.clone();
    let id = app
        .jobs
        .start_output_operation(parser.line.into(), move |mut output| async move {
            let active = connection.lock().await;
            let active = active
                .as_ref()
                .ok_or_else(|| NonRetryableError("not connected; use connect first".into()))?;
            let rows = active.space(&path).await?;
            if rows.is_empty() {
                return Err(NonRetryableError("no remote storage reported".into()).into());
            }
            let heading = if human {
                "Available"
            } else {
                "Available (bytes)"
            };
            let total_heading = if human { "Total" } else { "Total (bytes)" };
            output.write_line(&format!("{heading:>20} {total_heading:>20}  Path"))?;
            let size = |bytes: Option<u64>| {
                bytes.map_or_else(
                    || "-".to_owned(),
                    |bytes| {
                        if human {
                            human_size(bytes)
                        } else {
                            bytes.to_string()
                        }
                    },
                )
            };
            for row in rows {
                let path = safe_name(&row.path);
                let mode = if row.read_only { " (read-only)" } else { "" };
                output.write_line(&format!(
                    "{:>20} {:>20}  {path}{mode}",
                    size(row.available),
                    size(row.total),
                ))?;
            }
            Ok(String::new())
        });
    Ok(CommandResult::JobStarted(id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn df_takes_one_optional_path_and_a_human_readable_flag() {
        assert_eq!(parse([].into_iter()).unwrap(), (false, None));
        assert_eq!(
            parse(["-h", "--", "-path"].into_iter()).unwrap(),
            (true, Some("-path"))
        );
        assert!(parse(["-x"].into_iter()).is_err());
        assert!(parse(["foo", "bar"].into_iter()).is_err());
    }
}
