/*
 * Part of xfer.
 * Copyright (C) Grzegorz Antoniak <xfer@anadoxin.org>
 *
 * SPDX-License-Identifier: GPL-3.0-only
 */

//! Apple File Conduit over usbmuxd.
use crate::{
    backend::{Backend, ConnectOptions, Connection},
    core::Settings,
    error::NonRetryableError,
    listing::{Content, DirectoryInfo, FileInfo, ListingSink},
    transfer::{DownloadSink, RemoteFile},
};
use anyhow::Result;
use async_trait::async_trait;
use idevice::{
    afc::{errors::AfcError, opcode::AfcFopenMode, AfcClient},
    lockdown::LockdownClient,
    usbmuxd::{RawPacket, UsbmuxdAddr},
    IdeviceError, IdeviceService,
};
use std::{path::Path, time::Duration};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

pub struct Afc;
fn permanent(message: impl Into<String>) -> anyhow::Error {
    NonRetryableError(message.into()).into()
}
fn err(e: impl std::fmt::Display) -> anyhow::Error {
    permanent(format!("AFC: {e}"))
}

pub async fn devices() -> Result<Vec<(String, String)>> {
    let addr = UsbmuxdAddr::from_env_var().map_err(err)?;
    let mut mux = addr.connect(1).await.map_err(err)?;
    let devices = mux.get_devices().await.map_err(err)?;
    Ok(devices
        .into_iter()
        .filter(|d| target(&format!("afc://{}", d.udid)).is_ok())
        .map(|d| {
            let connection = match d.connection_type {
                idevice::usbmuxd::Connection::Usb => "USB",
                idevice::usbmuxd::Connection::Network(_) => "network",
                idevice::usbmuxd::Connection::Unknown(_) => "unknown",
            };
            (d.udid, connection.to_owned())
        })
        .collect())
}

fn target(value: &str) -> Result<String> {
    let raw = value
        .strip_prefix("afc://")
        .ok_or_else(|| permanent("expected afc://<device-udid>"))?;
    let raw = raw.strip_suffix('/').unwrap_or(raw);
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-') {
        return Err(permanent("expected afc://<device-udid>"));
    }
    Ok(raw.to_ascii_uppercase())
}
fn resolve(cwd: &str, path: &str) -> Result<String> {
    if path.chars().any(char::is_control) {
        return Err(permanent("invalid AFC path"));
    }
    let mut parts: Vec<&str> = if path.starts_with('/') {
        vec![]
    } else {
        cwd.split('/').filter(|p| !p.is_empty()).collect()
    };
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            _ => parts.push(part),
        }
    }
    Ok(format!("/{}", parts.join("/")))
}

// ReadPairRecord returns result 2 when no record exists. Do not treat other
// daemon errors or malformed responses as a request to create a pairing.
async fn record_missing(addr: &UsbmuxdAddr, udid: &str) -> Result<bool> {
    let mut socket = addr.to_socket().await.map_err(err)?;
    let mut request = plist::Dictionary::new();
    request.insert("MessageType".into(), "ReadPairRecord".into());
    request.insert("PairRecordID".into(), udid.into());
    let bytes: Vec<u8> = RawPacket::new(request, 1, 8, 1).into();
    socket.write_all(&bytes).await.map_err(err)?;
    let mut header = [0; 16];
    socket.read_exact(&mut header).await.map_err(err)?;
    let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
    if !(16..=1024 * 1024).contains(&len) {
        return Err(permanent("invalid usbmuxd response length"));
    }
    let mut bytes = vec![0; len];
    bytes[..16].copy_from_slice(&header);
    socket.read_exact(&mut bytes[16..]).await.map_err(err)?;
    let response =
        RawPacket::try_from(bytes.as_slice()).map_err(|_| permanent("invalid usbmuxd response"))?;
    if response.version != 1 || response.tag != 1 || response.message != 8 {
        return Err(permanent("unexpected usbmuxd response"));
    }
    if response
        .plist
        .get("PairRecordData")
        .and_then(|v| v.as_data())
        .is_some()
    {
        return Ok(false);
    }
    if response
        .plist
        .get("Number")
        .and_then(|v| v.as_unsigned_integer())
        == Some(2)
    {
        return Ok(true);
    }
    Err(permanent("usbmuxd could not read the pairing record"))
}

#[async_trait]
impl Backend for Afc {
    fn protocol(&self) -> &'static str {
        "afc"
    }
    fn register_settings(&self, _: &mut Settings) {}
    async fn connect(&self, options: ConnectOptions) -> Result<Box<dyn Connection>> {
        self.connect_inner(options, None).await
    }
    async fn connect_with_output(
        &self,
        options: ConnectOptions,
        output: &mut crate::core::OutputStore,
    ) -> Result<Box<dyn Connection>> {
        self.connect_inner(options, Some(output)).await
    }
}

impl Afc {
    async fn connect_inner(
        &self,
        options: ConnectOptions,
        output: Option<&mut crate::core::OutputStore>,
    ) -> Result<Box<dyn Connection>> {
        let value = options
            .bookmark
            .as_ref()
            .map(|b| b.url.as_str())
            .unwrap_or(&options.target);
        let udid = target(value)?;
        let addr = UsbmuxdAddr::from_env_var().map_err(err)?;
        let mut mux = addr.connect(1).await.map_err(err)?;
        let devices = mux.get_devices().await.map_err(err)?;
        let device = devices
            .into_iter()
            .find(|d| d.udid.eq_ignore_ascii_case(&udid))
            .ok_or_else(|| permanent("AFC device is not connected"))?;
        let provider = device.to_provider(addr.clone(), "xfer");
        let missing = record_missing(&addr, &device.udid).await?;
        let initial = if missing {
            None
        } else {
            Some(AfcClient::connect(&provider).await)
        };
        let needs_pair = missing || matches!(&initial, Some(Err(IdeviceError::InvalidHostID)));
        let client = if needs_pair {
            if let Some(output) = output {
                output.write_line(
                    "Unlock the iPhone, tap Trust, and enter its passcode. Waiting for pairing...",
                )?;
            }
            let buid = mux.get_buid().await.map_err(err)?;
            let mut lockdown = LockdownClient::connect(&provider).await.map_err(err)?;
            let host_id = uuid::Uuid::new_v4().to_string().to_uppercase();
            let record = tokio::time::timeout(
                Duration::from_secs(120),
                lockdown.pair(host_id, buid, Some("xfer")),
            )
            .await
            .map_err(|_| permanent("pairing timed out; unlock the iPhone and accept Trust"))?
            .map_err(|e| {
                permanent(format!(
                    "pairing failed: {e}; unlock the iPhone and accept Trust"
                ))
            })?;
            mux.save_pair_record(&device.udid, record.serialize().map_err(err)?)
                .await
                .map_err(err)?;
            AfcClient::connect(&provider).await.map_err(err)?
        } else {
            initial
                .expect("existing record has a connection result")
                .map_err(err)?
        };
        drop(client);
        Ok(Box::new(AfcConnection {
            provider,
            udid: device.udid,
            cwd: "/".into(),
        }))
    }
}

struct AfcConnection {
    provider: idevice::provider::UsbmuxdProvider,
    udid: String,
    cwd: String,
}
impl AfcConnection {
    async fn client(&self) -> Result<AfcClient> {
        AfcClient::connect(&self.provider).await.map_err(err)
    }
}
fn metadata_info(name: String, info: &std::collections::HashMap<String, String>) -> Content {
    let modified = info
        .get("st_mtime")
        .and_then(|s| s.parse::<i64>().ok())
        .map(chrono::DateTime::from_timestamp_nanos);
    let size = info.get("st_size").and_then(|s| s.parse().ok());
    if info.get("st_ifmt").is_some_and(|s| s == "S_IFDIR") {
        Content::Directory(DirectoryInfo {
            name,
            modified,
            size,
            unix: None,
        })
    } else {
        Content::File(FileInfo {
            name,
            modified,
            size,
            unix: None,
        })
    }
}
fn remote(info: &std::collections::HashMap<String, String>) -> Result<RemoteFile> {
    if info.get("st_ifmt").map(String::as_str) != Some("S_IFREG") {
        return Err(permanent("not a regular AFC file"));
    }
    Ok(RemoteFile {
        size: info
            .get("st_size")
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| permanent("AFC file size is unavailable"))?,
        revision: info.get("st_mtime").cloned(),
    })
}
#[async_trait]
impl Connection for AfcConnection {
    fn protocol(&self) -> &'static str {
        "afc"
    }
    fn prompt_host(&self) -> String {
        self.udid.clone()
    }
    fn pwd(&self) -> Result<String> {
        Ok(self.cwd.clone())
    }
    fn resolve_directory(&self, path: Option<&str>) -> Result<String> {
        resolve(&self.cwd, path.unwrap_or("/"))
    }
    async fn change_directory(&mut self, path: &str) -> Result<()> {
        let path = resolve(&self.cwd, path)?;
        self.client()
            .await?
            .list_dir(path.clone())
            .await
            .map_err(err)?;
        self.cwd = path;
        Ok(())
    }
    async fn list(&self, path: &str, output: &mut dyn ListingSink) -> Result<u64> {
        let path = resolve(&self.cwd, path)?;
        let mut client = self.client().await?;
        let info = client.get_file_info_raw(path.clone()).await.map_err(err)?;
        if info.get("st_ifmt").map(String::as_str) != Some("S_IFDIR") {
            output.emit_file(metadata_info(
                path.rsplit('/').next().unwrap_or(&path).into(),
                &info,
            ))?;
            return Ok(1);
        }
        let mut count = 0;
        for name in client.list_dir(path.clone()).await.map_err(err)? {
            if name == "." || name == ".." {
                continue;
            }
            let item = format!("{}/{}", path.trim_end_matches('/'), name);
            let info = client.get_file_info_raw(item).await.map_err(err)?;
            output.emit(metadata_info(name, &info))?;
            count += 1;
        }
        Ok(count)
    }
    async fn stat_file(&self, path: &str) -> Result<RemoteFile> {
        let info = self
            .client()
            .await?
            .get_file_info_raw(resolve(&self.cwd, path)?)
            .await
            .map_err(err)?;
        remote(&info)
    }
    async fn download(
        &self,
        path: &str,
        offset: u64,
        expected: &RemoteFile,
        sink: &mut dyn DownloadSink,
    ) -> Result<()> {
        let path = resolve(&self.cwd, path)?;
        let mut client = self.client().await?;
        let before = remote(&client.get_file_info_raw(path.clone()).await.map_err(err)?)?;
        if before.size != expected.size
            || before.revision != expected.revision
            || offset > expected.size
        {
            return Err(permanent("AFC file changed or resume offset is invalid"));
        }
        let mut file = client
            .open(path.clone(), AfcFopenMode::RdOnly)
            .await
            .map_err(err)?;
        file.seek(std::io::SeekFrom::Start(offset))
            .await
            .map_err(err)?;
        let mut left = expected.size - offset;
        let mut buf = vec![0; 65536];
        while left > 0 {
            let cap = left.min(buf.len() as u64) as usize;
            let n = file.read(&mut buf[..cap]).await.map_err(err)?;
            if n == 0 {
                return Err(permanent("unexpected end of AFC file"));
            }
            sink.write(&buf[..n])?;
            left -= n as u64;
        }
        file.close().await.map_err(err)?;
        let after = remote(&client.get_file_info_raw(path).await.map_err(err)?)?;
        if after.size != expected.size || after.revision != expected.revision {
            return Err(permanent("AFC file changed during download"));
        }
        Ok(())
    }
    async fn upload(&self, local: &Path, path: &str, overwrite: bool) -> Result<()> {
        let path = resolve(&self.cwd, path)?;
        let mut client = self.client().await?;
        match client.get_file_info_raw(path.clone()).await {
            Ok(_) if !overwrite => return Err(permanent("AFC destination already exists")),
            Ok(info) if info.get("st_ifmt").map(String::as_str) != Some("S_IFREG") => {
                return Err(permanent("AFC destination is not a regular file"))
            }
            Ok(_) => {}
            Err(IdeviceError::Afc(AfcError::ObjectNotFound)) => {}
            Err(e) => return Err(err(e)),
        }
        let mut source = std::fs::File::open(local).map_err(err)?;
        let mut file = client.open(path, AfcFopenMode::WrOnly).await.map_err(err)?;
        let mut buf = vec![0; 65536];
        loop {
            let n = std::io::Read::read(&mut source, &mut buf).map_err(err)?;
            if n == 0 {
                break;
            }
            file.write_all(&buf[..n]).await.map_err(err)?;
        }
        file.close().await.map_err(err)?;
        Ok(())
    }
    async fn select_for_removal(
        &self,
        path: &str,
        _directory_hint: bool,
    ) -> Result<crate::walker::Selection> {
        use crate::walker::WalkSource;
        crate::backend::validate_file_path(path)?;
        let resolved = resolve(&self.cwd, path)?;
        if resolved == "/" {
            return Err(permanent("cannot remove the AFC root"));
        }
        let info = self
            .client()
            .await?
            .get_file_info_raw(resolved)
            .await
            .map_err(err)?;
        if info.get("st_ifmt").map(String::as_str) == Some("S_IFLNK") {
            return Err(permanent("recursive rm refuses AFC symbolic links"));
        }
        crate::walker::RemoteSource(self).select(path).await
    }
    async fn remove_empty_directory(&self, path: &str) -> Result<()> {
        crate::backend::validate_file_path(path)?;
        let path = resolve(&self.cwd, path)?;
        if path == "/" {
            return Err(permanent("cannot remove the AFC root"));
        }
        let mut client = self.client().await?;
        let info = client.get_file_info_raw(path.clone()).await.map_err(err)?;
        if info.get("st_ifmt").map(String::as_str) != Some("S_IFDIR") {
            return Err(permanent("AFC path is not a directory"));
        }
        client.remove(path).await.map_err(err)
    }
    async fn remove_file(&self, path: &str) -> Result<()> {
        crate::backend::validate_file_path(path)?;
        let path = resolve(&self.cwd, path)?;
        let mut client = self.client().await?;
        let info = client.get_file_info_raw(path.clone()).await.map_err(err)?;
        if info.get("st_ifmt").map(String::as_str) == Some("S_IFDIR") {
            return Err(permanent("AFC path is a directory"));
        }
        client.remove(path).await.map_err(err)
    }
    async fn rename_file(&self, source: &str, destination: &str, overwrite: bool) -> Result<()> {
        crate::backend::validate_rename_paths(source, destination)?;
        let source = resolve(&self.cwd, source)?;
        let destination = resolve(&self.cwd, destination)?;
        let mut client = self.client().await?;
        let info = client
            .get_file_info_raw(source.clone())
            .await
            .map_err(err)?;
        if info.get("st_ifmt").map(String::as_str) != Some("S_IFREG") {
            return Err(permanent("AFC source is not a regular file"));
        }
        match client.get_file_info_raw(destination.clone()).await {
            Ok(_) if !overwrite => return Err(permanent("AFC destination already exists")),
            Ok(info) if info.get("st_ifmt").map(String::as_str) != Some("S_IFREG") => {
                return Err(permanent("AFC destination is not a regular file"))
            }
            Ok(_) | Err(IdeviceError::Afc(AfcError::ObjectNotFound)) => {}
            Err(e) => return Err(err(e)),
        }
        client.rename(source, destination).await.map_err(err)
    }
    async fn create_directory(&self, path: &str, parents: bool) -> Result<()> {
        let path = resolve(&self.cwd, path)?;
        let mut client = self.client().await?;
        if !parents {
            return client.mk_dir(path).await.map_err(err);
        }
        let mut current = String::new();
        for part in path.split('/').filter(|p| !p.is_empty()) {
            current.push('/');
            current.push_str(part);
            match client.get_file_info_raw(current.clone()).await {
                Ok(info) if info.get("st_ifmt").map(String::as_str) == Some("S_IFDIR") => {}
                Ok(_) => return Err(permanent("AFC path component is not a directory")),
                Err(IdeviceError::Afc(AfcError::ObjectNotFound)) => {
                    client.mk_dir(current.clone()).await.map_err(err)?
                }
                Err(e) => return Err(err(e)),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_requires_only_a_device_id() {
        assert_eq!(
            target("afc://00008110-001615e11186401e/").unwrap(),
            "00008110-001615E11186401E"
        );
        for input in [
            "afc://",
            "afc://x",
            "afc://ab/path",
            "afc://ab?x",
            "afc://user@ab",
            "afc://ab:2",
        ] {
            assert!(target(input).is_err(), "{input}");
        }
    }

    #[test]
    fn paths_stay_under_the_afc_root() {
        assert_eq!(
            resolve("/DCIM/100APPLE", "../101APPLE").unwrap(),
            "/DCIM/101APPLE"
        );
        assert_eq!(resolve("/DCIM", "../../../Books").unwrap(), "/Books");
        assert_eq!(resolve("/DCIM", "/Downloads").unwrap(), "/Downloads");
        assert!(resolve("/", "a\0b").is_err());
    }

    #[tokio::test]
    async fn pair_record_check_distinguishes_missing_from_errors() {
        use tokio::net::UnixListener;
        for (number, expected) in [(2u64, Some(true)), (3, None)] {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("usbmuxd");
            let listener = UnixListener::bind(&path).unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut header = [0; 16];
                stream.read_exact(&mut header).await.unwrap();
                let size = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
                let mut body = vec![0; size - 16];
                stream.read_exact(&mut body).await.unwrap();
                let mut dict = plist::Dictionary::new();
                dict.insert("MessageType".into(), "Result".into());
                dict.insert("Number".into(), number.into());
                let packet: Vec<u8> = RawPacket::new(dict, 1, 8, 1).into();
                stream.write_all(&packet).await.unwrap();
            });
            let addr = UsbmuxdAddr::UnixSocket(path.to_string_lossy().into_owned());
            let result = record_missing(&addr, "test").await;
            assert_eq!(result.ok(), expected);
            server.await.unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "requires a paired iPhone connected to usbmuxd"]
    async fn paired_device_lists_root() {
        let devices = devices().await.unwrap();
        assert!(!devices.is_empty());
        let options = ConnectOptions {
            target: format!("afc://{}", devices[0].0),
            bookmark: None,
            settings: Settings {
                values: Default::default(),
            },
            password: None,
        };
        let mut connection = Afc.connect(options).await.unwrap();
        struct Sink(Vec<Content>);
        impl ListingSink for Sink {
            fn emit(&mut self, value: Content) -> Result<()> {
                self.0.push(value);
                Ok(())
            }
        }
        let mut sink = Sink(vec![]);
        connection.list("/", &mut sink).await.unwrap();
        assert!(sink.0.iter().any(|e| matches!(e, Content::Directory(_))));
        connection.change_directory("/").await.unwrap();
    }
}
