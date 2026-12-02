/*
 * Part of xfer.
 * Copyright (C) Grzegorz Antoniak <xfer@anadoxin.org>
 *
 * SPDX-License-Identifier: GPL-3.0-only
 */

//! Apple File Conduit over usbmuxd.
use crate::{
    backend::{Backend, ConnectOptions, Connection},
    core::{SettingValue, Settings},
    error::NonRetryableError,
    listing::{Content, DirectoryInfo, FileInfo, ListingSink},
    transfer::{DownloadSink, RemoteFile},
};
use anyhow::Result;
use async_trait::async_trait;
use idevice::{
    afc::{errors::AfcError, opcode::AfcFopenMode, AfcClient},
    house_arrest::HouseArrestClient,
    installation_proxy::InstallationProxyClient,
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
    fn register_settings(&self, settings: &mut Settings) {
        settings.register(
            "afc:apps-directory",
            SettingValue::Text("Apps".into()),
            "Virtual root directory for app documents (reconnect to apply)",
        );
    }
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
        let apps_directory = apps_directory(
            options
                .settings
                .text("afc:apps-directory")
                .unwrap_or("Apps"),
        )?;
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
        let mut client = client;
        let names = client.list_dir("/").await.map_err(err)?;
        if names
            .iter()
            .any(|name| name.eq_ignore_ascii_case(&apps_directory))
        {
            return Err(permanent(format!("AFC media root contains {apps_directory:?}; set afc:apps-directory to another name and reconnect")));
        }
        drop(client);
        Ok(Box::new(AfcConnection {
            apps_directory,
            provider,
            udid: device.udid,
            cwd: "/".into(),
        }))
    }
}

struct AfcConnection {
    apps_directory: String,
    provider: idevice::provider::UsbmuxdProvider,
    udid: String,
    cwd: String,
}
fn apps_directory(value: &str) -> Result<String> {
    if value.is_empty()
        || matches!(value, "." | "..")
        || value.contains('/')
        || value.chars().any(char::is_control)
    {
        return Err(permanent("afc:apps-directory must be a non-empty directory name without '/' or control characters"));
    }
    Ok(value.to_owned())
}

#[derive(Debug, PartialEq, Eq)]
enum Location<'a> {
    Apps,
    App { bundle: &'a str, path: String },
    Media(&'a str),
}
fn location<'a>(apps: &str, path: &'a str) -> Location<'a> {
    let mut parts = path.trim_start_matches('/').splitn(3, '/');
    let first = parts.next().unwrap_or("");
    if !first.eq_ignore_ascii_case(apps) {
        return Location::Media(path);
    }
    match parts.next() {
        None | Some("") => Location::Apps,
        Some(bundle) => {
            let tail = parts.next().unwrap_or("");
            let path = if tail.is_empty() {
                "/Documents".to_owned()
            } else {
                format!("/Documents/{tail}")
            };
            Location::App { bundle, path }
        }
    }
}
fn virtual_directory(name: &str) -> Content {
    Content::Directory(DirectoryInfo {
        name: name.to_owned(),
        modified: None,
        size: None,
        unix: None,
    })
}
impl AfcConnection {
    async fn media_client(&self) -> Result<AfcClient> {
        AfcClient::connect(&self.provider).await.map_err(err)
    }
    async fn client_for(&self, resolved: &str) -> Result<(AfcClient, String)> {
        match location(&self.apps_directory, resolved) {
            Location::Media(path) => Ok((self.media_client().await?, path.to_owned())),
            Location::Apps => Err(permanent("the virtual apps directory cannot be modified")),
            Location::App { bundle, path } => {
                let client = HouseArrestClient::connect(&self.provider)
                    .await
                    .map_err(err)?;
                let afc = client.vend_documents(bundle).await.map_err(|e| {
                    permanent(format!("cannot access shared documents for {bundle}: {e}"))
                })?;
                Ok((afc, path))
            }
        }
    }
    fn refuse_virtual_removal(&self, path: &str) -> Result<()> {
        let protected = path == "/"
            || match location(&self.apps_directory, path) {
                Location::Apps => true,
                Location::App { path, .. } => path == "/Documents",
                Location::Media(_) => false,
            };
        if protected {
            return Err(permanent(
                "cannot modify an AFC virtual directory or app root",
            ));
        }
        Ok(())
    }
    async fn apps(&self) -> Result<Vec<String>> {
        let mut client = InstallationProxyClient::connect(&self.provider)
            .await
            .map_err(err)?;
        let apps = client.get_apps(Some("User"), None).await.map_err(err)?;
        let mut ids = apps
            .into_iter()
            .filter_map(|(id, info)| {
                if info
                    .as_dictionary()
                    .and_then(|d| d.get("UIFileSharingEnabled"))
                    .and_then(|v| v.as_boolean())
                    != Some(true)
                {
                    return None;
                }
                if id.is_empty()
                    || matches!(id.as_str(), "." | "..")
                    || id.contains('/')
                    || id.chars().any(char::is_control)
                {
                    return None;
                }
                Some(id)
            })
            .collect::<Vec<_>>();
        ids.sort_unstable();
        ids.dedup();
        Ok(ids)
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
        match location(&self.apps_directory, &path) {
            Location::Apps => {
                self.apps().await?;
            }
            _ => {
                let (mut client, inner) = self.client_for(&path).await?;
                client.list_dir(inner).await.map_err(err)?;
            }
        }
        self.cwd = path;
        Ok(())
    }
    async fn list(&self, path: &str, output: &mut dyn ListingSink) -> Result<u64> {
        let path = resolve(&self.cwd, path)?;
        if matches!(location(&self.apps_directory, &path), Location::Apps) {
            let apps = self.apps().await?;
            for id in &apps {
                output.emit(virtual_directory(id))?;
            }
            return Ok(apps.len() as u64);
        }
        let (mut client, inner) = self.client_for(&path).await?;
        let info = client.get_file_info_raw(inner.clone()).await.map_err(err)?;
        if info.get("st_ifmt").map(String::as_str) != Some("S_IFDIR") {
            output.emit_file(metadata_info(
                path.rsplit('/').next().unwrap_or(&path).into(),
                &info,
            ))?;
            return Ok(1);
        }
        let entries = client.list_dir(inner.clone()).await.map_err(err)?;
        if path == "/"
            && entries
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&self.apps_directory))
        {
            return Err(permanent("AFC apps directory conflicts with a media directory; change afc:apps-directory and reconnect"));
        }
        let mut count = 0;
        if path == "/" {
            output.emit(virtual_directory(&self.apps_directory))?;
            count += 1;
        }
        for name in entries {
            if name == "." || name == ".." {
                continue;
            }
            let item = format!("{}/{}", inner.trim_end_matches('/'), name);
            let info = client.get_file_info_raw(item).await.map_err(err)?;
            output.emit(metadata_info(name, &info))?;
            count += 1;
        }
        Ok(count)
    }
    async fn stat_file(&self, path: &str) -> Result<RemoteFile> {
        let path = resolve(&self.cwd, path)?;
        let (mut client, inner) = self.client_for(&path).await?;
        remote(&client.get_file_info_raw(inner).await.map_err(err)?)
    }
    async fn download(
        &self,
        path: &str,
        offset: u64,
        expected: &RemoteFile,
        sink: &mut dyn DownloadSink,
    ) -> Result<()> {
        let path = resolve(&self.cwd, path)?;
        let (mut client, path) = self.client_for(&path).await?;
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
        let (mut client, path) = self.client_for(&path).await?;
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
        self.refuse_virtual_removal(&resolved)?;
        let (mut client, inner) = self.client_for(&resolved).await?;
        let info = client.get_file_info_raw(inner).await.map_err(err)?;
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
        self.refuse_virtual_removal(&path)?;
        let (mut client, path) = self.client_for(&path).await?;
        let info = client.get_file_info_raw(path.clone()).await.map_err(err)?;
        if info.get("st_ifmt").map(String::as_str) != Some("S_IFDIR") {
            return Err(permanent("AFC path is not a directory"));
        }
        client.remove(path).await.map_err(err)
    }
    async fn remove_file(&self, path: &str) -> Result<()> {
        crate::backend::validate_file_path(path)?;
        let path = resolve(&self.cwd, path)?;
        self.refuse_virtual_removal(&path)?;
        let (mut client, path) = self.client_for(&path).await?;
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
        self.refuse_virtual_removal(&source)?;
        self.refuse_virtual_removal(&destination)?;
        match (
            location(&self.apps_directory, &source),
            location(&self.apps_directory, &destination),
        ) {
            (Location::Media(_), Location::Media(_)) => {}
            (Location::App { bundle: a, .. }, Location::App { bundle: b, .. }) if a == b => {}
            _ => {
                return Err(permanent(
                    "cannot rename across AFC app and media namespaces",
                ))
            }
        }
        let (mut client, source) = self.client_for(&source).await?;
        let destination = match location(&self.apps_directory, &destination) {
            Location::Media(path) => path.to_owned(),
            Location::App { path, .. } => path,
            Location::Apps => unreachable!(),
        };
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
        self.refuse_virtual_removal(&path)?;
        let (mut client, path) = self.client_for(&path).await?;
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

    #[test]
    fn app_directory_setting_and_path_routing() {
        let mut settings = Settings::new();
        Afc.register_settings(&mut settings);
        assert_eq!(settings.text("afc:apps-directory"), Some("Apps"));
        for name in ["", ".", "..", "a/b", "a\nb", "\0"] {
            assert!(apps_directory(name).is_err(), "{name:?}");
        }
        assert!(apps_directory("Shared Files").is_ok());
        assert_eq!(location("Apps", "/Apps"), Location::Apps);
        assert_eq!(
            location("Apps", "/apps/com.example.reader"),
            Location::App {
                bundle: "com.example.reader",
                path: "/Documents".into()
            }
        );
        assert_eq!(
            location("Apps", "/Apps/com.example.reader/books/a"),
            Location::App {
                bundle: "com.example.reader",
                path: "/Documents/books/a".into()
            }
        );
        assert_eq!(
            location("Apps", "/Apps-other/a"),
            Location::Media("/Apps-other/a")
        );
        assert_eq!(location("Shared", "/Apps"), Location::Media("/Apps"));
        let path = resolve("/Apps/com.example.reader", "../other/file").unwrap();
        assert_eq!(
            location("Apps", &path),
            Location::App {
                bundle: "other",
                path: "/Documents/file".into()
            }
        );
    }

    #[tokio::test]
    async fn virtual_directories_and_cross_namespace_rename_are_protected() {
        let conn = AfcConnection {
            apps_directory: "Apps".into(),
            cwd: "/".into(),
            udid: "dummy".into(),
            provider: idevice::provider::UsbmuxdProvider {
                addr: UsbmuxdAddr::default(),
                tag: 0,
                udid: "dummy".into(),
                device_id: 0,
                label: "test".into(),
            },
        };
        for path in ["/", "/Apps", "/apps/com.example.reader"] {
            assert!(conn.refuse_virtual_removal(path).is_err());
        }
        assert!(conn
            .refuse_virtual_removal("/Apps/com.example.reader/file")
            .is_ok());
        assert!(conn.select_for_removal("/Apps", true).await.is_err());
        assert!(conn
            .remove_empty_directory("/Apps/com.example.reader")
            .await
            .is_err());
        assert!(conn
            .create_directory("/Apps/com.example.reader", true)
            .await
            .is_err());
        assert!(conn
            .rename_file("/file", "/Apps/com.example.reader/file", false)
            .await
            .is_err());
        assert!(conn
            .rename_file("/Apps/a/file", "/Apps/b/file", false)
            .await
            .is_err());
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
