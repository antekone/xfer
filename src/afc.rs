/*
 * Part of xfer.
 * Copyright (C) Grzegorz Antoniak <xfer@anadoxin.org>
 *
 * SPDX-License-Identifier: GPL-3.0-only
 */

//! Apple File Conduit over usbmuxd.
use crate::{
    backend::{Backend, ConnectOptions, Connection, SpaceInfo},
    core::{SettingValue, Settings},
    error::NonRetryableError,
    listing::{Content, DirectoryInfo, FileInfo, ListingSink},
    transfer::{DownloadSink, RemoteFile},
};
use anyhow::Result;
use async_trait::async_trait;
use futures_util::future::BoxFuture;
use idevice::{
    afc::{errors::AfcError, opcode::AfcFopenMode, AfcClient},
    house_arrest::HouseArrestClient,
    installation_proxy::InstallationProxyClient,
    lockdown::LockdownClient,
    usbmuxd::{RawPacket, UsbmuxdAddr},
    IdeviceError, IdeviceService,
};
use std::{collections::HashMap, path::Path, time::Duration};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Mutex;

pub struct Afc;
fn permanent(message: impl Into<String>) -> anyhow::Error {
    NonRetryableError(message.into()).into()
}
fn err(e: impl std::fmt::Display) -> anyhow::Error {
    permanent(format!("AFC: {e}"))
}
fn usbmux_connect_error(error: IdeviceError) -> anyhow::Error {
    match error {
        IdeviceError::Socket(error) => {
            let hint = match error.kind() {
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused =>
                    "; usbmuxd may not be running; on some systems it stops when no devices are connected",
                _ => "",
            };
            permanent(format!("AFC: cannot connect to usbmuxd: {error}{hint}"))
        }
        error => permanent(format!("AFC: cannot connect to usbmuxd: {error}")),
    }
}

/// Tokio stream adapters flatten device errors into `io::Error`; treat those as
/// transport failures so the session is rebuilt once.
fn stream(e: std::io::Error) -> anyhow::Error {
    anyhow::Error::new(IdeviceError::Socket(e))
}
/// Wraps a device-side error unchanged so `with_session` can classify it;
/// `harden` turns it into a permanent error at the boundary.
fn device(e: IdeviceError) -> anyhow::Error {
    anyhow::Error::new(e)
}
/// True when an error indicates the session itself is broken, so the same
/// operation may succeed on a freshly built session. Ordinary protocol
/// replies such as "object not found" or "permission denied" are not broken
/// sessions.
fn broken(error: &IdeviceError) -> bool {
    matches!(
        error,
        IdeviceError::Socket(_)
            | IdeviceError::Timeout
            | IdeviceError::NoEstablishedConnection
            | IdeviceError::UnexpectedResponse(_)
            | IdeviceError::Plist(_)
            | IdeviceError::Utf8(_)
            | IdeviceError::Utf8Error
            | IdeviceError::NotEnoughBytes(_, _)
            | IdeviceError::IntegerOverflow
            | IdeviceError::InternalError(_)
            | IdeviceError::Afc(
                AfcError::ServiceNotConnected
                    | AfcError::MuxError
                    | AfcError::ReadError
                    | AfcError::WriteError
                    | AfcError::IoError
                    | AfcError::OpHeaderInvalid
                    | AfcError::UnknownPacketType
                    | AfcError::InvalidMagic
                    | AfcError::UnknownOpcode
                    | AfcError::InternalError,
            )
    )
}
fn session_broken(error: &anyhow::Error) -> bool {
    error.downcast_ref::<IdeviceError>().is_some_and(broken)
}
/// Keeps xfer-level errors unchanged, and turns device-side failures into
/// permanent errors with the AFC prefix.
fn harden(error: anyhow::Error) -> anyhow::Error {
    if error.is::<NonRetryableError>() {
        return error;
    }
    match error.downcast::<IdeviceError>() {
        Ok(IdeviceError::Socket(error)) => {
            permanent(format!("AFC: device socket I/O failed: {error}"))
        }
        Ok(device) => permanent(format!("AFC: {device}")),
        Err(other) => other,
    }
}

pub async fn devices() -> Result<Vec<(String, String)>> {
    let addr = UsbmuxdAddr::from_env_var().map_err(err)?;
    let mut mux = addr.connect(1).await.map_err(usbmux_connect_error)?;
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
    let mut socket = addr.to_socket().await.map_err(usbmux_connect_error)?;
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
            "Virtual root directory for app containers (reconnect to apply)",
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
        let mut mux = addr.connect(1).await.map_err(usbmux_connect_error)?;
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
        Ok(Box::new(AfcConnection {
            apps_directory,
            provider,
            udid: device.udid,
            cwd: "/".into(),
            sessions: Mutex::new(Sessions::seeded(client)),
        }))
    }
}

struct AfcConnection {
    apps_directory: String,
    provider: idevice::provider::UsbmuxdProvider,
    udid: String,
    cwd: String,
    sessions: Mutex<Sessions>,
}

/// Cached AFC service sessions: one for the media area and one per app data
/// container opened through House Arrest. A session is built on first use and
/// kept across operations; when an operation fails in a way that suggests the
/// session itself is broken, it is dropped and built once more, and the
/// operation is retried. A retry failure or a failure on a fresh session is a
/// permanent error.
#[derive(Default)]
struct Sessions {
    media: Option<AfcClient>,
    apps: HashMap<(String, Vend), AfcClient>,
}

impl Sessions {
    fn seeded(media: AfcClient) -> Self {
        Self {
            media: Some(media),
            apps: HashMap::new(),
        }
    }
}

/// Which AFC service session an operation needs: the media area, or the data
/// container of one app through House Arrest.
#[derive(Debug, PartialEq, Eq)]
enum Namespace {
    Media,
    App(String, Vend),
}

/// The two House Arrest commands: `VendContainer` (whole app container, only
/// for development-signed apps) and `VendDocuments` (the Documents folder,
/// for apps with file sharing enabled). They are exposed as the virtual
/// `Container` and `Documents` directories inside `/Apps/<bundle>`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Vend {
    Container,
    Documents,
}
impl Vend {
    const ALL: [Vend; 2] = [Vend::Container, Vend::Documents];
    fn name(self) -> &'static str {
        match self {
            Vend::Container => "Container",
            Vend::Documents => "Documents",
        }
    }
    fn parse(name: &str) -> Option<Vend> {
        Vend::ALL
            .into_iter()
            .find(|v| v.name().eq_ignore_ascii_case(name))
    }
}

fn route(apps: &str, resolved: &str) -> Result<(Namespace, String)> {
    match location(apps, resolved) {
        Location::Media(path) => Ok((Namespace::Media, path.to_owned())),
        Location::App { bundle, vend, path } => {
            // VendDocuments exposes the Documents folder under /Documents.
            let path = match vend {
                Vend::Container => path,
                Vend::Documents if path == "/" => "/Documents".to_owned(),
                Vend::Documents => format!("/Documents{path}"),
            };
            Ok((Namespace::App(bundle.to_owned(), vend), path))
        }
        Location::Apps | Location::AppRoot { .. } => {
            Err(permanent("the virtual apps directory cannot be modified"))
        }
        Location::AppUnknown => Err(permanent(
            "no such directory in an app; use Container or Documents",
        )),
    }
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
    /// `/Apps/<bundle>`: virtual, lists the `Container` and `Documents` views.
    AppRoot {
        bundle: &'a str,
    },
    App {
        bundle: &'a str,
        vend: Vend,
        path: String,
    },
    /// `/Apps/<bundle>/<other>`: only Container and Documents exist.
    AppUnknown,
    Media(&'a str),
}
fn location<'a>(apps: &str, path: &'a str) -> Location<'a> {
    let mut parts = path.trim_start_matches('/').splitn(4, '/');
    let first = parts.next().unwrap_or("");
    if !first.eq_ignore_ascii_case(apps) {
        return Location::Media(path);
    }
    match parts.next() {
        None | Some("") => Location::Apps,
        Some(bundle) => match parts.next() {
            None | Some("") => Location::AppRoot { bundle },
            Some(kind) => match Vend::parse(kind) {
                Some(vend) => Location::App {
                    bundle,
                    vend,
                    path: format!("/{}", parts.next().unwrap_or("")),
                },
                None => Location::AppUnknown,
            },
        },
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
    /// Builds a new session for one namespace. The media area uses the AFC
    /// service; an app uses House Arrest, which turns the lockdown connection
    /// into an AFC session rooted at the app's data container.
    async fn start_session(&self, namespace: &Namespace) -> Result<AfcClient> {
        match namespace {
            Namespace::Media => AfcClient::connect(&self.provider).await.map_err(err),
            Namespace::App(bundle, vend) => {
                let client = HouseArrestClient::connect(&self.provider)
                    .await
                    .map_err(err)?;
                let afc = match vend {
                    Vend::Container => client.vend_container(bundle).await,
                    Vend::Documents => client.vend_documents(bundle).await,
                };
                afc.map_err(|e| {
                    permanent(format!("cannot access {} of {bundle}: {e}", vend.name()))
                })
            }
        }
    }

    fn route(&self, resolved: &str) -> Result<(Namespace, String)> {
        route(&self.apps_directory, resolved)
    }

    /// Takes the cached session for a namespace, or builds a new one. The
    /// boolean reports whether the session came from the cache.
    async fn take_session(&self, namespace: &Namespace) -> Result<(AfcClient, bool)> {
        let cached = {
            let mut sessions = self.sessions.lock().await;
            match namespace {
                Namespace::Media => sessions.media.take(),
                Namespace::App(bundle, vend) => sessions.apps.remove(&(bundle.clone(), *vend)),
            }
        };
        match cached {
            Some(client) => Ok((client, true)),
            None => Ok((self.start_session(namespace).await?, false)),
        }
    }

    /// Returns a healthy session to the cache.
    async fn keep_session(&self, namespace: &Namespace, client: AfcClient) {
        let mut sessions = self.sessions.lock().await;
        match namespace {
            Namespace::Media => sessions.media = Some(client),
            Namespace::App(bundle, vend) => {
                sessions.apps.insert((bundle.clone(), *vend), client);
            }
        }
    }

    /// Runs one operation on the cached session for a namespace. When the
    /// cached session fails in a way that indicates the session itself is
    /// broken, the session is rebuilt once and the operation retried; a
    /// retry failure, a failure on a fresh session, or a semantic error is a
    /// permanent failure.
    async fn with_session<T>(
        &self,
        namespace: &Namespace,
        mut operation: impl for<'session> FnMut(
            &'session mut AfcClient,
        ) -> BoxFuture<'session, Result<T>>,
    ) -> Result<T> {
        let (mut client, cached) = self.take_session(namespace).await?;
        match operation(&mut client).await {
            Ok(value) => {
                self.keep_session(namespace, client).await;
                return Ok(value);
            }
            Err(error) => {
                if !cached || !session_broken(&error) {
                    return Err(harden(error));
                }
            }
        }
        drop(client);
        let mut client = self.start_session(namespace).await?;
        match operation(&mut client).await {
            Ok(value) => {
                self.keep_session(namespace, client).await;
                Ok(value)
            }
            Err(error) => Err(harden(error)),
        }
    }

    /// Reads one file over one session, from the current position to the end,
    /// updating `delivered` as the sink accepts bytes so that a session rebuild
    /// can resume from the last byte the sink received.
    async fn download_via(
        client: &mut AfcClient,
        inner: &str,
        delivered: &mut u64,
        expected: &RemoteFile,
        sink: &mut dyn DownloadSink,
    ) -> Result<()> {
        let before = remote(&client.get_file_info_raw(inner).await.map_err(device)?)?;
        if before.size != expected.size
            || before.revision != expected.revision
            || *delivered > expected.size
        {
            return Err(permanent("AFC file changed or resume offset is invalid"));
        }
        let mut file = client
            .open(inner, AfcFopenMode::RdOnly)
            .await
            .map_err(device)?;
        file.seek(std::io::SeekFrom::Start(*delivered))
            .await
            .map_err(stream)?;
        let mut left = expected.size - *delivered;
        while left > 0 {
            let cap = left.min(65536u64) as usize;
            let chunk = file.read_n(cap).await.map_err(device)?;
            if chunk.is_empty() {
                return Err(permanent("unexpected end of AFC file"));
            }
            sink.write(&chunk)?;
            left -= chunk.len() as u64;
            *delivered += chunk.len() as u64;
        }
        file.close().await.map_err(device)?;
        let after = remote(&client.get_file_info_raw(inner).await.map_err(device)?)?;
        if after.size != expected.size || after.revision != expected.revision {
            return Err(permanent("AFC file changed during download"));
        }
        Ok(())
    }

    /// Writes one file over one session. Each attempt opens the local file from
    /// the start, because a failed write attempt leaves the destination with
    /// an arbitrary amount of data written to it.
    async fn upload_via(client: &mut AfcClient, inner: &str, local: &Path) -> Result<()> {
        let mut source = std::fs::File::open(local).map_err(err)?;
        let mut file = client
            .open(inner, AfcFopenMode::WrOnly)
            .await
            .map_err(device)?;
        let mut buf = vec![0; 65536];
        loop {
            let n = std::io::Read::read(&mut source, &mut buf).map_err(err)?;
            if n == 0 {
                break;
            }
            file.write_entire(&buf[..n]).await.map_err(device)?;
        }
        file.close().await.map_err(device)?;
        Ok(())
    }
    fn refuse_virtual_removal(&self, path: &str) -> Result<()> {
        let protected = path == "/"
            || match location(&self.apps_directory, path) {
                Location::Apps | Location::AppRoot { .. } | Location::AppUnknown => true,
                Location::App { path, .. } => path == "/",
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
            Location::AppRoot { .. } => {}
            _ => {
                let (namespace, inner) = self.route(&path)?;
                self.with_session(&namespace, |client| {
                    let inner = inner.clone();
                    Box::pin(async move { client.list_dir(inner).await.map_err(err) })
                })
                .await?;
            }
        }
        self.cwd = path;
        Ok(())
    }
    async fn space(&self, path: &str) -> Result<Vec<SpaceInfo>> {
        let path = resolve(&self.cwd, path)?;
        let (namespace, inner) = self.route(&path)?;
        let info = self
            .with_session(&namespace, |client| {
                let inner = inner.clone();
                Box::pin(async move {
                    if inner != "/" {
                        client.get_file_info_raw(inner).await.map_err(device)?;
                    }
                    client.get_device_info_raw().await.map_err(device)
                })
            })
            .await?;
        let bytes = |key| info.get(key).and_then(|value| value.parse::<u64>().ok());
        let available = bytes("FSFreeBytes")
            .ok_or_else(|| permanent("AFC device did not report free space"))?;
        Ok(vec![SpaceInfo {
            path,
            total: bytes("FSTotalBytes"),
            available: Some(available),
            read_only: false,
        }])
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
        if let Location::AppRoot { .. } = location(&self.apps_directory, &path) {
            for vend in Vend::ALL {
                output.emit(virtual_directory(vend.name()))?;
            }
            return Ok(Vend::ALL.len() as u64);
        }
        let (namespace, inner) = self.route(&path)?;
        let info = self
            .with_session(&namespace, |client| {
                let inner = inner.clone();
                Box::pin(async move { client.get_file_info_raw(inner).await.map_err(device) })
            })
            .await?;
        if info.get("st_ifmt").map(String::as_str) != Some("S_IFDIR") {
            output.emit_file(metadata_info(
                path.rsplit('/').next().unwrap_or(&path).into(),
                &info,
            ))?;
            return Ok(1);
        }
        let names = self
            .with_session(&namespace, |client| {
                let inner = inner.clone();
                Box::pin(async move { client.list_dir(inner).await.map_err(device) })
            })
            .await?;
        if path == "/"
            && names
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
        for name in names {
            if name == "." || name == ".." {
                continue;
            }
            let item = format!("{}/{}", inner.trim_end_matches('/'), name);
            let info = self
                .with_session(&namespace, |client| {
                    let item = item.clone();
                    Box::pin(async move { client.get_file_info_raw(item).await.map_err(device) })
                })
                .await?;
            output.emit(metadata_info(name, &info))?;
            count += 1;
        }
        Ok(count)
    }
    async fn stat_file(&self, path: &str) -> Result<RemoteFile> {
        let path = resolve(&self.cwd, path)?;
        let (namespace, inner) = self.route(&path)?;
        let info = self
            .with_session(&namespace, |client| {
                let inner = inner.clone();
                Box::pin(async move { client.get_file_info_raw(inner).await.map_err(device) })
            })
            .await?;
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
        let (namespace, inner) = self.route(&path)?;
        let (mut client, cached) = self.take_session(&namespace).await?;
        let mut delivered = offset;
        match Self::download_via(&mut client, &inner, &mut delivered, expected, sink).await {
            Ok(()) => {
                self.keep_session(&namespace, client).await;
                return Ok(());
            }
            Err(error) => {
                if !cached || !session_broken(&error) {
                    return Err(harden(error));
                }
            }
        }
        drop(client);
        let mut client = self.start_session(&namespace).await?;
        match Self::download_via(&mut client, &inner, &mut delivered, expected, sink).await {
            Ok(()) => {
                self.keep_session(&namespace, client).await;
                Ok(())
            }
            Err(error) => Err(harden(error)),
        }
    }
    async fn upload(&self, local: &Path, path: &str, overwrite: bool) -> Result<()> {
        let path = resolve(&self.cwd, path)?;
        let (namespace, inner) = self.route(&path)?;
        let inner_for_check = inner.clone();
        let existing = self
            .with_session(&namespace, |client| {
                let inner_for_check = inner_for_check.clone();
                Box::pin(async move {
                    match client.get_file_info_raw(inner_for_check).await {
                        Ok(info) => Ok(Some(info)),
                        Err(IdeviceError::Afc(AfcError::ObjectNotFound)) => Ok(None),
                        Err(e) => Err(device(e)),
                    }
                })
            })
            .await?;
        match existing {
            None => {}
            Some(info) if info.get("st_ifmt").map(String::as_str) != Some("S_IFREG") => {
                return Err(permanent("AFC destination is not a regular file"))
            }
            Some(_) if !overwrite => return Err(permanent("AFC destination already exists")),
            Some(_) => {}
        }
        let (mut client, cached) = self.take_session(&namespace).await?;
        match Self::upload_via(&mut client, &inner, local).await {
            Ok(()) => {
                self.keep_session(&namespace, client).await;
                return Ok(());
            }
            Err(error) => {
                if !cached || !session_broken(&error) {
                    return Err(harden(error));
                }
            }
        }
        drop(client);
        let mut client = self.start_session(&namespace).await?;
        match Self::upload_via(&mut client, &inner, local).await {
            Ok(()) => {
                self.keep_session(&namespace, client).await;
                Ok(())
            }
            Err(error) => Err(harden(error)),
        }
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
        let (namespace, inner) = self.route(&resolved)?;
        let inner_for_check = inner.clone();
        let info = self
            .with_session(&namespace, |client| {
                let inner_for_check = inner_for_check.clone();
                Box::pin(async move {
                    client
                        .get_file_info_raw(inner_for_check)
                        .await
                        .map_err(device)
                })
            })
            .await?;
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
        let (namespace, inner) = self.route(&path)?;
        let inner_for_check = inner.clone();
        let info = self
            .with_session(&namespace, |client| {
                let inner_for_check = inner_for_check.clone();
                Box::pin(async move {
                    client
                        .get_file_info_raw(inner_for_check)
                        .await
                        .map_err(device)
                })
            })
            .await?;
        if info.get("st_ifmt").map(String::as_str) != Some("S_IFDIR") {
            return Err(permanent("AFC path is not a directory"));
        }
        let inner_for_remove = inner;
        self.with_session(&namespace, |client| {
            let inner_for_remove = inner_for_remove.clone();
            Box::pin(async move { client.remove(inner_for_remove).await.map_err(device) })
        })
        .await
    }
    async fn remove_file(&self, path: &str) -> Result<()> {
        crate::backend::validate_file_path(path)?;
        let path = resolve(&self.cwd, path)?;
        self.refuse_virtual_removal(&path)?;
        let (namespace, inner) = self.route(&path)?;
        let inner_for_check = inner.clone();
        let info = self
            .with_session(&namespace, |client| {
                let inner_for_check = inner_for_check.clone();
                Box::pin(async move {
                    client
                        .get_file_info_raw(inner_for_check)
                        .await
                        .map_err(device)
                })
            })
            .await?;
        if info.get("st_ifmt").map(String::as_str) == Some("S_IFDIR") {
            return Err(permanent("AFC path is a directory"));
        }
        let inner_for_remove = inner;
        self.with_session(&namespace, |client| {
            let inner_for_remove = inner_for_remove.clone();
            Box::pin(async move { client.remove(inner_for_remove).await.map_err(device) })
        })
        .await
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
            (
                Location::App {
                    bundle: a, vend: x, ..
                },
                Location::App {
                    bundle: b, vend: y, ..
                },
            ) if a == b && x == y => {}
            _ => {
                return Err(permanent(
                    "cannot rename across AFC app and media namespaces",
                ))
            }
        }
        let (namespace, source_inner) = self.route(&source)?;
        let (_, destination_inner) = self.route(&destination)?;
        let source_for_check = source_inner.clone();
        let info = self
            .with_session(&namespace, |client| {
                let source_for_check = source_for_check.clone();
                Box::pin(async move {
                    client
                        .get_file_info_raw(source_for_check)
                        .await
                        .map_err(device)
                })
            })
            .await?;
        if info.get("st_ifmt").map(String::as_str) != Some("S_IFREG") {
            return Err(permanent("AFC source is not a regular file"));
        }
        let destination_for_check = destination_inner.clone();
        let existing = self
            .with_session(&namespace, |client| {
                let destination_for_check = destination_for_check.clone();
                Box::pin(async move {
                    match client.get_file_info_raw(destination_for_check).await {
                        Ok(info) => Ok(Some(info)),
                        Err(IdeviceError::Afc(AfcError::ObjectNotFound)) => Ok(None),
                        Err(e) => Err(device(e)),
                    }
                })
            })
            .await?;
        match existing {
            None => {}
            Some(info) if info.get("st_ifmt").map(String::as_str) != Some("S_IFREG") => {
                return Err(permanent("AFC destination is not a regular file"))
            }
            Some(_) if !overwrite => return Err(permanent("AFC destination already exists")),
            Some(_) => {}
        }
        self.with_session(&namespace, |client| {
            let source_inner = source_inner.clone();
            let destination_inner = destination_inner.clone();
            Box::pin(async move {
                client
                    .rename(source_inner, destination_inner)
                    .await
                    .map_err(device)
            })
        })
        .await
    }
    async fn create_directory(&self, path: &str, parents: bool) -> Result<()> {
        let path = resolve(&self.cwd, path)?;
        self.refuse_virtual_removal(&path)?;
        let (namespace, inner) = self.route(&path)?;
        if !parents {
            return self
                .with_session(&namespace, |client| {
                    let inner = inner.clone();
                    Box::pin(async move { client.mk_dir(inner).await.map_err(device) })
                })
                .await;
        }
        let mut current = String::new();
        for part in inner.split('/').filter(|p| !p.is_empty()) {
            current.push('/');
            current.push_str(part);
            let existing = self
                .with_session(&namespace, |client| {
                    let current = current.clone();
                    Box::pin(async move {
                        match client.get_file_info_raw(current).await {
                            Ok(info) => Ok(Some(info)),
                            Err(IdeviceError::Afc(AfcError::ObjectNotFound)) => Ok(None),
                            Err(e) => Err(device(e)),
                        }
                    })
                })
                .await?;
            match existing {
                Some(info) if info.get("st_ifmt").map(String::as_str) == Some("S_IFDIR") => {}
                Some(_) => return Err(permanent("AFC path component is not a directory")),
                None => {
                    let current = current.clone();
                    self.with_session(&namespace, |client| {
                        let current = current.clone();
                        Box::pin(async move { client.mk_dir(current).await.map_err(device) })
                    })
                    .await?
                }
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
            Location::AppRoot {
                bundle: "com.example.reader"
            }
        );
        assert_eq!(
            location("Apps", "/Apps/com.example.reader/documents"),
            Location::App {
                bundle: "com.example.reader",
                vend: Vend::Documents,
                path: "/".into()
            }
        );
        assert_eq!(location("Apps", "/Apps/a/bogus"), Location::AppUnknown);
        assert_eq!(
            location("Apps", "/Apps/com.example.reader/Container/books/a"),
            Location::App {
                bundle: "com.example.reader",
                vend: Vend::Container,
                path: "/books/a".into()
            }
        );
        assert_eq!(
            location("Apps", "/Apps-other/a"),
            Location::Media("/Apps-other/a")
        );
        assert_eq!(location("Shared", "/Apps"), Location::Media("/Apps"));
        let path = resolve(
            "/Apps/com.example.reader/Documents",
            "../../other/Documents/file",
        )
        .unwrap();
        assert_eq!(
            location("Apps", &path),
            Location::App {
                bundle: "other",
                vend: Vend::Documents,
                path: "/file".into()
            }
        );
        assert_eq!(
            route("Apps", "/Apps/b/Documents/x").unwrap(),
            (
                Namespace::App("b".into(), Vend::Documents),
                "/Documents/x".into()
            )
        );
        assert_eq!(
            route("Apps", "/Apps/b/Container").unwrap(),
            (Namespace::App("b".into(), Vend::Container), "/".into())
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
            sessions: Default::default(),
        };
        for path in [
            "/",
            "/Apps",
            "/apps/com.example.reader",
            "/Apps/com.example.reader/Container",
            "/Apps/com.example.reader/Documents",
            "/Apps/com.example.reader/bogus",
        ] {
            assert!(conn.refuse_virtual_removal(path).is_err());
        }
        assert!(conn
            .refuse_virtual_removal("/Apps/com.example.reader/Documents/file")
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
            .rename_file("/file", "/Apps/com.example.reader/Documents/file", false)
            .await
            .is_err());
        assert!(conn
            .rename_file("/Apps/a/Documents/file", "/Apps/b/Documents/file", false)
            .await
            .is_err());
    }

    #[test]
    fn usbmux_connection_errors_show_the_os_error_and_use_a_specific_hint() {
        for kind in [
            std::io::ErrorKind::NotFound,
            std::io::ErrorKind::ConnectionRefused,
        ] {
            let error = usbmux_connect_error(IdeviceError::Socket(std::io::Error::from(kind)));
            let message = error.to_string();
            assert!(message.contains("cannot connect to usbmuxd"));
            assert!(message.contains(&std::io::Error::from(kind).to_string()));
            assert!(message.contains("no devices are connected"));
            assert!(error.is::<NonRetryableError>());
        }
        let error = usbmux_connect_error(IdeviceError::Socket(std::io::Error::from(
            std::io::ErrorKind::PermissionDenied,
        )));
        assert!(error.to_string().contains("permission denied"));
        assert!(!error.to_string().contains("no devices"));
    }

    #[tokio::test]
    async fn missing_usbmux_socket_reports_the_cause() {
        let dir = tempfile::tempdir().unwrap();
        let addr =
            UsbmuxdAddr::UnixSocket(dir.path().join("missing").to_string_lossy().into_owned());
        let error = addr.connect(1).await.unwrap_err();
        let message = usbmux_connect_error(error).to_string();
        assert!(message.contains("cannot connect to usbmuxd"));
        assert!(message.contains("no devices are connected"));
        assert!(message.contains("No such file") || message.contains("not found"));
    }

    #[test]
    fn device_socket_errors_include_the_underlying_io_error() {
        let error = harden(anyhow::Error::new(IdeviceError::Socket(
            std::io::Error::from(std::io::ErrorKind::ConnectionReset),
        )));
        assert!(error.to_string().contains("connection reset"));
        assert!(error.is::<NonRetryableError>());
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
