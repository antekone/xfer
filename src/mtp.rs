/*
 * Part of xfer.
 * Copyright (C) Grzegorz Antoniak <xfer@anadoxin.org>
 *
 * SPDX-License-Identifier: GPL-3.0-only
 */

//! Access to shared storage on USB MTP devices.
mod write;
use crate::{
    backend::{Backend, ConnectOptions, Connection, SpaceInfo},
    core::Settings,
    error::NonRetryableError,
    listing::{Content, DirectoryInfo, FileInfo, ListingSink},
    transfer::{DownloadSink, RemoteFile},
};
use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Local, NaiveDate, TimeZone, Utc};
use mtp_rs::mtp::{
    ByteRange, DateTime as MtpDateTime, MtpDevice, MtpDeviceInfo, ObjectHandle, ObjectInfo,
    Storage, DEFAULT_CANCEL_TIMEOUT,
};

pub(crate) struct Mtp;

fn error(message: impl std::fmt::Display) -> anyhow::Error {
    NonRetryableError(format!("MTP: {message}")).into()
}

fn device_error(e: mtp_rs::Error) -> anyhow::Error {
    match e {
        mtp_rs::Error::ExclusiveAccess => error("close any other app that has the device open"),
        #[cfg(target_os = "linux")]
        mtp_rs::Error::PermissionDenied => error("permission denied; check the USB udev rules"),
        _ => error(e),
    }
}

fn connect_error(e: mtp_rs::Error) -> anyhow::Error {
    match e {
        mtp_rs::Error::Timeout => error(
            "connection timed out; unlock the device and select File transfer. \
             If mtp-detect is installed, run it in another terminal and wait for it to exit before you retry",
        ),
        _ => device_error(e),
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 1024
        && !matches!(id, "." | "..")
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~'))
}

fn target(url: &str) -> Result<&str> {
    url.strip_prefix("mtp://")
        .map(|authority| authority.strip_suffix('/').unwrap_or(authority))
        .filter(|id| valid_id(id))
        .ok_or_else(|| error("expected mtp://<device-id>; use devices to find the URL"))
}

fn serial_id(serial: Option<&str>) -> Option<&str> {
    // Reserve usb- for devices that lack a unique, URL-safe serial number.
    serial.filter(|id| valid_id(id) && !id.starts_with("usb-"))
}

fn port_id(location: u64) -> String {
    format!("usb-{location:016x}")
}

async fn detect() -> Result<Vec<MtpDeviceInfo>> {
    tokio::task::spawn_blocking(MtpDevice::list_devices)
        .await
        .map_err(error)?
        .map_err(device_error)
}

pub(crate) async fn devices() -> Result<Vec<(String, String)>> {
    let devices = detect().await?;
    let mut found = Vec::new();
    for device in &devices {
        let serial = serial_id(device.serial_number.as_deref());
        let id = match serial {
            Some(id)
                if devices
                    .iter()
                    .filter(|other| other.serial_number.as_deref() == serial)
                    .count()
                    == 1 =>
            {
                id.to_owned()
            }
            _ => port_id(device.location_id),
        };
        let product = device
            .product
            .as_deref()
            .filter(|name| !name.trim().is_empty())
            .or(device.manufacturer.as_deref())
            .unwrap_or("MTP device");
        found.push((id, crate::transfer::safe_name(product)));
    }
    found.sort_unstable();
    Ok(found)
}

fn path_component(name: &str) -> bool {
    !name.is_empty()
        && !matches!(name, "." | "..")
        && !name.contains('/')
        && !name.chars().any(char::is_control)
}

fn resolve(cwd: &str, path: &str) -> Result<String> {
    if path.chars().any(char::is_control) {
        return Err(error("invalid path"));
    }
    let mut parts = Vec::new();
    if !path.starts_with('/') {
        parts.extend(cwd.split('/').filter(|part| !part.is_empty()));
    }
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

fn directory_path(mut path: String) -> String {
    if !path.ends_with('/') {
        path.push('/');
    }
    path
}

fn directory_input(path: &str) -> bool {
    matches!(path.rsplit('/').next(), Some("" | "." | ".."))
}

fn storage_name(description: &str, id: u64, unique: bool) -> String {
    if unique && path_component(description) && !description.starts_with("storage-") {
        description.to_owned()
    } else {
        format!("storage-{id:08x}")
    }
}

fn directory(name: String, modified: Option<DateTime<Utc>>) -> Content {
    Content::Directory(DirectoryInfo {
        name,
        modified,
        size: None,
        unix: None,
    })
}

fn modified_at(date: MtpDateTime, device_zone: &impl TimeZone) -> Option<DateTime<Utc>> {
    if date.offset.is_some() {
        return DateTime::from_timestamp(date.to_unix_seconds()?, 0);
    }
    let wall_time = NaiveDate::from_ymd_opt(date.year.into(), date.month.into(), date.day.into())?
        .and_hms_opt(date.hour.into(), date.minute.into(), date.second.into())?;
    // Use the earlier instant if the clock showed this time twice when DST ended.
    device_zone
        .from_local_datetime(&wall_time)
        .earliest()
        .map(|date| date.to_utc())
}

fn content(info: ObjectInfo) -> Content {
    let modified = info.modified.and_then(|date| modified_at(date, &Local));
    if info.is_folder() {
        directory(info.filename, modified)
    } else {
        Content::File(FileInfo {
            name: info.filename,
            size: Some(info.size),
            modified,
            unix: None,
        })
    }
}

fn remote(info: &ObjectInfo) -> RemoteFile {
    RemoteFile {
        size: info.size,
        revision: Some(format!(
            "{}:{}:{:?}",
            info.storage_id.0, info.handle.0, info.modified
        )),
    }
}

#[async_trait]
impl Backend for Mtp {
    fn protocol(&self) -> &'static str {
        "mtp"
    }

    fn register_settings(&self, _: &mut Settings) {}

    async fn connect(&self, options: ConnectOptions) -> Result<Box<dyn Connection>> {
        let url = options
            .bookmark
            .as_ref()
            .map_or(options.target.as_str(), |bookmark| bookmark.url.as_str());
        let id = target(url)?;
        let devices = detect().await?;
        let mut matches = devices.iter().filter(|device| {
            serial_id(device.serial_number.as_deref()) == Some(id)
                || port_id(device.location_id) == id
        });
        let selected = matches.next().ok_or_else(|| {
            error("device not found; unlock it, select File transfer and run devices")
        })?;
        if matches.next().is_some() {
            return Err(error(
                "more than one device has this serial number; use a USB port URL from devices",
            ));
        }
        let device = if id.starts_with("usb-") {
            MtpDevice::open_by_location(selected.location_id).await
        } else {
            MtpDevice::open_by_serial(id).await
        }
        .map_err(connect_error)?;

        let storages = match device.storages().await {
            Ok(storages) if !storages.is_empty() => storages,
            result => {
                let _ = device.close().await;
                return Err(match result {
                    Ok(_) => error("no storage available; unlock the device and allow file access"),
                    Err(e) => connect_error(e),
                });
            }
        };
        let names = storages
            .iter()
            .map(|storage| {
                let description = storage.info().description.trim();
                let unique = storages
                    .iter()
                    .filter(|other| other.info().description.trim() == description)
                    .count()
                    == 1;
                storage_name(description, storage.id().0, unique)
            })
            .collect::<Vec<_>>();
        Ok(Box::new(MtpConnection {
            device,
            id: id.into(),
            cwd: "/".into(),
            volumes: names.into_iter().zip(storages).collect(),
        }))
    }
}

struct MtpConnection {
    device: MtpDevice,
    id: String,
    cwd: String,
    volumes: Vec<(String, Storage)>,
}

enum Location<'a> {
    Root,
    Volume(&'a Storage),
    Object(&'a Storage, ObjectInfo),
}

fn child(objects: Vec<ObjectInfo>, name: &str) -> Result<ObjectInfo> {
    let mut matches = objects.into_iter().filter(|object| object.filename == name);
    let object = matches
        .next()
        .ok_or_else(|| error(format!("path component {name:?} not found")))?;
    if matches.next().is_some() {
        return Err(error(format!("ambiguous path component {name:?}")));
    }
    Ok(object)
}

impl MtpConnection {
    async fn lookup(&self, path: &str) -> Result<Location<'_>> {
        let path = path.trim_matches('/');
        if path.is_empty() {
            return Ok(Location::Root);
        }
        let (volume, mut rest) = path.split_once('/').unwrap_or((path, ""));
        let (_, storage) = self
            .volumes
            .iter()
            .find(|(name, _)| name == volume)
            .ok_or_else(|| error(format!("storage {volume:?} not found")))?;
        let mut parent = None;
        while !rest.is_empty() {
            let (part, tail) = rest.split_once('/').unwrap_or((rest, ""));
            rest = tail;
            let objects = storage.list_objects(parent).await.map_err(device_error)?;
            let object = child(objects, part)?;
            if rest.is_empty() {
                return Ok(Location::Object(storage, object));
            }
            if !object.is_folder() {
                return Err(error(format!("path component {part:?} is not a directory")));
            }
            parent = Some(object.handle);
        }
        Ok(Location::Volume(storage))
    }

    async fn file(&self, path: &str) -> Result<(&Storage, ObjectInfo)> {
        if directory_input(path) {
            return Err(error("expected a file path"));
        }
        let path = resolve(&self.cwd, path)?;
        match self.lookup(&path).await? {
            Location::Object(storage, info) if info.is_file() => {
                let info = storage
                    .get_object_info(info.handle)
                    .await
                    .map_err(device_error)?;
                if info.is_file() && Some(info.filename.as_str()) == path.rsplit('/').next() {
                    return Ok((storage, info));
                }
                Err(error("file changed while reading metadata"))
            }
            _ => Err(error("not a file")),
        }
    }
}

async fn list_objects(
    storage: &Storage,
    parent: Option<ObjectHandle>,
    output: &mut dyn ListingSink,
) -> Result<u64> {
    use mtp_rs::mtp::ListingItem;

    let mut listing = storage
        .list_objects_stream(parent)
        .await
        .map_err(device_error)?;
    let mut count = 0;
    while let Some(item) = listing.next().await {
        if let ListingItem::Object(info) = item.map_err(device_error)? {
            if path_component(&info.filename) {
                output.emit(content(info))?;
                count += 1;
            }
        }
    }
    Ok(count)
}

#[async_trait]
impl Connection for MtpConnection {
    fn protocol(&self) -> &'static str {
        "mtp"
    }

    fn prompt_host(&self) -> String {
        self.id.clone()
    }

    fn pwd(&self) -> Result<String> {
        Ok(self.cwd.clone())
    }

    fn resolve_directory(&self, path: Option<&str>) -> Result<String> {
        Ok(directory_path(resolve(&self.cwd, path.unwrap_or("/"))?))
    }

    fn resolve_listing_path(&self, path: &str) -> Result<String> {
        let absolute = resolve(&self.cwd, path)?;
        Ok(if directory_input(path) {
            directory_path(absolute)
        } else {
            absolute
        })
    }

    async fn change_directory(&mut self, path: &str) -> Result<()> {
        let path = resolve(&self.cwd, path)?;
        if matches!(self.lookup(&path).await?, Location::Object(_, info) if !info.is_folder()) {
            return Err(error("not a directory"));
        }
        self.cwd = directory_path(path);
        Ok(())
    }

    async fn space(&self, path: &str) -> Result<Vec<SpaceInfo>> {
        let path = resolve(&self.cwd, path)?;
        let selected = match self.lookup(&path).await? {
            Location::Root => None,
            Location::Volume(storage) | Location::Object(storage, _) => Some(storage.id()),
        };
        let row = |name: &str, storage: Storage| {
            let info = storage.info();
            SpaceInfo {
                path: format!("/{name}/"),
                total: (info.total_capacity != u64::MAX).then_some(info.total_capacity),
                available: (info.free_space != u64::MAX).then_some(info.free_space),
                read_only: !info.is_writable,
            }
        };
        if let Some(id) = selected {
            let name = self
                .volumes
                .iter()
                .find(|(_, storage)| storage.id() == id)
                .map(|(name, _)| name.as_str())
                .ok_or_else(|| error("storage not found"))?;
            let storage = self.device.storage(id).await.map_err(device_error)?;
            return Ok(vec![row(name, storage)]);
        }
        let storages = self.device.storages().await.map_err(device_error)?;
        Ok(storages
            .into_iter()
            .filter_map(|storage| {
                let (name, _) = self
                    .volumes
                    .iter()
                    .find(|(_, open)| open.id() == storage.id())?;
                Some(row(name, storage))
            })
            .collect())
    }

    async fn list(&self, path: &str, output: &mut dyn ListingSink) -> Result<u64> {
        let absolute = resolve(&self.cwd, path)?;
        match self.lookup(&absolute).await? {
            Location::Root => {
                for (name, _) in &self.volumes {
                    output.emit(directory(name.clone(), None))?;
                }
                Ok(self.volumes.len() as u64)
            }
            Location::Volume(storage) => list_objects(storage, None, output).await,
            Location::Object(storage, info) if info.is_folder() => {
                list_objects(storage, Some(info.handle), output).await
            }
            Location::Object(_, info) if !directory_input(path) => {
                output.emit_file(content(info))?;
                Ok(1)
            }
            Location::Object(..) => Err(error("not a directory")),
        }
    }

    async fn stat_file(&self, path: &str) -> Result<RemoteFile> {
        let (_, info) = self.file(path).await?;
        Ok(remote(&info))
    }

    async fn download(
        &self,
        path: &str,
        offset: u64,
        expected: &RemoteFile,
        sink: &mut dyn DownloadSink,
    ) -> Result<()> {
        let (storage, info) = self.file(path).await?;
        let current = remote(&info);
        if current.size != expected.size
            || current.revision != expected.revision
            || offset > current.size
        {
            return Err(error("file changed or resume offset is invalid"));
        }
        let range = match offset {
            0 => ByteRange::Full,
            offset if self.device.capabilities().supports_partial_download => {
                ByteRange::From(offset)
            }
            _ => return Err(error("device does not support resuming downloads")),
        };
        let mut download = storage
            .download(info.handle, range)
            .await
            .map_err(device_error)?;
        if download.size() != current.size || download.modified() != info.modified {
            let _ = download.cancel(DEFAULT_CANCEL_TIMEOUT).await;
            return Err(error("file changed before download"));
        }
        let mut remaining = current.size - offset;
        while let Some(chunk) = download.next_chunk().await {
            let chunk = chunk.map_err(device_error)?;
            let write = match remaining.checked_sub(chunk.len() as u64) {
                Some(left) => {
                    remaining = left;
                    sink.write(&chunk)
                }
                None => Err(error("device sent more data than expected")),
            };
            if let Err(e) = write {
                let _ = download.cancel(DEFAULT_CANCEL_TIMEOUT).await;
                return Err(e);
            }
        }
        if remaining != 0 {
            return Err(error("incomplete download"));
        }
        let after = remote(
            &storage
                .get_object_info(info.handle)
                .await
                .map_err(device_error)?,
        );
        if after.size != current.size || after.revision != current.revision {
            return Err(error("file changed during download"));
        }
        Ok(())
    }

    async fn upload(&self, local: &std::path::Path, path: &str, overwrite: bool) -> Result<()> {
        self.upload_with_progress(
            local,
            path,
            overwrite,
            crate::transfer::UploadProgress::silent(),
        )
        .await
    }

    async fn upload_with_progress(
        &self,
        local: &std::path::Path,
        path: &str,
        overwrite: bool,
        progress: crate::transfer::UploadProgress,
    ) -> Result<()> {
        self.put(local, path, overwrite, progress).await
    }

    async fn create_directory(&self, path: &str, parents: bool) -> Result<()> {
        self.mkdir(path, parents).await
    }

    async fn rename_file(&self, source: &str, destination: &str, overwrite: bool) -> Result<()> {
        self.mv(source, destination, overwrite).await
    }

    async fn remove_file(&self, path: &str) -> Result<()> {
        self.delete(path, false, false).await
    }

    async fn remove_tree(&self, path: &str, directory_hint: bool) -> Result<bool> {
        self.delete(path, true, directory_hint).await?;
        Ok(true)
    }

    async fn disconnect(self: Box<Self>) -> Result<()> {
        self.device.close().await.map_err(device_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_connection_timeout_suggests_mtp_detect() {
        let timeout = connect_error(mtp_rs::Error::Timeout);
        assert!(timeout.is::<NonRetryableError>());
        let message = timeout.to_string();
        assert!(message.contains("timed out") && message.contains("mtp-detect"));
        assert!(!device_error(mtp_rs::Error::Timeout)
            .to_string()
            .contains("mtp-detect"));
        assert!(!connect_error(mtp_rs::Error::ExclusiveAccess)
            .to_string()
            .contains("mtp-detect"));
    }

    #[test]
    fn modification_time_uses_the_host_zone_only_if_the_device_omits_its_offset() {
        let local = chrono::FixedOffset::east_opt(3600).unwrap();
        let date = MtpDateTime::new(2026, 12, 11, 14, 30, 0).unwrap();
        assert_eq!(
            modified_at(date, &local),
            Utc.with_ymd_and_hms(2026, 12, 11, 13, 30, 0).single()
        );
        let explicit = date.with_offset(mtp_rs::mtp::UtcOffset::from_minutes(120).unwrap());
        assert_eq!(
            modified_at(explicit, &local),
            Utc.with_ymd_and_hms(2026, 12, 11, 12, 30, 0).single()
        );
    }

    #[test]
    fn device_urls_keep_the_case_and_only_select_a_device() {
        for id in ["Android_123", "usb-0123456789abcdef"] {
            assert_eq!(target(&format!("mtp://{id}")).unwrap(), id);
            assert_eq!(target(&format!("mtp://{id}/")).unwrap(), id);
        }
        for url in [
            "mtp://",
            "mtp:///",
            "mtp://..",
            "mtp://a/DCIM",
            "mtp://a//",
            "mtp://a?b",
            "mtp://a#b",
            "mtp://user@a",
            "mtp://a:1",
            "mtp://a%2fb",
            "mtp://a b",
            "afc://abc",
        ] {
            assert!(target(url).is_err(), "{url}");
        }
        assert_eq!(serial_id(Some("Android_123")), Some("Android_123"));
        assert_eq!(serial_id(Some("usb-0123456789abcdef")), None);
        assert_eq!(serial_id(Some("not safe")), None);
    }

    #[test]
    fn paths_stay_under_the_virtual_root() {
        assert_eq!(
            resolve("/Shared/DCIM/", "../Download").unwrap(),
            "/Shared/Download"
        );
        assert_eq!(resolve("/Shared/", "../../").unwrap(), "/");
        assert_eq!(resolve("/Shared/", "//SD/./Movies/").unwrap(), "/SD/Movies");
        assert!(resolve("/", "bad\nname").is_err());
    }

    #[test]
    fn storage_components_have_unambiguous_fallbacks() {
        assert_eq!(
            storage_name("Internal storage", 1, true),
            "Internal storage"
        );
        for description in ["", "..", "Bad/name", "storage-00000001"] {
            assert_eq!(storage_name(description, 2, true), "storage-00000002");
        }
        assert_eq!(storage_name("SD card", 3, false), "storage-00000003");
    }
}
