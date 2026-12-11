/*
 * Part of xfer.
 * Copyright (C) Grzegorz Antoniak <xfer@anadoxin.org>
 *
 * SPDX-License-Identifier: GPL-3.0-only
 */

use super::{
    device_error, directory_input, error, path_component, resolve, Location, MtpConnection,
};
use crate::{
    backend::{validate_file_path, validate_rename_paths},
    transfer::UploadProgress,
};
use anyhow::Result;
use bytes::Bytes;
use futures_util::{stream, StreamExt};
use mtp_rs::mtp::{NewObjectInfo, ObjectHandle, ObjectInfo, Storage, MAX_NAME_UNITS};
use std::{io, ops::ControlFlow, path::Path};
use tokio::io::AsyncReadExt;

#[derive(Clone, Copy)]
struct Folder<'a> {
    storage: &'a Storage,
    parent: Option<ObjectHandle>,
}

fn object_handle(handle: ObjectHandle) -> Result<ObjectHandle> {
    if matches!(handle, ObjectHandle::ROOT | ObjectHandle::ALL) {
        return Err(error(
            "device returned a reserved handle instead of an object",
        ));
    }
    Ok(handle)
}

fn write_name(name: &str) -> Result<()> {
    if !path_component(name) || name.contains('\\') || name.encode_utf16().count() > MAX_NAME_UNITS
    {
        return Err(error(format!("invalid MTP object name {name:?}")));
    }
    Ok(())
}

fn same_snapshot(a: &ObjectInfo, b: &ObjectInfo) -> bool {
    a.handle == b.handle
        && a.parent == b.parent
        && a.storage_id == b.storage_id
        && a.filename == b.filename
        && a.is_folder() == b.is_folder()
        && a.size == b.size
        && a.modified == b.modified
}

impl Folder<'_> {
    fn same_location(self, other: Folder<'_>) -> bool {
        self.storage.id() == other.storage.id() && self.parent == other.parent
    }

    fn writable(self) -> Result<()> {
        if !self.storage.info().is_writable {
            return Err(error("storage is read-only"));
        }
        Ok(())
    }

    async fn entry(self, name: &str) -> Result<Option<ObjectInfo>> {
        let listing = self
            .storage
            .collect_objects(self.parent)
            .await
            .map_err(device_error)?;
        if !listing.skipped.is_empty() {
            return Err(error("cannot check names: some objects could not be read"));
        }
        // Some Android devices treat names that differ only by case as the same.
        let folded = name.to_lowercase();
        let mut matches = listing
            .objects
            .into_iter()
            .filter(|item| item.filename == name || item.filename.to_lowercase() == folded);
        let entry = matches.next();
        if matches.next().is_some() {
            return Err(error(format!("ambiguous name {name:?}")));
        }
        Ok(entry)
    }

    async fn exact(self, name: &str) -> Result<ObjectInfo> {
        let entry = self
            .entry(name)
            .await?
            .filter(|entry| entry.filename == name)
            .ok_or_else(|| error(format!("object {name:?} not found")))?;
        self.inspect(entry.handle, name, entry.is_folder()).await
    }

    async fn inspect(
        self,
        handle: ObjectHandle,
        name: &str,
        directory: bool,
    ) -> Result<ObjectInfo> {
        let info = self
            .storage
            .get_object_info(object_handle(handle)?)
            .await
            .map_err(device_error)?;
        if info.handle != handle
            || info.storage_id != self.storage.id()
            || info.parent != self.parent.unwrap_or(ObjectHandle::ROOT)
            || info.filename != name
            || info.is_folder() != directory
        {
            return Err(error(format!(
                "device did not confirm the expected object {name:?}"
            )));
        }
        Ok(info)
    }

    async fn require_free(self, name: &str, allow: Option<ObjectHandle>) -> Result<()> {
        match self.entry(name).await? {
            None => Ok(()),
            Some(entry) if Some(entry.handle) == allow => Ok(()),
            Some(_) => Err(error(format!("destination {name:?} already exists"))),
        }
    }

    async fn temporary(self, purpose: &str, filename: &str) -> Result<String> {
        let mut name = format!("xfer-{purpose}-{}", uuid::Uuid::new_v4().simple());
        // Keep ordinary extensions so the device recognizes the file type.
        if let Some(ext) = Path::new(filename).extension().and_then(|ext| ext.to_str()) {
            if !ext.is_empty() && ext.len() <= 16 && ext.bytes().all(|b| b.is_ascii_alphanumeric())
            {
                name.push('.');
                name.push_str(ext);
            }
        }
        self.require_free(&name, None).await?;
        Ok(name)
    }

    async fn rename(self, source: &ObjectInfo, new_name: &str) -> Result<ObjectInfo> {
        self.storage
            .rename(object_handle(source.handle)?, new_name)
            .await
            .map_err(device_error)?;
        let result = self.inspect(source.handle, new_name, false).await?;
        if result.size != source.size {
            return Err(error(format!(
                "file size changed during rename to {new_name:?}"
            )));
        }
        Ok(result)
    }
}

async fn replaceable(
    folder: Folder<'_>,
    name: &str,
    overwrite: bool,
    incoming: Option<ObjectHandle>,
) -> Result<Option<ObjectInfo>> {
    match folder.entry(name).await? {
        None => Ok(None),
        Some(info) if Some(info.handle) == incoming => Ok(None),
        Some(info) if info.is_folder() => {
            Err(error(format!("destination {name:?} is a directory")))
        }
        Some(info) if info.filename != name => Err(error(format!(
            "destination {name:?} conflicts with the spelling of an existing object"
        ))),
        Some(_) if !overwrite => Err(error(format!("destination {name:?} already exists"))),
        Some(info) => Ok(Some(folder.inspect(info.handle, name, false).await?)),
    }
}

// Keep the old file as a backup until the device confirms the new name and size.
// A lost reply can mean a mutation took effect. Preserve both objects if a step
// fails and give the user the recovery names. Do not retry or undo blindly.
async fn publish(
    folder: Folder<'_>,
    incoming: &ObjectInfo,
    name: &str,
    previous: Option<ObjectInfo>,
) -> Result<()> {
    let backup_name = if previous.is_some() {
        Some(folder.temporary("backup", name).await.map_err(|e| {
            error(format!(
                "could not choose a backup name for {name:?}: {e}; inspect source {:?}",
                incoming.filename
            ))
        })?)
    } else {
        None
    };
    let result: Result<()> = async {
        let backup = match (&previous, &backup_name) {
            (Some(old), Some(backup_name)) => {
                let current = folder.exact(name).await?;
                if !same_snapshot(old, &current) {
                    return Err(error("destination changed before replacement"));
                }
                Some(folder.rename(&current, backup_name).await?)
            }
            _ => None,
        };
        folder.require_free(name, Some(incoming.handle)).await?;
        let published = folder.rename(incoming, name).await?;
        if !same_snapshot(&published, &folder.exact(name).await?) {
            return Err(error("destination changed during publication"));
        }
        if let Some(backup) = backup {
            if !same_snapshot(&backup, &folder.exact(&backup.filename).await?) {
                return Err(error("backup changed; it was not removed"));
            }
            folder
                .storage
                .delete(backup.handle)
                .await
                .map_err(device_error)?;
        }
        Ok(())
    }
    .await;
    result.map_err(|e| {
        let backup = backup_name
            .as_ref()
            .map(|name| format!(" and backup {name:?}"))
            .unwrap_or_default();
        error(format!(
            "could not publish {name:?}: {e}; inspect {name:?}, source {:?}{backup}",
            incoming.filename
        ))
    })
}

impl MtpConnection {
    async fn folder(&self, path: &str) -> Result<Folder<'_>> {
        match self.lookup(path).await? {
            Location::Root => Err(error("select a storage volume, not the device root")),
            Location::Volume(storage) => Ok(Folder {
                storage,
                parent: None,
            }),
            Location::Object(storage, info) if info.is_folder() => Ok(Folder {
                storage,
                parent: Some(object_handle(info.handle)?),
            }),
            Location::Object(..) => Err(error("parent path is not a directory")),
        }
    }

    pub(super) async fn put(
        &self,
        local: &Path,
        path: &str,
        overwrite: bool,
        progress: UploadProgress,
    ) -> Result<()> {
        if directory_input(path) {
            return Err(error("put requires an exact file path"));
        }
        if !self.device.supports_upload() {
            return Err(error("device does not support uploads"));
        }
        let path = resolve(&self.cwd, path)?;
        let (parent, name) = split_target(&path)?;
        write_name(name)?;
        let folder = self.folder(parent).await?;
        folder.writable()?;
        let previous = replaceable(folder, name, overwrite, None).await?;
        let can_stage = self.device.supports_rename();
        if previous.is_some() && (!can_stage || !self.device.capabilities().can_delete) {
            return Err(error(
                "replacing a file requires device support for rename and delete",
            ));
        }

        let local_error = |e| error(format!("local file {}: {e}", local.display()));
        let mut input = tokio::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(local)
            .await
            .map_err(local_error)?;
        let before = input.metadata().await.map_err(local_error)?;
        if !before.is_file() {
            return Err(error("put requires a regular local file"));
        }

        let staged = if can_stage {
            folder.temporary("upload", name).await?
        } else {
            folder.require_free(name, None).await?;
            name.to_owned()
        };
        // Derive the object format from the final name, not the temporary name.
        let mut info = NewObjectInfo::file(name, before.len());
        info.filename.clone_from(&staged);
        let data = stream::try_unfold((&mut input, before.len()), |(file, remaining)| async move {
            if remaining == 0 {
                return Ok(None);
            }
            let mut chunk = vec![0; remaining.min(128 * 1024) as usize];
            let read = file.read(&mut chunk).await?;
            if read == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "local file shrank",
                ));
            }
            chunk.truncate(read);
            Ok(Some((Bytes::from(chunk), (file, remaining - read as u64))))
        })
        .boxed();
        let mut reported = 0u64;
        let handle = folder
            .storage
            .upload_with_progress(folder.parent, info, data, |current| {
                progress.advance(current.bytes_transferred.saturating_sub(reported));
                reported = current.bytes_transferred;
                ControlFlow::Continue(())
            })
            .await
            .map_err(|e| {
                error(format!(
                    "upload to {staged:?} failed: {e}; check for a partial file"
                ))
            })?;

        let after = input.metadata().await.map_err(local_error)?;
        if after.len() != before.len() || after.modified().ok() != before.modified().ok() {
            return Err(error(format!(
                "local file changed during upload; inspect the uploaded object {staged:?}"
            )));
        }
        let uploaded = folder.inspect(handle, &staged, false).await?;
        if uploaded.size != before.len() {
            return Err(error(format!(
                "device reported the wrong size for {staged:?}"
            )));
        }
        if can_stage {
            publish(folder, &uploaded, name, previous).await?;
        }
        Ok(())
    }

    pub(super) async fn mkdir(&self, path: &str, parents: bool) -> Result<()> {
        let path = resolve(&self.cwd, path)?;
        if !parents {
            let (parent, name) = split_target(&path)?;
            let folder = self.folder(parent).await?;
            folder.require_free(name, None).await?;
            self.create_folder(folder, name).await?;
            return Ok(());
        }
        if path == "/" {
            return Ok(());
        }
        let path = path.trim_start_matches('/');
        let (volume, mut rest) = path.split_once('/').unwrap_or((path, ""));
        let (_, storage) = self
            .volumes
            .iter()
            .find(|(name, _)| name == volume)
            .ok_or_else(|| error(format!("storage {volume:?} not found")))?;
        let mut folder = Folder {
            storage,
            parent: None,
        };
        while !rest.is_empty() {
            let (name, tail) = rest.split_once('/').unwrap_or((rest, ""));
            rest = tail;
            let info = match folder.entry(name).await? {
                Some(info) if info.is_folder() && info.filename == name => {
                    folder.inspect(info.handle, name, true).await?
                }
                Some(_) => {
                    return Err(error(format!("{name:?} conflicts with an existing object")))
                }
                None => self.create_folder(folder, name).await?,
            };
            folder.parent = Some(info.handle);
        }
        Ok(())
    }

    async fn create_folder(&self, folder: Folder<'_>, name: &str) -> Result<ObjectInfo> {
        write_name(name)?;
        folder.writable()?;
        if !self.device.capabilities().can_create_folder {
            return Err(error("device does not support creating folders"));
        }
        let handle = folder
            .storage
            .create_folder(folder.parent, name)
            .await
            .map_err(device_error)?;
        folder.inspect(handle, name, true).await
    }

    pub(super) async fn mv(&self, source: &str, destination: &str, overwrite: bool) -> Result<()> {
        validate_rename_paths(source, destination)?;
        let source = resolve(&self.cwd, source)?;
        let destination = resolve(&self.cwd, destination)?;
        let (from_path, from_name) = split_target(&source)?;
        let (to_path, to_name) = split_target(&destination)?;
        write_name(to_name)?;
        let from = self.folder(from_path).await?;
        let to = self.folder(to_path).await?;
        let mut item = from.exact(from_name).await?;
        if !item.is_file() {
            return Err(error("mv requires a file, not a directory"));
        }
        if source == destination {
            return Ok(());
        }
        from.writable()?;
        to.writable()?;
        let moving = !from.same_location(to);
        let previous =
            replaceable(to, to_name, overwrite, (!moving).then_some(item.handle)).await?;
        let renaming = from_name != to_name || previous.is_some();
        let caps = self.device.capabilities();
        if moving && !caps.can_move {
            return Err(error(
                "device does not support moving files between folders",
            ));
        }
        if renaming && !self.device.supports_rename() {
            return Err(error("device does not support renaming files"));
        }
        if previous.is_some() && !caps.can_delete {
            return Err(error("device does not support replacing files"));
        }

        if moving {
            if renaming {
                let staged = from.temporary("move", &item.filename).await?;
                to.require_free(&staged, None).await?;
                item = from
                    .rename(&item, &staged)
                    .await
                    .map_err(|e| error(format!("staging the source as {staged:?} failed: {e}")))?;
            }
            let result: Result<ObjectInfo> = async {
                to.require_free(&item.filename, None).await?;
                from.storage
                    .move_object(
                        item.handle,
                        to.parent.unwrap_or(ObjectHandle::ROOT),
                        Some(to.storage.id()),
                    )
                    .await
                    .map_err(device_error)?;
                let moved = to.inspect(item.handle, &item.filename, false).await?;
                if moved.size != item.size {
                    return Err(error("file size changed during move"));
                }
                Ok(moved)
            }
            .await;
            item = result.map_err(|e| {
                error(format!(
                    "move failed: {e}; inspect {:?} in both folders",
                    item.filename
                ))
            })?;
        }
        if renaming {
            publish(to, &item, to_name, previous).await?;
        }
        Ok(())
    }

    pub(super) async fn delete(
        &self,
        path: &str,
        recursive: bool,
        directory_hint: bool,
    ) -> Result<()> {
        validate_file_path(path)?;
        if !self.device.capabilities().can_delete {
            return Err(error("device does not support deletion"));
        }
        let path = resolve(&self.cwd, path)?;
        let (parent, name) = split_target(&path)?;
        let folder = self.folder(parent).await?;
        folder.writable()?;
        let object = folder.exact(name).await?;
        if object.is_folder() && !recursive {
            return Err(error("refusing to delete a directory without rm -r"));
        }
        if directory_hint && !object.is_folder() {
            return Err(error("path is not a directory"));
        }
        // DeleteObject deletes the whole folder tree. Never use it to implement
        // removal of an empty directory on behalf of the generic walker.
        folder
            .storage
            .delete(object.handle)
            .await
            .map_err(device_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{backend::Connection, transfer::UploadProgress};
    use mtp_rs::{
        mtp::MtpDevice,
        virtual_device::{VirtualDeviceConfig, VirtualStorageConfig},
    };
    use std::fs;

    async fn virtual_device(path: &Path) -> MtpConnection {
        let device = MtpDevice::builder()
            .open_virtual(VirtualDeviceConfig {
                storages: vec![VirtualStorageConfig {
                    description: "Shared".into(),
                    capacity: 64 * 1024 * 1024,
                    backing_dir: path.to_owned(),
                    read_only: false,
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        let storage = device.storages().await.unwrap().pop().unwrap();
        MtpConnection {
            device,
            id: "virtual".into(),
            cwd: "/Shared/".into(),
            volumes: vec![("Shared".into(), storage)],
        }
    }

    #[tokio::test]
    async fn writes_preserve_existing_objects_until_replaced() {
        let remote = tempfile::tempdir().unwrap();
        let local = tempfile::tempdir().unwrap();
        let input = local.path().join("input.bin");
        let path = remote.path();
        let conn = virtual_device(path).await;
        let space = conn.space("/").await.unwrap();
        assert_eq!(space.len(), 1);
        assert_eq!(space[0].path, "/Shared/");
        assert_eq!(space[0].total, Some(64 * 1024 * 1024));
        assert_eq!(space[0].available, space[0].total);
        conn.create_directory("a/sub/", true).await.unwrap();
        conn.create_directory("a/sub/", true).await.unwrap();
        conn.create_directory("b", false).await.unwrap();
        assert!(conn.create_directory("b", false).await.is_err());
        assert!(conn.create_directory("missing/child", false).await.is_err());

        let data = vec![0xA5; 300_000];
        fs::write(&input, &data).unwrap();
        let progress = UploadProgress::silent();
        conn.upload_with_progress(&input, "a/sub/old.bin", false, progress)
            .await
            .unwrap();
        assert_eq!(fs::read(path.join("a/sub/old.bin")).unwrap(), data);
        let after = conn.space("a/sub/").await.unwrap();
        assert_eq!(
            after[0].available.unwrap(),
            space[0].available.unwrap() - data.len() as u64
        );

        fs::write(&input, b"replacement").unwrap();
        assert!(conn.upload(&input, "a/sub/old.bin", false).await.is_err());
        assert!(conn.upload(&input, "a/sub/OLD.BIN", true).await.is_err());
        assert!(conn.upload(&input, "a/sub", true).await.is_err());
        assert_eq!(fs::read(path.join("a/sub/old.bin")).unwrap(), data);
        conn.upload(&input, "a/sub/old.bin", true).await.unwrap();
        assert_eq!(
            fs::read(path.join("a/sub/old.bin")).unwrap(),
            b"replacement"
        );
        assert_eq!(fs::read_dir(path.join("a/sub")).unwrap().count(), 1);

        conn.rename_file("a/sub/old.bin", "a/sub/new.bin", false)
            .await
            .unwrap();
        conn.rename_file("a/sub/new.bin", "b/new.bin", false)
            .await
            .unwrap();
        assert_eq!(fs::read(path.join("b/new.bin")).unwrap(), b"replacement");
        fs::write(&input, b"other").unwrap();
        conn.upload(&input, "a/source.bin", false).await.unwrap();
        assert!(conn
            .rename_file("a/source.bin", "b/new.bin", false)
            .await
            .is_err());
        assert_eq!(fs::read(path.join("b/new.bin")).unwrap(), b"replacement");
        conn.rename_file("a/source.bin", "b/new.bin", true)
            .await
            .unwrap();
        assert_eq!(fs::read(path.join("b/new.bin")).unwrap(), b"other");
        assert!(!path.join("a/source.bin").exists());
        assert_eq!(fs::read_dir(path.join("b")).unwrap().count(), 1);

        assert!(conn.remove_file("b").await.is_err());
        assert!(conn.remove_tree("b/new.bin", true).await.is_err());
        assert!(conn.remove_tree("/Shared", true).await.is_err());
        conn.remove_file("b/new.bin").await.unwrap();
        assert!(!path.join("b/new.bin").exists());
        conn.upload(&input, "a/sub/child.bin", false).await.unwrap();
        assert!(conn.remove_tree("a", true).await.unwrap());
        assert!(!path.join("a").exists());
        assert!(path.join("b").is_dir());
    }

    #[tokio::test]
    async fn uploads_reject_symlinks_and_allow_empty_files() {
        let remote = tempfile::tempdir().unwrap();
        let local = tempfile::tempdir().unwrap();
        let input = local.path().join("input");
        fs::write(&input, []).unwrap();
        let link = local.path().join("link");
        std::os::unix::fs::symlink(&input, &link).unwrap();
        let conn = virtual_device(remote.path()).await;

        assert!(conn.upload(&link, "link", false).await.is_err());
        assert!(!remote.path().join("link").exists());
        conn.upload(&input, "empty", false).await.unwrap();
        assert_eq!(fs::metadata(remote.path().join("empty")).unwrap().len(), 0);
    }
}

fn split_target(path: &str) -> Result<(&str, &str)> {
    match path.rsplit_once('/') {
        Some((parent, name)) if !parent.is_empty() && path_component(name) => Ok((parent, name)),
        _ => Err(error("path must select an object inside a storage volume")),
    }
}
