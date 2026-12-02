use anyhow::{anyhow, bail, Result};
use clap::{Parser, Subcommand, ValueEnum};
use std::time::Instant;

#[derive(Parser)]
#[command(about = "Compare iPhone AFC libraries. Pair the phone before use.")]
struct Args {
    #[arg(value_enum)]
    backend: Backend,
    #[arg(long, global = true)]
    udid: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, ValueEnum)]
enum Backend {
    Pure,
    Native,
}

#[derive(Subcommand)]
enum Command {
    Devices,
    Ls {
        #[arg(default_value = "/")]
        path: String,
    },
    /// Read a file and count its bytes. Does not save it locally.
    Read {
        path: String,
    },
    /// Create a test directory, write and read a file, then remove both.
    Roundtrip {
        #[arg(default_value = "/")]
        parent: String,
    },
}

#[cfg(feature = "pure")]
fn choose<T>(devices: Vec<T>, udid: Option<&str>, get_id: impl Fn(&T) -> &str) -> Result<T> {
    let mut matching: Vec<_> = devices
        .into_iter()
        .filter(|d| udid.is_none_or(|u| get_id(d) == u))
        .collect();
    match matching.len() {
        0 => bail!("No matching device. Check usbmuxd, USB, and --udid."),
        1 => Ok(matching.remove(0)),
        _ => bail!("More than one device found. Select one with --udid."),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let start = Instant::now();
    let result = match args.backend {
        Backend::Pure => {
            #[cfg(feature = "pure")]
            {
                pure(&args).await
            }
            #[cfg(not(feature = "pure"))]
            {
                Err(anyhow!("Build with --features pure"))
            }
        }
        Backend::Native => {
            #[cfg(feature = "native")]
            {
                native(&args)
            }
            #[cfg(not(feature = "native"))]
            {
                Err(anyhow!("Build with --features native"))
            }
        }
    };
    eprintln!("Elapsed: {:.3}s", start.elapsed().as_secs_f64());
    result
}

#[cfg(feature = "pure")]
async fn pure(args: &Args) -> Result<()> {
    use idevice::{
        afc::{opcode::AfcFopenMode, AfcClient},
        usbmuxd::UsbmuxdAddr,
        IdeviceService,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let addr = UsbmuxdAddr::from_env_var()?;
    let mut mux = addr
        .connect(1)
        .await
        .map_err(|e| anyhow!("usbmuxd: {e:?}"))?;
    let devices = mux
        .get_devices()
        .await
        .map_err(|e| anyhow!("discovery: {e:?}"))?;
    if matches!(args.command, Command::Devices) {
        for d in devices {
            println!("{} {:?}", d.udid, d.connection_type);
        }
        return Ok(());
    }
    let device = choose(devices, args.udid.as_deref(), |d| &d.udid)?;
    let provider = device.to_provider(addr, "xfer-iphone-poc");
    let mut afc = AfcClient::connect(&provider)
        .await
        .map_err(|e| anyhow!("AFC connect: {e:?}"))?;
    match &args.command {
        Command::Ls { path } => {
            for entry in afc
                .list_dir(path.clone())
                .await
                .map_err(|e| anyhow!("list: {e:?}"))?
            {
                println!("{entry}");
            }
        }
        Command::Read { path } => {
            let mut file = afc
                .open(path.clone(), AfcFopenMode::RdOnly)
                .await
                .map_err(|e| anyhow!("open: {e:?}"))?;
            let mut buffer = vec![0; 64 * 1024];
            let mut total = 0u64;
            loop {
                let n = file.read(&mut buffer).await?;
                if n == 0 {
                    break;
                }
                total += n as u64;
            }
            file.close().await.map_err(|e| anyhow!("close: {e:?}"))?;
            println!("Read {total} bytes");
        }
        Command::Roundtrip { parent } => {
            let (name, dir) = test_dir(parent);
            let entries = afc
                .list_dir(parent.clone())
                .await
                .map_err(|e| anyhow!("list parent: {e:?}"))?;
            if entries.contains(&name) {
                bail!("Test directory already exists: {dir}");
            }
            afc.mk_dir(dir.clone())
                .await
                .map_err(|e| anyhow!("mkdir: {e:?}"))?;
            let path = format!("{dir}/payload");
            eprintln!("Test directory: {dir} (remove it manually if the test fails)");
            let mut file = afc
                .open(path.clone(), AfcFopenMode::WrOnly)
                .await
                .map_err(|e| anyhow!("open for write: {e:?}"))?;
            file.write_all(PAYLOAD).await?;
            file.close()
                .await
                .map_err(|e| anyhow!("close after write: {e:?}"))?;
            let mut file = afc
                .open(path.clone(), AfcFopenMode::RdOnly)
                .await
                .map_err(|e| anyhow!("open for read: {e:?}"))?;
            let mut data = Vec::new();
            file.read_to_end(&mut data).await?;
            file.close()
                .await
                .map_err(|e| anyhow!("close after read: {e:?}"))?;
            if data != PAYLOAD {
                bail!("Read data does not match written data");
            }
            afc.remove(path)
                .await
                .map_err(|e| anyhow!("remove file: {e:?}"))?;
            afc.remove(dir)
                .await
                .map_err(|e| anyhow!("remove directory: {e:?}"))?;
            println!("Roundtrip passed: {} bytes", data.len());
        }
        Command::Devices => unreachable!(),
    }
    Ok(())
}

#[cfg(feature = "native")]
fn native(args: &Args) -> Result<()> {
    use rusty_libimobiledevice::{idevice, services::afc::AfcFileMode};
    let devices = idevice::get_devices().map_err(|e| anyhow!("discovery: {e:?}"))?;
    if matches!(args.command, Command::Devices) {
        for d in devices {
            println!("{}", d.get_udid());
        }
        return Ok(());
    }
    let mut matching: Vec<_> = devices
        .into_iter()
        .filter(|d| args.udid.as_ref().is_none_or(|u| d.get_udid() == *u))
        .collect();
    if matching.len() != 1 {
        bail!(
            "Found {} matching devices. Check USB or select one with --udid.",
            matching.len()
        );
    }
    let device = matching.remove(0);
    let afc = device
        .new_afc_client("xfer-iphone-poc")
        .map_err(|e| anyhow!("AFC connect: {e:?}"))?;
    match &args.command {
        Command::Ls { path } => {
            for entry in afc
                .read_directory(path.clone())
                .map_err(|e| anyhow!("list: {e:?}"))?
            {
                println!("{entry}");
            }
        }
        Command::Read { path } => {
            let handle = afc
                .file_open(path.clone(), AfcFileMode::ReadOnly)
                .map_err(|e| anyhow!("open: {e:?}"))?;
            let result = (|| -> Result<u64> {
                let mut total = 0u64;
                loop {
                    let data = afc
                        .file_read(handle, 64 * 1024)
                        .map_err(|e| anyhow!("read: {e:?}"))?;
                    if data.is_empty() {
                        break;
                    }
                    total += data.len() as u64;
                }
                Ok(total)
            })();
            let close = afc.file_close(handle).map_err(|e| anyhow!("close: {e:?}"));
            let total = result?;
            close?;
            println!("Read {total} bytes");
        }
        Command::Roundtrip { parent } => {
            let (name, dir) = test_dir(parent);
            let entries = afc
                .read_directory(parent.clone())
                .map_err(|e| anyhow!("list parent: {e:?}"))?;
            if entries.contains(&name) {
                bail!("Test directory already exists: {dir}");
            }
            afc.make_directory(dir.clone())
                .map_err(|e| anyhow!("mkdir: {e:?}"))?;
            let path = format!("{dir}/payload");
            eprintln!("Test directory: {dir} (remove it manually if the test fails)");
            let h = afc
                .file_open(path.clone(), AfcFileMode::WriteOnly)
                .map_err(|e| anyhow!("open for write: {e:?}"))?;
            let write = afc
                .file_write(h, PAYLOAD.to_vec())
                .map_err(|e| anyhow!("write: {e:?}"));
            let close = afc.file_close(h).map_err(|e| anyhow!("close: {e:?}"));
            write?;
            close?;
            let h = afc
                .file_open(path.clone(), AfcFileMode::ReadOnly)
                .map_err(|e| anyhow!("open for read: {e:?}"))?;
            let data = (|| -> Result<Vec<u8>> {
                let mut data = Vec::new();
                loop {
                    let chunk = afc
                        .file_read(h, 65536)
                        .map_err(|e| anyhow!("read: {e:?}"))?;
                    if chunk.is_empty() {
                        break;
                    }
                    data.extend_from_slice(&chunk);
                    if data.len() > PAYLOAD.len() {
                        bail!("Read more data than expected");
                    }
                }
                Ok(data)
            })();
            let close = afc.file_close(h).map_err(|e| anyhow!("close: {e:?}"));
            let data = data?;
            close?;
            if data != PAYLOAD {
                bail!("Read data does not match written data");
            }
            afc.remove_path(path)
                .map_err(|e| anyhow!("remove file: {e:?}"))?;
            afc.remove_path(dir)
                .map_err(|e| anyhow!("remove directory: {e:?}"))?;
            println!("Roundtrip passed: {} bytes", data.len());
        }
        Command::Devices => unreachable!(),
    }
    Ok(())
}

const PAYLOAD: &[u8] = b"xfer iPhone AFC proof of concept\n";

fn test_dir(parent: &str) -> (String, String) {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let name = format!("xfer-poc-{}-{nanos}", std::process::id());
    let dir = format!("{}/{}", parent.trim_end_matches('/'), name);
    (name, dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_directory_is_below_parent() {
        let (name, dir) = test_dir("/");
        assert_eq!(dir, format!("/{name}"));
        let (name, dir) = test_dir("/test/");
        assert_eq!(dir, format!("/test/{name}"));
    }

    #[cfg(feature = "pure")]
    #[test]
    fn device_selection_requires_one_match() {
        assert!(choose::<String>(vec![], None, |d| d).is_err());
        assert!(choose(vec!["a".into(), "b".into()], None, |d: &String| d).is_err());
        assert_eq!(
            choose(vec!["a".into(), "b".into()], Some("b"), |d: &String| d).unwrap(),
            "b"
        );
    }
}
