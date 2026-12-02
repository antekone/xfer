# iPhone AFC proof of concept

This standalone tool compares `idevice` 0.1.68 (`pure`) with
`rusty_libimobiledevice` 0.2.3 (`native`). It does not change xfer's
normal build. It tests device discovery, AFC listing, file reads, and an
opt-in write/read/delete roundtrip. It does not test House Arrest, pairing,
performance under load, reconnects, or all xfer operations.

## Setup

Install and start usbmuxd and the libimobiledevice libraries. The native
backend links to the system libraries. Both backends need OpenSSL for this
build. Package names differ by OS. Unlock the phone and pair it with the
host, for example with `idevicepair pair`. Accept the trust prompt. On Linux,
check USB permissions if discovery fails.

From the repository root:

```sh
cargo build --manifest-path experiments/iphone-poc/Cargo.toml
cargo test --manifest-path experiments/iphone-poc/Cargo.toml
```

To build just one backend, use `--no-default-features --features pure` or
`--no-default-features --features native`. The native backend needs the
libimobiledevice development libraries at link time. The pure backend uses
OpenSSL in this build but does not link to libimobiledevice.

## Run the comparison

Use the same phone, path, and file for each backend. `--udid` is optional if
only one device is connected. Device IDs are printed by `devices`.

```sh
P=experiments/iphone-poc/Cargo.toml
cargo run --manifest-path "$P" -- pure devices
cargo run --manifest-path "$P" -- native devices
cargo run --manifest-path "$P" -- pure --udid DEVICE_ID ls /
cargo run --manifest-path "$P" -- native --udid DEVICE_ID ls /
cargo run --manifest-path "$P" -- pure --udid DEVICE_ID read /path/to/file
cargo run --manifest-path "$P" -- native --udid DEVICE_ID read /path/to/file
```

`read` counts bytes but does not save or print file contents. Elapsed time
includes discovery and connection setup; it is not a benchmark. AFC only
exposes the areas that iOS permits.

To test writes, choose a writable AFC directory and run:

```sh
cargo run --manifest-path "$P" -- pure --udid DEVICE_ID roundtrip /writable/path
cargo run --manifest-path "$P" -- native --udid DEVICE_ID roundtrip /writable/path
```

Each test creates a uniquely named directory and a small file inside it,
reads the file back, compares the bytes, and deletes both on success. If a
step fails, the tool prints the directory path for manual cleanup. Do not
run this on a directory that another process can modify at the same time.

## Findings from source and build checks

- Both backends build on the development Linux host. The crate APIs provide
  AFC listing and file reads and writes. Neither backend has been tested on
  an iPhone as part of this check.
- `idevice` uses async APIs and has House Arrest support. Its API is not yet
  stable. It also needs a TLS feature: this tool selects `openssl`.
- `rusty_libimobiledevice` calls are synchronous. Its AFC documentation marks
  methods as unverified. Its `file_write` wrapper discards the byte count
  returned by the C library, so a caller cannot detect a short write directly.
  The roundtrip checks the resulting file, but this is a concern for an xfer
  backend.
- Test Linux, macOS, and FreeBSD separately before choosing a backend.
