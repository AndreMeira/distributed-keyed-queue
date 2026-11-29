//! Generates the contract's Rust types from the `.proto` files in `../protocol`, the module `buf.yaml` names, so
//! Rust is generated from exactly the files the Scala build and CI's `buf` checks read.

use std::error::Error;

/// The buf module root: the include path, under which the `.proto` files sit at their package's path.
const ROOT: &str = "../protocol/src/main/protobuf";

/// Every file of the contract, named relative to [`ROOT`].
const PROTOS: [&str; 4] = [
    "homelab/keyedqueue/v1/keyed_queue.proto",
    "homelab/keyedqueue/v1/keyed_queue_service.proto",
    "homelab/keyedqueue/v1/keyed_lock.proto",
    "homelab/keyedqueue/v1/keyed_lock_service.proto",
];

/// Runs protoc on the contract, with the vendored protoc and its bundled well-known types.
///
/// `protoc` is handed to prost through its `Config` rather than the `PROTOC` environment variable, which a build
/// script could only set with the `unsafe` `std::env::set_var`.
///
/// # Errors
///
/// Fails the build when the vendored protoc or its include path cannot be found for this platform, or when a file
/// does not compile.
fn main() -> Result<(), Box<dyn Error>> {
    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    let files = PROTOS.map(|file| format!("{ROOT}/{file}"));
    let well_known = protoc_bin_vendored::include_path()?;
    tonic_prost_build::configure().compile_with_config(
        config,
        &files,
        &[ROOT.into(), well_known.display().to_string()],
    )?;
    Ok(())
}
