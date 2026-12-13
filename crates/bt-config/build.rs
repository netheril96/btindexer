use std::env;
use std::error::Error;
use std::fs;
use std::path::PathBuf;

use prost::Message;

fn main() -> Result<(), Box<dyn Error>> {
    println!("cargo:rerun-if-changed=../../proto/config.proto");
    println!("cargo:rerun-if-changed=../../proto/metadata.proto");

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let proto_dir = manifest_dir.join("../../proto");
    let out_dir = PathBuf::from(env::var("OUT_DIR")?);

    let config_fds = protox::compile(["config.proto"], [&proto_dir])?;

    let descriptor_path = out_dir.join("file_descriptor_set.bin");
    fs::write(&descriptor_path, config_fds.encode_to_vec())?;

    let mut prost_config = prost_build::Config::new();
    prost_config.compile_fds(config_fds)?;

    // Validate metadata.proto compiles cleanly from Commit 1 (code generated in bt-protocol).
    let _metadata_fds = protox::compile(["metadata.proto"], [&proto_dir])?;

    Ok(())
}
