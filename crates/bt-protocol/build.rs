//! Pure-Rust compilation of `proto/metadata.proto` and `proto/dht_nodes.proto` for `bt-protocol`.

use std::env;
use std::error::Error;
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn Error>> {
    println!("cargo:rerun-if-changed=../../proto/metadata.proto");
    println!("cargo:rerun-if-changed=../../proto/dht_nodes.proto");

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let proto_dir = manifest_dir.join("../../proto");

    let fds = protox::compile(["metadata.proto", "dht_nodes.proto"], [&proto_dir])?;
    prost_build::Config::new().compile_fds(fds)?;

    Ok(())
}
