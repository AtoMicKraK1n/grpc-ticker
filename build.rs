use std::error::Error;
use std::{env, path::PathBuf};

fn main() -> Result<(), Box<dyn Error>> {
    println!("cargo:rerun-if-changed=proto/ticker.proto");

    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());

    tonic_prost_build::configure()
        .file_descriptor_set_path(out_dir.join("ticker_descriptor.bin"))
        .compile_protos(&["proto/ticker.proto"], &["proto"])?;

    Ok(())
}
