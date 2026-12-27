//! Prepares the published protobuf modules for the same includes as development builds.
use std::{env, fs, io, path::PathBuf};

mod flotsync_build_support;

fn main() -> io::Result<()> {
    flotsync_build_support::emit_rust_channel_cfg();
    println!("cargo::rerun-if-changed=generated");
    let output = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo must set OUT_DIR"));
    for entry in fs::read_dir("generated")? {
        let entry = entry?;
        fs::copy(entry.path(), output.join(entry.file_name()))?;
    }
    Ok(())
}
