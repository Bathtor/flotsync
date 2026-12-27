//! Emits the compiler-channel cfg used by `UDPour`'s queue implementation.

mod flotsync_build_support;

fn main() {
    flotsync_build_support::emit_rust_channel_cfg();
}
