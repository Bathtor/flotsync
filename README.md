# FlotSync

[![flotsync_replication on crates.io](https://img.shields.io/crates/v/flotsync_replication.svg)](https://crates.io/crates/flotsync_replication)
[![flotsync_replication API documentation](https://img.shields.io/docsrs/flotsync_replication)](https://docs.rs/flotsync_replication/)

**Local-first, peer-to-peer data replication for Rust applications.**

FlotSync lets devices edit shared data offline and exchange changes directly
when they reconnect. It requires no central server.

> [!WARNING]
> **FlotSync is experimental.** You can use it to prototype applications and
> explore how concurrent edits interact. We do not recommend it for production
> use yet. APIs, network protocols and storage formats may change incompatibly
> between releases.

## What works today?

- Define a schema for shared data and edit records locally.
- Create replication groups and manage their membership.
- Discover peers on a local network and exchange authenticated, encrypted
  messages over UDP.
- Save replication state in SQLite and resume synchronisation after a restart.

## Try it out

Run the replicated checklist in two terminals or on two machines. Edit the
same item on each peer, then run `sync` to see how the changes combine.

From a [source checkout](https://github.com/Bathtor/flotsync#building-from-source),
start with the command-line help.

```sh
cargo run -p flotsync_replication_examples --bin replicated_checklist -- --help
```

[Configure the peers](https://github.com/Bathtor/flotsync/blob/main/docs/flotsync_replication_examples.md),
then follow the [multi-peer walkthrough](https://github.com/Bathtor/flotsync/blob/main/docs/replicated_checklist_scenarios.md) to try
concurrent edits, restarts and group membership changes.

## Using FlotSync

Start with [`flotsync_replication`][flotsync_replication], the application API
and runtime. For the 0.0.2 release, add this dependency to `Cargo.toml`.

```toml
[dependencies]
flotsync_replication = "0.0.2"
```

The minimum supported Rust version is 1.96. Published packages include the
generated protobuf bindings, so applications can build without Buf.

## Architecture

| Layer | Crate | Version | Documentation |
| --- | --- | --- | --- |
| Application runtime | [`flotsync_replication`][flotsync_replication] | [![flotsync_replication on crates.io](https://img.shields.io/crates/v/flotsync_replication.svg)](https://crates.io/crates/flotsync_replication) | [![flotsync_replication API documentation](https://img.shields.io/docsrs/flotsync_replication)](https://docs.rs/flotsync_replication/) |
| Data model | [`flotsync_core`][flotsync_core] | [![flotsync_core on crates.io](https://img.shields.io/crates/v/flotsync_core.svg)](https://crates.io/crates/flotsync_core) | [![flotsync_core API documentation](https://img.shields.io/docsrs/flotsync_core)](https://docs.rs/flotsync_core/) |
| Data model | [`flotsync_data_types`][flotsync_data_types] | [![flotsync_data_types on crates.io](https://img.shields.io/crates/v/flotsync_data_types.svg)](https://crates.io/crates/flotsync_data_types) | [![flotsync_data_types API documentation](https://img.shields.io/docsrs/flotsync_data_types)](https://docs.rs/flotsync_data_types/) |
| Wire formats and security | [`flotsync_messages`][flotsync_messages] | [![flotsync_messages on crates.io](https://img.shields.io/crates/v/flotsync_messages.svg)](https://crates.io/crates/flotsync_messages) | [![flotsync_messages API documentation](https://img.shields.io/docsrs/flotsync_messages)](https://docs.rs/flotsync_messages/) |
| Wire formats and security | [`flotsync_security`][flotsync_security] | [![flotsync_security on crates.io](https://img.shields.io/crates/v/flotsync_security.svg)](https://crates.io/crates/flotsync_security) | [![flotsync_security API documentation](https://img.shields.io/docsrs/flotsync_security)](https://docs.rs/flotsync_security/) |
| Networking | [`flotsync_discovery`][flotsync_discovery] | [![flotsync_discovery on crates.io](https://img.shields.io/crates/v/flotsync_discovery.svg)](https://crates.io/crates/flotsync_discovery) | [![flotsync_discovery API documentation](https://img.shields.io/docsrs/flotsync_discovery)](https://docs.rs/flotsync_discovery/) |
| Networking | [`flotsync_routes`][flotsync_routes] | [![flotsync_routes on crates.io](https://img.shields.io/crates/v/flotsync_routes.svg)](https://crates.io/crates/flotsync_routes) | [![flotsync_routes API documentation](https://img.shields.io/docsrs/flotsync_routes)](https://docs.rs/flotsync_routes/) |
| Networking | [`flotsync_udpour`][flotsync_udpour] | [![flotsync_udpour on crates.io](https://img.shields.io/crates/v/flotsync_udpour.svg)](https://crates.io/crates/flotsync_udpour) | [![flotsync_udpour API documentation](https://img.shields.io/docsrs/flotsync_udpour)](https://docs.rs/flotsync_udpour/) |
| Networking | [`flotsync_io`][flotsync_io] | [![flotsync_io on crates.io](https://img.shields.io/crates/v/flotsync_io.svg)](https://crates.io/crates/flotsync_io) | [![flotsync_io API documentation](https://img.shields.io/docsrs/flotsync_io)](https://docs.rs/flotsync_io/) |
| Shared utilities | [`flotsync_utils`][flotsync_utils] | [![flotsync_utils on crates.io](https://img.shields.io/crates/v/flotsync_utils.svg)](https://crates.io/crates/flotsync_utils) | [![flotsync_utils API documentation](https://img.shields.io/docsrs/flotsync_utils)](https://docs.rs/flotsync_utils/) |

The [design documentation](https://github.com/Bathtor/flotsync/blob/main/docs/index.md)
explains the protocols and the decisions behind them.

## Building from source

Install [Buf](https://buf.build/) to generate protobuf bindings from the
checkout. You can build and test with Rust 1.96 or later. Use nightly Rust
for formatting and Clippy.

```sh
cargo build --workspace --locked
cargo test --workspace --locked
```

## Contributing

**We are currently not accepting external contributions.** We are still
designing many core parts of FlotSync and expect substantial changes as we
gain experience using it in applications. We will revisit this policy as
the design matures.

We track development in this repository with [gitrack](https://github.com/Bathtor/gitrack).

## Licence

FlotSync is available under the [MIT licence](https://github.com/Bathtor/flotsync/blob/main/LICENSE.txt).

[flotsync_replication]: https://github.com/Bathtor/flotsync/tree/main/flotsync_replication
[flotsync_core]: https://github.com/Bathtor/flotsync/tree/main/flotsync_core
[flotsync_data_types]: https://github.com/Bathtor/flotsync/tree/main/flotsync_data_types
[flotsync_messages]: https://github.com/Bathtor/flotsync/tree/main/flotsync_messages
[flotsync_security]: https://github.com/Bathtor/flotsync/tree/main/flotsync_security
[flotsync_discovery]: https://github.com/Bathtor/flotsync/tree/main/flotsync_discovery
[flotsync_routes]: https://github.com/Bathtor/flotsync/tree/main/flotsync_routes
[flotsync_udpour]: https://github.com/Bathtor/flotsync/tree/main/flotsync_udpour
[flotsync_io]: https://github.com/Bathtor/flotsync/tree/main/flotsync_io
[flotsync_utils]: https://github.com/Bathtor/flotsync/tree/main/flotsync_utils
