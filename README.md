# Flotsync

Flotsync is an experimental Rust workspace for local-first, peer-to-peer group
replication. It contains building blocks for replicated data models, group
membership, authenticated and encrypted replication messages, direct UDP route
establishment, multipart datagram transport, and a small application-facing
replication runtime.

The repository is under active development. APIs, protocols, storage layouts,
and crate boundaries may change while the system is still being assembled. This
README is intentionally a stable orientation document rather than a detailed
status page; use `gitrack` for current work and detailed task state.

## Project Status

Flotsync is not yet a finished library or application. The current repository is
best treated as a development workspace with design documents, implementation
slices, tests, and manual scenarios that evolve together.

In particular:

- public APIs are still allowed to change;
- protocol documents describe current design intent, not a compatibility
  promise;
- examples are development and acceptance tools, not polished end-user apps;
- open work, priorities, dependencies, and near-term plans live in `gitrack`.

## Workspace Layout

### Core Model

- `flotsync_core/`: common identifiers, version vectors, group ids, member ids,
  and ordering primitives.
- `flotsync_data_types/`: replicated data structures and schema-aware mutation
  support used by the replication runtime and wire formats.

### Wire Formats and Security

- `flotsync_messages/`: generated protobuf bindings and wire conversion helpers.
- `messages/proto/`: source `.proto` definitions organised by package and
  version.
- `flotsync_security/`: cryptographic building blocks for authenticated and
  encrypted replication frames, member identity keys, group keys, and bootstrap
  material.

### Transport, Routes, and Discovery

- `flotsync_io/`: low-level freeform network I/O and Kompact-facing socket
  integration.
- `flotsync_udpour/`: multipart datagram protocol for carrying one logical
  payload over UDP when it exceeds the single-datagram budget.
- `flotsync_routes/`: route-transport contracts, route establishment, endpoint
  selection, and route transport management.
- `flotsync_discovery/`: peer announcement and discovery services.
- `flotsync_discovery_cli/`: command-line entry point for discovery components.

### Runtime, Examples, and Support

- `flotsync_replication/`: application-facing replication API and internal
  replication runtime.
- `flotsync_io_examples/`: small examples and manual acceptance tools for direct I/O.
- `flotsync_replication_examples/`: applications built against the replication abstraction,
  including `replicated_checklist`.
- `flotsync_utils/`: shared utility helpers and test support.

## Design Documentation

Design documentation lives under `docs/`. The generated index is the best entry
point:

```text
docs/index.md
```

Useful starting points include:

- `docs/communication_protocol_spec.md` for the high-level replication protocol
  model.
- `docs/flotsync_security.md` for the security protocol and ownership model.
- `docs/route_establishment.md` for verified direct UDP route discovery.
- `docs/datagram_multipart_transfer.md` for UDPour.
- `docs/group_broadcast_queue_model.md` for GroupBroadcast queue semantics.
- `docs/flotsync_io_examples.md`, `docs/flotsync_replication_examples.md`, and
  `docs/replicated_checklist_scenarios.md` for example workflows.

The documentation index is generated. Update the source documents and regenerate
or check the index through `scripts/okf-docs.sc`; do not edit `docs/index.md`
directly.

## Issue Tracking

This repository uses [`gitrack`](https://github.com/Bathtor/gitrack) for
Git-native issue tracking. Issue state is stored in tracked files under
`issues/`.

Common commands:

```bash
gitrack ready --json
gitrack list --json
gitrack show <ref> --json
```

The README does not maintain a separate roadmap. Current priorities,
dependencies, follow-ups, and implementation detail belong in `gitrack`.

## Build and Test

### Toolchain

Nightly Rust remains the development toolchain and is required for formatting
and clippy. Release builds also support Rust 1.96 as the minimum supported Rust
version (MSRV). CI is the canonical source for the exact check set. Some local
checks also require:

- `buf` for protobuf formatting and linting;
- Ammonite (`amm`) for OKF-style design documentation checks.

### Common Checks

```bash
buf format --diff --exit-code
buf lint
amm scripts/okf-docs.sc check
cargo fmt --all --check
cargo clippy --workspace --all-targets --no-deps --locked -- -D warnings
cargo test --workspace --locked
```

To validate the stable release path at the MSRV, install Rust 1.96 and run:

```bash
cargo +1.96.0 test --workspace --locked
cargo +1.96.0 build --workspace --release --locked
cargo +1.96.0 bench --workspace --no-run --locked
```

For focused Rust work, run the relevant package tests first and broaden to the
workspace checks before review.

### Rehearsing a library release

Run the local dry run with Nushell, Git, tar, Cargo and Buf installed.

```nu
nu scripts/publish.nu --dry-run
```

The default dry run copies tracked files with their current working-tree
edits. New untracked crate files are excluded. Both modes use Cargo metadata
to order the libraries required by `flotsync_replication`, including optional
dependencies. The CLI and examples are outside this dependency graph.

The script generates fresh protobuf Rust using the normal development build.
In the temporary workspace it adds local dependency versions, bundles the
compiler-channel helper in messages and UDPour, and installs
`scripts/messages-packaged.rs` as the message build script. Development
builds continue to regenerate Rust automatically.

The rehearsal extracts every package and uses local Cargo patches so the
libraries can be tested before their first publication. It compares generated
files with the archive, checks for unwanted `buffa-build` dependencies and
builds the libraries without Buf on `PATH`. It runs the library tests and the
messages public API tests. Socket tests require local network access. The
script removes temporary files and archives on success or error.

Use `--export-to archives` with the dry run to keep verified `.crate` files
in a new folder. The Linux release rehearsal runs only on pushes to `main`
and when a GitHub release is published. It passes these archives and the two files in
`scripts/release-consumer/` to a separate job. That job has no repository
checkout or shared build cache. It checks that Buf is absent, verifies the
source of each FlotSync dependency and runs a standalone application that
round-trips a protobuf message and opens an empty SQLite replication store.

### Publishing and resuming

Only use `nu scripts/publish.nu --publish` when the entire release is approved.
It requires a clean working tree and credentials for crates.io. It rehearses
the committed revision locally, checks the registry for existing versions,
then runs Cargo's registry dry run and upload for each missing crate in
dependency order. A failure stops the sequence. Earlier uploads remain public.

To resume, rerun the same command from the same revision with the same
toolchain. The script skips an existing version only when its registry
checksum matches the individually rebuilt archive. A yanked version or a
checksum mismatch stops the release for review. The default local dry run
does not check registry state or credentials.

### Codex Web on Ubuntu

The repository includes a bootstrap script for reproducing the Linux CI-style
environment in Codex web on Ubuntu:

```bash
./scripts/setup-codex-web-ubuntu.sh
```

The script pins the local formatting and clippy toolchain and fetches locked
Cargo dependencies while network access is available.

## Examples

The examples are intended to exercise the runtime and transport stack while the
project is still evolving.

The most complete manual example is `replicated_checklist`:

```bash
cargo run -p flotsync_replication_examples --bin replicated_checklist -- --help
```

See `docs/flotsync_replication_examples.md` and
`docs/replicated_checklist_scenarios.md` for configuration notes and manual
multi-peer scenarios.

## Licence

This project is licensed under the MIT License. See `LICENSE.txt` for details.
