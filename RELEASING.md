# Releasing the FlotSync libraries

Run these commands from the root of a clean checkout. You need Nushell, Git,
Rust, Cargo, tar and the native build dependencies. Tests need local socket
access. Building a new release candidate requires Buf.

Coordinate with other operators so only one release command runs at a time.
The commands report phases and package operations as they run. Subprocess
diagnostics are shown when a command fails.

## 1. Rehearse locally

`./scripts/publish.nu --dry-run`

On success, all ten packaged libraries build, their library tests pass, and
the `flotsync_messages` `public_api` integration test passes. The exact verified
commit is saved locally in `refs/flotsync/verified-rehearsal`. A failed rehearsal
leaves the previous successful rehearsal available. Nothing is pushed or published.

## 2. Prepare the release

Run this on `main` at the tip of `origin/main` with permission to push `release`.

`./scripts/publish.nu --prepare`

On success, `origin/release` points to the verified candidate. This step uploads
nothing to crates.io.

Preparation reuses the saved commit if its verification record matches the
commit and its source and previous release match the current `origin/main`
and `origin/release`. Otherwise preparation builds and verifies a new candidate.
To delete the ref and its verification reflog, run
`git update-ref --no-deref -d refs/flotsync/verified-rehearsal`.

If the previous prepared revision has no tag on `origin`, preparation reads
its committed package list and checks those exact crate versions on crates.io.
It may replace the candidate only if every version is absent. The previous
prepared revision remains the first parent. A conflicting tag or an uncertain
registry response stops preparation. If any version already exists, including
a yanked version, use `--publish` to resume a partial release or add its missing
final tag. Publication rejects yanked versions. Investigate and resolve the
yank before resuming that release.

## 3. Check CI

Wait for `release-rehearsal` to pass on the prepared `release` commit. A green
`linux-consumer` job confirms that a standalone application builds and runs
against the packages without Buf or a repository checkout.

## 4. Publish or resume

You need release approval, crates.io credentials and permission to push tags to `origin`.

`./scripts/publish.nu --publish`

This publishes from `origin/release` even if `main` has moved. On success, all
ten versions are available on crates.io and the prepared commit is tagged
`v<flotsync_replication version>` on `origin`.
If the package plan in your checkout has changed, run `--publish` from a
checkout of the prepared revision so the script uses that release's plan.

Publication relies on the prepared commit's verification. It skips group
packaging, standalone archive checks and tests. For each missing crate,
Cargo still builds against crates.io dependencies twice, once during the
registry dry run and again during upload.

**If interrupted**, earlier uploads stay public. Rerun `--publish` with the same
Cargo toolchain. Matching versions are skipped. If a version is yanked or its
checksum differs, investigate the registry entry before retrying.

## Optional inspection

Use a checkout with full Git history. Verification checks the local
`origin/main` ref when present and falls back to local `main` only when
`origin/main` is absent. The selected ref's history must contain the release
source. Check out the prepared commit and run
`./scripts/publish.nu --verify` to repeat verification without Buf. Add
`--export-to archives` to `--verify` or `--dry-run` to keep the verified `.crate`
files. The folder must not exist yet.
