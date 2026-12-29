#!/usr/bin/env nu

use release-git.nu *
use release-packages.nu [release-versions release-plan release-outcomes publish-packages prepared-versions require-unpublished registry-entry sparse-index-path]

# Rehearse, prepare, verify or publish the FlotSync library release.
def main [
    --dry-run  # Verify a release candidate locally (the default).
    --prepare  # Push a verified candidate to the release branch, verifying a new one if needed.
    --verify  # Verify the checked-out prepared revision without generating protobuf code.
    --publish  # Publish the prepared revision to crates.io and tag it.
    --export-to: path  # Copy verified dry-run or verify archives to a new folder.
] {
    let mode = (release-mode $dry_run $prepare $verify $publish)
    let destination = (export-destination $mode $export_to)
    cd ($env.FILE_PWD | path dirname)
    with-release-worktree $mode {|context| release $context $destination } --inspect-unpublished {|context|
        require-unpublished (prepared-versions (workspace-packages) $context.worktree) (crates-io-operations)
    }
}

# Select exactly one mode, falling back to dry-run when no flag is supplied.
def release-mode [dry_run: bool, prepare: bool, verify: bool, publish: bool] {
    let modes = [[selected, mode]; [$dry_run 'dry-run'] [$prepare prepare] [$verify verify] [$publish publish]]
        | where selected
    if ($modes | length) > 1 {
        error make {msg: 'Choose only one of --dry-run, --prepare, --verify and --publish.'}
    }
    $modes | get -o 0.mode | default 'dry-run'
}

# Return the absolute export destination, or null when no export is requested.
# Reject mode conflicts and existing paths before starting work.
def export-destination [mode: string, requested: any] {
    if $requested != null {
        if $mode not-in ['dry-run' verify] {
            error make {msg: '--export-to requires --dry-run or --verify.'}
        }
        let destination = ($requested | path expand)
        if ($destination | path exists) {
            error make {msg: $"Export destination already exists: ($destination)"}
        }
        $destination
    }
}

# Execute one release mode in its detached worktree and report crate outcomes.
def release [context: record, destination: any] {
    print 'Reading workspace package metadata.'
    let members = (workspace-packages)
    let publishing = ($context.mode == 'publish')
    let initial = if $publishing { 'registry check not run' } else { 'archive verification not completed' }
    mut outcomes = (release-outcomes (release-versions $members) $initial)
    let result = (try {
        let creating_candidate = ($context.mode in ['dry-run' prepare])
        let packages = if $creating_candidate {
            print $"Generating protobuf Rust files from ($context.source)."
            prepare-workspace
            workspace-packages
        } else {
            $members
        }
        let versions = (release-plan $packages)
        let revision = if $creating_candidate {
            print 'Preparing crate manifests and bundled licences.'
            prepare-package-manifests $packages $versions
            print 'Refreshing the workspace lockfile.'
            refresh-lockfile
            print 'Creating the release candidate commit.'
            commit-candidate ($context | insert packages ($versions | columns))
        } else {
            $context.revision
        }
        # Preparation verified this commit. Publication still checks the live registry.
        if not $publishing {
            print $"Verifying release revision ($revision)"
            let archives = (package-libraries $versions)
            verify-archives $archives ($context.temp | path join verification)
            $outcomes = (release-outcomes $versions 'archives verified')
            if $destination != null {
                print $"Exporting verified archives to ($destination)."
                export-archives $archives $destination
            }
        }
        let version = $versions.flotsync_replication
        match $context.mode {
            prepare => {
                promote-candidate $context $revision $version
                print $"Prepared ($revision)"
            }
            publish => {
                print $"Publishing prepared revision ($revision)"
                check-release-tag $context $version
                let result = (publish-packages $versions (crates-io-operations))
                $outcomes = $result.outcomes
                if $result.failure != null {
                    error make $result.failure.raw
                }
                tag-release $context $version
            }
            _ => { print $"Local verification passed for ($revision)." }
        }
        { revision: $revision }
    } catch {|err| { failure: $err } })

    print ($outcomes | table --expand)
    if $result.failure? != null {
        error make $result.failure.raw
    }
    if $context.mode == 'dry-run' {
        $result.revision
    }
}

# Buffer subprocess output. Return stdout for callers that consume it and report
# both streams on failure, since Cargo may put compiler diagnostics in JSON.
export def run-release [args: list<string>]: nothing -> string {
    let command = ($args | str join ' ')
    let result = (try { run-external ...$args | complete } catch {|failure|
        error make {msg: $"Could not run ($command): ($failure.msg)"}
    })
    if $result.exit_code != 0 {
        let output = ([$result.stderr $result.stdout] | where {|stream| ($stream | str trim | is-not-empty) } | str join "\n")
        error make {msg: $"($command) exited with status ($result.exit_code).\n($output | str trim)"}
    }
    $result.stdout
}

# Read workspace members and their declared dependencies without resolving the lockfile.
def workspace-packages [] {
    let metadata = (run-release [cargo metadata --no-deps --format-version 1] | from json)
    $metadata.packages | where {|pkg| $pkg.id in $metadata.workspace_members }
}

# Generate protobuf Rust source and bundle the private compiler-channel helper for
# messages and UDPour. Replace the former's generator with the packaged build script.
def prepare-workspace [] {
    let generated = (generate-protobuf)
    run-release [mkdir -- flotsync_messages/generated] | ignore
    cp ...$generated flotsync_messages/generated
    cp scripts/messages-packaged.rs flotsync_messages/build.rs
    let udp = 'flotsync_udpour/build.rs'
    open --raw $udp | str replace 'fn main()' "mod flotsync_build_support;\n\nfn main()" | save -f $udp
    let support = (open flotsync_build_support/Cargo.toml)
    for crate in [flotsync_messages flotsync_udpour] {
        cp flotsync_build_support/src/lib.rs ($crate | path join flotsync_build_support.rs)
        let path = ($crate | path join Cargo.toml)
        open $path
            | reject build-dependencies.flotsync_build_support
            | reject -o build-dependencies.buffa-build
            | insert build-dependencies.rustversion $support.dependencies.rustversion
            | to toml | save -f $path
    }
}

# Build in the fresh worktree and use Cargo's JSON output to select the messages
# build script's Rust files. Missing build output or an empty Rust file list is an error.
def generate-protobuf [] {
    let id = (workspace-packages | where name == flotsync_messages | first | get id)
    let messages = (run-release [cargo build --quiet --locked -p flotsync_messages --target-dir target --message-format=json])
    let output = ($messages | from json --objects
        | where reason == build-script-executed and package_id == $id
        | first | get out_dir)
    let generated = (ls $output | where type == file | get name
        | where {|file| ($file | path parse).extension == 'rs' })
    if ($generated | is-empty) {
        error make {msg: $"No protobuf Rust source was generated in ($output)."}
    }
    $generated
}

# Copy the licence into each archive's source package and add version requirements
# to local dependencies so Cargo can replace their paths with registry dependencies.
def prepare-package-manifests [packages: list<record>, versions: record] {
    for package in ($packages | where {|pkg| $pkg.name in $versions }) {
        let path = $package.manifest_path
        print $"Preparing ($package.name) ($package.version)."
        cp LICENSE.txt ($path | path dirname)
        let original = (open $path)
        mut manifest = $original
        for dep in ($package.dependencies | where {|dep| $dep.path? != null and $dep.name in $versions }) {
            let group = match $dep.kind {
                build => 'build-dependencies'
                dev => 'dev-dependencies'
                _ => 'dependencies'
            }
            let prefix = if $dep.target == null { [] } else { [target $dep.target] }
            let alias = ($dep.rename? | default $dep.name)
            let key = ($prefix | append [$group $alias version] | into cell-path)
            if ($manifest | get -o $key) == null {
                $manifest = ($manifest | insert $key ($versions | get $dep.name))
            }
        }
        if $manifest != $original {
            $manifest | to toml | save -f $path
        }
    }
}

# Refresh the lockfile for the prepared workspace while keeping the existing
# dependency versions. The following commit captures the resulting lockfile.
def refresh-lockfile [] {
    run-release [cargo update --workspace --quiet] | ignore
}

# Package the clean candidate as a group so Cargo can resolve as-yet unpublished
# workspace dependencies.
def package-libraries [versions: record] {
    let crates = ($versions | columns | each {|name| [-p $name] } | flatten)
    let packages = ($versions | transpose crate version | each {|pkg| $"($pkg.crate) ($pkg.version)" } | str join ', ')
    print $"Packaging as a group: ($packages)."
    # Offline workspace verification can fail with "no hash listed" for versioned
    # path dependencies. If it does, the operator must rerun the release command
    # with registry access (flotsync-lhb).
    run-release [cargo package --locked --target-dir target ...$crates] | ignore
    $versions | transpose crate version | reduce -f {} {|pkg, paths|
        $paths | insert $pkg.crate ($"target/package/($pkg.crate)-($pkg.version).crate" | path expand)
    }
}

# Verify archives in a standalone workspace seeded with the prepared lockfile.
# Missing generated files, forbidden dependencies and unsuccessful builds or
# tests must stop the release before archives are exported or the candidate is promoted.
def verify-archives [archives: record, verification_workspace_path: path] {
    let generated = (generated-filenames flotsync_messages/generated)
    print 'Extracting archives for standalone verification.'
    let messages = (extract-verification-workspace $archives $verification_workspace_path)
    let packaged = (generated-filenames ($messages | path join generated))
    # Check names since the packaged build script copies these files by name.
    if $packaged != $generated {
        error make {msg: $"Unexpected packaged protobuf filenames. Expected ($generated | to nuon), found ($packaged | to nuon)."}
    }
    print $"Checking ($packaged | length) packaged protobuf Rust files"
    cd $verification_workspace_path
    $env.PATH = ($env.PATH | where {|dir| not ($dir | path join buf | path exists) })
    print 'Checking the packaged dependency graph.'
    if (has-packaged-dependency 'buffa-build') {
        error make {msg: 'The packaged crates still depend on buffa-build.'}
    }
    print 'Building all packaged libraries.'
    run-release [cargo build --quiet --target-dir target --workspace --lib] | ignore
    print 'Running the packaged library tests.'
    run-release [cargo test --quiet --target-dir target --workspace --lib -- --test-threads=1] | ignore
    print 'Running the flotsync_messages public_api integration test.'
    run-release [cargo test --quiet --target-dir target -p flotsync_messages --test public_api -- --test-threads=1] | ignore
}

# Extract every archive, enrol it as a workspace member and patch registry
# dependencies to use the extracted packages. Return the extracted messages path.
def extract-verification-workspace [archives: record, workspace: path] {
    mkdir $workspace
    let patches = ($archives | transpose crate archive | reduce -f {} {|pkg, paths|
        print $"Extracting ($pkg.crate)."
        run-release [tar -xf $pkg.archive -C $workspace] | ignore
        $paths | insert $pkg.crate {path: ($pkg.archive | path parse | get stem)}
    })
    let members = ($patches | values | get path)
    {workspace: {members: $members, resolver: '3'}, patch: {crates-io: $patches}}
        | to toml | save ($workspace | path join Cargo.toml)
    cp Cargo.lock $workspace
    $workspace | path join $patches.flotsync_messages.path
}

# Return the exact sorted filenames. Reject empty folders or non-files so the
# archived build script can copy each entry directly into OUT_DIR.
def generated-filenames [folder: path] {
    let files = (ls --all $folder)
    let invalid = ($files | any {|file| $file.type != 'file' or ($file.name | path parse).extension != 'rs' })
    if ($files | is-empty) or $invalid {
        error make {msg: $"Expected generated Rust files in ($folder)."}
    }
    $files | get name | path basename | sort
}

# Return whether normal or build dependencies from the extracted workspace use
# the named crate. A Cargo resolution failure prevents this check from succeeding.
export def has-packaged-dependency [name: string] {
    let tree = (run-release [cargo tree --workspace --edges 'normal,build' --prefix none --color never])
    $tree | lines | any {|line| $line starts-with $"($name) " }
}

# Export only after successful verification. Fail if the destination now exists.
def export-archives [archives: record, destination: path] {
    mkdir ($destination | path dirname)
    run-release [mkdir -- $destination] | ignore
    cp ...($archives | values) $destination
}

# Look up one crate version in the crates.io sparse index. Return null if the
# crate or version is absent. Network, response and parsing errors stop publication.
def lookup-registry-entry [name: string, version: string] {
    let index_path = (sparse-index-path $name)
    let response = (try {
        (http get --full --raw --allow-errors --max-time 30sec
            --headers {User-Agent: 'FlotSync release script (https://github.com/Bathtor/flotsync)' Cache-Control: 'no-cache'}
            $"https://index.crates.io/($index_path)")
    } catch {|failure|
        error make {msg: $"Registry lookup for ($name) ($version) failed: ($failure.msg)"}
    })
    registry-entry $response $name $version
}

# Reproduce a single upload archive against crates.io for a checksum comparison.
# Group packaging uses a temporary registry. Reject yanked or different archives.
def check-existing [name: string, version: string, entry: record] {
    if $entry.yanked {
        error make {msg: $"($name) ($version) is yanked. Investigate the registry entry and resolve the yank before resuming this release."}
    }
    run-release [cargo package --registry crates-io --locked --no-verify --target-dir target -p $name] | ignore
    let checksum = (open --raw $"target/package/($name)-($version).crate" | hash sha256)
    if $checksum != $entry.cksum {
        error make {msg: $"($name) ($version) already exists with a different archive checksum."}
    }
}

# Provide registry operations for the ordered publication loop. Local archive
# verification uses extracted workspace dependencies. The dry run separately
# checks Cargo's upload prerequisites and downloads from the actual registry.
def crates-io-operations [] {
    {
        lookup: {|pkg| lookup-registry-entry $pkg.crate $pkg.version }
        check_existing: {|pkg, entry| check-existing $pkg.crate $pkg.version $entry }
        dry_run: {|pkg| publish-crate --dry-run $pkg.crate }
        upload: {|pkg| publish-crate $pkg.crate }
    }
}

# Run Cargo's per-crate registry preflight or upload. Cargo waits for registry
# visibility after each upload so the next crate can resolve its dependencies.
def publish-crate [name: string, --dry-run] {
    let flags = if $dry_run { [--dry-run] } else { [] }
    run-release [cargo publish --registry crates-io --locked --target-dir target -p $name ...$flags] | ignore
}
