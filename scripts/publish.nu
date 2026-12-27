use release-git.nu *
use release-packages.nu [release-versions release-plan release-outcomes publish-packages]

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
    with-release-worktree $mode {|context| release $context $destination }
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
    let versions = (release-versions (workspace-packages))
    mut outcomes = (release-outcomes $versions 'archive verification not completed')
    let result = (try {
        let creating_candidate = ($context.mode in ['dry-run' prepare])
        if $creating_candidate {
            print $"Preparing ($context.source)"
            prepare-workspace
        } else {
            print $"Verifying prepared revision ($context.revision)"
        }
        let packages = (workspace-packages)
        let versions = (release-plan $packages)
        let revision = if $creating_candidate {
            prepare-package-manifests $packages $versions
            refresh-lockfile
            commit-candidate ($context | insert packages ($versions | columns))
        } else {
            $context.revision
        }
        let archives = (package-libraries $versions)
        verify-archives $archives ($context.temp | path join verification)
        $outcomes = (release-outcomes $versions 'archives verified')

        if $destination != null {
            export-archives $archives $destination
        }
        let version = $versions.flotsync_replication
        match $context.mode {
            prepare => {
                promote-candidate $context $revision $version
                print $"Prepared ($revision)"
            }
            publish => {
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

# Read workspace members and their declared dependencies without resolving the lockfile.
def workspace-packages [] {
    let metadata = (do --capture-errors { cargo metadata --no-deps --format-version 1 } | from json)
    $metadata.packages | where {|pkg| $pkg.id in $metadata.workspace_members }
}

# Generate protobuf Rust source and bundle the private compiler-channel helper for
# messages and UDPour. Replace the former's generator with the packaged build script.
def prepare-workspace [] {
    let generated = (generate-protobuf)
    do --capture-errors { ^mkdir -- flotsync_messages/generated } | ignore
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
    let messages = (do --capture-errors {
        cargo build --quiet --locked -p flotsync_messages --target-dir target --message-format=json
    })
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
    do --capture-errors { cargo update --workspace --quiet } | ignore
}

# Package the clean candidate as a group so Cargo can resolve as-yet unpublished
# workspace dependencies.
def package-libraries [versions: record] {
    let crates = ($versions | columns | each {|name| [-p $name] } | flatten)
    # Offline workspace verification can fail with "no hash listed" for versioned
    # path dependencies. Retry with registry access if this occurs (flotsync-lhb).
    do --capture-errors {
        cargo package --locked --target-dir target ...$crates
    } | ignore
    $versions | transpose crate version | reduce -f {} {|pkg, paths|
        $paths | insert $pkg.crate ($"target/package/($pkg.crate)-($pkg.version).crate" | path expand)
    }
}

# Verify archives in a standalone workspace seeded with the prepared lockfile.
# Missing generated files, forbidden dependencies and unsuccessful builds or
# tests must stop the release before archives can be exported or uploaded.
def verify-archives [archives: record, verification_workspace_path: path] {
    let generated = (generated-filenames flotsync_messages/generated)
    let messages = (extract-verification-workspace $archives $verification_workspace_path)
    let packaged = (generated-filenames ($messages | path join generated))
    # Check names since the packaged build script copies these files by name.
    if $packaged != $generated {
        error make {msg: $"Unexpected packaged protobuf filenames. Expected ($generated | to nuon), found ($packaged | to nuon)."}
    }
    print $"Checking ($packaged | length) packaged protobuf Rust files"
    cd $verification_workspace_path
    $env.PATH = ($env.PATH | where {|dir| not ($dir | path join buf | path exists) })
    if (has-packaged-dependency 'buffa-build') {
        error make {msg: 'The packaged crates still depend on buffa-build.'}
    }
    do --capture-errors { cargo build --quiet --target-dir target --workspace --lib } | ignore
    do --capture-errors { cargo test --quiet --target-dir target --workspace --lib -- --test-threads=1 } | print
    do --capture-errors {
        cargo test --quiet --target-dir target -p flotsync_messages --test public_api -- --test-threads=1
    } | print
}

# Extract every archive, enrol it as a workspace member and patch registry
# dependencies to use the extracted packages. Return the extracted messages path.
def extract-verification-workspace [archives: record, workspace: path] {
    mkdir $workspace
    let patches = ($archives | transpose crate archive | reduce -f {} {|pkg, paths|
        do --capture-errors { tar -xf $pkg.archive -C $workspace } | ignore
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
def has-packaged-dependency [name: string] {
    let tree = (do --capture-errors {
        cargo tree --workspace --edges normal,build --prefix none --color never
    })
    $tree | lines | any {|line| $line starts-with $"($name) " }
}

# Export only after successful verification. Fail if the destination now exists.
def export-archives [archives: record, destination: path] {
    mkdir ($destination | path dirname)
    do --capture-errors { ^mkdir -- $destination } | ignore
    cp ...($archives | values) $destination
}

# Look up one crate version in the crates.io sparse index. Return null if the
# crate or version is absent. Network, response and parsing errors stop publication.
def lookup-registry-entry [name: string, version: string] {
    # All published FlotSync crate names share the fl/ot sparse-index prefix.
    let response = (http get --full --raw --allow-errors --max-time 30sec
        --headers {User-Agent: 'FlotSync release script (https://github.com/Bathtor/flotsync)'}
        $"https://index.crates.io/fl/ot/($name)")
    match $response.status {
        404 => null
        200 => {
            let entries = ($response.body | from json --objects | where vers == $version)
            if ($entries | length) > 1 {
                error make {msg: $"Registry lists ($name) ($version) more than once."}
            }
            $entries | get -o 0
        }
        _ => { error make {msg: $"Registry lookup for ($name) returned HTTP ($response.status)."} }
    }
}

# Reproduce a single upload archive against crates.io for a checksum comparison.
# Group packaging uses a temporary registry. Reject yanked or different archives.
def check-existing [name: string, version: string, entry: record] {
    if $entry.yanked {
        error make {msg: $"($name) ($version) is yanked. Review the release before resuming."}
    }
    do --capture-errors {
        cargo package --registry crates-io --locked --no-verify --target-dir target -p $name
    } | ignore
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
    do --capture-errors {
        cargo publish --registry crates-io --locked --target-dir target -p $name ...$flags
    } | ignore
}
