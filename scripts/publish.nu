# Rehearse the FlotSync library release. Only --publish permits uploads.
def main [
    --dry-run  # Verify locally without uploading (the default).
    --export-to: path  # Copy verified dry-run archives to a new folder.
    --publish  # Publish the verified libraries to crates.io in dependency order.
] {
    if $publish and ($dry_run or $export_to != null) {
        error make {msg: 'Publishing cannot be combined with --dry-run or --export-to.'}
    }
    let destination = if $export_to != null { $export_to | path expand }
    if $destination != null and ($destination | path exists) {
        error make {msg: $"Export destination already exists: ($destination)"}
    }
    let root = ($env.FILE_PWD | path dirname)
    cd $root
    let revision = (git rev-parse --verify HEAD)
    if $publish and (do --capture-errors { git status --porcelain } | is-not-empty) {
        error make {msg: 'Publishing requires a clean release revision.'}
    }
    let temp = (mktemp -d -t flotsync-release.XXXXXXXX)
    try {
        print $"Preparing ($revision) in ($temp)"
        let archive = ($temp | path join source.tar)
        if $publish {
            git archive --format=tar -o $archive $revision
        } else {
            print 'Dry run includes working-tree edits to tracked files.'
            let paths = ($temp | path join paths)
            git ls-files -z | save $paths
            tar -cf $archive --null -T $paths
        }
        let workspace = ($temp | path join workspace)
        mkdir $workspace
        tar -xf $archive -C $workspace
        cd $workspace
        let generated = (generate)
        prepare $generated
        let versions = (release-plan)
        print ($versions | columns | str join ' -> ')
        version-dependencies $versions
        let archives = (package-libraries $versions)
        verify $archives $generated
        if $destination != null {
            mkdir $destination
            cp ...($archives | values) $destination
        }
        if $publish {
            publish-release $versions
        }
    } finally {
        cd $root
        rm --recursive --permanent $temp
    }
    if not $publish {
        print 'Local dry run passed. No crates were uploaded.'
    }
}

# Read again after preparing the manifests so private build dependencies
# disappear from the release graph.
def workspace-packages [] {
    do --capture-errors { cargo metadata --no-deps --format-version 1 }
        | from json | get packages
}

# Cargo identifies the exact output path even when multiple build scripts run.
def generate [] {
    let id = (workspace-packages | where name == flotsync_messages | first | get id)
    let messages = (do --capture-errors {
        cargo build --quiet --locked -p flotsync_messages --target-dir target --message-format=json
    })
    let output = ($messages | from json --objects
        | where reason == build-script-executed and package_id == $id
        | first | get out_dir)
    ls $output | get name | where {|file| ($file | path parse).extension == 'rs' }
}

# Bundle the private compiler-channel helper alongside the replacement build script.
def prepare [generated: list<path>] {
    mkdir flotsync_messages/generated
    cp ...$generated flotsync_messages/generated
    cp ($env.FILE_PWD | path join messages-packaged.rs) flotsync_messages/build.rs
    let udp = 'flotsync_udpour/build.rs'
    open --raw $udp | str replace 'fn main()' "mod flotsync_build_support;\n\nfn main()" | save -f $udp
    let support = (open flotsync_build_support/Cargo.toml)
    for name in [flotsync_messages flotsync_udpour] {
        cp flotsync_build_support/src/lib.rs ($name | path join flotsync_build_support.rs)
        let path = ($name | path join Cargo.toml)
        open $path
            | reject build-dependencies.flotsync_build_support
            | reject -o build-dependencies.buffa-build
            | insert build-dependencies.rustversion $support.dependencies.rustversion
            | to toml | save -f $path
    }
}

# Include optional and target-specific local dependencies, even when disabled
# on the release machine. Development-only edges do not constrain publication.
def release-plan [] {
    let packages = (workspace-packages)
    mut pending = [flotsync_replication]
    mut graph = {}
    while ($pending | is-not-empty) {
        let name = ($pending | first)
        let package = ($packages | where name == $name | first)
        if not ($name starts-with 'flotsync_') {
            error make {msg: $"Unexpected release package ($name)."}
        }
        if $package.publish != null and 'crates-io' not-in $package.publish {
            error make {msg: $"Cannot publish required dependency ($name) to crates.io."}
        }
        let deps = ($package.dependencies
            | where {|dep| $dep.path? != null and $dep.kind != 'dev' }
            | get name | uniq)
        $graph = ($graph | insert $name $deps)
        $pending = ($pending | append $deps | uniq | where {|dep| $dep not-in $graph })
    }
    mut versions = {}
    while ($graph | is-not-empty) {
        let ready = ($graph | columns | where {|name|
            $graph | get $name | all {|dep| $dep in $versions }
        } | sort)
        if ($ready | is-empty) {
            error make {msg: $"Dependency cycle among ($graph | columns | str join ', ')."}
        }
        for name in $ready {
            let version = ($packages | where name == $name | first | get version)
            $versions = ($versions | insert $name $version)
            $graph = ($graph | reject $name)
        }
    }
    $versions
}

# Cargo requires versions for local dependencies when creating an archive.
def version-dependencies [versions: record] {
    for name in ($versions | columns) {
        let path = ($name | path join Cargo.toml)
        mut manifest = (open $path)
        cp LICENSE.txt $name
        for group in [dependencies dev-dependencies build-dependencies] {
            let deps = ($manifest | get -o $group | default {} | transpose name spec)
            for dep in ($deps | where name in ($versions | columns)) {
                let key = ([$group $dep.name version] | into cell-path)
                if ($manifest | get -o $key) == null {
                    $manifest = ($manifest | insert $key ($versions | get $dep.name))
                }
            }
        }
        $manifest | to toml | save -f $path
    }
}

def package-libraries [versions: record] {
    let packages = ($versions | columns)
    let args = ($packages | each {|name| [-p $name] } | flatten)
    # Cargo's temporary registry can fail to supply checksums for unpublished
    # dependencies. Build and test the actual archives together below.
    do --capture-errors { cargo package --no-verify --target-dir target ...$args } | ignore
    $versions | transpose name version | reduce -f {} {|pkg, paths|
        $paths | insert $pkg.name $"target/package/($pkg.name)-($pkg.version).crate"
    }
}

def verify [archives: record, generated: list<path>] {
    let check = ($env.PWD | path dirname | path join check)
    mkdir $check
    mut patches = {}
    for pkg in ($archives | transpose name archive) {
        tar -xf $pkg.archive -C $check
        let folder = ($pkg.archive | path parse | get stem)
        $patches = ($patches | insert $pkg.name {path: $folder})
    }
    let members = ($patches | values | get path)
    {workspace: {members: $members, resolver: '3'}, patch: {crates-io: $patches}}
        | to toml | save ($check | path join Cargo.toml)
    cp Cargo.lock $check
    cd $check
    let source = $patches.flotsync_messages.path
    let files = (ls ($source | path join generated) | get name)
    if ($files | length) != ($generated | length) {
        error make {msg: 'Unexpected number of packaged protobuf files.'}
    }
    for file in $generated {
        let packaged = ($source | path join generated ($file | path basename))
        if (open --raw $file) != (open --raw $packaged) {
            error make {msg: $"Packaged file differs from generator output: ($packaged)"}
        }
    }
    print $"Checking ($files | length) generated Rust files in ($source)"
    $env.PATH = ($env.PATH | where {|dir| not ($dir | path join buf | path exists) })
    let tree = (do --capture-errors {
        cargo tree --workspace --edges normal,build --prefix none --color never
    })
    if ($tree | lines | any {|line| $line starts-with 'buffa-build ' }) {
        error make {msg: 'The published crate still depends on buffa-build.'}
    }
    cargo build --quiet --target-dir target --workspace --lib
    cargo test --quiet --target-dir target --workspace --lib -- --test-threads=1
    cargo test --quiet --target-dir target -p flotsync_messages --test public_api -- --test-threads=1
}

# All FlotSync package names use the fl/ot prefix in the crates.io sparse index.
# A missing crate or version is eligible for publication. Errors must stop the run.
def registry-entry [name: string, version: string] {
    let response = (http get --full --raw --allow-errors --max-time 30sec
        --headers {User-Agent: 'FlotSync release script (https://github.com/Bathtor/flotsync)'}
        $"https://index.crates.io/fl/ot/($name)")
    match $response.status {
        404 => null
        200 => {
            let entries = ($response.body | from json --objects | where vers == $version)
            if ($entries | is-not-empty) { $entries | first }
        }
        _ => { error make {msg: $"Registry lookup for ($name) returned HTTP ($response.status)."} }
    }
}

# Repackage individually for comparison because the collective rehearsal uses
# Cargo's temporary registry for dependencies that may still be unpublished.
def check-existing [name: string, version: string, entry: record] {
    if $entry.yanked {
        error make {msg: $"($name) ($version) is yanked. Review the release before resuming."}
    }
    cargo package --registry crates-io --no-verify --target-dir target -p $name
    let checksum = (open --raw $"target/package/($name)-($version).crate" | hash sha256)
    if $checksum != $entry.cksum {
        error make {msg: $"($name) ($version) already exists with a different archive checksum."}
    }
    print $"Verified existing ($name) ($version) against crates.io. Skipping upload."
}

# Check every existing version before making any irreversible change. Cargo
# waits for index visibility after each upload. A failed command stops the run.
def publish-release [versions: record] {
    mut pending = []
    for package in ($versions | transpose name version) {
        let entry = (registry-entry $package.name $package.version)
        if $entry == null {
            $pending = ($pending | append $package.name)
        } else {
            check-existing $package.name $package.version $entry
        }
    }
    for name in $pending {
        let args = [--registry crates-io --target-dir target -p $name]
        cargo publish --dry-run ...$args
        cargo publish ...$args
    }
}
