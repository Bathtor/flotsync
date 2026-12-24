# Builds and runs the standalone application against the exported archives.
def main [archives: path] {
    if (which buf | is-not-empty) {
        error make {msg: 'The downstream build requires a runner without Buf.'}
    }
    let archives = ($archives | path expand --strict)
    let application = ($env.FILE_PWD | path join main.rs)
    let project = (mktemp -d -t flotsync-consumer.XXXXXXXX)
    let start = $env.PWD
    try {
        cd $project
        let patches = (create-project $archives $application)
        check-dependencies $patches
        run-application
    } finally {
        cd $start
        rm --recursive --permanent $project
    }
}

# Creates the consumer in the current folder and returns its crates.io patches.
# Each patch points to a crate extracted from the exported archives.
def create-project [archives: path, application: path] {
    mkdir src crates
    cp $application src/main.rs
    let files = (ls $archives
        | where type == file
        | get name
        | where {|file| ($file | path parse).extension == 'crate' })
    mut patches = {}
    for file in $files {
        do --capture-errors { tar -xf $file -C crates } | ignore
        let folder = ('crates' | path join ($file | path parse | get stem))
        let package = (open ($folder | path join Cargo.toml) | get package)
        $patches = ($patches | insert $package.name {path: $folder})
    }
    let version = (open ($patches.flotsync_replication.path | path join Cargo.toml) | get package.version)
    {
        package: {name: 'release-consumer', version: '0.1.0', edition: '2024', publish: false}
        dependencies: {flotsync_replication: $"=($version)", async-std: '1'}
        patch: {crates-io: $patches}
    } | to toml | save Cargo.toml
    $patches
}

# Resolves the consumer for the host and writes the lockfile used by the build.
# Fails if Cargo skips any exported crate, selects another FlotSync package,
# or resolves buffa-build or flotsync_build_support.
def check-dependencies [patches: record] {
    let compiler = (do --capture-errors { rustc -vV })
    let host = ($compiler | lines | parse 'host: {triple}' | first | get triple)
    let packages = (do --capture-errors {
        cargo metadata --format-version 1 --filter-platform $host
    } | from json | get packages)
    let selected = ($packages | where name =~ '^flotsync_' | get manifest_path | path expand | sort)
    let expected = ($patches | values
        | each {|patch| $patch.path | path join Cargo.toml | path expand }
        | sort)
    if $selected != $expected {
        error make {msg: $"Expected ($expected) but Cargo selected ($selected)."}
    }
    for name in [buffa-build flotsync_build_support] {
        if $name in ($packages | get name) {
            error make {msg: $"Unexpected downstream build dependency ($name)."}
        }
    }
}

# Runs the consumer with the dependency versions checked above and a local build folder.
def run-application [] {
    cargo run --locked --target-dir target
}
