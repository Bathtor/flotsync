# Build an independent application with only the exported archives and main.rs.
def main [archives: path] {
    if (which buf | is-not-empty) {
        error make {msg: 'The downstream build requires a runner without Buf.'}
    }
    let files = (ls $archives | get name | path expand)
    let project = (mktemp -d -t flotsync-consumer.XXXXXXXX)
    let start = $env.PWD
    try {
        cd $project
        mkdir src crates
        cp ($env.FILE_PWD | path join main.rs) src/main.rs
        mut patches = {}
        for file in $files {
            tar -xf $file -C crates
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

        # A newer registry version could otherwise silently supersede a patch.
        let host = (rustc -vV | lines | parse 'host: {triple}' | first | get triple)
        let packages = (do --capture-errors {
            cargo metadata --format-version 1 --filter-platform $host
        } | from json | get packages)
        let local = ($packages | where name =~ '^flotsync_' | get manifest_path | path expand | sort)
        let expected = ($patches | values
            | each {|patch| $patch.path | path join Cargo.toml | path expand }
            | sort)
        if $local != $expected {
            error make {msg: $"Expected ($expected) but Cargo selected ($local)."}
        }
        for name in [buffa-build flotsync_build_support] {
            if $name in ($packages | get name) {
                error make {msg: $"Unexpected downstream build dependency ($name)."}
            }
        }
        cargo run --locked --target-dir target
    } finally {
        cd $start
        rm --recursive --permanent $project
    }
}
