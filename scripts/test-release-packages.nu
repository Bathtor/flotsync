use std/assert
use release-packages.nu *
use release-test-support.nu expect-error

# Exercise release planning and publication without invoking Cargo or a registry.
def main [] {
    test-release-plan
    test-publication
    print 'Release package tests passed.'
}

# Verify declared order and reject membership and publishable dependency changes.
def test-release-plan [] {
    let packages = ($PUBLISH_ORDER | append $RELEASE_EXCLUSIONS | reverse | each {|name|
        {
            name: $name
            version: '0.1.0'
            manifest_path: ($env.PWD | path join $name Cargo.toml)
            publish: null
            dependencies: []
        }
    })
    let utils = {name: flotsync_utils, path: ($env.PWD | path join flotsync_utils), kind: null}
    let io = {name: flotsync_io, path: ($env.PWD | path join flotsync_io), kind: build}
    let buffa = {name: buffa, kind: null}
    let valid = (with-dependencies $packages flotsync_core [$utils ($io | update kind dev) $buffa])
    assert equal (release-plan $valid | columns) $PUBLISH_ORDER

    let wrong_members = ($packages | where name != flotsync_utils | append {name: unknown})
    expect-error 'Missing: [flotsync_utils]. Unexpected: [unknown]' {|| release-plan $wrong_members }
    let duplicate = ($packages | append ($packages | where name == flotsync_utils | first))
    expect-error 'Duplicate package names: [flotsync_utils]' {|| release-plan $duplicate }

    let unavailable = ($packages | update publish {|pkg|
        if $pkg.name == 'flotsync_utils' { [] } else { $pkg.publish }
    })
    expect-error 'Cannot publish flotsync_utils to crates.io' {|| release-plan $unavailable }

    let ignored = {
        name: flotsync_build_support
        path: ($env.PWD | path join flotsync_build_support)
        kind: build
    }
    expect-error 'depends on excluded crate flotsync_build_support' {||
        release-plan (with-dependencies $packages flotsync_core [$ignored])
    }
    let external = ($utils | update path ($env.PWD | path join unrelated))
    expect-error 'depends on flotsync_utils outside the release workspace' {||
        release-plan (with-dependencies $packages flotsync_core [$external])
    }

    let later = ($io | insert optional true | insert target 'cfg(unix)')
    expect-error 'flotsync_core must be published after flotsync_io' {||
        release-plan (with-dependencies $packages flotsync_core [$later])
    }
}

# Return test metadata with one crate's dependency declarations replaced.
def with-dependencies [packages: table, name: string, deps: list<record>] {
    $packages | update dependencies {|pkg|
        if $pkg.name == $name { $deps } else { $pkg.dependencies }
    }
}

# Verify registry prechecks, failures, ordered uploads and a safe resume.
def test-publication [] {
    let versions = {alpha: '1.0.0', beta: '2.0.0', gamma: '3.0.0'}
    let temp = (mktemp -d -t flotsync-release-test.XXXXXXXX)
    let log = ($temp | path join registry)
    try {
        let rejected = (publish-packages $versions (simulated-registry $log [gamma] 'check gamma'))
        assert equal ($rejected.failure.msg) 'check gamma'
        assert equal ($rejected.outcomes | get outcome) [
            'missing from registry, upload not run'
            'missing from registry, upload not run'
            'existing registry version failed verification'
        ]
        assert equal (open --raw $log | lines) [
            'lookup alpha' 'lookup beta' 'lookup gamma' 'check gamma'
        ]

        '' | save --force $log
        let interrupted = (publish-packages $versions (simulated-registry $log [] 'upload beta'))
        assert equal ($interrupted.failure.msg) 'upload beta'
        assert equal ($interrupted.outcomes | get outcome) [
            'published'
            'upload command failed, recheck registry on resume'
            'missing from registry, upload not run'
        ]
        assert equal (open --raw $log | lines) [
            'lookup alpha' 'lookup beta' 'lookup gamma'
            'dry-run alpha' 'upload alpha' 'dry-run beta' 'upload beta'
        ]

        '' | save --force $log
        let preflight = (publish-packages $versions (simulated-registry $log [alpha] 'dry-run beta'))
        assert equal ($preflight.failure.msg) 'dry-run beta'
        assert equal ($preflight.outcomes | get outcome) [
            'already published, checksum verified'
            'registry dry run failed'
            'missing from registry, upload not run'
        ]
        assert equal (open --raw $log | lines) [
            'lookup alpha' 'check alpha' 'lookup beta' 'lookup gamma' 'dry-run beta'
        ]

        '' | save --force $log
        let resumed = (publish-packages $versions (simulated-registry $log [alpha beta] ''))
        assert equal $resumed.failure null
        assert equal $resumed.outcomes [
            {crate: alpha, version: '1.0.0', outcome: 'already published, checksum verified'}
            {crate: beta, version: '2.0.0', outcome: 'already published, checksum verified'}
            {crate: gamma, version: '3.0.0', outcome: published}
        ]
        assert equal (open --raw $log | lines) [
            'lookup alpha' 'check alpha' 'lookup beta' 'check beta' 'lookup gamma'
            'dry-run gamma' 'upload gamma'
        ]
    } finally {
        rm --recursive --permanent $temp
    }
}

# Build registry callbacks for a fixed set of existing packages. Log each call
# and raise a test error after the matching operation, if one is selected.
def simulated-registry [log: path, existing: list<string>, fail_at: string] {
    {
        lookup: {|pkg|
            record-operation $log $"lookup ($pkg.crate)" $fail_at
            if $pkg.crate in $existing { {version: $pkg.version} }
        }
        check_existing: {|pkg, entry|
            assert equal $pkg.version $entry.version
            record-operation $log $"check ($pkg.crate)" $fail_at
        }
        dry_run: {|pkg| record-operation $log $"dry-run ($pkg.crate)" $fail_at }
        upload: {|pkg| record-operation $log $"upload ($pkg.crate)" $fail_at }
    }
}

# Append an operation to the test log before raising its configured failure.
def record-operation [log: path, operation: string, fail_at: string] {
    $"($operation)\n" | save --append $log
    if $operation == $fail_at {
        error make {msg: $operation}
    }
}
