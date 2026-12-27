use std/assert
use release-packages.nu *
use release-test-support.nu expect-error
use publish.nu [has-packaged-dependency run-release]

# Exercise release planning, package checks and publication without registry access.
def main [--progress-fixture] {
    if $progress_fixture {
        require-unpublished {example: '2.0.0'} {lookup: {||
            run-release [nu -c 'print --stderr "noisy stderr"; print "noisy stdout"'] | ignore
            null
        }}
        return
    }
    test-release-plan
    test-publication
    test-prepared-versions
    test-registry-lookup
    test-command-output
    test-packaged-dependencies
    print 'Release package tests passed.'
}

# Keep the three path dependencies outside the workspace so Cargo only lists
# them when the selected dependency edges reach them from the application.
def test-packaged-dependencies [] {
    let temp = (mktemp -d -t flotsync-dependencies.XXXXXXXX | path expand)
    try {
        for name in [app normal_dep build_dep dev_dep] {
            let folder = ($temp | path join $name)
            mkdir ($folder | path join src)
            '' | save ($folder | path join src lib.rs)
            {package: {name: $name, version: '1.0.0', edition: '2024'}}
                | to toml | save ($folder | path join Cargo.toml)
        }
        with-env {CARGO_NET_OFFLINE: 'true'} {
            cd ($temp | path join app)
            {
                dependencies: {normal_dep: {path: '../normal_dep'}}
                build-dependencies: {build_dep: {path: '../build_dep'}}
                dev-dependencies: {dev_dep: {path: '../dev_dep'}}
            } | to toml | save --append Cargo.toml
            assert (has-packaged-dependency normal_dep)
            assert (has-packaged-dependency build_dep)
            assert not (has-packaged-dependency dev_dep)
        }
    } finally {
        rm --recursive --permanent $temp
    }
}

# Check that the release's own package list and versions drive registry lookups.
def test-prepared-versions [] {
    let temp = (mktemp -d -t flotsync-prepared-versions.XXXXXXXX | path expand)
    try {
        mkdir ($temp | path join scripts)
        'Fixture licence' | save ($temp | path join LICENSE.txt)
        let plan = ($temp | path join scripts release-packages.nu)
        "export const PUBLISH_ORDER = [\n    previous_name\n    old_helper\n    flotsync_replication\n]\n" | save $plan
        let packages = [
            {name: flotsync_replication, version: '1.0.0'}
            {name: old_helper, version: '3.2.1'}
            {name: previous_name, version: '2.4.0'}
        ] | insert manifest_path {|pkg| $temp | path join $pkg.name Cargo.toml }
        for pkg in $packages {
            let package_dir = ($pkg.manifest_path | path dirname)
            mkdir $package_dir
            cp ($temp | path join LICENSE.txt) $package_dir
        }
        let versions = (prepared-versions $packages $temp)
        assert equal ($versions | columns) [previous_name old_helper flotsync_replication]
        assert equal $versions {previous_name: '2.4.0', old_helper: '3.2.1', flotsync_replication: '1.0.0'}

        let log = ($temp | path join lookup-log)
        let all_lookups = ['lookup previous_name 2.4.0' 'lookup old_helper 3.2.1' 'lookup flotsync_replication 1.0.0']
        require-unpublished $versions (simulated-registry $log [] '' --exact-lookups)
        assert equal (open --raw $log | lines) $all_lookups

        '' | save --force $log
        expect-error 'flotsync_replication 1.0.0. Investigate' {||
            require-unpublished $versions (simulated-registry $log [flotsync_replication] '' --exact-lookups)
        }
        assert equal (open --raw $log | lines) $all_lookups

        '' | save --force $log
        expect-error 'previous_name 2.4.0, old_helper 3.2.1, flotsync_replication 1.0.0' {||
            require-unpublished $versions (simulated-registry $log ($versions | columns) '' --exact-lookups)
        }
        assert equal (open --raw $log | lines) $all_lookups

        '' | save --force $log
        expect-error 'lookup old_helper 3.2.1' {||
            require-unpublished $versions (simulated-registry $log [] 'lookup old_helper 3.2.1' --exact-lookups)
        }
        assert equal (open --raw $log | lines) ($all_lookups | first 2)

        rm ($temp | path join previous_name LICENSE.txt)
        expect-error 'match the workspace members' {|| prepared-versions $packages $temp }
    } finally {
        rm --recursive --permanent $temp
    }
}

# Treat any indeterminate index body as a failure, even for an absent version.
def test-registry-lookup [] {
    assert equal (sparse-index-path FlotSync_utils) 'fl/ot/flotsync_utils'
    assert equal (sparse-index-path a) '1/a'
    assert equal (sparse-index-path ab) '2/ab'
    assert equal (sparse-index-path abc) '3/a/abc'
    let entry = {name: flotsync_utils, vers: '1.0.0', yanked: true, cksum: ('archive' | hash sha256)}
    let valid = ($entry | to json -r)
    assert equal (registry-entry {status: 200, body: $valid} flotsync_utils '1.0.0') $entry
    assert equal (registry-entry {status: 200, body: $valid} flotsync_utils '2.0.0') null
    assert equal (registry-entry {status: 404} flotsync_utils '2.0.0') null
    expect-error 'HTTP 503' {|| registry-entry {status: 503} flotsync_utils '1.0.0' }
    for body in ['' 'null' '{}' 'wrong crate' ($entry | update name other | to json -r) ($valid + "\nnull")] {
        expect-error 'Invalid registry response for flotsync_utils' {||
            registry-entry {status: 200, body: $body} flotsync_utils '2.0.0'
        }
    }
    expect-error 'more than once' {||
        registry-entry {status: 200, body: $"($valid)\n($valid)"} flotsync_utils '1.0.0'
    }
}

# Successful stderr is hidden and successful stdout can be consumed by callers.
def test-command-output [] {
    let child = (^nu ($env.FILE_PWD | path join test-release-packages.nu) --progress-fixture | complete)
    assert equal $child.exit_code 0
    assert equal $child.stderr ''
    assert equal ($child.stdout | lines) [
        'Checking crates.io for example 2.0.0.'
        'None of the previous release versions exists on crates.io.'
    ]
    assert equal (run-release [nu -c 'print --stderr ignored; print result'] | str trim) 'result'
    expect-error 'exited with status 8' {|| run-release [nu -c 'exit 8'] }
    expect-error 'diagnostic on stderr' {||
        run-release [nu -c 'print --stderr "diagnostic on stderr"; exit 8']
    }
    expect-error 'diagnostic on stdout' {||
        run-release [nu -c 'print "diagnostic on stdout"; exit 8']
    }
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
        let lookup_failed = (publish-packages $versions (simulated-registry $log [] 'lookup beta'))
        assert equal $lookup_failed.failure.msg 'lookup beta'
        assert equal ($lookup_failed.outcomes | get outcome) [
            'missing from registry, upload not run'
            'registry lookup failed'
            'registry check not run'
        ]
        assert equal (open --raw $log | lines) ['lookup alpha' 'lookup beta']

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
def simulated-registry [log: path, existing: list<string>, fail_at: string, --exact-lookups] {
    {
        lookup: {|pkg|
            let lookup = if $exact_lookups { $"lookup ($pkg.crate) ($pkg.version)" } else { $"lookup ($pkg.crate)" }
            record-operation $log $lookup $fail_at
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
