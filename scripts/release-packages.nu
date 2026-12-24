# The order includes every library needed to publish flotsync_replication.
export const PUBLISH_ORDER = [
    flotsync_utils
    flotsync_core
    flotsync_data_types
    flotsync_io
    flotsync_messages
    flotsync_udpour
    flotsync_security
    flotsync_discovery
    flotsync_routes
    flotsync_replication
]

# The private build helper is bundled separately. The other members are binaries.
export const RELEASE_EXCLUSIONS = [
    flotsync_build_support
    flotsync_discovery_cli
    flotsync_io_examples
    flotsync_replication_examples
]

# Return versions in publication order for reporting. A missing member has no version.
export def release-versions [packages: list<record>] {
    $PUBLISH_ORDER | reduce -f {} {|name, versions|
        let version = ($packages | where name == $name | get -o 0.version)
        $versions | insert $name $version
    }
}

# Return crate versions in the declared upload order. Reject missing or unclassified
# workspace members, crates unavailable on crates.io and local publish dependencies
# that are excluded, outside the workspace or would be uploaded too late.
export def release-plan [packages: list<record>] {
    let names = ($packages | get -o name | default [])
    let declared = ($PUBLISH_ORDER | append $RELEASE_EXCLUSIONS)
    if ($declared | uniq | length) != ($declared | length) {
        error make {msg: 'A crate appears more than once in the declared release lists.'}
    }
    let missing = ($declared | where {|name| $name not-in $names })
    let unexpected = ($names | where {|name| $name not-in $declared })
    let duplicates = ($names | uniq --count | where count > 1 | get value)
    if ($missing | is-not-empty) or ($unexpected | is-not-empty) or ($duplicates | is-not-empty) {
        error make {msg: $"Release membership mismatch. Missing: ($missing | to nuon). Unexpected: ($unexpected | to nuon). Duplicate package names: ($duplicates | to nuon)."}
    }

    mut earlier = []
    for name in $PUBLISH_ORDER {
        let package = ($packages | where name == $name | first)
        if $package.publish? != null and 'crates-io' not-in $package.publish {
            error make {msg: $"Cannot publish ($name) to crates.io."}
        }
        for dep in ($package.dependencies | where {|dep| constrains-publication $dep }) {
            let member = ($packages | where name == $dep.name | get -o 0.manifest_path)
            if $member == null or $dep.path != ($member | path dirname) {
                error make {msg: $"($name) depends on ($dep.name) outside the release workspace."}
            }
            if $dep.name not-in $PUBLISH_ORDER {
                error make {msg: $"($name) depends on excluded crate ($dep.name)."}
            }
            if $dep.name not-in $earlier {
                error make {msg: $"($name) must be published after ($dep.name)."}
            }
        }
        $earlier = ($earlier | append $name)
    }
    release-versions $packages
}

# Convert ordered crate versions to rows with a common initial outcome.
export def release-outcomes [versions: record, outcome: string] {
    $versions | transpose crate version | insert outcome $outcome
}

# Check every existing version before running upload preflights for missing versions.
# The registry operations receive a row containing crate and version. Lookup returns
# an index entry or null when absent. Check-existing, dry-run and upload run to
# completion or raise an error. On error, return the recorded outcomes and the
# original error so the caller can report the full release before exiting.
export def publish-packages [versions: record, registry: record] {
    mut outcomes = (release-outcomes $versions 'registry check not run')
    mut pending = []
    mut active: record = {}
    let failure = (try {
        for package in ($versions | transpose crate version) {
            $active = {crate: $package.crate, outcome: 'registry lookup failed'}
            let entry = (do $registry.lookup $package)
            if $entry == null {
                $outcomes = (set-outcome $outcomes $package.crate 'missing from registry, upload not run')
                $pending = ($pending | append $package)
            } else {
                $active = {crate: $package.crate, outcome: 'existing registry version failed verification'}
                do $registry.check_existing $package $entry | ignore
                $outcomes = (set-outcome $outcomes $package.crate 'already published, checksum verified')
            }
        }
        for package in $pending {
            $active = {crate: $package.crate, outcome: 'registry dry run failed'}
            do $registry.dry_run $package | ignore
            $active = {crate: $package.crate, outcome: 'upload command failed, recheck registry on resume'}
            do $registry.upload $package | ignore
            $outcomes = (set-outcome $outcomes $package.crate 'published')
        }
        null
    } catch {|err| $err })

    if $failure != null {
        $outcomes = (set-outcome $outcomes $active.crate $active.outcome)
    }
    {outcomes: $outcomes, failure: $failure}
}

# Normal and build path dependencies must be available first, including optional and
# target-specific ones. Cargo excludes development-only edges from publication order.
def constrains-publication [dependency: record] {
    $dependency.path? != null and $dependency.kind != 'dev'
}

# Replace the outcome for one crate while preserving publication order.
def set-outcome [outcomes: table, name: string, outcome: string] {
    $outcomes | update outcome {|row|
        if $row.crate == $name { $outcome } else { $row.outcome }
    }
}
