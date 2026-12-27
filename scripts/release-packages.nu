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

# Read the package set from the prepared workspace. The transformation bundles
# the root licence beside each published member's manifest. Read the committed
# publication list as data to check that all those licences are present.
export def prepared-versions [packages: list<record>, workspace: path] {
    let plan = ($workspace | path join scripts release-packages.nu)
    let lists = (open --raw $plan | parse --regex '(?ms)^export const PUBLISH_ORDER = (?P<names>\[\n.*?^\])$')
    if ($lists | length) != 1 {
        error make {msg: $"Cannot read the prepared publication list in ($plan)."}
    }
    let names = ($lists | get 0.names | from nuon)
    let root_licence = (open --raw ($workspace | path join LICENSE.txt))
    let bundled = ($packages | where {|pkg|
        let licence = ($pkg.manifest_path | path dirname | path join LICENSE.txt)
        ($licence | path type) == 'file' and $licence != ($workspace | path join LICENSE.txt)
    })
    if 'flotsync_replication' not-in $names or ($names | sort) != ($bundled | get name | sort) {
        error make {msg: 'The prepared publication list must include flotsync_replication and match the workspace members with bundled licences.'}
    }
    $names | reduce -f {} {|name, versions|
        let pkg = ($bundled | where name == $name | first)
        let licence = ($pkg.manifest_path | path dirname | path join LICENSE.txt)
        if (open --raw $licence) != $root_licence or ($pkg.publish? != null and 'crates-io' not-in $pkg.publish) {
            error make {msg: $"Cannot confirm ($pkg.name) belongs to the prepared package set."}
        }
        $versions | insert $pkg.name $pkg.version
    }
}

# Return the crates.io sparse-index path for a crate's canonical lowercase name.
export def sparse-index-path [name: string]: nothing -> string {
    let key = ($name | str lowercase)
    let prefix = match ($key | str length) {
        1 => '1'
        2 => '2'
        3 => $"3/($key | str substring 0..<1)"
        _ => $"($key | str substring 0..<2)/($key | str substring 2..<4)"
    }
    $"($prefix)/($key)"
}

# Block replacement if any exact version exists, including yanked versions.
# The registry lookup returns an index entry or null when the version is absent.
export def require-unpublished [versions: record, registry: record] {
    let published = ($versions | transpose crate version | where {|pkg|
        (lookup-entry $registry $pkg) != null
    })
    if ($published | is-not-empty) {
        let versions = ($published | each {|pkg| $"($pkg.crate) ($pkg.version)" } | str join ', ')
        error make {msg: $"The previous release already has versions on crates.io: ($versions). Investigate any yanked versions before resuming. Run --publish to resume uploads or add the missing release tag."}
    }
    print 'None of the previous release versions exists on crates.io.'
}

# Parse every row before treating a version as absent. A 404 denotes a missing
# crate. A 200 must describe this crate with at least one well-formed record.
export def registry-entry [response: record, name: string, version: string] {
    match $response.status {
        404 => { null }
        200 => {
            let entries = (try {
                $response.body | lines | each --keep-empty {|line| $line | from json }
            } catch {|failure|
                error make {msg: $"Invalid registry response for ($name) ($version): ($failure.msg)"}
            })
            let invalid = ($entries | any {|entry|
                if ($entry | describe) !~ '^record' {
                    true
                } else {
                    ($entry.name? != $name or ($entry.vers? | describe) != 'string'
                        or $entry.vers !~ '^[0-9]+\.[0-9]+\.[0-9]+([+-][A-Za-z0-9.+-]+)?$'
                        or ($entry.yanked? | describe) != 'bool' or ($entry.cksum? | describe) != 'string'
                        or $entry.cksum !~ '^[a-f0-9]{64}$')
                }
            })
            if ($entries | is-empty) or $invalid {
                error make {msg: $"Invalid registry response for ($name) ($version)."}
            }
            let matches = ($entries | where vers == $version)
            if ($matches | length) > 1 {
                error make {msg: $"Registry lists ($name) ($version) more than once."}
            }
            $matches | get -o 0
        }
        _ => { error make {msg: $"Registry lookup for ($name) ($version) returned HTTP ($response.status)."} }
    }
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
            let entry = (lookup-entry $registry $package)
            if $entry == null {
                $outcomes = (set-outcome $outcomes $package.crate 'missing from registry, upload not run')
                $pending = ($pending | append $package)
            } else {
                $active = {crate: $package.crate, outcome: 'existing registry version failed verification'}
                print $"Verifying the existing archive for ($package.crate) ($package.version)."
                do $registry.check_existing $package $entry | ignore
                $outcomes = (set-outcome $outcomes $package.crate 'already published, checksum verified')
            }
        }
        for package in $pending {
            $active = {crate: $package.crate, outcome: 'registry dry run failed'}
            print $"Checking upload prerequisites for ($package.crate) ($package.version)."
            do $registry.dry_run $package | ignore
            $active = {crate: $package.crate, outcome: 'upload command failed, recheck registry on resume'}
            print $"Uploading ($package.crate) ($package.version)."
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

# Report the exact registry lookup before waiting for its result.
def lookup-entry [registry: record, package: record] {
    print $"Checking crates.io for ($package.crate) ($package.version)."
    do $registry.lookup $package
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
