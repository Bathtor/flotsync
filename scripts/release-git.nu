# Manage the Git revisions and isolated worktree used by the release command.

const main_ref = 'refs/heads/main'
const release_ref = 'refs/heads/release'
const rehearsal_ref = 'refs/flotsync/verified-rehearsal'

# Run Git without rewriting the caller's index during read-only operations.
def git-result [args: list<string>]: nothing -> record {
    with-env {GIT_NO_LAZY_FETCH: '1'} {
        ^git --no-optional-locks --no-replace-objects ...$args | complete
    }
}

# Report the Git command and its failure, or return its output unchanged.
def git-output [args: list<string>, --options: list<string> = []]: nothing -> string {
    let result = (git-result ($options | append $args))
    if $result.exit_code != 0 {
        let operation = if $args.0 == 'worktree' { $args | first 2 | str join ' ' } else { $args.0 }
        error make {msg: $"git ($operation) failed: ($result.stderr | str trim)"}
    }
    $result.stdout
}

# Reject tracked, untracked and submodule changes so the release uses committed inputs.
def require-clean [] {
    let status = (git-output [status --porcelain=v1 --untracked-files=all --ignore-submodules=none])
    if ($status | is-not-empty) {
        error make {msg: $"Release commands require a clean checkout. Changes:\n($status)"}
    }
}

# Return the commit at a local ref, or null if the ref is missing.
def local-commit [ref: string] {
    let result = (git-result [rev-parse --verify --quiet $"($ref)^{commit}"])
    match $result.exit_code {
        0 => { $result.stdout | str trim }
        1 => { null }
        _ => { error make {msg: $"Cannot resolve ($ref): ($result.stderr | str trim)"} }
    }
}

# Return the object at a remote ref, peeling annotated tags to their targets.
# Null means origin has no matching ref. Connection errors stop the release.
def remote-object [ref: string] {
    let peeled = $"($ref)^{}"
    let result = (git-result [ls-remote --exit-code origin $ref $peeled])
    match $result.exit_code {
        0 => {
            let rows = ($result.stdout | lines | split column "\t" object ref)
            let target = ($rows | where ref == $peeled | get -o 0.object)
            $target | default ($rows | where ref == $ref | get 0.object)
        }
        2 => { null }
        _ => { error make {msg: $"Cannot resolve origin's ($ref): ($result.stderr | str trim)"} }
    }
}

# Make an advertised commit available locally without changing refs or FETCH_HEAD.
def fetch-commit [revision: string] {
    if (local-commit $revision) == null {
        git-output [fetch --no-tags --no-recurse-submodules --no-write-fetch-head --refmap= origin $revision]
            | ignore
    }
}

# Require revision to include ancestor in its history. Distinguish a missing
# ancestry relationship from a Git error while checking it.
def require-ancestor [ancestor: string, revision: string] {
    let result = (git-result [merge-base --is-ancestor $ancestor $revision])
    match $result.exit_code {
        0 => {}
        1 => { error make {msg: $"($ancestor) must be an ancestor of ($revision)."} }
        _ => { error make {msg: $"Cannot check release ancestry: ($result.stderr | str trim)"} }
    }
}

def candidate-message [source: string]: nothing -> string {
    $"Prepare FlotSync release\n\nFlotSync-Release-Source: ($source)"
}

# Identify a candidate by its source marker and ordered parents. A previous release
# is absent for the first candidate. Full history is required to read both parents.
def candidate-info [revision: string]: nothing -> record {
    let parents = (git-output [show --no-patch --format=%P $revision] | str trim
        | split row ' ' | where {|parent| $parent != '' })
    let message = (git-output [show --no-patch --format=%B $revision] | str trim)
    let source = ($parents | last | default '')
    if ($parents | length) not-in [1 2] or $message != (candidate-message $source) {
        error make {msg: $"($revision) is not a prepared FlotSync release. A full Git history is required."}
    }
    let previous = if ($parents | length) == 2 { $parents | first }
    { source: $source, previous: $previous }
}

# Check that the release was exported from main and that its first parent, if
# present, is a prepared release from the same source history.
def candidate-on-main [revision: string, main: string]: nothing -> record {
    let info = (candidate-info $revision)
    require-ancestor $info.source $main
    if $info.previous != null {
        let previous = (candidate-info $info.previous)
        require-ancestor $previous.source $info.source
    }
    $info
}

# Older releases declare the version in the crate. Read both manifests from
# the requested revision because main may already have a newer version.
def release-version [revision: string]: nothing -> string {
    let version = (git-output [show $"($revision):flotsync_replication/Cargo.toml"] | from toml | get package.version)
    if $version == {workspace: true} {
        git-output [show $"($revision):Cargo.toml"] | from toml | get workspace.package.version
    } else {
        $version
    }
}

# Select the committed release source or the candidate that the caller will verify.
def release-start [mode: string, head: string]: nothing -> record {
    match $mode {
        'dry-run' => {
            let previous = (local-commit refs/remotes/origin/release)
            if $previous != null {
                candidate-on-main $previous $head | ignore
            }
            { source: $head, previous: $previous, revision: $head }
        }
        'prepare' => {
            print 'Checking local main against origin/main and inspecting origin/release.'
            let branch = (git-result [symbolic-ref --quiet HEAD])
            if $branch.exit_code != 0 or ($branch.stdout | str trim) != $main_ref {
                error make {msg: 'Preparing a release requires the local main branch.'}
            }
            if $head != (remote-object $main_ref) {
                error make {msg: 'The local main branch must match the tip of origin/main.'}
            }
            let previous = (remote-object $release_ref)
            let inspect = if $previous != null {
                print $"Checking the release ancestry and tag for ($previous)."
                fetch-commit $previous
                candidate-on-main $previous $head | ignore
                let version = (release-version $previous)
                not (release-tag $previous $version).exists
            } else { false }
            { source: $head, previous: $previous, revision: $head, inspect: $inspect }
        }
        'publish' => {
            print 'Checking origin/main and the prepared origin/release revision.'
            let revision = (remote-object $release_ref)
            let main = (remote-object $main_ref)
            if $revision == null or $main == null {
                error make {msg: 'Publishing requires prepared origin/release and origin/main branches.'}
            }
            fetch-commit $revision
            fetch-commit $main
            candidate-on-main $revision $main | insert revision $revision
        }
        'verify' => {
            print 'Checking the prepared revision against the local main history.'
            let main = (local-commit refs/remotes/origin/main | default (local-commit $main_ref))
            if $main == null {
                error make {msg: 'Verification requires a local origin/main or main ref.'}
            }
            candidate-on-main $head $main | insert revision $head
        }
        _ => { error make {msg: $"Unknown release mode ($mode)."} }
    }
}

# Record the identity explicitly because reflog traversal can report the ref's
# current commit alongside an entry written for a different commit.
def rehearsal-message [revision: string]: nothing -> string {
    $"FlotSync release rehearsal passed for ($revision)"
}

# Return the verified commit for these exact inputs, or null when the local
# record is missing, invalid or stale. A candidate-shaped commit alone does
# not prove that the rehearsal tested it.
def verified-rehearsal [start: record] {
    let ref = (git-result [rev-parse --verify --quiet $rehearsal_ref])
    if $ref.exit_code == 1 {
        return null
    }
    if $ref.exit_code != 0 {
        warn-rehearsal 'resolve ref' $ref
        return null
    }
    let symbolic = (git-result [symbolic-ref --quiet $rehearsal_ref])
    if $symbolic.exit_code not-in [0 1] {
        warn-rehearsal 'inspect ref type' $symbolic
    }
    if $symbolic.exit_code == 1 {
        let revision = ($ref.stdout | str trim)
        let log = (git-result [reflog show -1 --format=%gs $rehearsal_ref])
        if $log.exit_code != 0 {
            warn-rehearsal 'read verification reflog' $log
        }
        if $log.exit_code == 0 and ($log.stdout | str trim) == (rehearsal-message $revision) {
            let info = (try { candidate-info $revision } catch {|failure|
                print --stderr $"Ignoring saved rehearsal ($revision): ($failure.msg)"
                null
            })
            if $info != null and $info.source == $start.source and $info.previous == $start.previous {
                $revision
            }
        }
    }
}

# Explain a Git lookup failure before preparation falls back to a full build.
def warn-rehearsal [operation: string, result: record] {
    print --stderr $"Ignoring ($rehearsal_ref): could not ($operation) \(Git exit ($result.exit_code)\). ($result.stderr | str trim)"
}

# Remove only this invocation's worktree, including failed transformations.
def remove-worktree [worktree: path] {
    let registrations = (git-output [worktree list --porcelain -z] | split row (char nul))
    if $"worktree ($worktree)" in $registrations {
        git-output [worktree remove --force $worktree] | ignore
    }
}

# Prepare from a matching rehearsal when possible. Otherwise call action in a
# detached worktree with the source, previous release, starting revision and
# scratch paths. For dry-run, action must return the successfully verified commit.
# An untagged previous release requires inspect-unpublished to check its registry
# versions from a separate worktree. That check must fail if any version exists
# or its publication status cannot be determined.
# The caller's branch and index stay untouched. Action output and errors propagate.
export def with-release-worktree [mode: string, action: closure, --inspect-unpublished: closure] {
    print $"Starting release ($mode). Checking the checkout."
    # Git environment overrides could direct later commands to the caller's index
    # even after changing into the detached worktree.
    for name in [GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_COMMON_DIR] {
        if $name in $env {
            error make {msg: $"Unset ($name) before running release commands."}
        }
    }
    cd (git-output [rev-parse --show-toplevel] | str trim)
    require-clean
    let head = (git-output [rev-parse --verify HEAD] | str trim)
    let start = (release-start $mode $head)
    if ($start.inspect? | default false) {
        if $inspect_unpublished == null {
            error make {msg: $"Origin's release ($start.previous) is incomplete. Its crate versions must be checked before replacement."}
        }
        print $"Inspecting package versions in untagged release ($start.previous)."
        in-release-worktree ($start | update revision $start.previous) $inspect_unpublished | ignore
    }
    let rehearsed = if $mode == 'prepare' { verified-rehearsal $start }
    if $rehearsed != null {
        print $"Reusing verified rehearsal ($rehearsed)."
        push-candidate $start $rehearsed (release-version $rehearsed)
        print $"Prepared ($rehearsed) from the verified rehearsal."
        return
    }
    if $mode == 'prepare' {
        print 'No matching verified rehearsal. Building a new candidate.'
    }
    let output = (in-release-worktree ($start | insert mode $mode) {|context|
        let result = (do $action $context)
        if $mode == 'dry-run' {
            require-candidate $context $result
        }
        $result
    })
    if $mode == 'dry-run' {
        let message = (rehearsal-message $output)
        git-output-with-identity [update-ref --no-deref --create-reflog -m $message $rehearsal_ref $output] | ignore
        print $"Saved verified rehearsal ($output)."
    } else {
        $output
    }
}

# Run the caller's action at the requested revision and remove its worktree.
def in-release-worktree [start: record, action: closure] {
    let temp = (mktemp -d -t flotsync-release.XXXXXXXX | path expand)
    let worktree = ($temp | path join workspace)
    let context = ($start | merge {temp: $temp, worktree: $worktree})
    let outcome = (try {
        print $"Opening a temporary worktree at ($context.revision)."
        git-output --options [-c core.hooksPath=/dev/null] [worktree add --detach $worktree $context.revision] | ignore
        let output = (do {
            cd $worktree
            do $action $context
        })
        {output: $output}
    } catch {|failure| {failure: $failure} })

    # The action's working directory was scoped to its closure. Remove the
    # registration successfully before deleting the temporary tree.
    try {
        remove-worktree $worktree
        rm --recursive --permanent $temp
    } catch {|cleanup|
        let message = $"Could not clean the temporary release files at ($temp)."
        let help = "Check 'git worktree list' from the repository. If the workspace is still listed, use 'git worktree remove --force' for that path before deleting the remaining temporary files."
        if $outcome.failure? == null {
            $cleanup | error make {msg: $message, help: $help}
        }
        print --stderr $"($message) ($cleanup.msg)\n($help)"
    }
    if $outcome.failure? != null {
        error make $outcome.failure.raw
    }
    $outcome.output
}

# Reject operations outside the action's worktree or when its HEAD names a branch.
def require-worktree [context: record] {
    if $env.PWD != $context.worktree or (git-result [symbolic-ref --quiet HEAD]).exit_code != 1 {
        error make {msg: 'This operation requires the temporary detached release worktree.'}
    }
}

# Read tracked changes and new files separately so ignored build files stay out
# of the commit and a renamed or deleted path still has to pass the allowlist.
def candidate-paths [packages: list<string>]: nothing -> list<string> {
    if (git-output [diff --cached --name-only -z] | is-not-empty) {
        error make {msg: 'The release transformation must leave staging to commit-candidate.'}
    }
    let tracked = (git-output [diff --name-only --no-renames -z HEAD] | split row (char nul))
    let new = (git-output [ls-files --others --exclude-standard -z] | split row (char nul))
    let paths = ($tracked | append $new | where {|file| $file != '' } | uniq)
    let crate_files = ($packages | each {|name| [$"($name)/Cargo.toml" $"($name)/LICENSE.txt"] } | flatten)
    let allowed = ([
        Cargo.lock
        flotsync_messages/build.rs
        flotsync_messages/flotsync_build_support.rs
        flotsync_udpour/build.rs
        flotsync_udpour/flotsync_build_support.rs
    ] | append $crate_files)
    for file in $paths {
        if $file not-in $allowed and $file !~ '^flotsync_messages/generated/[^/]+\.rs$' {
            error make {msg: $"Unexpected change during release transformation: ($file)"}
        }
        if ($file | path type) != 'file' {
            error make {msg: $"The release transformation must leave a regular file at ($file)."}
        }
    }
    $paths
}

# Use configured Git identity for commits and reflog entries when available.
# Fresh CI checkouts may have none.
def git-output-with-identity [args: list<string>]: nothing -> string {
    let author = (git-result [var GIT_AUTHOR_IDENT])
    let committer = (git-result [var GIT_COMMITTER_IDENT])
    if $author.exit_code == 0 and $committer.exit_code == 0 {
        git-output $args
    } else {
        with-env {
            GIT_AUTHOR_NAME: 'FlotSync Release'
            GIT_AUTHOR_EMAIL: 'release@example.invalid'
            GIT_COMMITTER_NAME: 'FlotSync Release'
            GIT_COMMITTER_EMAIL: 'release@example.invalid'
        } {
            git-output $args
        }
    }
}

# Commit transformed release files with the previous release as the first parent
# and the main source last. Leave the worktree clean at the returned revision so
# Cargo can record the candidate SHA inside each package. Context.packages must
# contain the published crate names from the validated release plan.
export def commit-candidate [context: record]: nothing -> string {
    require-worktree $context
    if $context.mode not-in ['dry-run' 'prepare'] or (local-commit HEAD) != $context.source {
        error make {msg: 'A candidate must be created from the selected main source.'}
    }
    let paths = (candidate-paths $context.packages)
    if ($paths | is-empty) {
        error make {msg: 'The release transformation produced no changes.'}
    }
    git-output --options [--literal-pathspecs] [add -- ...$paths] | ignore
    let tree = (git-output [write-tree] | str trim)
    let previous = if $context.previous == null { [] } else { [-p $context.previous] }
    let candidate = (git-output-with-identity [
        commit-tree $tree --no-gpg-sign ...$previous -p $context.source -m (candidate-message $context.source)
    ] | str trim)
    git-output [reset --soft $candidate] | ignore
    require-clean
    $candidate
}

# Resolve the version tag and reject a conflict in either the caller's local tags
# or origin before publication can upload any archives.
def release-tag [revision: string, version: string]: nothing -> record {
    if $version != (release-version $revision) {
        error make {msg: 'The release tag must match the committed flotsync_replication version.'}
    }
    let ref = $"refs/tags/v($version)"
    git-output [check-ref-format $ref] | ignore
    let local = (git-result [show-ref --verify --quiet $ref])
    if $local.exit_code not-in [0 1] {
        error make {msg: $"Cannot inspect the local tag v($version): ($local.stderr | str trim)"}
    }
    if $local.exit_code == 0 and (local-commit $ref) != $revision {
        error make {msg: $"The local tag v($version) already identifies another object."}
    }
    let remote = (remote-object $ref)
    if $remote != null and $remote != $revision {
        error make {msg: $"Origin's tag v($version) already identifies another object."}
    }
    { ref: $ref, exists: ($remote != null) }
}

# Require the selected source and previous release as the clean candidate's parents.
def require-candidate [context: record, candidate: string] {
    require-worktree $context
    require-clean
    let info = (candidate-info $candidate)
    let head = (local-commit HEAD)
    if $head != $candidate or $info.source != $context.source or $info.previous != $context.previous {
        error make {msg: $"Candidate ($candidate) must match worktree HEAD ($head), source ($context.source) and previous release ($context.previous | default 'none'). Its parents indicate source ($info.source) and previous release ($info.previous | default 'none')."}
    }
}

# Advance origin/release only from the expected tip, including an absent tip.
# The candidate's first parent is the expected tip when one exists.
def push-candidate [context: record, candidate: string, version: string] {
    print $"Checking v($version) and remote tips before updating origin/release."
    release-tag $candidate $version | ignore
    if (remote-object $main_ref) != $context.source or (remote-object $release_ref) != $context.previous {
        error make {msg: 'Origin changed during preparation. Start again from the current main and release tips.'}
    }
    let expected = ($context.previous | default '')
    print $"Pushing ($candidate) to origin/release."
    git-output [push --no-follow-tags $"--force-with-lease=($release_ref):($expected)" origin $"($candidate):($release_ref)"] | ignore
}

# Advance origin/release after the caller has verified the clean candidate.
export def promote-candidate [context: record, candidate: string, version: string] {
    if $context.mode != 'prepare' {
        error make {msg: 'Promotion requires preparation mode.'}
    }
    require-candidate $context $candidate
    push-candidate $context $candidate $version
}

# Require that origin still advertises this candidate before publishing or tagging.
def require-publish-context [context: record] {
    require-worktree $context
    if $context.mode != 'publish' or (local-commit HEAD) != $context.revision {
        error make {msg: 'Publication requires the prepared release revision.'}
    }
    if (remote-object $release_ref) != $context.revision {
        error make {msg: 'Origin changed during publication. Start again from the current release tip.'}
    }
}

# Check whether the candidate can use its version tag before any crates are uploaded.
export def check-release-tag [context: record, version: string] {
    print $"Checking the publication tag v($version)."
    require-publish-context $context
    release-tag $context.revision $version | ignore
}

# Tag the prepared revision on origin only after the caller reports success.
# An existing tag pointing to the same commit also completes this operation.
export def tag-release [context: record, version: string] {
    require-publish-context $context
    let tag = (release-tag $context.revision $version)
    if not $tag.exists {
        print $"Pushing v($version) to origin."
        git-output [push --no-follow-tags origin $"($context.revision):($tag.ref)"] | ignore
    } else { print $"Origin already has v($version) at ($context.revision)." }
}
