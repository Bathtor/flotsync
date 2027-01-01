# Exercise release history and cleanup against a disposable local remote.
use std/assert
use release-git.nu *
use release-packages.nu require-unpublished
use release-test-support.nu expect-error

const rehearsal_ref = 'refs/flotsync/verified-rehearsal'

def fixture-git [args: list<string>]: nothing -> string {
    let result = (^git ...$args | complete)
    if $result.exit_code != 0 {
        error make {msg: $"Fixture Git command ($args | first) failed: ($result.stderr)"}
    }
    $result.stdout | str trim
}

def write-crate-version [version: oneof<string, record>] {
    { package: {name: flotsync_replication, version: $version} }
        | to toml
        | save --force flotsync_replication/Cargo.toml
}

def write-workspace-version [version: string] {
    { workspace: {package: {version: $version}} }
        | to toml
        | save --force Cargo.toml
    fixture-git [add Cargo.toml] | ignore
}

def make-candidate [context: record, generated: string = 'pub const GENERATED: bool = true;']: nothing -> string {
    mkdir flotsync_messages/generated
    $generated | save flotsync_messages/generated/fixture.rs
    commit-candidate ($context | insert packages [flotsync_replication])
}

def check-clean-fixture [worktrees: string, source: string] {
    assert equal (fixture-git [worktree list --porcelain]) $worktrees
    assert equal (fixture-git [symbolic-ref --short HEAD]) main
    assert equal (fixture-git [rev-parse HEAD]) $source
    assert equal (fixture-git [status --porcelain]) ''
}

# Assert that preparation reaches its full-build action before trying to push.
def expect-build [] {
    expect-error 'Preparation started a full build.' {||
        with-release-worktree prepare {|| error make 'Preparation started a full build.' }
    }
}

def exercise-reuse [remote: path, verified: string] {
    expect-error "Origin's tag v1.0.0 already identifies another object" {||
        let source = (fixture-git [rev-parse HEAD])
        fixture-git [--git-dir $remote update-ref refs/tags/v1.0.0 $source] | ignore
        with-release-worktree prepare {|| error make 'Prepare unexpectedly started a full build.' }
    }
    fixture-git [--git-dir $remote update-ref -d refs/tags/v1.0.0] | ignore

    let unverified_path = ($remote | path dirname | path join unverified)
    expect-error 'Archive tests failed.' {||
        with-release-worktree dry-run {|context|
            let candidate = (make-candidate $context 'pub const GENERATED: bool = false;')
            # Record the candidate outside the worktree before simulating failure.
            $candidate | save $unverified_path
            error make 'Archive tests failed.'
        }
    }
    assert equal (fixture-git [rev-parse $rehearsal_ref]) $verified
    # Redirect the ref using the verification message for the original commit.
    let message = (fixture-git [reflog show -1 --format=%gs $rehearsal_ref])
    let different = (open --raw $unverified_path)
    fixture-git [update-ref -m $message $rehearsal_ref $different $verified] | ignore
    assert equal (fixture-git [rev-parse $rehearsal_ref]) $different
    assert equal (fixture-git [reflog show -1 --format=%gs $rehearsal_ref]) $message
    expect-build

    let source = (fixture-git [rev-parse HEAD])
    fixture-git [update-ref $rehearsal_ref $source] | ignore
    expect-build
    fixture-git [update-ref -d $rehearsal_ref] | ignore
    expect-build

    # Rehearse again to prove that preparation skips the action entirely.
    with-release-worktree dry-run {|context| make-candidate $context }
    let candidate = (fixture-git [rev-parse $rehearsal_ref])
    with-release-worktree prepare {|| error make 'Prepare unexpectedly started a full build.' }
    assert equal (fixture-git [--git-dir $remote rev-parse refs/heads/release]) $candidate
    $candidate
}

# Check the untagged revision in the isolated worktree using a simulated registry.
def inspect-untagged [context: record, previous: string, version: string, lookup: closure] {
    assert equal (fixture-git [rev-parse HEAD]) $previous
    assert equal $context.revision $previous
    let package_version = (open Cargo.toml).workspace.package.version
    assert equal $package_version $version
    require-unpublished {flotsync_replication: $package_version} {lookup: $lookup}
}

def exercise-replacement [remote: path, previous: string] {
    write-workspace-version '1.2.0'
    fixture-git [commit -m 'Bump the next version'] | ignore
    fixture-git [push origin main] | ignore
    let main = (fixture-git [rev-parse HEAD])
    let worktrees = (fixture-git [worktree list --porcelain])
    with-release-worktree dry-run {|context|
        assert equal $context.previous $previous
        make-candidate $context
    }
    let verified = (fixture-git [rev-parse $rehearsal_ref])

    fixture-git [--git-dir $remote update-ref refs/tags/v1.1.0 $main] | ignore
    expect-error "Origin's tag v1.1.0 already identifies another object" {||
        with-release-worktree prepare {|| error make 'Prepare reached its action.' } --inspect-unpublished {||
            error make 'Prepare reached the registry.'
        }
    }
    fixture-git [--git-dir $remote update-ref -d refs/tags/v1.1.0] | ignore
    expect-error 'Run --publish to resume uploads' {||
        with-release-worktree prepare {|| error make 'Prepare reached its action.' } --inspect-unpublished {|context|
            inspect-untagged $context $previous '1.1.0' {|| {yanked: true} }
        }
    }
    expect-error 'Registry result is uncertain.' {||
        with-release-worktree prepare {|| error make 'Prepare reached its action.' } --inspect-unpublished {|context|
            inspect-untagged $context $previous '1.1.0' {|| error make 'Registry result is uncertain.' }
        }
    }
    assert equal (fixture-git [--git-dir $remote rev-parse refs/heads/release]) $previous
    with-release-worktree prepare {|| error make 'Prepare unexpectedly started a full build.' } --inspect-unpublished {|context|
        inspect-untagged $context $previous '1.1.0' {|pkg| assert equal $pkg.version '1.1.0' }
    }
    assert equal (fixture-git [--git-dir $remote rev-parse refs/heads/release]) $verified
    assert equal (fixture-git [show -s --format=%P $verified]) $"($previous) ($main)"
    check-clean-fixture $worktrees $main

    fixture-git [update-ref -d $rehearsal_ref] | ignore
    write-workspace-version '1.3.0'
    fixture-git [commit -m 'Bump a second replacement version'] | ignore
    fixture-git [push origin main] | ignore
    let rebuilt = (with-release-worktree prepare {|context|
        assert equal $context.previous $verified
        let candidate = (make-candidate $context)
        promote-candidate $context $candidate '1.3.0'
        $candidate
    } --inspect-unpublished {|context|
        inspect-untagged $context $verified '1.2.0' {|| null }
    })
    assert equal (fixture-git [--git-dir $remote rev-parse refs/heads/release]) $rebuilt
}

def exercise-lifecycle [temp: path] {
    let remote = ($temp | path join remote.git)
    let checkout = ($temp | path join checkout)
    fixture-git [init --bare $remote] | ignore
    fixture-git [init --initial-branch main $checkout] | ignore
    cd $checkout
    fixture-git [config user.name 'FlotSync Release Test'] | ignore
    fixture-git [config user.email 'release-test@example.invalid'] | ignore
    mkdir flotsync_replication
    write-crate-version '1.0.0'
    fixture-git [add --all] | ignore
    fixture-git [commit -m 'First main source'] | ignore
    let main1 = (fixture-git [rev-parse HEAD])
    let worktrees = (fixture-git [worktree list --porcelain])

    write-crate-version '1.0.1'
    expect-error 'require a clean checkout' {||
        with-release-worktree dry-run {|| error make 'Dry run reached its action.' }
    }
    assert equal (open flotsync_replication/Cargo.toml).package.version '1.0.1'
    write-crate-version '1.0.0'
    check-clean-fixture $worktrees $main1

    # Rehearsal works before an origin exists, even without configured Git identity.
    fixture-git [config user.useConfigOnly 'true'] | ignore
    fixture-git [config --unset user.name] | ignore
    fixture-git [config --unset user.email] | ignore
    with-release-worktree dry-run {|context|
        assert equal $context.source $main1
        assert equal $context.previous null
        let candidate = (make-candidate $context)
        assert equal (fixture-git [show -s --format=%P $candidate]) $main1
        $candidate
    }
    fixture-git [config user.name 'FlotSync Release Test'] | ignore
    fixture-git [config user.email 'release-test@example.invalid'] | ignore
    let verified = (fixture-git [rev-parse $rehearsal_ref])
    assert equal (fixture-git [show -s --format=%an%x09%ae%x09%cn%x09%ce $verified]) (
        [ 'FlotSync Release' 'release@example.invalid' 'FlotSync Release' 'release@example.invalid' ] | str join "\t"
    )
    assert equal (fixture-git [reflog show -1 --format=%gn%x09%ge $rehearsal_ref]) "FlotSync Release\trelease@example.invalid"
    check-clean-fixture $worktrees $main1

    # Unexpected output fails before a candidate can stage files, and the
    # worktree is still removed when the action throws.
    let failed_temp = ($temp | path join failed-worktree)
    expect-error 'Unexpected change' {||
        with-release-worktree dry-run {|context|
            $context.temp | save $failed_temp
            'unexpected' | save unexpected
            make-candidate $context
        }
    }
    assert (not ((open --raw $failed_temp) | path exists))
    check-clean-fixture $worktrees $main1

    fixture-git [remote add origin $remote] | ignore
    fixture-git [push origin main] | ignore
    let first = (exercise-reuse $remote $verified)
    check-clean-fixture $worktrees $main1

    # Advance main independently, then prove the incomplete release blocks a
    # new preparation and still remains the source of the publish retry.
    write-workspace-version '1.1.0'
    write-crate-version {workspace: true}
    fixture-git [add flotsync_replication/Cargo.toml] | ignore
    fixture-git [commit -m 'Second main source'] | ignore
    let main2 = (fixture-git [rev-parse HEAD])
    fixture-git [push origin main] | ignore
    let updated_worktrees = (fixture-git [worktree list --porcelain])
    expect-error 'incomplete' {|| with-release-worktree prepare {|| error make 'Prepare reached its action.' } }
    expect-error 'Simulated interruption' {||
        with-release-worktree publish {|context|
            assert equal $context.revision $first
            assert equal $context.source $main1
            check-release-tag $context '1.0.0'
            error make 'Simulated interruption'
        }
    }
    assert equal (fixture-git [--git-dir $remote tag --list]) ''
    check-clean-fixture $updated_worktrees $main2

    fixture-git [tag v1.0.0 $main1] | ignore
    expect-error 'local tag v1.0.0 already identifies another object' {||
        with-release-worktree publish {|context| check-release-tag $context '1.0.0' }
    }
    fixture-git [tag --delete v1.0.0] | ignore
    fixture-git [--git-dir $remote update-ref refs/tags/v1.0.0 $main1] | ignore
    expect-error "Origin's tag v1.0.0 already identifies another object" {||
        with-release-worktree publish {|context| check-release-tag $context '1.0.0' }
    }
    assert equal (fixture-git [--git-dir $remote rev-parse refs/tags/v1.0.0]) $main1
    fixture-git [--git-dir $remote update-ref -d refs/tags/v1.0.0] | ignore

    with-release-worktree publish {|context|
        assert equal $context.revision $first
        check-release-tag $context '1.0.0'
        tag-release $context '1.0.0'
        tag-release $context '1.0.0'
    }
    assert equal (fixture-git [--git-dir $remote rev-parse refs/tags/v1.0.0]) $first

    # At main2, a rehearsal with an outdated local release tip still runs locally.
    # Preparation reads the actual remote tip and must build again for that parent.
    fixture-git [update-ref -d refs/remotes/origin/release] | ignore
    with-release-worktree dry-run {|context|
        assert equal $context.previous null
        make-candidate $context
    }
    expect-build

    expect-error 'Origin changed during preparation' {||
        with-release-worktree prepare {|context|
            let candidate = (make-candidate $context)
            fixture-git [--git-dir $remote update-ref -d refs/heads/release $first] | ignore
            promote-candidate $context $candidate '1.1.0'
        }
    }
    fixture-git [--git-dir $remote update-ref refs/heads/release $first] | ignore

    # Rehearse with the correct previous release and then change only main.
    fixture-git [update-ref refs/remotes/origin/release $first] | ignore
    with-release-worktree dry-run {|context|
        assert equal $context.previous $first
        make-candidate $context
    }
    fixture-git [commit --allow-empty -m 'Third main source'] | ignore
    let main3 = (fixture-git [rev-parse HEAD])
    expect-error 'must match the tip of origin/main' {||
        with-release-worktree prepare {|| error make 'Prepare reached its action.' }
    }
    fixture-git [push origin main] | ignore
    let final_worktrees = (fixture-git [worktree list --porcelain])
    let second = (with-release-worktree prepare {|context|
        assert equal $context.previous $first
        let candidate = (make-candidate $context)
        assert equal (fixture-git [show -s --format=%P $candidate]) $"($first) ($main3)"
        promote-candidate $context $candidate '1.1.0'
        $candidate
    })
    assert equal (fixture-git [--git-dir $remote rev-parse refs/heads/release]) $second
    with-release-worktree publish {|context|
        assert equal $context.revision $second
        with-release-worktree verify {|verified|
            assert equal $verified.revision $second
            assert equal $verified.source $main3
            assert equal $verified.previous $first
        }
        check-release-tag $context '1.1.0'
    }
    check-clean-fixture $final_worktrees $main3
    exercise-replacement $remote $second
}

def main [] {
    hide-env --ignore-errors GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL GIT_COMMITTER_NAME GIT_COMMITTER_EMAIL
    let temp = (mktemp -d -t flotsync-release-tests.XXXXXXXX | path expand)
    try {
        with-env {GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_ALLOW_PROTOCOL: 'file'} {
            exercise-lifecycle $temp
        }
    } finally {
        rm --recursive --permanent $temp
    }
    print 'Release Git lifecycle checks passed.'
}
