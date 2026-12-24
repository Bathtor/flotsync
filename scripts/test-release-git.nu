# Exercise release history and cleanup against a disposable local remote.
use std/assert
use release-git.nu *
use release-test-support.nu expect-error

def fixture-git [args: list<string>]: nothing -> string {
    let result = (^git ...$args | complete)
    if $result.exit_code != 0 {
        error make {msg: $"Fixture Git command ($args | first) failed: ($result.stderr)"}
    }
    $result.stdout | str trim
}

def write-version [version: string] {
    { package: {name: flotsync_replication, version: $version} }
        | to toml
        | save --force flotsync_replication/Cargo.toml
}

def make-candidate [context: record]: nothing -> string {
    mkdir flotsync_messages/generated
    'pub const GENERATED: bool = true;' | save flotsync_messages/generated/fixture.rs
    commit-candidate ($context | insert packages [flotsync_replication])
}

def check-clean-fixture [worktrees: string, source: string] {
    assert equal (fixture-git [worktree list --porcelain]) $worktrees
    assert equal (fixture-git [symbolic-ref --short HEAD]) main
    assert equal (fixture-git [rev-parse HEAD]) $source
    assert equal (fixture-git [status --porcelain]) ''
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
    write-version '1.0.0'
    fixture-git [add --all] | ignore
    fixture-git [commit -m 'First main source'] | ignore
    let main1 = (fixture-git [rev-parse HEAD])
    let worktrees = (fixture-git [worktree list --porcelain])
    let refs = (fixture-git [for-each-ref])

    write-version '1.0.1'
    expect-error 'require a clean checkout' {||
        with-release-worktree dry-run {|| error make 'Dry run reached its action.' }
    }
    assert equal (open flotsync_replication/Cargo.toml).package.version '1.0.1'
    write-version '1.0.0'
    check-clean-fixture $worktrees $main1

    # Rehearsal works before an origin exists and returns the action's record.
    let dry = (with-release-worktree dry-run {|context|
        assert equal $context.source $main1
        assert equal $context.previous null
        let candidate = (make-candidate $context)
        assert equal (fixture-git [show -s --format=%P $candidate]) $main1
        {temp: $context.temp, candidate: $candidate}
    })
    assert (not ($dry.temp | path exists))
    assert equal (fixture-git [for-each-ref]) $refs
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
    let first = (with-release-worktree prepare {|context|
        assert equal $context.previous null
        let candidate = (make-candidate $context)
        promote-candidate $context $candidate '1.0.0'
        $candidate
    })
    assert equal (fixture-git [--git-dir $remote rev-parse refs/heads/release]) $first
    check-clean-fixture $worktrees $main1

    # Advance main independently, then prove the incomplete release blocks a
    # new preparation and still remains the source of the publish retry.
    write-version '1.1.0'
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
    let second = (with-release-worktree prepare {|context|
        assert equal $context.previous $first
        let candidate = (make-candidate $context)
        assert equal (fixture-git [show -s --format=%P $candidate]) $"($first) ($main2)"
        promote-candidate $context $candidate '1.1.0'
        $candidate
    })
    assert equal (fixture-git [--git-dir $remote rev-parse refs/heads/release]) $second
    with-release-worktree publish {|context|
        assert equal $context.revision $second
        with-release-worktree verify {|verified|
            assert equal $verified.revision $second
            assert equal $verified.source $main2
            assert equal $verified.previous $first
        }
        check-release-tag $context '1.1.0'
        tag-release $context '1.1.0'
    }
    assert equal (fixture-git [--git-dir $remote rev-parse refs/tags/v1.1.0]) $second
    check-clean-fixture $updated_worktrees $main2
}

def main [] {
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
