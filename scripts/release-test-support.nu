use std/assert

# Assert that the operation fails with a message containing the expected text.
export def expect-error [message: string, operation: closure] {
    let failure = (try {
        do $operation | ignore
        null
    } catch {|err| $err.msg })
    assert ($failure != null) $"Expected an error containing '($message)'."
    assert ($failure | str contains $message) $"Expected an error containing '($message)' but got '($failure)'."
}
