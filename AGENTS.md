# Agent Instructions

- Use "durable" only for explicit persistence/crash-survival guarantees. Do not use it as a general synonym for local, stored, applied, persisted, observed, or current state.
- Do not plan "migrations" of any kind at this point. We are still building up the project. There are no existing deployments or database state or any such thing we need to handle.
- Avoid “directory” for in-memory collections and query results. Name the items they contain.
- Avoid “receipt” in names, comments and documentation. Name what the response confirms or
  returns, such as a group change confirmation, a write acknowledgement or a committed position.
- Avoid “settle” and its inflections when describing saves. Say which edits must be saved and
  which acknowledgements must arrive before work can continue.
- Avoid “retained” and its inflections in names, comments and documentation. Describe the actual
  ownership, lifetime or data being kept instead.
- Do not use “evidence” as a vague name for backend data. Name the actual value or operation: the
  `saved` value, fetched task, backend response, saved base, or write acknowledgement, as applicable.
- Avoid metaphorical “arm”/“disarm” and their inflections. Describe the action directly, such as
  enabling failure reporting, completing a guard, or scheduling a timer.
- Avoid “through” for a boundary. Use “until”, “up to”, or “up to and including” to state
  whether the boundary itself is included.

## Documentation

- Write item, field and variant documentation in complete sentences with a verb.
- Write item documentation for a reader with little project context. Start with what the item is or does, then add only the particulars needed to understand or use it correctly.
- Use precise terms and explain relevant constraints or guarantees.
- For state fields, explain what the value records and when it changes.
- For optional fields, explain when the value is absent.
- State caller obligations explicitly with “must”, “is required to”, or “is expected to”.
- Explain why the current design is the way it is. Include design history only when it helps future decisions, such as explaining why a tempting alternative failed.
- Keep documentation concise.

- During review, check that documentation makes sense independently of the development conversation. Verify claims against the implementation and relevant usage.

## Local Agent Notes

- When creating a branch for a gitrack issue, derive a human-readable slug of at most four words from the exact issue title and include the issue ref for precision: `codex/<short-title>-<ref>`.
- For OKF-style design documentation work, use the project-local skill at `.codex/skills/flotsync-okf/SKILL.md` and its `references/doc-conventions.md` before editing `docs/`, `docs/index.md`, or `scripts/okf-docs.sc`.
- Use `.agent_local_docs/tmp/` for temporary agent working notes that should survive ordinary machine uptime. Do not put this kind of state in `/tmp` or `/private/tmp` unless the user explicitly asks for OS-level temporary storage.
- Review-feedback working notes are temporary coordination state, not project issue tracking. Keep them under `.agent_local_docs/tmp/`, not in `gitrack`.
- When the user provides substantial review feedback, capture every comment in a working note before implementation. Include stable IDs, file context, the feedback, current status, and the intended direction.
- After plan alignment, update the working note with the agreed direction before editing production files.
- During and after implementation, use the working note as the checklist. Before final response, double-check every captured feedback item and report any item that remains unresolved or intentionally deferred.
- Before handing a change over for review, inspect the files touched by that change for newly duplicated helpers or logic. Extract the second occurrence into the narrowest sensible shared helper unless keeping the duplication is intentionally clearer, in which case explain why. Limit routine duplication checks to touched files; perform repository-wide duplicate analysis only when the user explicitly requests it.
- Review-feedback working notes and gitrack issue bodies serve different purposes:
    - The working note is chronological review bookkeeping. Capture each review comment there with stable IDs, status, and intended disposition.
    - The gitrack issue body is the current holistic task plan. Do not replace it with only the latest review-fix delta.
- When review feedback changes the implementation plan, first record the review delta in the working note, then update the gitrack issue body by integrating the new understanding into the full remaining plan. Preserve still-valid original goals, accepted constraints, explicit deferrals, and linked follow-up work.
- If a review comment creates a TODO or future design concern, record it as a gitrack comment or follow-up issue and link it from the source issue. Do not rely on overwriting the issue body to remember what changed.
- Before implementation after substantial review feedback, perform this sequence:
    1. Capture every review comment in the working note.
    2. Propose or confirm the updated holistic plan with the user.
    3. Update the gitrack issue body with the full current plan, not just the review delta.
    4. Add a gitrack comment summarising the review delta when useful.
    5. Only then edit production files.

## Rust Rules

- Do not run multiple `cargo` instances in parallel! They anyway lock.
- Inside the sandbox, `cargo test` may run either one explicit test or a broader test selection only when passed `-- --test-threads=1`. Any grouped or repeated multi-threaded `cargo test` run must be executed outside the sandbox.
- Format Rust code according to `rustfmt.toml`.
- Keep Rust changes clippy-clean where practical. Use `-W clippy::pedantic` before a change is considered ready for review.
- Prefer readable control flow over chained iterator side effects.
- Always comment intentionally empty control-flow branches to explain why doing nothing is correct.
- Prefer `for` and `while`/`while let` over `loop` where possible; seeing the termination condition up front is usually clearer, even when the condition contains a fallible expression such as `while let Some(item) = next_item()?`.
- When splitting a single-file Rust module into a folder module, move the original module contents to `mod.rs` in the new folder.
- Keep a type's inherent `impl` blocks in the same file as its definition. Use free functions
  for operations that belong in a separate module.
- Avoid nesting `?` into expressions. It's easier to read if they only occur at the end of a line. Refactor the expression into a field where needed.
- For `Result<(), E>`, match on `Ok(())` and `Err(error)` when both outcomes have explicit
  handling. Use `if let Err(error)` when success simply falls through, and use `?` or a combinator
  for direct propagation or transformation.
- Use `option_when!(condition, value)` to construct an `Option` from a boolean condition.
  Do not use `bool::then_some`.
- Document non-public Rust helpers, fields, variants, and local types whenever their role, invariants, lifecycle, or preconditions are non-trivial or non-obvious. Prefer documenting what the item is supposed to do before adding code that explains how it does it.
- Begin doc comments by describing the attached item's purpose or meaning. Document fields and variants by what they represent. Put relevant invariants, lifecycle details and context afterwards; use ordinary source comments for implementation-only rationale.
- Document every non-obvious return outcome. For `Option`, state exactly what `Some` and `None` mean; for booleans, state what `true` and `false` mean; for multi-way result types, document every variant. Prefer a named enum when absence or a boolean encodes domain policy, fallback, or failure rather than ordinary optional data or a predicate.
- Document all modules, even if not public. But especially thoroughly if public.
- Add loop labels when control flow spans non-trivial nested loops or retries.
- Only use the early-return-pattern if it reduces branches that are over 5 lines long or 3 nesting levels deep. This includes `let ... else` branches whose `else` returns, continues, or breaks.
- After imports, place all non-test module declarations before the visibility-based item groups, regardless of module visibility. Keep test modules in the final tests group; cfg-gated test-support helper modules belong with the other module declarations.
- Prefer the following top-level grouping within Rust files unless there is a strong local reason not to:
    1. public items (`pub`)
    2. restricted-visibility items (`pub(<qualifier>)`)
    3. macros
    4. private items
    5. exposed test helpers
    6. tests
- Within each group, use this order:
    1. constants
    2. traits/type aliases
    3. functions
    4. structs/enums, each followed immediately by all associated `impl` blocks
- Imports should remain at the very top of the file/module/function.
- Keep Rust `use` declarations contiguous so rustfmt can sort and group them together.

### Match expressions

When a `match` supplies a function or method argument, a constructor argument, or a struct field
value, bind its result to a named local first. A `match` may appear directly as a binding's
right-hand side, a return value, a tail expression, or a match arm's body. Prefer at most two
levels of nested `match` expressions. Treat deeper nesting as a prompt to check readability.

For example, bind the status before passing it to a function or constructor:

```rust
// Avoid this form.
send(Outcome::Report(match message {
    Message::Ready => Status::Ready,
    Message::Failed => Status::Failed,
}));

// Name the result first.
let status = match message {
    Message::Ready => Status::Ready,
    Message::Failed => Status::Failed,
};
send(Outcome::Report(status));
```

An outer arm can directly contain another match when the inner decision belongs to that arm:

```rust
match lifecycle {
    Lifecycle::Open => match saved_state {
        Some(state) => state.write_availability(),
        None => WriteAvailability::Preparing,
    },
    Lifecycle::Closed => WriteAvailability::ReadOnly,
}
```

### Public dependencies

- Re-export dependencies exposed by a crate's public API as whole crates under `<crate>::deps::<dependency>`, using their Rust crate names and preserving feature and target gates. For dependencies exposed through another crate, follow the re-export path provided by the crate that owns the API.
- When reviewing new or changed public APIs, check signatures, public fields, type aliases, trait implementations and typed errors for missing dependency re-exports. Report a missing path as a review finding unless an agreed exclusion covers that exposure.
- Record each agreed exclusion in a source comment beside the exposing crate's `deps` declaration. Name the dependency, the specific public API and the reason for omitting it. Revisit the exclusion if its scope or rationale changes.

### Async and futures

- Prefer boxing futures with `.boxed()`, as in `async move {}.boxed()` and `future::ready(_).boxed()`.
- Use an eager future when calling the method submits the request. Before returning, dispatch the operation, join one already in progress, or determine an immediate outcome. For example, runtime shutdown closes admission during the call, and an actor request is sent during the call.
- Use an ordinary Rust future when the caller starts the operation by polling it or when continued polling drives a required step. Runtime loading and store operations are examples.
- Keep eager observers optional. Polling may receive or translate the outcome. Dropping the observer, even before its first poll, must leave the submitted work able to finish. Leave eager observers and methods returning them free of `#[must_use]`.

### Snafu

- Use Snafu-derived error types (`#[derive(Snafu)]`) for Rust error enums.
- Keep `ensure!` conditions free of side effects. Perform mutations in separate statements and
  check their results in `ensure!`.
- Represent expected fallback or unavailable evidence with a documented named outcome. Do not collapse malformed or internally inconsistent state into `None` or an ordinary fallback; return a contextual Snafu error instead.
- Prefer `context(...)` / `with_context(...)` over manual `map_err(...)` when the target error still wraps the original source. Use `with_context(...)` when building the context captures clones, allocations, or other non-trivial work.
- Prefer a generated Snafu selector when it can express the conversion directly. When several call sites need the same conversion and building the target error requires inspecting the source, prefer a small, named context struct implementing `snafu::IntoError` over a helper function passed to `map_err`. Put caller-supplied information in the context fields and derive source-dependent information in `into_error`. For a one-off conversion, use `.with_context(...)` when the generated selector is sufficient.
- Use `snafu::Location` to identify the Rust call site of a failure. Use `#[snafu(implicit)]` on location fields in derived errors and capture the caller's location in hand-written selectors and logging helpers.
- Reserve error variants, stage and operation fields, and diagnostic messages for information that carries meaning beyond the call site.
- Use `#[snafu(module(...))]` plus module-qualified selector names when otherwise identical selector names would collide. Do not introduce custom selector aliases like `FooBarBazSnafu` just to disambiguate use sites.
- Keep Snafu variant names generic inside one error enum. Do not bake call-site names like `PublishStoreAccess` into the variant when the enum type or selector module already provides that context.
- Reserve manual `map_err(...)` for real error translation cases that `context(...)` cannot express cleanly.
- Do not manually construct Snafu boxed-source variants with `Box::new(source)`; use `result.boxed().context(SelectorSnafu)` or `context(...)`/`with_context(...)` instead.

### Logging

- **Trace** — Fine-grained implementation details and individual processing steps.
- **Debug** — Operational decisions, protocol exchanges, validation outcomes and retry attempts.
- **Info** — Significant lifecycle events, state transitions and operational milestones.
- **Warning** — Unexpected conditions that warrant attention but allow continued operation.
- **Error** — Failures that prevent an operational responsibility from being fulfilled.

The following limits take precedence over the general guidance.

- Events that an external party can trigger without limit under default behaviour must not be
  logged above Trace while we lack rate limiting. Requiring explicit application acceptance for
  each occurrence bounds repeated triggering under the default invitation policy. An event that
  always terminates the affected component bounds repeated triggering until the component restarts.
- Events that recur regularly at intervals shorter than one minute must not be logged above Debug.
- Never promote severity to circumvent compile-time or runtime logging filters.

### Kompact

- In Kompact components, the `async_self` argument in `spawn_local` and `Handled::block_on` has access to all of the component's `&mut self` state. Do not clone fields just to pass them into the closure!
- Do not hang on the result of `biconnect_components` unless the use-case strictly requires manual disconnection of ports. This is only the case for components that are dynamically created and destroyed during the normal operation of a Kompact system. For all other connections, just drop the handle returned `biconnect_components` immediately (e.g. by assigning to a `let _connection = biconnect_components(...)`.
- Component structs should have names ending in `*Component` and ports in `*Port`. Port fields `*_port` or if the same port is both required and provided, then one is `*_provided` and the other `*_required`.
- Kompact timeouts are identified by a `Uuid` (the `ScheduledTimer` field of the timeout handler closure), so there is typically no need for explicit "timer generation" or similar tracking to identify late-firing timeouts. They can simply be compared to a locally stored "expected" timer.
- Use `KompactSystem::trigger_i` and `::trigger_r` methods in tests instead of creating dedicated testing component, unless complicated logic beyond simple triggering is required. If a more thorough approach is needed, there is `PortTesterComponent` in `flotsync_utils`.
- Always document Kompact messages and events very clearly. They are a Kompact component's public interface!

### Flotsync

- Any test that binds TCP or UDP sockets must declare its full socket requirement up front via `flotsync_io::test_support::reserve_sockets(...)` or a harness built on top of that broker. Do not bind ad hoc sockets or rely on unmanaged ephemeral ports in parallel tests.
- For protobuf conversion code, prefer the established `flotsync_messages::proto` traits (`EncodeProto`, `DecodeProto`, contextual decode traits, borrowed view decode traits, and borrowed source adapters) over ad hoc `to_proto`/`from_proto` helpers; call out necessary deviations explicitly for approval.

<!-- BEGIN GITRACK MANAGED INSTRUCTIONS -->

## Issue Tracking with gitrack

This project uses [`gitrack`](https://github.com/Bathtor/gitrack) for Git-native issue tracking. Issue state lives in ordinary tracked files in this repository.

### Tool Rules

- Use `gitrack` for project issue tracking.
- Prefer `--json` for agent-driven workflows.
- Use `gitrack ready --json` to find unblocked open work.
- Check `stats.skipped` in `gitrack list --json` and `gitrack ready --json` output; rerun with `-n <COUNT>` when the default limit hides needed work.
- Use `gitrack create "<title>" --body "<body>" --json` to record new work and let gitrack generate the ref when possible.
- Avoid manual `--ref` naming except when a human-chosen ref improves clarity.
- Use `gitrack show <ref> --json` before changing an issue.
- Use `gitrack claim <ref> --assignee <name> --json` before starting assigned work.
- Use `gitrack update <ref> --body <text> --json` to keep the current issue description and plan up to date.
- Use `gitrack create "<title>" --parent <ref-or-UUID> --json` to create a child issue with an automatically numbered ref.
- Use `gitrack link <parent> <child> --child --json` to link existing issues as parent and child.
- Use `gitrack link <issue> <blocker> --blocked-by --json` when one issue must wait for another.
- Use labelled `gitrack link <source> <target> --label <label> --json` for loose one-way context.
- Use comments for chronological notes, review observations, and progress history.
- Close issues with `gitrack close <ref> --reason <reason> --json`.
- Do not create parallel TODO lists when the item should be tracked as an issue.

### Git Workflow Notes

- When creating a branch for a new task, create the branch first, then claim the issue so the claim is committed on that branch.
- Before committing completed work, update the issue state first so the issue change is included in the same commit.

<!-- END GITRACK MANAGED INSTRUCTIONS -->

## Suggested gitrack Workflow

### Priorities

- `0` - Immediate: drop everything and do this now.
- `1` - ASAP: finish the current task, then pick this up next before lower-priority work.
- `2` - High: important work.
- `3` - Normal: default priority for ordinary work.
- `4` - Low/Backlog: nice-to-have, polish, cleanup, or future ideas.

### Agent Workflow

#### Core Loop

1. Check ready work with `gitrack ready --json`.
2. Claim the selected issue with `gitrack claim <ref> --assignee <name> --json`.
3. Read the issue with `gitrack show <ref> --json`.
4. Set `status_reason = "planning"` while preparing the implementation plan.
5. Align on a concrete plan with the user before implementation.
6. Store the agreed holistic plan in the issue body. When review feedback arrives, update that body by integrating the new understanding into the full plan instead of replacing it with a narrow list of latest review fixes.
7. Once the user agrees, set `status_reason = "plan agreed"`.
8. Implement against the agreed plan.
9. Before handing work over for review, compare the result against the issue body and agreed plan.
10. Set `status_reason = "in review"` when ready for user review.

#### When a Branch Is Needed

Create the branch before claiming the issue so the claim is committed on that branch.

#### When Work Splits Into Children

Create child issues and link them with `gitrack link <parent> <child> --child --json`.

If the split issues have ordering constraints, link them with `gitrack link <issue> <blocker> --blocked-by --json`.

#### When New Work Is Discovered

Create the new issue, then link it back to the source issue with `gitrack link <new-ref> <source-ref> --label "discovered from" --json`.

#### Before Committing

Update issue state before committing so issue changes travel with the code or documentation changes they describe.

#### Closing Work

Only close the issue after the user agrees it is complete.

When closing, use `gitrack close <ref> --reason <reason> --json` with a concise reason such as `completed`, `won't do`, or `duplicate`.

## Suggested gitrack Workflow

### Priorities

- `0` - Immediate: drop everything and do this now.
- `1` - ASAP: finish the current task, then pick this up next before lower-priority work.
- `2` - High: important work.
- `3` - Normal: default priority for ordinary work.
- `4` - Low/Backlog: nice-to-have, polish, cleanup, or future ideas.

### Agent Workflow

#### Core Loop

1. Check ready work with `gitrack ready --json`, then inspect `stats` to see whether the result was limited.
2. Claim the selected issue with `gitrack claim <ref> --assignee <name> --json`.
3. Read the issue with `gitrack show <ref> --json`.
4. Set `status_reason = "planning"` while preparing the implementation plan.
5. Align on a concrete plan with the user before implementation.
6. Store the agreed plan in the issue body.
7. Once the user agrees, set `status_reason = "plan agreed"`.
8. Implement against the agreed plan.
9. Before handing work over for review, compare the result against the issue body and agreed plan.
10. Set `status_reason = "in review"` when ready for user review.

#### When a Branch Is Needed

Create the branch before claiming the issue so the claim is committed on that branch.

#### When Work Splits Into Children

Create child issues with `gitrack create "<title>" --parent <ref-or-UUID> --json`.

If the split issues have ordering constraints, link them with `gitrack link <issue> <blocker> --blocked-by --json`.

#### When New Work Is Discovered

Create the new issue, then link it back to the source issue with `gitrack link <new-ref> <source-ref> --label "discovered from" --json`.

#### Before Committing

Update issue state before committing so issue changes travel with the code or documentation changes they describe.

#### Closing Work

Only close the issue after the user agrees it is complete.

When closing, use `gitrack close <ref> --reason <reason> --json` with a concise reason such as `completed`, `won't do`, or `duplicate`.
