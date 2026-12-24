# Contributing

Thank you for contributing to `kuasar-sandbox/sandboxer`.

## When to propose a change first

**Open a proposal issue for discussion first** if you plan to do any of the following.

- Add a feature, even if it is optional or disabled by default.
- Change a public API, CLI, configuration option, default behavior or compatibility guarantee.
- Change the architecture, component responsibilities, cross-component behavior or protocols.
- Change a persisted format, data lifecycle, trust boundary, deployment requirement or upgrade path.

**You can submit a PR directly** for documentation, tests, a focused fix that restores agreed behavior, or a behavior-preserving internal refactor. If a fix also changes a contract listed above, propose that change first.

Search existing issues and reuse a matching proposal. Discuss a single-component change in its owning repository. For cross-component work, open one RFC in the [project repository](https://github.com/kuasar-sandbox/kuasar-sandbox/issues). Submit each implementation PR in the repository that owns the code.

Explain the use case and why existing behavior falls short. Outline the smallest viable change, its scope and alternatives, and the responsibilities of each affected component. Cover compatibility, security, deployment impact and how to verify the result.

**Wait for a maintainer to explicitly accept the design and scope in the issue before starting implementation or opening an implementation PR, including a draft.** Link the proposal and the acceptance decision in every implementation PR. Passing CI does not count as proposal acceptance.

Target `main` for new features. Use supported release branches for maintenance fixes.

## Contribution workflow

Use a public Fork and a topic branch. Contributors can open issues, review changes
and propose PRs without upstream write access. Maintainers review changes, verify
the CI results and squash merge the PR. Do not push directly to upstream `main`.

## Prepare a Fork

Fork the repository to your GitHub account, then configure HTTPS remotes:

```bash
git clone https://github.com/<your-login>/sandboxer.git
cd sandboxer
git remote add upstream https://github.com/kuasar-sandbox/sandboxer.git
git fetch upstream
git switch -c feat/short-description upstream/main
# edit, test, and commit
git push -u origin feat/short-description
```

For a maintenance fix, start from the supported `upstream/release/vMAJOR.MINOR.x`
branch instead and target that branch in the PR. Enable **Allow edits from
maintainers** when appropriate.

To advance your Fork's `main` without overwriting local commits or uncommitted work:

```bash
git fetch upstream
git switch main
git merge --ff-only upstream/main
git push origin main
```

Commit or safely preserve uncommitted work before switching. If `--ff-only`
refuses because histories diverged, inspect the local commits and resolve the
history deliberately; do not reset or force-push the Fork's main branch as a
routine synchronization step. Create each new topic branch from the freshly
fetched upstream target, not from an unrelated feature branch.

## Pull request requirements

A pull request should:

- have a focused scope and a clear description of the problem and solution;
- link the required proposal and acceptance decision, or any relevant issue for other changes;
- include or update tests and documentation when behavior changes;
- contain no credentials, private keys, tokens, customer data, or unrelated generated files;
- describe validation already performed and any operational or compatibility risk.

Use a draft for early feedback once any required proposal has been accepted. Mark the PR ready for review before merging.

## E2E execution requirements

Every `test/e2e/cases/<suite>.<case>.sh` starts with one static
`# e2e-requires: [...]` JSON array below its shebang. The owner format is
`test/e2e/lib/requirements.json` with `{"schema":1}`. Declare the minimum kernel
and service capabilities used by the case and its helpers; use `[]` explicitly
when none are needed. Missing, duplicate or unknown capabilities fail validation.
Normal pinned source selection discovers additions, removals and requirement
changes without a platform case allowlist. Runner labels and placement belong
to the trusted platform configuration, not cases. See the
[capability contract](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/test/README.md#static-execution-requirements)
for supported names, checks and historical-input compatibility.

## Explicit race cases

Mark a shared-memory concurrency case with a `TestRace...` name and a nearby
comment explaining the state being exercised. CI runs ordinary tests with
`-skip=^TestRace` and the marked cases separately with `-race -run=^TestRace`.
The shared platform selector compiles only packages containing those marks and
fails on skipped or incomplete selected cases; a goroutine used only for a
functional fixture does not by itself require race instrumentation.

In the six-repository workspace, run
`python3 -B ../kuasar-sandbox/ci/integration/race_cases.py` from this repository
to execute the marked cases, or add `--list` to inspect selection without
compiling tests. Trusted CI supplies the frozen selector through
`KUASAR_RACE_CASE_RUNNER` for owner entries that invoke it.

## Documentation

Follow the [project documentation policy](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/CONTRIBUTING.md#documentation-contributions). Maintain full English/Chinese pairs at `name.md` and `name_zh.md` with reciprocal selectors. Preserve requirements, identifiers, examples, diagrams, facts and links; record source-backed corrections. Existing complete English-only material may remain English-only. A summary or language-detector pass is not a complete translation.

The [README documentation map](README.md#documentation) is the entry point for
eight shallow capability topics. `runtime` owns one Runtime's operations,
API/CLI semantics and cross-resource state transitions; `configuration` owns
host field/default/merge rules; `artifacts` owns E/S state and publication;
`memory` and `block-storage` own their data paths; `resources` owns execution
and cumulative usage; `guest-abi` maps to the guest-runtime-owned sandbox-init
and Host/Guest protocol contract;
`vmm` owns Cloud Hypervisor integration and patches.

Place independent component use and precise implementation contracts here.
Cross-component deployment and combined user tasks belong to the project
repository. Guest-runtime owns sandbox-init, its shared Guest ABI and its runtime
packaging. This repository's Guest ABI pages are navigation maps to that owner;
host lifecycle, host-side integration and compatibility adapters remain here.
Accelerator owns generic carrier bytes and storage clients; sandboxer owns E/S
interpretation and runtime storage admission. Keep Guest raw observations in
the Guest ABI and Host Budget/accounting in resources.

Within a capability, lead with the task and prerequisites, then exact behavior,
mechanism, failure/compatibility and repeatable validation. Link to another
owner's definition while retaining enough steps to complete the local task.
A separate package, flag or bug is not sufficient reason for another page;
new pages require an independent state or stable responsibility boundary.
Do not create an all-interfaces index that repeats capability contracts.

Preserve maintained requirements, tables, examples and constraints during a
move, including both editions of an existing pair. A translated summary cannot
replace a maintained Chinese contract. Record source-backed corrections and
old-to-new section mappings in the change review; update local, cross-repository
and release-selected links. Retired paths need not remain as permanent aliases.
English-only material may remain English-only when no maintained translation
is being removed. Historical measurements must keep their conditions and limits;
repeatable methods belong with the capability they validate.

Update `release/guide-inputs.txt` when a selected guide moves. Run the project
documentation checker with every Markdown path (including untracked additions),
then review semantic ownership and translation manually. Link and language checks
do not establish complete translation or behavioral accuracy.

## Licensing of contributions

By submitting a contribution, you agree that it is licensed under the license
that applies to the files being changed. New project files without a different
explicit license declaration are contributed under the
[Apache License 2.0](LICENSE). The repository's additional license boundaries
are documented in [LICENSE_SCOPE.md](LICENSE_SCOPE.md).

Only submit work that you have the right to contribute. Preserve applicable
copyright, attribution, NOTICE, and SPDX declarations when modifying
third-party or differently licensed material.

## CI and merge policy

The trusted default-branch workflow handles admission. Candidate code receives
no control-plane or release credentials.
The [central CI contract](https://github.com/kuasar-sandbox/kuasar-sandbox/blob/main/docs/ci.md)
owns the current workflow entry points, exact status names, companion declaration
syntax, source selection and executable evidence checks. Do not copy those
identifiers into another independently maintained workflow guide.

CI starts automatically on ready PRs from any public fork or the upstream
repository. You need neither organization membership nor maintainer approval to
start CI. Push updates to the same branch to run CI again on the original PR.
Drafts wait until you mark them ready for review. Companion PRs may also come
from public forks. CI verifies each companion's current base, head and
integration commit.

Before normal squash merge, verify all of the following against live GitHub state:

1. The PR is open and ready, targets `main` or a supported
   `release/vMAJOR.MINOR.x`, and all blocking review conversations are resolved.
2. The admitted integration commit has exactly the current target base and
   reviewed head as its ordered parents. The successful exact-integration status
   belongs to that commit, not merely to the PR head or an old run.
3. The linked trusted run completed the required tests; a skipped, cancelled or
   failed execution is not successful evidence. Its resolved control and execution
   workflows, source set and result must agree with the central CI contract.
4. Each declared companion was independently admitted and tested. Its repository,
   PR, base, head, target ref and integration commit still match the recorded set.
   A primary PR's success never substitutes for a companion's own required check.
5. Base/head changes, companion changes or edits to the companion declaration
   invalidate prior evidence. Produce a fresh supported PR event and verify the
   new result. Body edits alone do not trigger validation; mark Draft and then
   Ready again when a new event is needed without a new commit.

A rerun of an existing event is appropriate only for a diagnosed transient failure
when its admitted base, head, integration and companion inputs remain unchanged.
Do not add a manual-dispatch entry, manufacture a successful status or bypass
branch protection. Recheck the current source set immediately before merging.
After one companion merges, remove its obsolete declaration from the remaining
PRs and rerun against the selected target-line sources.

Candidate execution must not retain the source-fetch App token or inherit release
write credentials. Keep execution and control identities, caches and workspaces
within their documented trust boundaries. Auto-merge, merge commits and rebase
merges are not used; maintainers perform the normal reviewed squash merge.

## Review expectations

Be constructive and specific. Authors should resolve review conversations or explain why a requested change is not applicable. Maintainers may close stale, superseded, unsafe, or out-of-scope pull requests with an explanation.
