# CI integration

This spec gives the contract between the queue and the CI of a repository. The names of the branches are in
`crates/domain/src/branch.rs` (`test_branch`), the draft PR and the cleanup in `crates/mergequeue/src/assembly.rs`
(`draft_pr_title`, `draft_pr_body`, `cleanup_test_branch`).

```mermaid
sequenceDiagram
  participant S as Scheduler
  participant W as Worker
  participant G as GitHub
  participant C as CI (any)
  S->>W: job assemble_test_branch(run)
  W->>G: create the cihub-temp ref at the head of the target
  W->>G: merge P1..Pk, then the group members
  W->>G: create the test branch at the result
  W->>G: open the draft PR
  G-->>C: pull_request / push event
  C->>G: check_run / status on the test SHA
  G-->>S: webhook check_run / status
  S->>S: every required check green ? success : failure
  S->>W: job merge_pr(original PR)
  S->>W: job cleanup_test_branch(run)
  W->>G: close the draft PR, delete the branches
```

## Contract

- **CI-1** For ordinary candidate tests CIHub produces a commit on a test branch, and any CI that reports check runs or
  commit statuses on that commit works without a change.
- **CI-2** The ordinary candidate contract is the names of the required statuses and the test SHA.
- **CI-3** The names of the required statuses are resolved once per run and kept on the run with their source
  (`repo_config`, `branch_protection`). A check that reports under another name (a renamed job) is the most common
  error of configuration: the dashboard shows the required names next to the observed names of each run.

## Triggers

- **CI-4** In the `draft_pr` mode (the default), CIHub opens a draft PR from the test branch to the target branch,
  so that the workflows on `pull_request` run without a change. The CI tells a run of the queue apart by its head
  ref, under `cihub-merge/`.
- **CI-5** In the `push` mode, CIHub opens no PR, and the CI listens to `push` on `cihub-merge/**`. This avoids the
  preview deployments and the bots that a PR starts at each run.
- **CI-6** The body of the draft PR gives the run, its base and the PRs that it tests, so that a person who opens
  it knows what it is and does not merge it.

## Branches

- **CI-7** The name of the test branch ends with the identifier of its run. A check reported on it goes to its
  queue by this name, or by its test SHA once the branch is deleted.
- **CI-8** A CI job reads its run identifier from the last segment of the branch name: `${GITHUB_HEAD_REF##*/}` on a
  `pull_request` event (the `draft_pr` mode), `${GITHUB_REF##*/}` on a `push` event. `GET
  /api/v1/orgs/{org}/repos/{repo}/runs/{run_id}` then gives the PRs that the run tests.
- **CI-9** At the end of the run, whatever its result, `cleanup_test_branch` cancels any active CI runs on the test
  branch when the run did not succeed (best-effort, so a missing permission or API error never blocks cleanup), then
  closes the draft PR and deletes the test branch and the temporary branch, after `keep_test_branches_minutes` (0 by
  default), which keeps them for a debug.

## Pre-eviction diagnostic workflow

A repository can opt into a separate workflow for single-PR failures, including a singleton isolated by bisection.
CIHub sends a repository dispatch event named `cihub_diagnostic`. Read `client_payload.request`. The workflow
must run from trusted default-branch code, verify the dispatch sender is the CIHub installation's bot, and enforce
the request's absolute deadline. A reclaimed worker never repeats a dispatch whose delivery is uncertain.

Every request carries the following JSON fields.

| Field | Contract |
| --- | --- |
| `queue_id`, `slot` | Serialize external executions by this queue ID and one-based slot, including when a cancelled candidate frees a slot before its workflow ends. |
| `binding` | `run_id`, `item_id`, `candidate_branch`, `submitted_head`, `test_sha`, `base_sha`, `check`, `check_kind` (`check` or `status`), `observation_id`, nullable `details_url`, and the frozen array `required_checks`. |
| `action` | An object with `kind` equal to `inspect`, `replay` or `retry`. Replay adds `selection` and `fingerprint`. Retry adds `exclude_runner`. |
| `attempt` | One-based attempt within the action. Deduplicate by candidate run, observation, action kind and attempt. |
| `deadline` | RFC 3339 instant shared by inspection and every follow-up. Cancel execution at this time. |

1. **Inspect.** Resolve the original execution in the repository using the candidate branch, commit and check identity.
   Read the trusted CI service's metadata. Use `unknown` for missing or conflicting execution IDs, runner evidence,
   or fingerprints. Treat capacity waits as pending until a check concludes or the ordinary testing deadline expires.
   A generic cancellation requires separate evidence that the PR owner cancelled the execution.
2. **Replay.** Check out the exact `base_sha` and run the smallest independently runnable selection identified during
   inspection. Map selection IDs to trusted test invocations. Compare a SHA-256 fingerprint of the normalized assertion
   identity and failure, computed the same way on both commits. A matching check name, exit code or generic log message
   alone cannot identify the assertion.
3. **Retry.** Only confirmed host loss or startup failure before tests ran qualifies. Exclude the original physical
   runner before executing, verify the actual host, and check out the exact `test_sha`. Run the failed check and all
   frozen required checks. Report only checks that actually passed. An unassigned runner, unstable identity, timeout,
   assertion, or second runner failure leaves the candidate red. Diagnostic checks must use separate CI contexts so
   their statuses cannot satisfy ordinary merge requirements.

The trusted reporting step posts JSON to `/api/v1/orgs/{org}/repos/{repo}/runs/{run_id}/diagnostic` using its
dedicated CIHub bearer token. Keep this credential out of candidate code and runners that execute it. The target
configuration pins the token's public typed ID. Configure repository-scoped access to the credential in the CI system.
The reporter must obtain the checked-out commit, runner assignment and result from trusted CI metadata. Use stable
numeric runner IDs that distinguish physical hosts. Round 2 must verify those identities for the actual runner pool.

| Receipt field | Value |
| --- | --- |
| `request` | Echo the entire dispatch request unchanged. |
| `executed_sha` | Commit actually tested. Inspection reports the original execution's commit. |
| `runner_id` | Actual runner ID as a canonical positive decimal string. May be empty for proven owner cancellation before allocation. |
| `outcome` | Tagged object. Allowed forms are listed below. |

```json
{
  "kind":"assertion", "selection":"suite::case",
  "fingerprint":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
}
```

A pass uses `{"kind":"passed","checks":["ci"]}`. The remaining outcomes carry only `kind`, one of `runner_lost`,
`startup_failure`, `owner_cancelled`, or `unknown`. An HTTP 202 acknowledges inbox submission. The scheduler accepts
only the first receipt for the complete outstanding request before its deadline. A passing base replay fails the PR.
Only the exact same failing selection and digest on the base preserve the submission and pause its queue.
