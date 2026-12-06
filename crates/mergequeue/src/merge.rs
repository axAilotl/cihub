//! The merge job: `merge_pr` merges a PR of the desired state, guarded by its
//! head, and gives back `merge.succeeded` or `merge.failed`. It reads the
//! projection first, so that a decision that changed since the request merges
//! nothing (principle III).

use cihub_conditions::Attribute;
use cihub_config::QueueSettings;
use cihub_domain::{
    Actor, EventKind, ItemId, ItemState, JobClass, JobError, MergeCommitTitle, MergeMethod,
    Mergeability, PrState, RunId,
};
use cihub_mq_core::Merge;
use cihub_platform::{Job, MAX_ATTEMPTS, enqueue_job, error_chain};
use cihub_scm::{PrMerge, PrSnapshot, Scm, ScmError, UnionMergeOutcome};
use cihub_store::{PgPool, begin_system};
use serde::{Deserialize, Serialize};
use serde_json::json;
use time::{Duration, OffsetDateTime};
use tracing::{info, warn};

use crate::assembly::{Step, required_statuses};
use crate::jobs::{Failure, give_back_facts, job, mergeability, read_payload, target_of};
use crate::surfaces::merging_status;
use crate::target::QueueTarget;

pub(crate) const MERGE_PR: &str = "merge_pr";

/// After this many attempts, a merge that still fails on a passing error gives
/// up: with the backoff of the jobs, about a minute.
const MERGE_ATTEMPTS: i32 = 6;

// A retry must end in a fact before the job goes `dead`.
const _: () = assert!(MERGE_ATTEMPTS < MAX_ATTEMPTS);

/// A merge waits for the end of a rate limit at most this long.
const MERGE_RATE_LIMIT_WAIT: Duration = Duration::minutes(15);

/// Maximum time a ready-to-merge PR waits for a recently triggered
/// `@codex review` or `@codex security review` to post its receipt before
/// proceeding anyway (fail-open if Codex is slow or unavailable).
const CODEX_REVIEW_WAIT_WINDOW: Duration = Duration::minutes(5);

/// Poll cadence while waiting for a pending Codex review receipt.
const CODEX_REVIEW_POLL_INTERVAL: Duration = Duration::seconds(20);

/// Hard cap on Codex wait reschedules per merge job.
const CODEX_REVIEW_MAX_ROUNDS: u8 = 16;

/// The merge of one item, as the plan describes it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct MergePr {
    pub item_id: ItemId,
    /// The run that proved the item: an item proved again by another run
    /// has another job. `None` for a direct merge.
    pub run_id: Option<RunId>,
    pub pr_number: u64,
    pub head_sha: String,
    pub tested_sha: String,
    /// The head of the target on which the merge must land; `None` for a
    /// direct merge.
    pub expected_head: Option<String>,
    /// Number of times this merge job has yielded to wait for a pending
    /// Codex review receipt.
    #[serde(default)]
    pub codex_wait_round: u8,
}

/// The merge of `merge`, one job per item and run that proved it.
pub(crate) fn merge_job(target: &QueueTarget, merge: &Merge) -> Job {
    let run_id = merge.run_id;
    let request = MergePr {
        item_id: merge.item_id,
        run_id,
        pr_number: merge.pr_number,
        head_sha: merge.head_sha.clone(),
        tested_sha: merge.tested_sha.clone(),
        expected_head: merge.expected_head.clone(),
        codex_wait_round: 0,
    };
    let subject = run_id.map_or_else(|| "direct".to_owned(), |run_id| run_id.to_string());
    let key = format!("{MERGE_PR}:{}-{subject}:1", merge.item_id);

    job(target, key, MERGE_PR, JobClass::Merge, json!(request))
}

/// The title of the merge commit: the `merge-commit-title:` line of the
/// description, or the title of the PR as `merge_commit_title` says.
fn merge_commit_title(title: &str, body: &str, number: u64, setting: MergeCommitTitle) -> String {
    let line = body.lines().find_map(|line| {
        line.trim()
            .strip_prefix("merge-commit-title:")
            .map(str::trim)
            .filter(|title| !title.is_empty())
    });
    match (line, setting) {
        (Some(line), _) => line.to_owned(),
        (None, MergeCommitTitle::PrTitle) => title.to_owned(),
        (None, MergeCommitTitle::PrTitleAndNumber) => format!("{title} (#{number})"),
    }
}

/// The fact or the new attempt that an error of the SCM gives, after
/// `attempts` attempts.
fn after_error(
    request: &MergePr,
    err: &ScmError,
    attempts: i32,
    now: OffsetDateTime,
) -> Result<EventKind, Failure> {
    let failed = |error| {
        Ok(EventKind::MergeFailed {
            item_id: request.item_id,
            direct: request.run_id.is_none(),
            error,
        })
    };
    match err {
        ScmError::HeadChanged => failed(JobError::HeadChanged),
        ScmError::Forbidden(_) => failed(JobError::BranchProtectionUnmet),
        ScmError::MergeRejected(_) | ScmError::Validation(_) => failed(JobError::MergeRejected),
        ScmError::RateLimited { until } | ScmError::Throttled { until }
            if *until - now <= MERGE_RATE_LIMIT_WAIT && attempts < MAX_ATTEMPTS =>
        {
            Err(Failure::Retry(err.clone().into()))
        }
        ScmError::RateLimited { .. } | ScmError::Throttled { .. } => {
            failed(JobError::RateLimitExceeded)
        }
        _ if attempts < MERGE_ATTEMPTS => Err(Failure::Retry(err.clone().into())),
        ScmError::Unavailable(_) => failed(JobError::RepeatedServerErrors),
        ScmError::MergeInProgress => failed(JobError::MergeAlreadyInProgress),
        _ => failed(JobError::MergeRejected),
    }
}

fn log_merge_failure(fact: &EventKind, scm_error: Option<&str>) {
    if let EventKind::MergeFailed { error, .. } = fact
        && !matches!(
            error,
            JobError::DirectMergeUnavailable | JobError::TargetMoved
        )
    {
        warn!(error = error.as_str(), scm_error, "pr.not_merged");
    }
}

pub(crate) async fn merge_pr(
    pool: &PgPool,
    scm: &dyn Scm,
    job: &Job,
    now: OffsetDateTime,
) -> Result<(), Failure> {
    let request: MergePr = read_payload(job)?;
    let target = target_of(pool, job).await?;
    let config = target.config()?;
    let check_review_threads = config.as_ref().is_some_and(|cfg| {
        cfg.queue_conditions(&target.target_branch)
            .uses(Attribute::ReviewThreadsUnresolved)
    });
    let settings = target.settings_in(config.as_ref())?;
    let item_id = request.item_id;

    let Some(item) = item_to_merge(pool, &request).await? else {
        info!(reason = "item_not_waiting", "merge.skipped");
        return Ok(());
    };

    if check_review_threads
        && request.codex_wait_round < CODEX_REVIEW_MAX_ROUNDS
        && let Some(wait_until) =
            codex_wait_deadline(scm, &target, request.pr_number, job.class, now).await
    {
        let next_round = request.codex_wait_round + 1;
        let next_request = MergePr {
            codex_wait_round: next_round,
            ..request.clone()
        };
        let subject = request
            .run_id
            .map_or_else(|| "direct".to_owned(), |run_id| run_id.to_string());
        let key = format!(
            "{MERGE_PR}:{}-{subject}:codex-wait-{next_round}",
            request.item_id
        );
        let retry_job =
            crate::jobs::job(&target, key, MERGE_PR, JobClass::Merge, json!(next_request));
        let mut tx = begin_system(pool).await?;
        enqueue_job(&mut tx, &retry_job, wait_until, now).await?;
        tx.commit().await?;
        info!(
            pr = request.pr_number,
            round = next_round,
            run_after = %wait_until,
            "merge.waiting_for_codex_review"
        );
        return Ok(());
    }

    let settings = settings.of_profile(item.profile.as_deref());
    let landed = land(
        scm,
        settings,
        &target,
        &request,
        job.class,
        check_review_threads,
    )
    .await;
    let scm_error = landed.as_ref().err().map(|err| error_chain(err));
    let failed = |error| EventKind::MergeFailed {
        item_id,
        direct: request.run_id.is_none(),
        error,
    };
    let fact = match landed {
        Ok(Landed::Merged(merged_sha)) => {
            info!(merged_sha, "pr.merged");

            EventKind::MergeSucceeded {
                item_id,
                merged_sha,
            }
        }
        Ok(Landed::AlreadyMerged) => failed(JobError::PrAlreadyMerged),
        Ok(Landed::TargetMoved) => {
            info!(reason = "target_moved", "merge.skipped");

            failed(JobError::TargetMoved)
        }
        Ok(Landed::UnresolvedReviewThreads) => {
            warn!(
                pr = request.pr_number,
                reason = "unresolved_review_threads",
                "merge.blocked_by_review_threads"
            );

            failed(JobError::BranchProtectionUnmet)
        }
        Ok(Landed::Unavailable) => {
            info!(reason = "direct_merge_unavailable", "direct_merge.skipped");

            EventKind::MergeFailed {
                item_id,
                direct: true,
                error: JobError::DirectMergeUnavailable,
            }
        }
        Err(err) => after_error(&request, &err, job.attempts, now)?,
    };

    log_merge_failure(&fact, scm_error.as_deref());

    give_back_facts(pool, &target, vec![(Actor::Bot, fact)], now).await
}

/// If the PR has a recent unfulfilled Codex review trigger within
/// [`CODEX_REVIEW_WAIT_WINDOW`], returns the next poll time; fails open on SCM
/// errors so a Codex or query glitch never blocks merges.
async fn codex_wait_deadline(
    scm: &dyn Scm,
    target: &QueueTarget,
    pr_number: u64,
    class: JobClass,
    now: OffsetDateTime,
) -> Option<OffsetDateTime> {
    match scm
        .pending_codex_trigger(&target.repo, pr_number, class)
        .await
    {
        Ok(Some(triggered_at)) => next_codex_poll(triggered_at, now),
        Ok(None) => None,
        Err(err) => {
            warn!(
                pr = pr_number,
                error = %err,
                "merge.codex_wait_check_failed"
            );
            None
        }
    }
}

fn next_codex_poll(triggered_at: OffsetDateTime, now: OffsetDateTime) -> Option<OffsetDateTime> {
    let deadline = triggered_at + CODEX_REVIEW_WAIT_WINDOW;
    if now < deadline {
        Some((now + CODEX_REVIEW_POLL_INTERVAL).min(deadline))
    } else {
        None
    }
}

/// What the merge of a PR did.
enum Landed {
    /// The commit that landed on the target.
    Merged(String),
    /// The PR was merged before: not by this job.
    AlreadyMerged,
    /// The direct merge cannot happen now.
    Unavailable,
    /// The head of the target is not the one on which the run expects the
    /// merge: nothing merged.
    TargetMoved,
    /// Unresolved review threads appeared after admission while `queue_conditions`
    /// requires review threads to be resolved.
    UnresolvedReviewThreads,
}

/// Reads the PR, then merges it with the method of the settings. A PR
/// already merged is not merged again: someone else merged it, or this job
/// before it stopped, and the queue then tests what follows again.
async fn land(
    scm: &dyn Scm,
    settings: &QueueSettings,
    target: &QueueTarget,
    request: &MergePr,
    class: JobClass,
    check_review_threads: bool,
) -> Result<Landed, ScmError> {
    let pr = scm
        .pull_request(&target.repo, request.pr_number, class)
        .await?;

    if pr.state == PrState::Merged {
        return Ok(Landed::AlreadyMerged);
    }

    if check_review_threads {
        let unresolved = scm
            .unresolved_threads(&target.repo, request.pr_number, class)
            .await?;
        if !unresolved.is_empty() {
            return Ok(Landed::UnresolvedReviewThreads);
        }
    }

    if request.run_id.is_none() && !direct_merge_possible(scm, settings, target, &pr, class).await?
    {
        return Ok(Landed::Unavailable);
    }

    let method = settings.merge_method.value;
    let title = if method == MergeMethod::FastForward {
        String::new()
    } else {
        merge_commit_title(
            &pr.title,
            &pr.body,
            pr.number,
            settings.merge_commit_title.value,
        )
    };
    let merge = PrMerge {
        number: request.pr_number,
        head_sha: request.head_sha.clone(),
        tested_sha: request.tested_sha.clone(),
        method,
        title,
        message: String::new(),
    };

    if settings.status_check_enabled.value {
        let status = merging_status(&target.target_branch, &request.head_sha);
        scm.set_status(&target.repo, &status, class).await?;
    }

    // A commit between the head of the run and the real head was never tested
    // with the PR (`specs/tla/MergeGuard.tla`). The read comes last, so that
    // the window until the merge stays short: the SCM cannot close it.
    let base_head = scm
        .branch_head(&target.repo, &target.target_branch, class)
        .await?;
    if let Some(expected) = &request.expected_head
        && base_head.as_deref() != Some(expected.as_str())
    {
        return Ok(Landed::TargetMoved);
    }

    match scm.merge_pr(&target.repo, &merge, class).await {
        // The target moved: the push restarts the group.
        Err(ScmError::NotFastForward) => Err(ScmError::Unavailable(
            "the target moved: not a fast forward".into(),
        )),
        Err(ScmError::MergeRejected(reason))
            if method == MergeMethod::MergeCommit
                && !settings.union_merge_files.value.is_empty()
                && pr.state == PrState::Open
                && pr.head_sha == request.head_sha =>
        {
            let Some(base_sha) = base_head.as_deref() else {
                return Err(ScmError::MergeRejected(reason));
            };
            match scm
                .resolve_union_conflict(
                    &target.repo,
                    &target.target_branch,
                    base_sha,
                    &request.head_sha,
                    &settings.union_merge_files.value,
                    &merge.title,
                    class,
                )
                .await
            {
                Ok(UnionMergeOutcome::Updated { sha }) => {
                    info!(
                        pr = request.pr_number,
                        merged_sha = sha,
                        "pr.merged_via_union_conflict"
                    );
                    Ok(Landed::Merged(sha))
                }
                Ok(UnionMergeOutcome::AlreadyUpToDate) => Ok(Landed::AlreadyMerged),
                Ok(UnionMergeOutcome::NotUnionResolvable) => Err(ScmError::MergeRejected(reason)),
                Err(ScmError::NotFastForward) => Ok(Landed::TargetMoved),
                Err(err) => Err(err),
            }
        }
        other => other.map(Landed::Merged),
    }
}

/// A direct merge lands exactly what the CI of the PR tested: the PR
/// contains the current head of the target, it is mergeable, and the
/// required statuses of a test SHA on that head are green on its head. Most
/// attempts fail because the PR is behind the target, so that call comes
/// first. An error of the configuration leaves the item to the tests, whose
/// assembly reports it.
async fn direct_merge_possible(
    scm: &dyn Scm,
    settings: &QueueSettings,
    target: &QueueTarget,
    pr: &PrSnapshot,
    class: JobClass,
) -> Result<bool, ScmError> {
    let repo = &target.repo;
    let Some(base) = scm.branch_head(repo, &target.target_branch, class).await? else {
        return Ok(false);
    };

    if !scm.is_ancestor(repo, &base, &pr.head_sha, class).await? {
        return Ok(false);
    }

    let rules = scm
        .required_checks(repo, &target.target_branch, class)
        .await?;

    if mergeability(pr, &rules) != Mergeability::Mergeable {
        return Ok(false);
    }

    let names = match required_statuses(scm, target, settings, &base, Some(&rules), class).await {
        Ok((names, _)) => names,
        Err(Step::Transient(text) | Step::Passing(text)) => {
            return Err(ScmError::Unavailable(text));
        }
        Err(Step::GiveUp(..) | Step::Wait(_) | Step::BranchUpdated { .. }) => return Ok(false),
    };

    Ok(names.iter().all(|name| pr.has_passed(name)))
}

/// What the merge of an item needs from it.
struct ItemToMerge {
    /// The profile whose settings give the method and the title of the merge.
    profile: Option<String>,
}

/// The item of `request`, while it still waits for its merge: `tests_passed`,
/// proved by the run of the request, or `pending` for a direct merge.
async fn item_to_merge(pool: &PgPool, request: &MergePr) -> Result<Option<ItemToMerge>, Failure> {
    let mut tx = begin_system(pool).await?;
    let row: Option<(String, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT state::text, verified_by_run_id, profile FROM queue_items WHERE id = $1",
    )
    .bind(request.item_id.to_string())
    .fetch_optional(&mut *tx)
    .await?;

    tx.commit().await?;

    let wanted = if request.run_id.is_some() {
        ItemState::TestsPassed
    } else {
        ItemState::Pending
    };
    let proof = request.run_id.map(|run_id| run_id.to_string());
    Ok(row
        .filter(|(state, verified_by, _)| state == wanted.as_str() && *verified_by == proof)
        .map(|(_, _, profile)| ItemToMerge { profile }))
}

#[cfg(test)]
mod tests {
    use ulid::Ulid;

    use super::*;

    #[test]
    fn the_title_comes_from_the_description_or_the_pr() {
        let cases = [
            ("Fix", "", MergeCommitTitle::PrTitle, "Fix"),
            ("Fix", "", MergeCommitTitle::PrTitleAndNumber, "Fix (#7)"),
            (
                "Fix",
                "Some text\n  merge-commit-title: Better title \nmore",
                MergeCommitTitle::PrTitleAndNumber,
                "Better title",
            ),
            (
                "Fix",
                "merge-commit-title:   ",
                MergeCommitTitle::PrTitle,
                "Fix",
            ),
        ];
        for (title, body, setting, want) in cases {
            assert_eq!(
                merge_commit_title(title, body, 7, setting),
                want,
                "{body:?}"
            );
        }
    }

    #[test]
    fn errors_give_their_fact_or_a_new_attempt() {
        let request = MergePr {
            item_id: ItemId::from_ulid(Ulid(1)),
            run_id: Some(RunId::from_ulid(Ulid(2))),
            pr_number: 1,
            head_sha: "head".into(),
            tested_sha: "test".into(),
            expected_head: Some("target".into()),
            codex_wait_round: 0,
        };
        let now = OffsetDateTime::UNIX_EPOCH;
        let error = |err, attempts| match after_error(&request, &err, attempts, now) {
            Ok(EventKind::MergeFailed { error, .. }) => Some(error),
            Ok(_) => unreachable!("an error gives no success"),
            Err(_) => None,
        };
        let unavailable = || ScmError::Unavailable("502".into());

        assert_eq!(error(ScmError::HeadChanged, 1), Some(JobError::HeadChanged));
        assert_eq!(
            error(ScmError::Forbidden("rules".into()), 1),
            Some(JobError::BranchProtectionUnmet)
        );
        assert_eq!(
            error(ScmError::MergeRejected("no".into()), 1),
            Some(JobError::MergeRejected)
        );
        assert_eq!(error(unavailable(), MERGE_ATTEMPTS - 1), None);
        assert_eq!(
            error(unavailable(), MERGE_ATTEMPTS),
            Some(JobError::RepeatedServerErrors)
        );
        assert_eq!(
            error(ScmError::MergeInProgress, MERGE_ATTEMPTS),
            Some(JobError::MergeAlreadyInProgress)
        );

        let soon = now + Duration::minutes(10);
        let late = now + Duration::minutes(20);

        assert_eq!(error(ScmError::RateLimited { until: soon }, 3), None);
        assert_eq!(
            error(ScmError::RateLimited { until: late }, 1),
            Some(JobError::RateLimitExceeded)
        );
        assert_eq!(
            error(ScmError::Throttled { until: soon }, MAX_ATTEMPTS),
            Some(JobError::RateLimitExceeded)
        );
    }

    #[test]
    fn the_key_names_the_item_and_its_run() {
        let target = crate::target::test_target();
        let run_id = RunId::from_ulid(Ulid(2));
        let merge = Merge {
            item_id: ItemId::from_ulid(Ulid(1)),
            pr_number: 3,
            head_sha: "head".into(),
            run_id: Some(run_id),
            tested_sha: "test".into(),
            expected_head: Some("target".into()),
        };
        let job = merge_job(&target, &merge);

        assert_eq!(
            job.idempotency_key,
            format!("merge_pr:{}-{run_id}:1", merge.item_id)
        );
        assert_eq!(job.class, JobClass::Merge);

        // A direct merge has its own key.
        let direct = Merge {
            run_id: None,
            ..merge
        };

        assert_eq!(
            merge_job(&target, &direct).idempotency_key,
            format!("merge_pr:{}-direct:1", direct.item_id)
        );
    }

    #[test]
    fn codex_poll_caps_at_wait_window() {
        let triggered = OffsetDateTime::UNIX_EPOCH;
        assert_eq!(
            next_codex_poll(triggered, triggered + Duration::seconds(30)),
            Some(triggered + Duration::seconds(50))
        );
        assert_eq!(
            next_codex_poll(triggered, triggered + Duration::seconds(290)),
            Some(triggered + CODEX_REVIEW_WAIT_WINDOW)
        );
        assert_eq!(
            next_codex_poll(triggered, triggered + CODEX_REVIEW_WAIT_WINDOW),
            None
        );
    }
}
