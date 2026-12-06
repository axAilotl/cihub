//! Diagnose a singleton failure before the run becomes terminal. A diagnostic
//! cannot prove a batch member innocent or turn a base replay into a candidate pass.

use cihub_config::QueueSettings;
use cihub_domain::{
    CheckConclusion, CheckObservation, CheckStatus, DiagnosticAction, DiagnosticOutcome,
    DiagnosticReceipt, DiagnosticRequest, EventId, EventKind, FailureBinding, GroupState, Item,
    ItemState, QueueState, Reason, RunStatus, TestGroup, TestRun,
};
use time::{Duration, OffsetDateTime};

use crate::plan::Step;
use crate::plan::events::{group_to, item_to, queue_to, run_to};
use crate::{Observed, Snapshot};

pub(super) enum Decision {
    Red,
    Wait,
    Act(Step),
}

fn step(cause: EventId, kinds: Vec<EventKind>) -> Decision {
    Decision::Act(Step {
        cause: Some(cause),
        kinds,
    })
}

fn request(cause: EventId, request: DiagnosticRequest) -> Decision {
    step(cause, vec![EventKind::DiagnosticRequested { request }])
}

pub(super) fn classify(
    s: &Snapshot,
    settings: &QueueSettings,
    now: OffsetDateTime,
    run: &TestRun,
    failing: &[&Observed<CheckObservation>],
) -> Decision {
    if !settings.diagnostics_enabled() {
        return Decision::Red;
    }

    let [failure] = failing else {
        return Decision::Red;
    };
    let Some(group) = s.groups.get(&run.group_id) else {
        return Decision::Red;
    };
    let [item_id] = group.item_ids.as_slice() else {
        return Decision::Red;
    };
    let Some(item) = s.items.get(item_id) else {
        return Decision::Red;
    };
    let Some(test_sha) = &run.test_sha else {
        return Decision::Red;
    };
    if group.state != GroupState::Testing
        || item.state != ItemState::Testing
        || item.group_id != Some(group.id)
        || failure.value.status != CheckStatus::Completed
        || !matches!(
            failure.value.conclusion,
            Some(CheckConclusion::Failure | CheckConclusion::Error | CheckConclusion::Cancelled)
        )
    {
        return Decision::Red;
    }

    // Validity will dissolve an obsolete group. A late receipt cannot evict
    // its member on a base that has already been replaced.
    if !s.target.valid_bases.contains(&group.base_sha) {
        return Decision::Wait;
    }

    let binding = FailureBinding {
        run_id: run.id,
        item_id: item.id,
        candidate_branch: run.test_branch.clone(),
        submitted_head: item.head_sha.clone(),
        test_sha: test_sha.clone(),
        base_sha: group.base_sha.clone(),
        check: failure.value.name.clone(),
        check_kind: failure.value.kind,
        observation_id: failure.fact_id,
        details_url: failure.value.details_url.clone(),
        required_checks: run.required_statuses.clone(),
    };

    let Some(active) = s.diagnostics.get(&run.id) else {
        let slots: Vec<_> = s
            .runs_in_progress()
            .filter_map(|r| s.diagnostics.get(&r.id).map(|d| d.request.slot))
            .collect();
        let limit = settings.diagnostic_concurrency.value;
        if slots.len() >= limit as usize {
            return Decision::Red;
        }

        let Some(slot) = (1..=limit).find(|slot| !slots.contains(slot)) else {
            return Decision::Red;
        };
        let deadline = (failure.observed_at
            + Duration::minutes(i64::from(settings.diagnostic_timeout_minutes.value)))
        .min(run.started_at + Duration::minutes(i64::from(settings.testing_timeout_minutes.value)));
        if now >= deadline {
            return Decision::Red;
        }

        return request(
            failure.fact_id,
            DiagnosticRequest {
                queue_id: s.queue_id,
                slot,
                binding,
                action: DiagnosticAction::Inspect,
                attempt: 1,
                deadline,
            },
        );
    };

    if active.request.binding != binding || now >= active.request.deadline {
        return Decision::Red;
    }

    let Some(report) = &active.receipt else {
        return Decision::Wait;
    };
    conclude(s, settings, run, failure, report)
}

fn conclude(
    s: &Snapshot,
    settings: &QueueSettings,
    run: &TestRun,
    failure: &Observed<CheckObservation>,
    report: &Observed<DiagnosticReceipt>,
) -> Decision {
    let receipt = &report.value;
    let binding = &receipt.request.binding;
    if matches!(receipt.request.action, DiagnosticAction::Replay { .. })
        && receipt.request.attempt > settings.base_replay_attempts.value
    {
        return Decision::Red;
    }

    let expected_sha = match receipt.request.action {
        DiagnosticAction::Replay { .. } => &binding.base_sha,
        _ => &binding.test_sha,
    };
    if receipt.executed_sha != *expected_sha {
        return Decision::Red;
    }

    let owner_cancel = matches!(receipt.outcome, DiagnosticOutcome::OwnerCancelled);
    if !owner_cancel
        && !receipt
            .runner_id
            .parse::<u64>()
            .is_ok_and(|id| id > 0 && id.to_string() == receipt.runner_id)
    {
        return Decision::Red;
    }

    let item = &s.items[&binding.item_id];
    let group = &s.groups[&run.group_id];
    match &receipt.request.action {
        DiagnosticAction::Inspect => match &receipt.outcome {
            DiagnosticOutcome::OwnerCancelled
                if failure.value.conclusion == Some(CheckConclusion::Cancelled) =>
            {
                step(
                    report.fact_id,
                    vec![item_to(item, ItemState::Cancelled, Reason::UserRequested)],
                )
            }
            _ if failure.value.conclusion == Some(CheckConclusion::Cancelled) => Decision::Red,
            _ => inspect(s, settings, receipt, report.fact_id),
        },
        DiagnosticAction::Replay {
            selection,
            fingerprint,
        } => match &receipt.outcome {
            DiagnosticOutcome::Assertion {
                selection: actual,
                fingerprint: digest,
            } if actual == selection && digest == fingerprint => {
                incident(s, group, item, run, receipt, report.fact_id)
            }
            DiagnosticOutcome::RunnerLost | DiagnosticOutcome::StartupFailure
                if receipt.request.attempt < settings.base_replay_attempts.value =>
            {
                request(
                    report.fact_id,
                    DiagnosticRequest {
                        attempt: receipt.request.attempt + 1,
                        ..receipt.request.clone()
                    },
                )
            }
            _ => Decision::Red,
        },
        DiagnosticAction::Retry { exclude_runner } => match &receipt.outcome {
            DiagnosticOutcome::Passed { checks }
                if settings.retry_runner_failure.value
                    && receipt.runner_id != *exclude_runner
                    && checks.contains(&binding.check)
                    && run
                        .required_statuses
                        .iter()
                        .all(|name| checks.contains(name)) =>
            {
                step(
                    report.fact_id,
                    vec![run_to(
                        run,
                        RunStatus::Succeeded,
                        Reason::TestRunPassed,
                        Vec::new(),
                    )],
                )
            }
            _ => Decision::Red,
        },
    }
}

fn inspect(
    s: &Snapshot,
    settings: &QueueSettings,
    receipt: &DiagnosticReceipt,
    cause: EventId,
) -> Decision {
    let action = match &receipt.outcome {
        DiagnosticOutcome::Assertion {
            selection,
            fingerprint,
        } if settings.base_replay_attempts.value > 0
            && !selection.trim().is_empty()
            && selection.len() <= 512
            && fingerprint.len() == 64
            && fingerprint.bytes().all(|b| b.is_ascii_hexdigit()) =>
        {
            DiagnosticAction::Replay {
                selection: selection.clone(),
                fingerprint: fingerprint.clone(),
            }
        }
        DiagnosticOutcome::RunnerLost | DiagnosticOutcome::StartupFailure
            if settings.retry_runner_failure.value
                && !s.retried_items.contains(&receipt.request.binding.item_id) =>
        {
            DiagnosticAction::Retry {
                exclude_runner: receipt.runner_id.clone(),
            }
        }
        _ => return Decision::Red,
    };
    request(
        cause,
        DiagnosticRequest {
            action,
            attempt: 1,
            ..receipt.request.clone()
        },
    )
}

fn incident(
    s: &Snapshot,
    group: &TestGroup,
    item: &Item,
    run: &TestRun,
    receipt: &DiagnosticReceipt,
    cause: EventId,
) -> Decision {
    let mut kinds = Vec::new();
    if !s.incident_bases.contains(&group.base_sha) {
        kinds.push(EventKind::BaseRegressionDetected {
            request: receipt.request.clone(),
        });
    }
    kinds.extend([
        run_to(
            run,
            RunStatus::Interrupted,
            Reason::BaseRegression,
            Vec::new(),
        ),
        group_to(group, GroupState::Dissolved, Reason::BaseRegression),
        item_to(item, ItemState::Pending, Reason::BaseRegression),
        queue_to(s, QueueState::Paused, Reason::BaseRegression),
    ]);
    step(cause, kinds)
}
