//! Pre-eviction classification and the evidence that can change its outcome.
#![allow(clippy::unwrap_used, reason = "a failed assertion fails the scenario")]

mod common;

use cihub_config::Setting;
use cihub_domain::{
    Actor, CheckConclusion, CheckKind, CheckReport, CheckStatus, DiagnosticAction,
    DiagnosticOutcome, DiagnosticReceipt, DiagnosticRequest, EventKind, ItemState, Priority,
    QueueControl, QueueState,
};
use cihub_mq_core::{Outcome, Snapshot};
use common::{REQUIRED, World, settings};

fn candidate() -> World {
    let mut w = World::new(settings(|layer| {
        layer.diagnostic_reporter_token_id = Some(Setting::new(Some(
            cihub_domain::ApiTokenId::from_ulid(ulid::Ulid(1)),
        )));
        layer.base_replay_attempts = Some(Setting::new(2));
        layer.retry_runner_failure = Some(Setting::new(true));
        layer.failure_budget_retries = Some(Setting::new(0));
    }));
    w.submit(1, Priority::MEDIUM);
    w.assemble_all();
    w
}

fn failed() -> World {
    let mut w = candidate();
    w.report(1, CheckConclusion::Failure);
    w
}

fn outstanding(w: &World) -> DiagnosticRequest {
    w.snapshot.diagnostics[&w.run(1).unwrap()].request.clone()
}

fn receipt(w: &World, runner: &str, outcome: DiagnosticOutcome) -> DiagnosticReceipt {
    let request = outstanding(w);
    let executed_sha = match request.action {
        DiagnosticAction::Replay { .. } => request.binding.base_sha.clone(),
        _ => request.binding.test_sha.clone(),
    };
    DiagnosticReceipt {
        request,
        executed_sha,
        runner_id: runner.into(),
        outcome,
    }
}

fn report(w: &mut World, runner: &str, outcome: DiagnosticOutcome) {
    let receipt = receipt(w, runner, outcome);
    assert_eq!(
        w.fact(Actor::System, EventKind::DiagnosticReported { receipt }),
        Outcome::Applied
    );
    assert_eq!(w.replay(), w.snapshot);
}

fn assertion() -> DiagnosticOutcome {
    DiagnosticOutcome::Assertion {
        selection: "suite::a".into(),
        fingerprint: "f".repeat(64),
    }
}

fn pass() -> DiagnosticOutcome {
    DiagnosticOutcome::Passed {
        checks: vec![REQUIRED.into()],
    }
}

#[test]
fn a_reproduced_assertion_pauses_and_pages_once_even_after_resume() {
    let mut w = failed();
    let item = w.item(1).unwrap().id;
    let head = w.item(1).unwrap().head_sha.clone();
    for attempt in 0..2 {
        if attempt == 1 {
            w.fact(
                Actor::System,
                EventKind::QueueControlRequested {
                    control: QueueControl::Resume,
                },
            );
            w.assemble_all();
            w.report(1, CheckConclusion::Failure);
        }
        report(&mut w, "1", assertion());
        assert!(matches!(
            outstanding(&w).action,
            DiagnosticAction::Replay { .. }
        ));
        report(&mut w, "2", assertion());

        assert_eq!(w.snapshot.state, QueueState::Paused);
        assert_eq!(w.state(1), Some(ItemState::Pending));
        assert_eq!(w.item(1).unwrap().id, item);
        assert_eq!(w.item(1).unwrap().head_sha, head);
        assert_eq!(
            w.log
                .iter()
                .filter(|e| matches!(e.kind, EventKind::BaseRegressionDetected { .. }))
                .count(),
            1
        );
        assert_eq!(w.reconcile().desired.merges, []);
    }
}

#[test]
fn passing_base_different_assertion_or_ambiguous_result_evicts() {
    for result in [
        pass(),
        DiagnosticOutcome::Unknown,
        DiagnosticOutcome::Assertion {
            selection: "suite::other".into(),
            fingerprint: "f".repeat(64),
        },
    ] {
        let mut w = failed();
        report(&mut w, "1", assertion());
        report(&mut w, "2", result);
        assert_eq!(w.ended().get(&1), Some(&ItemState::Failed));
        assert!(w.snapshot.incident_bases.is_empty());
    }
}

#[test]
fn replay_attempts_share_a_deadline_and_exhaust_the_budget() {
    let mut w = failed();
    report(&mut w, "1", assertion());
    let first = outstanding(&w);
    report(&mut w, "2", DiagnosticOutcome::RunnerLost);
    let second = outstanding(&w);
    assert_eq!(second.attempt, 2);
    assert_eq!(second.deadline, first.deadline);
    report(&mut w, "2", DiagnosticOutcome::StartupFailure);
    assert_eq!(w.ended().get(&1), Some(&ItemState::Failed));

    let mut w = failed();
    report(&mut w, "1", assertion());
    w.advance(11);
    assert_eq!(w.ended().get(&1), Some(&ItemState::Failed));
}

#[test]
fn isolation_requires_a_different_runner_and_the_complete_candidate_suite() {
    for (runner, result, expected) in [
        ("1", pass(), ItemState::Failed),
        (
            "2",
            DiagnosticOutcome::Passed { checks: vec![] },
            ItemState::Failed,
        ),
        ("2", DiagnosticOutcome::RunnerLost, ItemState::Failed),
        ("2", assertion(), ItemState::Failed),
        ("2", pass(), ItemState::Merged),
    ] {
        let mut w = failed();
        w.settings.failure_budget_retries.value = 3;
        report(&mut w, "1", DiagnosticOutcome::RunnerLost);
        let retry = outstanding(&w);
        assert_eq!(
            retry.action,
            DiagnosticAction::Retry {
                exclude_runner: "1".into()
            }
        );
        assert_eq!(retry.binding.submitted_head, w.item(1).unwrap().head_sha);
        report(&mut w, runner, result);
        w.merge_all();
        assert_eq!(w.ended().get(&1), Some(&expected));
        assert_eq!(w.log.iter().filter(|e| matches!(&e.kind, EventKind::DiagnosticRequested { request } if matches!(request.action, DiagnosticAction::Retry { .. }))).count(), 1);
    }
}

#[test]
fn stale_receipts_are_ignored_and_a_wrong_checkout_fails_closed() {
    let mut w = failed();
    let original = receipt(&w, "1", assertion());
    let mut stale = original.clone();
    stale.request.binding.submitted_head = "other".into();
    assert_eq!(
        w.fact(
            Actor::System,
            EventKind::DiagnosticReported { receipt: stale }
        ),
        Outcome::Ignored
    );
    report(&mut w, "1", assertion());
    assert_eq!(
        w.fact(
            Actor::System,
            EventKind::DiagnosticReported { receipt: original }
        ),
        Outcome::Ignored
    );

    let mut wrong = receipt(&w, "2", assertion());
    wrong
        .executed_sha
        .clone_from(&wrong.request.binding.test_sha);
    w.fact(
        Actor::System,
        EventKind::DiagnosticReported { receipt: wrong },
    );
    assert_eq!(w.ended().get(&1), Some(&ItemState::Failed));
}

#[test]
fn capacity_wait_owner_cancel_and_timeout_are_distinct() {
    let mut w = candidate();
    let test_sha = w.snapshot.runs[&w.run(1).unwrap()]
        .test_sha
        .clone()
        .unwrap();
    w.fact(
        Actor::System,
        EventKind::CheckObserved {
            test_sha,
            check: CheckReport {
                name: REQUIRED.into(),
                kind: CheckKind::Check,
                status: CheckStatus::Queued,
                conclusion: None,
                details_url: None,
                started_at: None,
                completed_at: None,
            },
        },
    );
    assert_eq!(w.state(1), Some(ItemState::Testing));
    assert!(w.snapshot.diagnostics.is_empty());

    w.report(1, CheckConclusion::Cancelled);
    report(&mut w, "1", DiagnosticOutcome::OwnerCancelled);
    assert_eq!(w.ended().get(&1), Some(&ItemState::Cancelled));

    let mut w = candidate();
    w.report(1, CheckConclusion::TimedOut);
    assert_eq!(w.ended().get(&1), Some(&ItemState::Failed));
    assert!(w.snapshot.incident_bases.is_empty());
}

#[test]
fn legacy_snapshot_and_check_event_resume_with_no_diagnostic_state() {
    let w = candidate();
    let json = serde_json::to_value(&w.snapshot).unwrap();
    for key in ["diagnostics", "retried_items", "incident_bases"] {
        assert!(json.get(key).is_none());
    }
    assert_eq!(
        serde_json::from_value::<Snapshot>(json).unwrap(),
        w.snapshot
    );
    let event: EventKind = serde_json::from_value(serde_json::json!({
        "type": "check.observed", "payload": {"test_sha": "old", "check": {
            "name":"ci", "kind":"check", "status":"completed", "conclusion":"failure",
            "details_url":null, "started_at":null, "completed_at":null
        }}
    }))
    .unwrap();
    assert!(matches!(event, EventKind::CheckObserved { .. }));
}

#[test]
fn a_full_diagnostic_pool_and_disabled_features_stay_red() {
    let mut w = candidate();
    w.submit(2, Priority::MEDIUM);
    w.assemble_all();
    w.report(1, CheckConclusion::Failure);
    w.report(2, CheckConclusion::Failure);
    let inspections = w
        .log
        .iter()
        .filter(|e| matches!(e.kind, EventKind::DiagnosticRequested { .. }))
        .count();
    assert_eq!(inspections, 1);

    let mut w = candidate();
    w.settings.retry_runner_failure.value = false;
    w.report(1, CheckConclusion::Failure);
    report(&mut w, "1", DiagnosticOutcome::StartupFailure);
    assert_eq!(w.ended().get(&1), Some(&ItemState::Failed));

    let mut w = candidate();
    w.settings.base_replay_attempts.value = 0;
    w.report(1, CheckConclusion::Failure);
    report(&mut w, "1", assertion());
    assert_eq!(w.ended().get(&1), Some(&ItemState::Failed));

    let mut w = candidate();
    w.settings.base_replay_attempts.value = 0;
    w.settings.retry_runner_failure.value = false;
    w.report(1, CheckConclusion::Failure);
    assert_eq!(w.ended().get(&1), Some(&ItemState::Failed));
    assert!(
        w.log
            .iter()
            .all(|e| !matches!(e.kind, EventKind::DiagnosticRequested { .. }))
    );
}

#[test]
fn independent_candidates_get_disjoint_workflow_slots() {
    let mut w = candidate();
    w.settings.diagnostic_concurrency.value = 2;
    w.submit(2, Priority::MEDIUM);
    w.assemble_all();
    w.report(1, CheckConclusion::Failure);
    w.report(2, CheckConclusion::Failure);

    let first = outstanding(&w);
    let second = &w.snapshot.diagnostics[&w.run(2).unwrap()].request;
    assert_eq!(first.queue_id, second.queue_id);
    assert_eq!((first.slot, second.slot), (1, 2));
    report(&mut w, "1", assertion());
    assert_eq!(outstanding(&w).slot, first.slot);
}

#[test]
fn restarting_a_submission_cannot_restore_its_runner_retry() {
    let mut w = failed();
    let item_id = w.item(1).unwrap().id;
    report(&mut w, "11", DiagnosticOutcome::RunnerLost);
    let old = receipt(&w, "12", pass());
    w.fact(
        Actor::System,
        EventKind::ItemRestartRequested {
            item_id,
            by_api: true,
        },
    );
    w.assemble_all();

    assert_eq!(
        w.fact(
            Actor::System,
            EventKind::DiagnosticReported { receipt: old }
        ),
        Outcome::Ignored
    );
    w.report(1, CheckConclusion::Failure);
    report(&mut w, "13", DiagnosticOutcome::StartupFailure);
    assert_eq!(w.ended().get(&1), Some(&ItemState::Failed));
}

#[test]
fn a_late_reproduction_on_a_superseded_base_does_not_pause_the_queue() {
    let mut w = failed();
    report(&mut w, "1", assertion());
    let old = receipt(&w, "2", assertion());
    w.push_target(Actor::System);

    assert_eq!(
        w.fact(
            Actor::System,
            EventKind::DiagnosticReported { receipt: old }
        ),
        Outcome::Ignored
    );
    assert_eq!(w.snapshot.state, QueueState::Running);
    assert!(w.snapshot.incident_bases.is_empty());
    assert_eq!(w.replay(), w.snapshot);
}
