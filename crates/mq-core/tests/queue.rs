//! Scenarios of the queue, each one replayed from its log at the end.

#![allow(clippy::unwrap_used, reason = "test code: a panic is a failed test")]

mod common;

use cihub_config::Setting;
use cihub_domain::{
    Actor, BlockReason, CheckConclusion, CheckKind, CheckReport, CheckStatus, EventKind, ItemState,
    JobError, Mergeability, PrState, Priority, QueueControl, QueueMode, QueueState, Reason,
    RunStatus,
};
use cihub_mq_core::{CheckRead, Head, Outcome, Read};
use common::{World, head, settings, transitioned, window};

fn world() -> World {
    World::new(settings(window(2)))
}

fn reason(w: &World, pr: u64) -> Reason {
    w.item(pr).unwrap().state_reason
}

/// A decision of the log has the reason `want`.
fn decided_with(w: &World, want: Reason) -> bool {
    w.log
        .iter()
        .any(|e| matches!(e.kind, EventKind::ItemTransitioned { reason, .. } if reason == want))
}

fn failed_with(w: &World, want: Reason) -> bool {
    transitioned(w, ItemState::Failed, want)
}

fn assert_replays(w: &World) {
    assert_eq!(w.replay(), w.snapshot);
}

fn direct() -> World {
    World::new(settings(|l| {
        l.window_floor = Some(Setting::new(2));
        l.window_ceiling = Some(Setting::new(2));
        l.direct_merge_mode = Some(Setting::new(cihub_domain::DirectMergeMode::Always));
    }))
}

#[test]
fn a_direct_merge_lands_without_a_test_branch() {
    let mut w = direct();
    w.submit(1, Priority::MEDIUM);
    w.submit(2, Priority::MEDIUM);

    assert_eq!(w.state(1), Some(ItemState::Pending));
    assert!(w.snapshot.groups.is_empty());

    let merges = w.reconcile().desired.merges;
    assert_eq!(merges.len(), 1);
    assert_eq!((merges[0].pr_number, merges[0].run_id), (1, None));
    assert_eq!(merges[0].tested_sha, head(1, 0));
    assert_eq!(w.merge_all(), 1);
    assert!(decided_with(&w, Reason::MergeGraphDirectMerge));

    let item = w.item(2).unwrap().id;
    w.fact(
        Actor::Bot,
        EventKind::MergeFailed {
            item_id: item,
            direct: true,
            error: JobError::DirectMergeUnavailable,
        },
    );

    assert_eq!(w.state(2), Some(ItemState::Testing));
    assert_eq!(w.reconcile().desired.merges, []);

    assert_replays(&w);
}

#[test]
fn no_direct_merge_when_off_or_with_a_live_group() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    assert_eq!(w.state(1), Some(ItemState::Testing), "off");

    let mut w = direct();
    w.submit(1, Priority::MEDIUM);
    let item = w.item(1).unwrap().id;
    w.fact(
        Actor::Bot,
        EventKind::MergeFailed {
            item_id: item,
            direct: true,
            error: JobError::DirectMergeUnavailable,
        },
    );
    assert_eq!(w.state(1), Some(ItemState::Testing));

    w.submit(2, Priority::MEDIUM);
    assert!(
        w.reconcile().desired.merges.is_empty(),
        "a live group: no direct merge"
    );
    assert_eq!(w.state(2), Some(ItemState::Testing));
}

#[test]
fn a_new_head_submitted_again_goes_to_the_end_of_the_queue() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    w.submit(2, Priority::MEDIUM);

    let old = w.item(1).unwrap().id;
    w.submit_only(1, 1, Priority::MEDIUM);

    assert_eq!(
        w.snapshot.current_item(1).map(|i| i.id),
        Some(old),
        "it waits"
    );

    w.observe(1, |pr| pr.head_sha = head(1, 1));
    assert!(decided_with(&w, Reason::PrPushedTo));
    let new = w.snapshot.current_item(1).unwrap();
    assert_ne!(new.id, old);
    assert_eq!(new.head_sha, head(1, 1));

    let order: Vec<u64> = w
        .snapshot
        .queue_order()
        .iter()
        .map(|i| i.pr_number)
        .collect();
    assert_eq!(order, [2, 1], "the new item enters behind PR 2");

    assert_replays(&w);
}

#[test]
fn a_draining_queue_refuses_new_submissions() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    let live = w.item(1).unwrap().id;

    w.fact(
        Actor::System,
        EventKind::QueueControlRequested {
            control: QueueControl::Drain,
        },
    );

    assert_eq!(w.snapshot.state, QueueState::Draining);
    w.submit(2, Priority::MEDIUM);

    let refused = |w: &World| {
        w.log
            .iter()
            .filter_map(|e| match e.kind {
                EventKind::ItemTransitioned {
                    item_id,
                    from: None,
                    to: ItemState::Cancelled,
                    reason,
                    ..
                } => Some((item_id, reason)),
                _ => None,
            })
            .count()
    };
    assert_eq!(refused(&w), 1);
    assert!(decided_with(&w, Reason::QueueDraining));

    w.submit(1, Priority::MEDIUM);
    assert_eq!(refused(&w), 1);
    assert_eq!(w.snapshot.current_item(1).map(|i| i.id), Some(live));

    assert_replays(&w);
}

#[test]
fn unmet_queue_conditions_keep_a_pr_out_of_the_queue() {
    let mut w = world();
    w.submit_only(1, 0, Priority::MEDIUM);
    w.observe(1, |pr| pr.unmet_conditions = vec!["labels: ready".into()]);

    let item = w.item(1).unwrap();
    assert_eq!(item.state, ItemState::NotReady);
    assert_eq!(
        item.block_reasons,
        [BlockReason::QueueConditionsUnmet {
            conditions: vec!["labels: ready".into()]
        }]
    );

    w.observe(1, |_| {});
    assert_eq!(w.state(1), Some(ItemState::Testing));

    w.observe(1, |pr| pr.unmet_conditions = vec!["labels: ready".into()]);
    assert_eq!(w.state(1), Some(ItemState::Testing));

    assert_replays(&w);
}

#[test]
fn two_prs_merge_in_order() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    w.submit(2, Priority::MEDIUM);

    assert_eq!(w.state(1), Some(ItemState::Testing));
    assert_eq!(w.state(2), Some(ItemState::Testing));

    let branches = w.reconcile().desired.test_branches;
    assert_eq!(branches.len(), 2);
    let second = branches
        .iter()
        .find(|b| !b.predecessors.is_empty())
        .expect("PR 2 is tested on top of PR 1");

    let heads = |heads: &[Head]| -> Vec<(u64, String)> {
        heads.iter().map(|h| (h.pr_number, h.sha.clone())).collect()
    };
    assert_eq!(heads(&second.predecessors), vec![(1, head(1, 0))]);
    assert_eq!(heads(&second.members), vec![(2, head(2, 0))]);
    assert_eq!(second.name, format!("cihub-merge/pr-2/{}", second.run_id));
    assert_eq!(
        cihub_domain::run_of_test_branch(&second.name),
        Some(second.run_id)
    );

    w.assemble_all();
    w.report(2, CheckConclusion::Success);
    assert_eq!(w.state(2), Some(ItemState::TestsPassed));
    assert_eq!(w.merge_all(), 0, "PR 2 waits for PR 1");

    w.report(1, CheckConclusion::Success);
    assert_eq!(w.merge_all(), 1);
    assert_eq!(w.merge_all(), 1);
    assert!(
        w.snapshot.items.is_empty(),
        "concluded items leave the snapshot"
    );

    assert_replays(&w);
}

#[test]
fn a_culprit_fails_after_its_budget_and_its_successor_restarts() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    w.submit(2, Priority::MEDIUM);

    w.assemble_all();
    w.report(1, CheckConclusion::Failure);

    let first = w.item(1).unwrap().group_id.unwrap();
    assert_eq!(w.state(1), Some(ItemState::Testing), "the budget retries");
    assert_eq!(reason(&w, 1), Reason::FailureBudgetRetry);
    assert_eq!(w.snapshot.latest_run(first).unwrap().attempt, 2);

    w.assemble_all();
    w.report(1, CheckConclusion::Failure);
    assert!(failed_with(&w, Reason::TestRunRequiredStatusFailed));
    assert_eq!(w.state(1), None, "nothing cites the failed item any more");
    assert_eq!(w.state(2), Some(ItemState::Testing));

    let second = w.item(2).unwrap();
    assert_eq!(
        w.snapshot.groups[&second.group_id.unwrap()].predecessor_ids,
        []
    );

    assert_replays(&w);
}

#[test]
fn a_culprit_spends_the_budget_of_its_profile() {
    let mut settings = settings(|l| {
        window(2)(l);
        l.failure_budget_retries = Some(Setting::new(0));
    });
    let mut flaky = settings.clone();

    flaky.failure_budget_retries.value = 1;
    settings.profiles.insert("flaky".into(), flaky);
    let mut w = World::new(settings);
    w.submit_profile(1, "flaky");

    w.assemble_all();
    w.report(1, CheckConclusion::Failure);
    assert_eq!(
        reason(&w, 1),
        Reason::FailureBudgetRetry,
        "its profile retries"
    );

    w.assemble_all();
    w.report(1, CheckConclusion::Failure);
    assert!(failed_with(&w, Reason::TestRunRequiredStatusFailed));
    assert_replays(&w);
}

#[test]
fn a_failure_behind_a_live_predecessor_waits() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    w.submit(2, Priority::MEDIUM);

    w.assemble_all();
    w.report(2, CheckConclusion::Failure);

    assert_eq!(w.state(2), Some(ItemState::PendingFailure));

    w.report(1, CheckConclusion::Success);
    w.merge_all();

    assert_eq!(
        w.state(2),
        Some(ItemState::Testing),
        "retry once merged ahead"
    );

    assert_replays(&w);
}

#[test]
fn a_failed_predecessor_restarts_its_successor() {
    let mut w = World::new(settings(|l| {
        window(2)(l);
        l.failure_budget_retries = Some(Setting::new(0));
    }));
    w.submit(1, Priority::MEDIUM);
    w.submit(2, Priority::MEDIUM);

    w.assemble_all();
    w.report(2, CheckConclusion::Success);
    w.report(1, CheckConclusion::Failure);

    assert!(failed_with(&w, Reason::TestRunRequiredStatusFailed));
    assert_eq!(w.state(2), Some(ItemState::Testing));
    assert_eq!(
        w.log
            .iter()
            .filter(|e| matches!(
                e.kind,
                EventKind::ItemTransitioned {
                    to: ItemState::Pending,
                    reason: Reason::PrerequisiteMergeItemFailed,
                    ..
                }
            ))
            .count(),
        1
    );

    assert_replays(&w);
}

#[test]
fn cancel_ends_the_run_and_restarts_successors() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    w.submit(2, Priority::MEDIUM);

    let run = w.run(1).unwrap();
    let item = w.item(1).unwrap().id;

    w.fact(
        Actor::System,
        EventKind::ItemCancelRequested {
            item_id: item,
            by_admin: true,
        },
    );

    assert_eq!(w.state(1), None, "the cancelled item left the snapshot");
    assert!(!w.snapshot.runs.contains_key(&run));
    assert_eq!(w.state(2), Some(ItemState::Testing));
    assert!(w.log.iter().any(|e| matches!(
        e.kind,
        EventKind::RunTransitioned {
            to: RunStatus::Cancelled,
            reason: Reason::AdminRequested,
            ..
        }
    )));

    let again = EventKind::ItemCancelRequested {
        item_id: item,
        by_admin: false,
    };
    assert_eq!(w.fact(Actor::System, again), Outcome::Ignored);

    assert_replays(&w);
}

#[test]
fn pr_changes_cancel_the_item() {
    type Edit = fn(&mut common::Pr);
    let cases: [(Edit, Reason); 4] = [
        (|p| p.state = PrState::Closed, Reason::PrClosed),
        (|p| p.head_sha = head(1, 1), Reason::PrPushedTo),
        (
            |p| p.base_branch = "release".into(),
            Reason::PrBaseBranchChanged,
        ),
        (|p| p.draft = true, Reason::PrConvertedToDraft),
    ];
    for (edit, want) in cases {
        let mut w = world();
        w.submit(1, Priority::MEDIUM);

        w.observe(1, edit);

        assert!(transitioned(&w, ItemState::Cancelled, want), "{want}");
        assert_replays(&w);
    }
}

#[test]
fn a_manual_merge_restarts_dependents() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    w.submit(2, Priority::MEDIUM);

    w.observe(1, |p| p.state = PrState::Merged);

    assert!(decided_with(
        &w,
        Reason::PrerequisiteMergeItemManuallyMerged
    ));
    assert_eq!(w.state(2), Some(ItemState::Testing));

    assert_replays(&w);
}

#[test]
fn an_external_push_restarts_every_group() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    w.assemble_all();
    w.report(1, CheckConclusion::Success);

    assert_eq!(w.state(1), Some(ItemState::TestsPassed));

    w.push_target(Actor::User {
        user_id: cihub_domain::UserId::from_ulid(ulid::Ulid(1)),
    });

    assert_eq!(w.state(1), Some(ItemState::Testing));
    assert!(w.log.iter().any(|e| matches!(
        e.kind,
        EventKind::ItemTransitioned {
            from: Some(ItemState::TestsPassed),
            reason: Reason::ManualPushToTargetBranch,
            ..
        }
    )));

    assert_replays(&w);
}

fn user() -> Actor {
    Actor::User {
        user_id: cihub_domain::UserId::from_ulid(ulid::Ulid(1)),
    }
}

fn push_from(w: &mut World, before: &str, after: &str) {
    w.fact(
        user(),
        EventKind::TargetPushed {
            before: Some(before.to_owned()),
            after: after.to_owned(),
            sender_id: None,
        },
    );
}

fn merge(w: &mut World, pr_number: u64, merged_sha: &str) {
    let merges = w.reconcile().desired.merges;
    let item_id = merges
        .iter()
        .find(|m| m.pr_number == pr_number)
        .unwrap()
        .item_id;
    w.fact(
        Actor::System,
        EventKind::MergeSucceeded {
            item_id,
            merged_sha: merged_sha.into(),
        },
    );
}

#[test]
fn an_outside_push_delivered_after_the_own_push_restarts_the_groups() {
    let mut w = world();
    let base = w.snapshot.target.head.clone().unwrap().value;
    for pr in 1..=2 {
        w.submit(pr, Priority::MEDIUM);
    }
    w.assemble_all();
    for pr in 1..=2 {
        w.report(pr, CheckConclusion::Success);
    }

    merge(&mut w, 1, "own");
    push_from(&mut w, "outside", "own");
    push_from(&mut w, &base, "outside");

    assert_eq!(w.state(2), Some(ItemState::Testing));
    assert!(decided_with(&w, Reason::ManualPushToTargetBranch));
    assert_eq!(w.snapshot.target.head.clone().unwrap().value, "own");
    assert_replays(&w);
}

#[test]
fn a_late_push_of_the_queue_after_a_read_of_the_head_changes_nothing() {
    let mut w = World::new(settings(window(3)));
    let base = w.snapshot.target.head.clone().unwrap().value;
    for pr in 1..=3 {
        w.submit(pr, Priority::MEDIUM);
    }
    w.assemble_all();
    for pr in 1..=3 {
        w.report(pr, CheckConclusion::Success);
    }

    merge(&mut w, 1, "own1");
    merge(&mut w, 2, "own2");
    w.fact(
        Actor::System,
        EventKind::TargetPushed {
            before: None,
            after: "own2".into(),
            sender_id: None,
        },
    );
    push_from(&mut w, &base, "own1");
    push_from(&mut w, "own1", "own2");

    assert_eq!(w.state(3), Some(ItemState::TestsPassed));
    assert!(!decided_with(&w, Reason::ManualPushToTargetBranch));
    assert_replays(&w);
}

fn expected_head(w: &mut World, pr_number: u64) -> Option<String> {
    w.reconcile()
        .desired
        .merges
        .iter()
        .find(|m| m.pr_number == pr_number)
        .and_then(|m| m.expected_head.clone())
}

fn target_moved(w: &mut World, pr_number: u64) {
    let item_id = w.item(pr_number).unwrap().id;
    w.fact(
        Actor::Bot,
        EventKind::MergeFailed {
            item_id,
            direct: false,
            error: JobError::TargetMoved,
        },
    );
}

#[test]
fn a_merge_expects_the_base_then_the_merge_of_each_predecessor() {
    let mut w = World::new(settings(window(3)));
    let base = w.snapshot.target.head.clone().unwrap().value;
    for pr in 1..=2 {
        w.submit(pr, Priority::MEDIUM);
    }
    w.assemble_all();
    for pr in 1..=2 {
        w.report(pr, CheckConclusion::Success);
    }

    assert_eq!(expected_head(&mut w, 1), Some(base));

    merge(&mut w, 1, "m1");

    assert_eq!(expected_head(&mut w, 2), Some("m1".into()));
    assert_replays(&w);
}

/// When an outside push's webhook was lost, PR 3 passes on `m2` while the real
/// target moved to `x`; the merge job refuses it (`target_moved`), the queue
/// forgets the target, takes the next read of `x`, and tests again on `x`.
#[test]
fn a_target_that_moved_at_merge_time_restarts_the_groups_on_the_read_head() {
    let mut w = World::new(settings(window(3)));
    for pr in 1..=3 {
        w.submit(pr, Priority::MEDIUM);
    }
    w.assemble_all();
    for pr in 1..=3 {
        w.report(pr, CheckConclusion::Success);
    }
    merge(&mut w, 1, "m1");
    merge(&mut w, 2, "m2");

    assert_eq!(expected_head(&mut w, 3), Some("m2".into()));

    target_moved(&mut w, 3);
    let read = w.push_target_to(Actor::System, "x".into());
    w.reconcile();

    assert_eq!(read, Outcome::Applied);
    assert_eq!(w.snapshot.target.head.clone().unwrap().value, "x");
    assert_eq!(w.state(3), Some(ItemState::Testing));
    assert_eq!(
        w.item(3)
            .unwrap()
            .group_id
            .map(|g| w.snapshot.groups[&g].base_sha.clone()),
        Some("x".into())
    );
    assert_replays(&w);
}

#[test]
fn a_merge_advances_target_head_before_the_push_webhook_arrives() {
    let mut w = World::new(settings(window(1)));
    let base = w.snapshot.target.head.clone().unwrap().value;
    w.submit(1, Priority::MEDIUM);
    w.assemble_all();
    w.report(1, CheckConclusion::Success);

    // PR 1 merges; its push webhook has NOT arrived yet.
    merge(&mut w, 1, "m1");

    assert_eq!(w.snapshot.target.head.as_ref().unwrap().value, "m1");
    assert!(w.snapshot.target.recent_heads.contains(&base));
    assert!(w.snapshot.target.valid_bases.contains("m1"));

    // PR 2 enters and forms a group BEFORE PR 1's target.pushed webhook arrives.
    w.submit(2, Priority::MEDIUM);
    assert_eq!(w.state(2), Some(ItemState::Testing));

    let group2_id = w.item(2).unwrap().group_id.unwrap();
    let group2 = &w.snapshot.groups[&group2_id];
    assert_eq!(
        group2.base_sha, "m1",
        "next group uses merged_sha, not stale pre-merge head"
    );
    assert_eq!(group2.predecessor_ids, []);

    // When the confirming push webhook for m1 arrives later, it is applied once
    // without restarting PR 2 (preserving replay compatibility), and a duplicate
    // redelivery is ignored.
    let pushed = w.fact(
        user(),
        EventKind::TargetPushed {
            before: Some(base.clone()),
            after: "m1".into(),
            sender_id: None,
        },
    );
    assert_eq!(pushed, Outcome::Applied);
    let duplicate = w.fact(
        user(),
        EventKind::TargetPushed {
            before: Some(base),
            after: "m1".into(),
            sender_id: None,
        },
    );
    assert_eq!(duplicate, Outcome::Ignored);
    assert_eq!(w.item(2).unwrap().group_id, Some(group2_id));
    assert!(!decided_with(&w, Reason::ManualPushToTargetBranch));
    assert_replays(&w);
}

#[test]
fn bisection_after_a_merge_uses_merged_sha_before_push_webhook_arrives() {
    let mut w = World::new(settings(|l| {
        l.window_floor = Some(Setting::new(2));
        l.window_ceiling = Some(Setting::new(2));
        l.batching_enabled = Some(Setting::new(true));
        l.batching_size = Some(Setting::new(2));
        l.bisection_concurrency = Some(Setting::new(2));
    }));
    let base = w.snapshot.target.head.clone().unwrap().value;
    // PR 1 (no_batch) ahead of batch [2, 3].
    w.submit_no_batch(1);
    w.submit(2, Priority::MEDIUM);
    w.submit(3, Priority::MEDIUM);
    w.assemble_all();
    // Batch [2, 3] fails while PR 1 is still testing -> enters pending_failure.
    w.report(2, CheckConclusion::Failure);
    assert_eq!(w.state(2), Some(ItemState::PendingFailure));
    assert_eq!(w.state(3), Some(ItemState::PendingFailure));

    // PR 1 passes and merges; bisection of [2, 3] starts immediately BEFORE
    // PR 1's target.pushed webhook arrives.
    w.report(1, CheckConclusion::Success);
    merge(&mut w, 1, "m1");

    for pr in [2, 3] {
        let group_id = w.item(pr).unwrap().group_id.unwrap();
        let group = &w.snapshot.groups[&group_id];
        assert_eq!(
            group.base_sha, "m1",
            "bisection group for PR {pr} must use m1"
        );
    }

    // Late push webhook for m1 is applied once without restarting the bisection halves.
    let pushed = w.fact(
        user(),
        EventKind::TargetPushed {
            before: Some(base),
            after: "m1".into(),
            sender_id: None,
        },
    );
    assert_eq!(pushed, Outcome::Applied);
    assert!(!decided_with(&w, Reason::ManualPushToTargetBranch));
    assert_replays(&w);
}

#[test]
fn out_of_order_merge_webhooks_do_not_restart_or_move_head_back() {
    let mut w = World::new(settings(window(3)));
    let base = w.snapshot.target.head.clone().unwrap().value;
    for pr in 1..=3 {
        w.submit(pr, Priority::MEDIUM);
    }
    w.assemble_all();
    for pr in 1..=3 {
        w.report(pr, CheckConclusion::Success);
    }

    merge(&mut w, 1, "m1");
    merge(&mut w, 2, "m2");

    // Reversed merge webhooks (m2 before m1) are both ignored with zero restarts (CIH-140).
    push_from(&mut w, "m1", "m2");
    push_from(&mut w, &base, "m1");
    assert_eq!(w.state(3), Some(ItemState::TestsPassed));
    assert!(!decided_with(&w, Reason::ManualPushToTargetBranch));

    // Outside push x arrives, then a duplicate/late m2 push does NOT move head back.
    push_from(&mut w, "m2", "x");
    push_from(&mut w, "m1", "m2");
    assert_eq!(w.snapshot.target.head.as_ref().unwrap().value, "x");
    let group3 = &w.snapshot.groups[&w.item(3).unwrap().group_id.unwrap()];
    assert_eq!(group3.base_sha, "x");
    assert_replays(&w);
}

#[test]
fn a_merge_push_with_unexpected_before_invalidates_pre_merge_bases() {
    let mut w = World::new(settings(window(2)));
    for pr in 1..=2 {
        w.submit(pr, Priority::MEDIUM);
    }
    w.assemble_all();
    for pr in 1..=2 {
        w.report(pr, CheckConclusion::Success);
    }

    // PR 1 merges and advances head to "own", assuming parent was base.
    merge(&mut w, 1, "own");
    assert_eq!(w.state(2), Some(ItemState::TestsPassed));

    // Even if the webhook for "outside" itself was lost, the push webhook for
    // "own" reveals before = "outside" != base, restarting PR 2 on "own".
    push_from(&mut w, "outside", "own");
    assert_eq!(w.state(2), Some(ItemState::Testing));
    assert!(decided_with(&w, Reason::ManualPushToTargetBranch));
    let group2 = &w.snapshot.groups[&w.item(2).unwrap().group_id.unwrap()];
    assert_eq!(group2.base_sha, "own");
    assert_replays(&w);
}

#[test]
fn a_predecessor_that_landed_elsewhere_dissolves_the_group() {
    let mut w = World::new(settings(window(3)));
    for pr in 1..=2 {
        w.submit(pr, Priority::MEDIUM);
    }
    w.assemble_all();
    for pr in 1..=2 {
        w.report(pr, CheckConclusion::Success);
    }
    merge(&mut w, 1, "m1");

    // The log records PR 1 on another head than the base of the group of PR 2.
    w.snapshot
        .target
        .merge_parents
        .insert("m1".into(), "elsewhere".into());
    let plan = w.reconcile();

    assert!(plan.desired.merges.iter().all(|m| m.pr_number != 2));
    assert!(decided_with(&w, Reason::ManualPushToTargetBranch));
}

#[test]
fn a_late_push_changes_nothing() {
    let mut w = world();
    let old = w.snapshot.target.head.clone().unwrap().value;
    w.push_target(Actor::Bot);

    assert_eq!(
        w.push_target_to(Actor::System, old),
        Outcome::Ignored,
        "an old head"
    );

    let head = w.snapshot.target.head.clone().unwrap().value;
    assert_eq!(w.push_target_to(Actor::System, head), Outcome::Ignored);
}

#[test]
fn urgent_goes_in_front_of_groups_in_test() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    w.submit(2, Priority::MEDIUM);
    w.submit(3, Priority::URGENT);

    let order: Vec<u64> = w
        .snapshot
        .queue_order()
        .iter()
        .map(|i| i.pr_number)
        .collect();

    assert_eq!(order, vec![3, 1, 2]);
    assert!(decided_with(&w, Reason::SkipTheLineInterrupted));
    assert_eq!(w.state(3), Some(ItemState::Testing));

    assert_replays(&w);
}

#[test]
fn urgent_does_not_skip_an_item_whose_merge_may_be_in_flight() {
    let mut w = World::new(settings(window(1)));
    w.submit(1, Priority::MEDIUM);
    w.assemble_all();
    w.report(1, CheckConclusion::Success);
    let merges = w.reconcile().desired.merges;
    let first = merges.iter().find(|m| m.pr_number == 1).unwrap().item_id;

    w.submit(2, Priority::URGENT);

    let order: Vec<u64> = w
        .snapshot
        .queue_order()
        .iter()
        .map(|i| i.pr_number)
        .collect();
    assert_eq!(order, vec![1, 2]);
    assert_eq!(w.state(1), Some(ItemState::TestsPassed));

    w.fact(
        Actor::System,
        EventKind::MergeSucceeded {
            item_id: first,
            merged_sha: "own".into(),
        },
    );
    w.push_target_to(Actor::System, "own".into());

    assert_eq!(w.ended().get(&1), Some(&ItemState::Merged));
    assert!(decided_with(&w, Reason::MergeGraphMerge));

    w.assemble_all();
    w.report(2, CheckConclusion::Success);
    let plan = w.reconcile();

    let group = &w.snapshot.groups[&w.item(2).unwrap().group_id.unwrap()];
    assert!(plan.desired.merges.iter().any(|m| m.pr_number == 2));
    assert_eq!(group.predecessor_ids, [first]);
    assert!(w.snapshot.target.valid_bases.contains(&group.base_sha));
    assert_replays(&w);
}

#[test]
fn a_merge_outside_the_tested_path_invalidates_the_bases() {
    let mut w = World::new(settings(window(1)));
    w.submit(1, Priority::MEDIUM);
    w.submit(2, Priority::MEDIUM);
    assert_eq!(w.state(2), Some(ItemState::Pending));
    let second = w.item(2).unwrap().id;

    w.fact(
        Actor::System,
        EventKind::MergeSucceeded {
            item_id: second,
            merged_sha: "outside".into(),
        },
    );

    assert!(!w.snapshot.target.own_shas.contains("outside"));

    w.push_target_to(Actor::System, "outside".into());

    assert!(decided_with(&w, Reason::ManualMerge));
    assert!(!decided_with(&w, Reason::MergeGraphDirectMerge));
    assert_eq!(w.snapshot.target.valid_bases.len(), 1);
    assert!(decided_with(&w, Reason::ManualPushToTargetBranch));
    assert_eq!(w.state(1), Some(ItemState::Testing));
    assert_replays(&w);
}

#[test]
fn high_goes_behind_groups_in_test_and_before_medium() {
    let mut w = World::new(settings(window(1)));
    w.submit(1, Priority::MEDIUM);
    w.submit(2, Priority::MEDIUM);
    w.submit(3, Priority::HIGH);

    let order: Vec<u64> = w
        .snapshot
        .queue_order()
        .iter()
        .map(|i| i.pr_number)
        .collect();

    assert_eq!(order, vec![1, 3, 2]);

    assert_replays(&w);
}

#[test]
fn a_merge_conflict_fails_the_item() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    let run = w.run(1).unwrap();
    w.fail_assembly(run, JobError::MergeConflict);

    assert_eq!(w.state(1), None);
    assert!(failed_with(&w, Reason::StartTestRunMergeConflict));

    assert_replays(&w);
}

#[test]
fn a_silent_check_times_out() {
    let mut w = World::new(settings(|l| {
        window(1)(l);
        l.failure_budget_retries = Some(Setting::new(0));
    }));
    w.submit(1, Priority::MEDIUM);
    w.assemble_all();

    w.advance(299);
    assert_eq!(w.state(1), Some(ItemState::Testing));
    w.advance(1);
    assert!(failed_with(&w, Reason::TestRunTimeout));

    assert_replays(&w);
}

#[test]
fn a_merge_failure_fails_the_item() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    w.assemble_all();
    w.report(1, CheckConclusion::Success);

    let item_id = w.item(1).unwrap().id;
    w.fact(
        Actor::System,
        EventKind::MergeFailed {
            item_id,
            direct: false,
            error: JobError::HeadChanged,
        },
    );

    assert!(failed_with(&w, Reason::PrUpdatedAtMergeTime));
    assert_replays(&w);
}

#[test]
fn a_pr_merged_outside_the_queue_is_a_manual_merge() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    w.submit(2, Priority::MEDIUM);
    w.assemble_all();
    w.report(1, CheckConclusion::Success);
    w.report(2, CheckConclusion::Success);

    assert_eq!(w.state(2), Some(ItemState::TestsPassed));

    let item_id = w.item(1).unwrap().id;
    w.fact(
        Actor::Bot,
        EventKind::MergeFailed {
            item_id,
            direct: false,
            error: JobError::PrAlreadyMerged,
        },
    );

    let reasons: Vec<(ItemState, Reason)> = w
        .log
        .iter()
        .filter_map(|e| match e.kind {
            EventKind::ItemTransitioned { to, reason, .. } => Some((to, reason)),
            _ => None,
        })
        .collect();

    assert!(reasons.contains(&(ItemState::Merged, Reason::ManualMerge)));
    assert!(reasons.contains(&(
        ItemState::Pending,
        Reason::PrerequisiteMergeItemManuallyMerged
    )));

    assert_replays(&w);
}

#[test]
fn a_blocked_pr_stays_not_ready() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    w.observe(1, |p| p.mergeability = Mergeability::Conflict);
    assert_eq!(w.state(1), Some(ItemState::Testing));

    w.submit(2, Priority::MEDIUM);
    w.observe(2, |p| p.mergeability = Mergeability::Behind);
    w.observe(2, |p| p.mergeability = Mergeability::Conflict);

    let item = w.item(2).unwrap();
    assert_eq!(item.state, ItemState::Testing);

    let mut w = world();
    w.submit_only(5, 0, Priority::MEDIUM);
    w.observe(5, |p| p.mergeability = Mergeability::Behind);

    let item = w.item(5).unwrap();
    assert_eq!(item.state, ItemState::NotReady);
    assert_eq!(
        item.block_reasons,
        vec![cihub_domain::BlockReason::BehindBase]
    );

    w.observe(5, |_| {});
    assert_eq!(w.state(5), Some(ItemState::Testing));

    assert_replays(&w);
}

#[test]
fn a_later_submission_replaces_the_one_that_waits() {
    let mut w = world();
    let control = |c| EventKind::QueueControlRequested { control: c };
    w.fact(Actor::System, control(QueueControl::Pause));

    assert_eq!(w.submit_only(1, 0, Priority::MEDIUM), Outcome::Applied);
    assert_eq!(
        w.submit_only(1, 0, Priority::MEDIUM),
        Outcome::Ignored,
        "the same submission twice"
    );
    assert_eq!(
        w.submit_only(1, 1, Priority::MEDIUM),
        Outcome::Applied,
        "a new head"
    );
    assert_eq!(w.snapshot.requests.len(), 1, "one submission waits");

    w.fact(Actor::System, control(QueueControl::Resume));
    assert_eq!(w.item(1).unwrap().head_sha, head(1, 1));

    assert_replays(&w);
}

#[test]
fn pause_stops_decisions_and_keeps_submissions() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    let control = |c| EventKind::QueueControlRequested { control: c };
    w.fact(Actor::System, control(QueueControl::Pause));
    assert_eq!(w.snapshot.state, QueueState::Paused);
    assert_eq!(w.submit(2, Priority::MEDIUM), Outcome::Applied);
    assert_eq!(w.state(2), None, "no item in pause");

    w.assemble_all();
    let run = w.run(1).unwrap();
    assert_eq!(
        w.snapshot.runs[&run].status,
        RunStatus::Assembling,
        "no decision in pause"
    );

    assert_eq!(
        w.fact(Actor::System, control(QueueControl::Pause)),
        Outcome::Ignored
    );

    w.fact(Actor::System, control(QueueControl::Resume));
    assert_eq!(
        w.state(2),
        Some(ItemState::Testing),
        "submitted at the resume"
    );

    w.report(1, CheckConclusion::Success);
    assert_eq!(w.state(1), Some(ItemState::TestsPassed));

    w.fact(Actor::System, control(QueueControl::Drain));
    assert_eq!(w.snapshot.state, QueueState::Draining);
    assert_eq!(w.submit(3, Priority::MEDIUM), Outcome::Applied);
    assert!(decided_with(&w, Reason::QueueDraining));

    assert_replays(&w);
}

#[test]
fn a_lost_access_stops_decisions_and_keeps_submissions() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    assert_eq!(
        w.fact(Actor::System, EventKind::AccessRestored),
        Outcome::Ignored
    );

    assert_eq!(
        w.fact(Actor::System, EventKind::AccessLost),
        Outcome::Applied
    );
    assert_eq!(
        w.fact(Actor::System, EventKind::AccessLost),
        Outcome::Ignored
    );
    assert_eq!(w.snapshot.state, QueueState::Running);
    assert_eq!(w.submit(2, Priority::MEDIUM), Outcome::Applied);
    assert_eq!(w.state(2), None, "no item without the access");

    w.assemble_all();
    let run = w.run(1).unwrap();
    assert_eq!(
        w.snapshot.runs[&run].status,
        RunStatus::Assembling,
        "no decision without the access"
    );

    assert_eq!(
        w.fact(Actor::System, EventKind::AccessRestored),
        Outcome::Applied
    );
    assert_eq!(w.snapshot.runs[&run].status, RunStatus::InProgress);
    assert_eq!(
        w.state(2),
        Some(ItemState::Testing),
        "submitted at the return"
    );

    assert_replays(&w);
}

#[test]
fn the_access_comes_back_to_the_state_that_the_admin_chose() {
    use EventKind::{AccessLost as Lost, AccessRestored as Restored};
    use QueueControl::{Drain, Pause, Resume};
    let control = |c| EventKind::QueueControlRequested { control: c };
    let cases = [
        (vec![control(Pause), Lost, Restored], QueueState::Paused),
        (vec![control(Drain), Lost, Restored], QueueState::Draining),
        (vec![Lost, control(Pause), Restored], QueueState::Paused),
        (vec![Lost, control(Drain), Restored], QueueState::Draining),
        (
            vec![control(Pause), Lost, control(Resume), Restored],
            QueueState::Running,
        ),
    ];

    for (facts, expected) in cases {
        let mut w = world();

        for fact in &facts {
            w.fact(Actor::System, fact.clone());
        }

        assert_eq!(w.snapshot.state, expected, "{facts:?}");
        assert!(!w.snapshot.is_access_lost);
        assert_replays(&w);
    }
}

#[test]
fn a_resume_without_the_access_waits_for_the_access() {
    let mut w = world();
    let control = |c| EventKind::QueueControlRequested { control: c };
    w.fact(Actor::System, control(QueueControl::Pause));
    w.fact(Actor::System, EventKind::AccessLost);

    w.fact(Actor::System, control(QueueControl::Resume));
    w.submit(1, Priority::MEDIUM);

    assert_eq!(w.snapshot.state, QueueState::Running);
    assert_eq!(w.state(1), None, "no item without the access");

    w.fact(Actor::System, EventKind::AccessRestored);
    assert_eq!(w.state(1), Some(ItemState::Testing));

    assert_replays(&w);
}

#[test]
fn a_mode_switch_goes_on_when_the_access_comes_back() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    w.fact(
        Actor::System,
        EventKind::QueueSettingsChanged {
            before: QueueMode::Single,
            after: QueueMode::Parallel,
        },
    );
    assert_eq!(w.snapshot.state, QueueState::SwitchingModes);

    w.fact(Actor::System, EventKind::AccessLost);
    assert_eq!(w.snapshot.state, QueueState::SwitchingModes);

    w.fact(Actor::System, EventKind::AccessRestored);
    w.assemble_all();
    w.report(1, CheckConclusion::Success);
    w.merge_all();

    assert_eq!(w.snapshot.state, QueueState::Running);
    assert_eq!(w.snapshot.mode, QueueMode::Parallel);

    assert_replays(&w);
}

#[test]
fn a_mode_change_waits_for_an_empty_queue() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);

    w.fact(
        Actor::System,
        EventKind::QueueSettingsChanged {
            before: QueueMode::Single,
            after: QueueMode::Parallel,
        },
    );

    assert_eq!(w.snapshot.state, QueueState::SwitchingModes);

    w.assemble_all();
    w.report(1, CheckConclusion::Success);
    w.merge_all();

    assert_eq!(w.snapshot.state, QueueState::Running);
    assert_eq!(w.snapshot.mode, QueueMode::Parallel);

    assert_replays(&w);
}

#[test]
fn disjoint_targets_are_tested_in_parallel_lanes() {
    let mut w = World::new(settings(|l| {
        window(3)(l);
        l.mode = Some(Setting::new(QueueMode::Parallel));
    }));

    for (pr, target) in [(1, "//a"), (2, "//b"), (3, "//a")] {
        w.submit(pr, Priority::MEDIUM);
        w.fact(
            Actor::System,
            EventKind::TargetsReceived {
                pr_number: pr,
                head_sha: head(pr, 0),
                targets: cihub_domain::ImpactedTargets::Targets([target.into()].into()),
            },
        );
    }

    let preds = |w: &World, pr| {
        let group = w.item(pr).unwrap().group_id.unwrap();
        w.snapshot.groups[&group].predecessor_ids.len()
    };

    assert_eq!(preds(&w, 1), 0);
    assert_eq!(preds(&w, 2), 0, "PR 2 is in another lane");
    assert_eq!(preds(&w, 3), 1, "PR 3 is behind PR 1");

    assert_replays(&w);
}

#[test]
fn restart_request_restarts_the_tests() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    let item_id = w.item(1).unwrap().id;
    let first = w.run(1).unwrap();

    w.fact(
        Actor::System,
        EventKind::ItemRestartRequested {
            item_id,
            by_api: true,
        },
    );

    assert_eq!(w.state(1), Some(ItemState::Testing));
    assert_ne!(w.run(1), Some(first));
    assert!(w.log.iter().any(|e| matches!(
        e.kind,
        EventKind::RunTransitioned {
            to: RunStatus::Interrupted,
            reason: Reason::TestsRestartedByApiRequest,
            ..
        }
    )));

    assert_replays(&w);
}

#[test]
fn decisions_cite_their_cause() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);

    let submitted = w
        .log
        .iter()
        .find(|e| matches!(e.kind, EventKind::ItemSubmitted { .. }));
    let created = w
        .log
        .iter()
        .find(|e| matches!(e.kind, EventKind::ItemTransitioned { from: None, .. }));

    assert_eq!(created.unwrap().cause_id, Some(submitted.unwrap().id));
    assert!(w.snapshot.requests.is_empty());
}

#[test]
fn check_finds_a_damaged_snapshot() {
    use cihub_mq_core::{Violation, check};
    let has = |violations: &[Violation], f: fn(&Violation) -> bool| violations.iter().any(f);

    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    w.submit(2, Priority::MEDIUM);
    let first = w.item(1).unwrap().clone();
    let second = w.item(2).unwrap().id;

    let mut s = w.snapshot.clone();
    s.runs.get_mut(&w.run(1).unwrap()).unwrap().status = RunStatus::Interrupted;
    s.items.get_mut(&second).unwrap().state = ItemState::TestsPassed;
    s.items.get_mut(&first.id).unwrap().position = Some(i64::MAX);
    let copy = cihub_domain::Item {
        id: cihub_domain::ItemId::from_ulid(ulid::Ulid(99)),
        ..first.clone()
    };
    s.items.insert(copy.id, copy);

    let violations = check(&s, &w.settings);
    assert!(violations.contains(&Violation::TestingWithoutRun { item_id: first.id }));
    assert!(violations.contains(&Violation::PassedWithoutRun { item_id: second }));
    assert!(violations.contains(&Violation::SeveralCurrent { pr_number: 1 }));
    assert!(has(&violations, |v| matches!(
        v,
        Violation::StateMismatch { .. }
    )));
    assert!(has(&violations, |v| matches!(
        v,
        Violation::PredecessorOutOfOrder { .. }
    )));

    let violations = check(&w.snapshot, &settings(window(1)));
    assert_eq!(
        violations,
        vec![Violation::WindowExceeded {
            runs: 2,
            ceiling: 1
        }]
    );

    w.assemble_all();
    w.report(1, CheckConclusion::Success);

    let mut s = w.snapshot.clone();
    s.target.valid_bases.clear();
    let item_id = w.item(1).unwrap().id;
    assert!(check(&s, &w.settings).contains(&Violation::PassedOnStaleBase { item_id }));
}

/// Submits the PR `pr`, seen behind its base: it stays `not_ready`.
fn submit_behind(w: &mut World, pr: u64) {
    w.submit_only(pr, 0, Priority::MEDIUM);
    w.observe(pr, |p| p.mergeability = Mergeability::Behind);
    assert_eq!(w.state(pr), Some(ItemState::NotReady));
}

#[test]
fn a_not_ready_item_times_out() {
    let mut w = world();
    submit_behind(&mut w, 1);
    let timeout = i64::from(w.settings.not_ready_timeout_hours.value) * 60;
    w.advance(timeout - 1);
    assert_eq!(w.state(1), Some(ItemState::NotReady));

    w.advance(1);
    assert_eq!(w.state(1), None, "a cancelled item leaves the snapshot");

    let timed_out = w.log.last().unwrap();
    assert!(matches!(
        timed_out.kind,
        EventKind::ItemTransitioned {
            to: ItemState::Cancelled,
            reason: Reason::NotReadyTimeoutExpired,
            ..
        }
    ));
    assert_eq!(timed_out.cause_id, None, "the clock decided");

    assert_replays(&w);
}

#[test]
fn a_not_ready_pr_is_read_less_and_less_often() {
    let mut w = world();
    submit_behind(&mut w, 1);

    let submitted = w.item(1).unwrap().submitted_at;
    let minute = submitted
        .replace_second(0)
        .unwrap()
        .replace_nanosecond(0)
        .unwrap();
    let at = |minutes| minute + time::Duration::minutes(minutes);

    let plan = w.reconcile();
    assert!(plan.desired.observe.is_empty(), "just read");
    assert_eq!(plan.wake_at, Some(at(1)));

    w.advance(1);
    let plan = w.reconcile();

    let read = Read {
        pr_number: 1,
        point: at(1),
    };

    assert_eq!(plan.desired.observe, vec![read]);
    assert!(plan.wake_at < Some(at(7)), "{:?}", plan.wake_at);

    w.observe(1, |p| p.mergeability = Mergeability::Behind);
    assert_eq!(w.reconcile().desired.observe, vec![read]);

    w.advance(60);
    let plan = w.reconcile();
    assert_eq!(plan.desired.observe[0].point, at(60));

    w.observe(1, |p| p.mergeability = Mergeability::Unknown);
    let plan = w.reconcile();
    assert_eq!(plan.desired.observe, []);
    assert_eq!(plan.wake_at, Some(at(62)));

    assert_replays(&w);
}

#[test]
fn every_live_pr_is_read_every_15_minutes() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    assert_eq!(w.state(1), Some(ItemState::Testing));

    let submitted = w.item(1).unwrap().submitted_at;
    let minute = submitted.replace_second(0).unwrap();

    w.advance(30);
    let plan = w.reconcile();

    assert_eq!(
        plan.desired.observe,
        vec![Read {
            pr_number: 1,
            point: minute + time::Duration::minutes(30),
        }]
    );
}

#[test]
fn a_silent_run_has_its_checks_read_every_10_minutes() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    let run_id = w.run(1).unwrap();
    let started = w.snapshot.runs[&run_id].started_at;
    w.assemble_all();

    assert!(w.reconcile().desired.check_reads.is_empty(), "just started");

    w.advance(10);
    let plan = w.reconcile();
    let read = CheckRead {
        run_id,
        test_sha: format!("test-{run_id}"),
        test_branch: w.snapshot.runs[&run_id].test_branch.clone(),
        point: started + time::Duration::minutes(10),
    };

    assert_eq!(plan.desired.check_reads, vec![read.clone()]);

    w.fact(
        Actor::System,
        EventKind::CheckObserved {
            test_sha: format!("test-{run_id}"),
            check: CheckReport {
                name: "lint".into(),
                kind: CheckKind::Check,
                status: CheckStatus::InProgress,
                conclusion: None,
                details_url: None,
                started_at: None,
                completed_at: None,
            },
        },
    );

    let reported = w.now;
    assert_eq!(w.reconcile().desired.check_reads, []);

    w.advance(25);
    let plan = w.reconcile();

    assert_eq!(
        plan.desired.check_reads,
        vec![CheckRead {
            point: reported + time::Duration::minutes(20),
            ..read
        }]
    );

    assert_replays(&w);
}

/// A check goes `queued`, `in_progress`, `completed`; a `queued` or an
/// `in_progress` delivered late does not take it back, and a rerun after its
/// end does.
#[test]
fn a_check_goes_back_only_for_a_rerun() {
    let mut w = world();
    w.submit(1, Priority::MEDIUM);
    let run_id = w.run(1).unwrap();
    w.assemble_all();
    let start = w.now;
    let lint = |status, started: i64| CheckReport {
        name: "lint".into(),
        kind: CheckKind::Check,
        status,
        conclusion: (status == CheckStatus::Completed).then_some(CheckConclusion::Failure),
        details_url: None,
        started_at: Some(start + time::Duration::minutes(started)),
        completed_at: (status == CheckStatus::Completed)
            .then(|| start + time::Duration::minutes(5)),
    };
    let mut report = |check| {
        w.fact(
            Actor::System,
            EventKind::CheckObserved {
                test_sha: format!("test-{run_id}"),
                check,
            },
        )
    };

    assert_eq!(report(lint(CheckStatus::Queued, 0)), Outcome::Applied);
    assert_eq!(report(lint(CheckStatus::InProgress, 1)), Outcome::Applied);
    assert_eq!(report(lint(CheckStatus::Queued, 0)), Outcome::Ignored);
    assert_eq!(report(lint(CheckStatus::Completed, 1)), Outcome::Applied);
    assert_eq!(report(lint(CheckStatus::InProgress, 1)), Outcome::Ignored);
    assert_eq!(report(lint(CheckStatus::Queued, 6)), Outcome::Applied);

    let key = ("lint".to_owned(), CheckKind::Check);
    assert_eq!(
        w.snapshot.checks[&run_id][&key].value.status,
        CheckStatus::Queued
    );
    assert_replays(&w);
}

#[test]
fn a_busy_queue_reads_its_target_head_every_5_minutes() {
    let mut w = world();
    let pushed = w.snapshot.target.head.as_ref().unwrap().observed_at;

    w.advance(30);
    let plan = w.reconcile();

    assert_eq!(plan.desired.target_read, None, "nothing to do");
    assert_eq!(plan.wake_at, None);

    w.submit(1, Priority::MEDIUM);
    let plan = w.reconcile();

    assert_eq!(
        plan.desired.target_read,
        Some(pushed + time::Duration::minutes(30))
    );

    let timeout = time::Duration::minutes(i64::from(w.settings.testing_timeout_minutes.value));
    assert!(plan.wake_at < Some(w.now + timeout));

    let mut w = World::new(w.settings.clone());
    w.snapshot.target = cihub_mq_core::TargetBranch::default();
    w.initial = w.snapshot.clone();
    w.log.clear();
    w.submit(1, Priority::MEDIUM);

    let now = w.now;
    let minute = now
        .replace_second(0)
        .unwrap()
        .replace_nanosecond(0)
        .unwrap();

    assert_eq!(w.reconcile().desired.target_read, Some(minute));
}

#[test]
fn fail_fast_on_any_check_failure_evicts_before_rollup_finishes() {
    let mut settings = world().settings;
    settings.fail_fast_on_any_check_failure.value = true;
    settings.failure_budget_retries.value = 0;

    let mut w = World::new(settings);
    w.submit(1, Priority::MEDIUM);
    let run = w.run(1).unwrap();
    w.assemble(run);
    let sha = format!("test-{run}");

    let report = |name: &str, conclusion: CheckConclusion| EventKind::CheckObserved {
        test_sha: sha.clone(),
        check: CheckReport {
            name: name.into(),
            kind: CheckKind::Check,
            status: CheckStatus::Completed,
            conclusion: Some(conclusion),
            details_url: None,
            started_at: None,
            completed_at: None,
        },
    };

    // Neutral/skipped non-required checks do not trip fail-fast.
    w.fact(
        Actor::System,
        report("Greptile Security", CheckConclusion::Neutral),
    );
    w.fact(
        Actor::System,
        report("Web compiles", CheckConclusion::Skipped),
    );
    assert_eq!(w.snapshot.runs[&run].status, RunStatus::InProgress);

    // Any non-required check concluding Failure fails the run immediately and names it.
    w.fact(
        Actor::System,
        report("Firmware contract tests", CheckConclusion::Failure),
    );
    let failed_event = w.log.iter().rev().find_map(|e| match &e.kind {
        EventKind::RunTransitioned {
            run_id,
            to: RunStatus::Failed,
            failure_causing_statuses,
            ..
        } if *run_id == run => Some(failure_causing_statuses.clone()),
        _ => None,
    });
    assert_eq!(
        failed_event,
        Some(vec!["Firmware contract tests".to_owned()])
    );
    assert_eq!(w.ended().get(&1), Some(&ItemState::Failed));
    assert_replays(&w);
}

#[test]
fn fail_fast_on_any_check_failure_evicts_on_status_error() {
    let mut settings = world().settings;
    settings.fail_fast_on_any_check_failure.value = true;
    settings.failure_budget_retries.value = 0;

    let mut w = World::new(settings);
    w.submit(1, Priority::MEDIUM);
    let run = w.run(1).unwrap();
    w.assemble(run);
    let sha = format!("test-{run}");

    w.fact(
        Actor::System,
        EventKind::CheckObserved {
            test_sha: sha,
            check: CheckReport {
                name: "External status".into(),
                kind: CheckKind::Status,
                status: CheckStatus::Completed,
                conclusion: Some(CheckConclusion::Error),
                details_url: None,
                started_at: None,
                completed_at: None,
            },
        },
    );
    assert_eq!(w.ended().get(&1), Some(&ItemState::Failed));
    assert_replays(&w);
}
