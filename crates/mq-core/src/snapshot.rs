//! State of one queue, as `apply` builds it from the log. It serializes to
//! JSON for the snapshots of the log.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use cihub_domain::{
    CheckKind, CheckObservation, CheckReport, EventId, GroupId, ImpactedTargets, Item, ItemId,
    ItemState, JobError, Mergeability, OrgId, PrState, Priority, QueueControl, QueueId, QueueMode,
    QueueState, ReviewDecision, RunId, RunStatus, SubmittedVia, TestGroup, TestRun,
};

/// An observation with the fact that produced it, so that a decision can
/// cite its cause.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Observed<T> {
    pub value: T,
    pub fact_id: EventId,
    /// The time of the fact.
    #[serde(with = "time::serde::rfc3339")]
    pub observed_at: OffsetDateTime,
}

/// The last state of a PR that the SCM gave.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrObservation {
    pub url: String,
    pub state: PrState,
    pub head_sha: String,
    pub base_branch: String,
    pub draft: bool,
    pub labels: BTreeSet<String>,
    pub mergeability: Mergeability,
    pub review_decision: ReviewDecision,
    pub checks: Vec<CheckReport>,
    pub unmet_conditions: Vec<String>,
    pub required_checks: Vec<String>,
}

/// The impacted targets uploaded for one head of a PR.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetsUpload {
    pub head_sha: String,
    pub targets: ImpactedTargets,
}

/// Number of past heads of the target branch kept to recognise a late push.
pub(crate) const RECENT_HEADS: usize = 50;

/// What CIHub knows of the target branch.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetBranch {
    pub head: Option<Observed<String>>,
    /// Heads that a live group may use as `base_sha`: the head after the
    /// last push from outside the queue, and the heads that the queue merges
    /// made since.
    pub valid_bases: BTreeSet<String>,
    /// Past heads, the latest last.
    pub recent_heads: VecDeque<String>,
    /// SHAs that merge jobs reported and that no push has shown yet.
    pub own_shas: BTreeSet<String>,
    /// The head on which each merge of a run landed, by its `merged_sha`:
    /// the merge job checked that head before it merged.
    // A snapshot that a reconciliation wrote before this field has none.
    #[serde(default)]
    pub merge_parents: BTreeMap<String, String>,
}

/// A fact that waits for a decision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Request {
    Submit {
        pr_number: u64,
        head_sha: String,
        priority: Priority,
        no_batch: bool,
        submitted_via: SubmittedVia,
        profile: Option<String>,
    },
    Cancel {
        item_id: ItemId,
        by_admin: bool,
    },
    Restart {
        item_id: ItemId,
        by_api: bool,
    },
    Assembled {
        run_id: RunId,
    },
    AssemblyFailed {
        run_id: RunId,
        error: JobError,
    },
    MergeSucceeded {
        item_id: ItemId,
        merged_sha: String,
    },
    MergeFailed {
        item_id: ItemId,
        direct: bool,
        error: JobError,
    },
    Control(QueueControl),
}

/// What a decision acts on, to keep its cause.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum Subject {
    Item(ItemId),
    Group(GroupId),
    Run(RunId),
}

/// Replayable state of one candidate investigation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diagnostic {
    pub request: cihub_domain::DiagnosticRequest,
    pub receipt: Option<Observed<cihub_domain::DiagnosticReceipt>>,
}

/// The state of a queue. Concluded entities leave it when no live group
/// cites them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub org_id: OrgId,
    pub queue_id: QueueId,
    pub target_branch: String,
    /// A lost access leaves it as it is.
    pub state: QueueState,
    // A snapshot that a reconciliation wrote before this field has none.
    #[serde(default)]
    pub is_access_lost: bool,
    /// The mode in force.
    pub mode: QueueMode,
    /// The mode of the settings; it comes into force after `switching_modes`.
    pub requested_mode: QueueMode,
    pub window: Option<u32>,
    pub events_applied: u64,
    /// Latest diagnostic dispatch and its first correlated receipt, by run.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub diagnostics: BTreeMap<RunId, Diagnostic>,
    /// Submissions that consumed their one alternate-runner attempt.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub retried_items: BTreeSet<ItemId>,
    /// Incident notifications already emitted for this queue.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub incident_bases: BTreeSet<String>,
    pub target: TargetBranch,
    pub items: BTreeMap<ItemId, Item>,
    pub groups: BTreeMap<GroupId, TestGroup>,
    pub runs: BTreeMap<RunId, TestRun>,
    #[serde(with = "checks")]
    pub checks: BTreeMap<RunId, BTreeMap<(String, CheckKind), Observed<CheckObservation>>>,
    pub prs: BTreeMap<u64, Observed<PrObservation>>,
    pub targets: BTreeMap<u64, Observed<TargetsUpload>>,
    pub requests: BTreeMap<EventId, Request>,
    /// The fact that caused the last decision on each subject.
    #[serde(with = "pairs")]
    pub causes: BTreeMap<Subject, EventId>,
}

/// A map whose key is not a string, as a list of pairs: a JSON object has
/// only string keys.
mod pairs {
    use std::collections::BTreeMap;

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<K: Serialize, V: Serialize, S: Serializer>(
        map: &BTreeMap<K, V>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(map)
    }

    pub(super) fn deserialize<'de, K, V, D>(deserializer: D) -> Result<BTreeMap<K, V>, D::Error>
    where
        K: Deserialize<'de> + Ord,
        V: Deserialize<'de>,
        D: Deserializer<'de>,
    {
        Ok(Vec::<(K, V)>::deserialize(deserializer)?
            .into_iter()
            .collect())
    }
}

/// The checks of each run; the checks of a run are keyed by name and kind.
mod checks {
    use std::collections::BTreeMap;

    use cihub_domain::{CheckKind, CheckObservation, RunId};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use super::Observed;

    type Checks = BTreeMap<RunId, BTreeMap<(String, CheckKind), Observed<CheckObservation>>>;
    type Pairs = Vec<((String, CheckKind), Observed<CheckObservation>)>;

    pub(super) fn serialize<S: Serializer>(
        checks: &Checks,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let runs: BTreeMap<&RunId, Vec<_>> = checks
            .iter()
            .map(|(run, checks)| (run, checks.iter().collect()))
            .collect();
        runs.serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Checks, D::Error> {
        let runs = BTreeMap::<RunId, Pairs>::deserialize(deserializer)?;
        Ok(runs
            .into_iter()
            .map(|(run, checks)| (run, checks.into_iter().collect()))
            .collect())
    }
}

impl Snapshot {
    /// An empty queue in `running`.
    pub fn new(org_id: OrgId, queue_id: QueueId, target_branch: String, mode: QueueMode) -> Self {
        Self {
            org_id,
            queue_id,
            target_branch,
            state: QueueState::Running,
            is_access_lost: false,
            mode,
            requested_mode: mode,
            window: None,
            events_applied: 0,
            diagnostics: BTreeMap::new(),
            retried_items: BTreeSet::new(),
            incident_bases: BTreeSet::new(),
            target: TargetBranch::default(),
            items: BTreeMap::new(),
            groups: BTreeMap::new(),
            runs: BTreeMap::new(),
            checks: BTreeMap::new(),
            prs: BTreeMap::new(),
            targets: BTreeMap::new(),
            requests: BTreeMap::new(),
            causes: BTreeMap::new(),
        }
    }

    /// The queue decides only the requests on itself, and merges nothing.
    pub fn is_stopped(&self) -> bool {
        self.state == QueueState::Paused || self.is_access_lost
    }

    /// Admitted items that are not concluded, in queue order.
    pub fn queue_order(&self) -> Vec<&Item> {
        let mut items: Vec<_> = self
            .items
            .values()
            .filter(|i| i.position.is_some() && !i.state.is_terminal())
            .collect();
        items.sort_by_key(|i| i.position);
        items
    }

    /// The head on which the next merge of `group` must land, up to `member`:
    /// its base, then the merge of each predecessor and of each member ahead
    /// of `member`, in their order, each on the head before it. `None` when
    /// one of them landed elsewhere: a commit came in between that the run did
    /// not test (`specs/tla/MergeGuard.tla`).
    pub fn expected_head(&self, group: &TestGroup, member: ItemId) -> Option<String> {
        let ahead = group.item_ids.iter().take_while(|id| **id != member);
        let mut head = group.base_sha.clone();

        for id in group.predecessor_ids.iter().chain(ahead) {
            let Some(merged_sha) = self
                .items
                .get(id)
                .filter(|i| i.state == ItemState::Merged)
                .and_then(|i| i.merged_sha.clone())
            else {
                break;
            };
            if self.target.merge_parents.get(&merged_sha) != Some(&head) {
                return None;
            }
            head = merged_sha;
        }

        Some(head)
    }

    /// The item that a direct merge may merge: the first of the queue,
    /// `pending`, with no live group and no direct merge tried. `apply` uses it
    /// to tell the push of a direct merge from the push of any other `pending`
    /// item.
    pub fn direct_merge_candidate(&self) -> Option<&Item> {
        if self.live_groups().next().is_some() {
            return None;
        }

        let first = *self.queue_order().first()?;
        (first.state == ItemState::Pending && !first.direct_merge_tried).then_some(first)
    }

    /// The live item of a PR.
    pub fn current_item(&self, pr_number: u64) -> Option<&Item> {
        self.items
            .values()
            .find(|i| i.pr_number == pr_number && i.is_current && !i.state.is_terminal())
    }

    /// The live items whose PR CIHub reads.
    pub fn live_items(&self) -> impl Iterator<Item = &Item> {
        self.items
            .values()
            .filter(|i| i.is_current && !i.state.is_terminal())
    }

    /// Whether the queue follows the PR: it has a live item or a pending
    /// submission.
    pub fn is_tracked(&self, pr_number: u64) -> bool {
        self.current_item(pr_number).is_some()
            || self
                .requests
                .values()
                .any(|r| matches!(r, Request::Submit { pr_number: n, .. } if *n == pr_number))
    }

    /// Whether the PR is the draft PR of a run: the queue's own.
    pub fn is_draft_pr_of_run(&self, pr_number: u64) -> bool {
        self.runs
            .values()
            .any(|r| r.draft_pr_number == Some(pr_number))
    }

    pub fn live_groups(&self) -> impl Iterator<Item = &TestGroup> {
        self.groups.values().filter(|g| !g.state.is_terminal())
    }

    /// The run of a group with the highest attempt.
    pub fn latest_run(&self, group_id: GroupId) -> Option<&TestRun> {
        self.runs
            .values()
            .filter(|r| r.group_id == group_id)
            .max_by_key(|r| r.attempt)
    }

    pub fn live_run(&self, group_id: GroupId) -> Option<&TestRun> {
        self.latest_run(group_id)
            .filter(|r| matches!(r.status, RunStatus::Assembling | RunStatus::InProgress))
    }

    /// The live run that tests the commit `test_sha`.
    pub fn live_run_of_test_sha(&self, test_sha: &str) -> Option<&TestRun> {
        self.runs
            .values()
            .find(|r| !r.status.is_terminal() && r.test_sha.as_deref() == Some(test_sha))
    }

    pub fn runs_in_progress(&self) -> impl Iterator<Item = &TestRun> {
        self.runs
            .values()
            .filter(|r| r.status == RunStatus::InProgress)
    }

    pub fn cause(&self, subject: Subject) -> Option<EventId> {
        self.causes.get(&subject).copied()
    }
}
