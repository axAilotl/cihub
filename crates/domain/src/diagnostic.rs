//! The evidence exchanged with the repository's trusted diagnostic workflow.

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::{CheckKind, EventId, ItemId, RunId};

/// Identifies the failed execution even if another run tests the same commit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailureBinding {
    /// The candidate and its submission.
    pub run_id: RunId,
    /// The queued submission of the PR.
    pub item_id: ItemId,
    /// Unique branch of the candidate run, for SCM execution lookup.
    pub candidate_branch: String,
    /// Immutable submitted head.
    pub submitted_head: String,
    /// Commit tested by the candidate.
    pub test_sha: String,
    /// Target commit used during assembly.
    pub base_sha: String,
    /// Exact failed job or status name.
    pub check: String,
    /// Distinguishes checks and statuses that share a name.
    pub check_kind: CheckKind,
    /// Required check names frozen by assembly.
    pub required_checks: Vec<String>,
    /// Identifies the observed execution of this check.
    pub observation_id: EventId,
    /// Locator of the original execution, if supplied by the SCM.
    pub details_url: Option<String>,
}

/// Work a protected workflow may perform.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DiagnosticAction {
    /// Read evidence of the original execution without executing candidate code.
    Inspect,
    /// Execute the smallest selection on the bound base commit.
    Replay {
        /// Stable test selection reported during inspection.
        selection: String,
        /// Digest of the original failing assertion.
        fingerprint: String,
    },
    /// Execute the bound check on the candidate commit with runner exclusion.
    Retry {
        /// Execution host that must be excluded.
        exclude_runner: String,
    },
}

/// One immutable dispatch, echoed in full in the receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiagnosticRequest {
    /// Queue and concurrency slot to serialize in the external workflow.
    pub queue_id: crate::QueueId,
    /// One-based slot within the queue's diagnostic concurrency limit.
    pub slot: u32,
    /// Failed candidate execution.
    pub binding: FailureBinding,
    /// Inspection, replay or isolated retry.
    pub action: DiagnosticAction,
    /// Attempt within the action, starting at one.
    pub attempt: u32,
    /// Absolute deadline shared by every action for the binding.
    #[serde(with = "time::serde::rfc3339")]
    pub deadline: OffsetDateTime,
}

/// Evidence a trusted workflow established for the requested selection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DiagnosticOutcome {
    /// All tests of the requested check passed.
    Passed {
        /// Check names actually executed and passed.
        checks: Vec<String>,
    },
    /// Stable identity of the failed assertion.
    Assertion {
        /// Smallest independently executable test selection.
        selection: String,
        /// SHA-256 of the normalized assertion identity and failure.
        fingerprint: String,
    },
    /// The runner service confirmed the execution host was lost.
    RunnerLost,
    /// The runner service confirmed startup failed before test execution.
    StartupFailure,
    /// An authorized owner explicitly cancelled this execution.
    OwnerCancelled,
    /// Evidence was unavailable or inconclusive.
    Unknown,
}

/// An authenticated workflow's terminal report for a dispatch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiagnosticReceipt {
    /// The exact outstanding dispatch.
    pub request: DiagnosticRequest,
    /// Actual checked-out commit (original execution commit for inspection).
    pub executed_sha: String,
    /// Canonical positive decimal runner ID of the reported execution.
    /// May be empty for a proven owner cancellation before runner allocation.
    pub runner_id: String,
    /// Evidence read or observed by the workflow.
    pub outcome: DiagnosticOutcome,
}
