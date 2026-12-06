//! The merge queue module: the log of each queue in Postgres, its projections
//! (`queue_items`, `test_groups`, `test_runs`, `check_observations`), its
//! snapshots and their replay; the scheduler that reconciles each queue; and the
//! jobs that read the SCM for it, build its test branches, merge its PRs, show
//! their state on each PR and repair what a lost webhook leaves. The decisions
//! come from `cihub-mq-core`; this crate writes them. The scheduler does not call
//! the SCM: the jobs do, and give their facts back through `queue_inbox`.

mod admission;
mod api;
mod assembly;
mod command;
mod conditions_status;
mod config;
mod diagnostic;
mod jobs;
mod log;
mod merge;
mod projection;
mod repair;
mod repo_setup;
mod scheduler;
mod surfaces;
mod target;
mod wording;

use std::sync::Arc;

use cihub_platform::{LoopError, Module, Subscription};
use cihub_scm::Scm;
use cihub_store::PgPool;
use time::OffsetDateTime;

pub use config::request_queue_setups;
pub use jobs::{REFRESH_PRS, conditions_status_context, queue_status_context};
pub use log::{QueueLog, SNAPSHOT_EVERY, rebuild};
pub use repair::sync_queue;
pub use repo_setup::{READ_REPO_SETUP, RepoSetupSweep, request_repo_setups};
pub use scheduler::{
    INBOX_PER_RECONCILIATION, Reconciler, Translate, pass_connection_deliveries, wake_live_queues,
    wake_uncovered,
};

use crate::assembly::{ASSEMBLE_TEST_BRANCH, CANCEL_TEST_BRANCH_RUNS, CLEANUP_TEST_BRANCH};
use crate::command::PR_COMMAND;
use crate::conditions_status::{OBSERVE_OPEN_PRS, OBSERVE_PR, PUBLISH_CONDITIONS};
use crate::config::{LOAD_CONFIG, READ_SETUP};
use crate::jobs::SUBMIT_PR;
use crate::merge::MERGE_PR;
use crate::repair::{REFRESH_CHECKS, REFRESH_TARGET};
use crate::scheduler::run_scheduler;
use crate::surfaces::{PUBLISH_SURFACES, WELCOME_PR};

#[derive(Debug, thiserror::Error)]
pub enum MergeQueueError {
    #[error("query failed")]
    Query(#[from] sqlx::Error),
    #[error("store failed")]
    Store(#[from] cihub_store::StoreError),
    #[error("transport failed")]
    Platform(#[from] cihub_platform::PlatformError),
    #[error("the settings of the queue are not valid")]
    Settings(#[from] cihub_config::ConfigError),
    #[error(transparent)]
    Scm(#[from] cihub_scm::ScmError),
    #[error(transparent)]
    Payload(serde_json::Error),
    #[error(transparent)]
    Conditions(#[from] cihub_conditions::EvalError),
    #[error(transparent)]
    Parse(Box<dyn std::error::Error + Send + Sync>),
    #[error("{0}")]
    Job(String),
    #[error("queue {0} does not exist")]
    UnknownQueue(cihub_domain::QueueId),
    #[error("repository {0} does not exist")]
    UnknownRepo(cihub_domain::RepoId),
    #[error("row {id} does not match the identifiers of cihub-domain")]
    ReadQueue {
        id: String,
        #[source]
        source: cihub_domain::IdParseError,
    },
    #[error("event {event_id} does not fit the snapshot of its queue")]
    Apply {
        event_id: cihub_domain::EventId,
        #[source]
        source: cihub_mq_core::ApplyError,
    },
    #[error("plan failed")]
    Plan(#[from] cihub_mq_core::PlanError),
    #[error("the log of queue {queue} has no event after {after}: its old events are gone")]
    LogGap {
        queue: cihub_domain::QueueId,
        after: i64,
    },
    #[error("the replay ignores event {0}, which the log keeps")]
    ReplayIgnored(cihub_domain::EventId),
    #[error("the projections do not match event {0}")]
    Projection(cihub_domain::EventId),
    #[error("cannot serialize or read a snapshot")]
    Snapshot(#[source] serde_json::Error),
    #[error("event {id} does not match the events of cihub-domain")]
    ReadEvent {
        id: String,
        #[source]
        source: serde_json::Error,
    },
}

/// Reads `text`, a column of the row `row`, as an identifier of
/// `cihub-domain`.
fn parse_id<T>(text: &str, row: impl std::fmt::Display) -> Result<T, MergeQueueError>
where
    T: std::str::FromStr<Err = cihub_domain::IdParseError>,
{
    text.parse().map_err(|source| MergeQueueError::ReadQueue {
        id: row.to_string(),
        source,
    })
}

/// The clock of the process, as the module receives it.
pub type Clock = Arc<dyn Fn() -> OffsetDateTime + Send + Sync>;

/// Runs the jobs of `job_type` with `run`, an `async fn(&PgPool, &dyn Scm,
/// &Job, OffsetDateTime) -> Result<(), Failure>`. A macro: a generic
/// function would need a helper trait to name the future of an `async fn`
/// that borrows its arguments.
macro_rules! register {
    ($executors:expr, $scm:expr, $job_type:expr, $run:path) => {{
        let scm = Arc::clone(&$scm);
        $executors.register($job_type, move |pool, job, now| {
            let scm = Arc::clone(&scm);
            async move { jobs::outcome($run(&pool, scm.as_ref(), &job, now).await) }
        });
    }};
}

/// The part of the API document that the routes of the queues give.
pub fn openapi() -> utoipa::openapi::OpenApi {
    api::openapi()
}

/// The merge queue module: the executors of its jobs, which call `scm`, and its
/// scheduler loop, which runs as `owner` and links the PRs to `dashboard_url`,
/// the address of the dashboard.
pub fn module(
    pool: PgPool,
    scm: Arc<dyn Scm>,
    translate: Translate,
    owner: String,
    clock: Clock,
    dashboard_url: Option<String>,
) -> Module {
    let reconciler = Reconciler {
        translate,
        dashboard_url,
    };
    Module {
        api: api::api(pool.clone(), clock.clone(), Arc::clone(&scm)),
        executors: Box::new(move |executors| {
            register!(executors, scm, diagnostic::DISPATCH, diagnostic::dispatch);
            register!(executors, scm, REFRESH_PRS, jobs::refresh);
            register!(executors, scm, SUBMIT_PR, jobs::submit_pr);
            register!(executors, scm, ASSEMBLE_TEST_BRANCH, assembly::assemble_run);
            register!(
                executors,
                scm,
                CANCEL_TEST_BRANCH_RUNS,
                assembly::cancel_run_workflows
            );
            register!(executors, scm, CLEANUP_TEST_BRANCH, assembly::cleanup_run);
            register!(executors, scm, MERGE_PR, merge::merge_pr);
            register!(executors, scm, REFRESH_CHECKS, repair::read_checks);
            register!(executors, scm, REFRESH_TARGET, repair::read_target);
            register!(executors, scm, LOAD_CONFIG, config::load);
            register!(executors, scm, READ_SETUP, config::read_setup);
            register!(executors, scm, READ_REPO_SETUP, repo_setup::read_repo_setup);
            register!(executors, scm, PR_COMMAND, command::run_pr_command);
            register!(executors, scm, WELCOME_PR, surfaces::post_welcome);
            register!(executors, scm, PUBLISH_SURFACES, surfaces::publish);
            register!(executors, scm, OBSERVE_PR, conditions_status::observe);
            register!(
                executors,
                scm,
                OBSERVE_OPEN_PRS,
                conditions_status::observe_open_prs
            );
            register!(
                executors,
                scm,
                PUBLISH_CONDITIONS,
                conditions_status::publish
            );
        }),
        subscriptions: vec![Subscription {
            name: cihub_analytics::SUBSCRIPTION,
            handle: Box::new(|conn, events| {
                Box::pin(async move {
                    cihub_analytics::record_facts(conn, events)
                        .await
                        .map_err(|err| Box::new(err) as LoopError)
                })
            }),
        }],
        scheduler: Box::new(move |cancel| {
            Box::pin(async move {
                run_scheduler(pool, owner, reconciler, move || clock(), cancel)
                    .await
                    .map_err(|err| Box::new(err) as LoopError)
            })
        }),
    }
}
