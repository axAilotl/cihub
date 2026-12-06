//! A committed diagnostic request makes one dispatch. After an uncertain
//! delivery, the scheduler's deadline closes the attempt.

use cihub_domain::{DiagnosticRequest, EventId, JobClass, RunStatus};
use cihub_platform::Job;
use cihub_scm::Scm;
use cihub_store::PgPool;
use time::OffsetDateTime;

use crate::jobs::{Failure, job, read_payload, target_of};
use crate::target::QueueTarget;

pub(crate) const DISPATCH: &str = "dispatch_diagnostic";

pub(crate) fn dispatch_job(target: &QueueTarget, id: EventId, request: &DiagnosticRequest) -> Job {
    job(
        target,
        format!("{DISPATCH}:{id}:1"),
        DISPATCH,
        JobClass::Merge,
        serde_json::json!(request),
    )
}

pub(crate) async fn dispatch(
    pool: &PgPool,
    scm: &dyn Scm,
    job: &Job,
    now: OffsetDateTime,
) -> Result<(), Failure> {
    let request: DiagnosticRequest = read_payload(job)?;
    // A reclaimed lease cannot tell whether the previous POST reached the CI.
    if job.attempts != 1 || now >= request.deadline {
        return Ok(());
    }

    let state = crate::assembly::run_state(pool, request.binding.run_id).await?;
    if state.is_none_or(|(status, _)| status != RunStatus::InProgress) {
        return Ok(());
    }

    let target = target_of(pool, job).await?;
    scm.dispatch_diagnostic(&target.repo, &request, job.class)
        .await?;
    Ok(())
}
