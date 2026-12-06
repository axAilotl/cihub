//! The contract suite of the `Scm` trait (lot 4): one sequence of calls,
//! with the answers that every adapter must give. It runs against the
//! simulator, and against the recorded answers of each SCM. The world it
//! reads is described by a [`Fixture`]; [`crate::sim::contract_world`] builds
//! it in the simulator.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test code: an answer outside the contract fails the test"
)]

use cihub_domain::{
    CheckKind, CheckStatus, JobClass, MembershipRole, MergeMethod, Mergeability, Permission,
    PrState, ReviewDecision,
};

use crate::{
    BranchMove, CommitStatus, DraftPr, MergeIntoRef, PrMerge, PrSnapshot, RepoRef, RequiredChecks,
    Scm, ScmError, ScmUser, SetupFinding, StatusUpdate,
};

/// What the repository of the contract holds before the suite runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fixture {
    /// The branch that the PRs of the fixture target.
    pub base_branch: String,
    /// What the rules of the base branch require.
    pub required: RequiredChecks,
    /// A file of the base branch, and its content.
    pub file: (String, String),
    /// An open PR, approved, with its required checks passed and a check
    /// run of the CI concluded.
    pub mergeable_pr: u64,
    /// An open PR that conflicts with the base branch.
    pub conflicting_pr: u64,
    /// An open draft PR.
    pub draft_pr: u64,
    /// A PR number that does not exist.
    pub missing_pr: u64,
    /// A user with the permission `admin` on the repository, and an owner of
    /// the account of the connection.
    pub admin: ScmUser,
    /// A branch that does not exist yet, that the suite creates and deletes.
    pub work_branch: String,
}

const CLASS: JobClass = JobClass::Interactive;

/// Runs the whole suite on `repo` through `scm`. The suite merges the
/// mergeable PR at its end.
///
/// # Panics
///
/// When an answer is not the one of the contract.
pub async fn run(scm: &dyn Scm, repo: &RepoRef, fixture: &Fixture) {
    connection(scm, repo, fixture).await;
    installations(scm, repo).await;
    reads(scm, repo, fixture).await;
    branches(scm, repo, fixture).await;
    statuses_comments_and_labels(scm, repo, fixture).await;
    draft_prs(scm, repo, fixture).await;
    merge(scm, repo, fixture).await;
}

/// The account of the connection of `repo`, and its repositories.
async fn connection(scm: &dyn Scm, repo: &RepoRef, fixture: &Fixture) {
    let installation = scm
        .installation(&repo.connection.external_id, CLASS)
        .await
        .unwrap()
        .expect("the SCM knows the installation of the connection");

    assert_eq!(
        installation.account.path, repo.owner,
        "the connection serves the account of the repository"
    );
    assert_ne!(installation.account.external_id, "");
    assert!(!installation.permissions.is_empty());
    assert!(!installation.is_suspended);
    let findings = scm
        .check_setup(repo, &fixture.base_branch, CLASS)
        .await
        .unwrap();

    assert_eq!(
        findings,
        [SetupFinding::UpdateRestrictionMissing],
        "the rules of the base branch do not restrict its updates"
    );

    let repos = scm.list_repos(&repo.connection, CLASS).await.unwrap();
    let listed = repos
        .iter()
        .find(|listed| listed.owner == repo.owner && listed.name == repo.name)
        .expect("the connection lists the repository");

    assert_ne!(listed.external_id, "");
    assert_eq!(listed.default_branch, fixture.base_branch);
}

/// The installations of the App list the installation of the connection of
/// `repo` as its own read gives it.
async fn installations(scm: &dyn Scm, repo: &RepoRef) {
    let installation = scm
        .installation(&repo.connection.external_id, CLASS)
        .await
        .unwrap()
        .expect("the SCM knows the installation of the connection");
    let listed = scm.installations(CLASS).await.unwrap();
    assert!(
        listed.contains(&installation),
        "the installations of the App list {installation:?}: {listed:?}"
    );
}

/// The members of the account of the connection of `repo` list the admin of
/// the fixture as `admin`. Outside [`run`] until the recorded answers of each
/// SCM hold the call.
///
/// # Panics
///
/// When an answer is not the one of the contract.
pub async fn members(scm: &dyn Scm, repo: &RepoRef, fixture: &Fixture) {
    let members = scm.members(&repo.connection, CLASS).await.unwrap();

    assert!(
        members
            .iter()
            .any(|member| member.user == fixture.admin && member.role == MembershipRole::Admin),
        "the members list {:?} as admin: {members:?}",
        fixture.admin
    );
}

/// The SCM gives a page that installs the App. Outside [`run`] until the
/// recorded answers of each SCM hold the call.
///
/// # Panics
///
/// When an answer is not the one of the contract.
pub async fn install_page(scm: &dyn Scm) {
    let url = scm.app_install_url(CLASS).await.unwrap();

    assert!(
        !url.is_empty(),
        "the SCM gives the page that installs the App"
    );
}

async fn reads(scm: &dyn Scm, repo: &RepoRef, fixture: &Fixture) {
    let numbers = [
        fixture.mergeable_pr,
        fixture.conflicting_pr,
        fixture.draft_pr,
        fixture.missing_pr,
    ];
    let prs = scm.pull_requests(repo, &numbers, CLASS).await.unwrap();
    let found: Vec<u64> = prs.iter().map(|pr| pr.number).collect();

    assert_eq!(
        found,
        [
            fixture.mergeable_pr,
            fixture.conflicting_pr,
            fixture.draft_pr
        ],
        "a missing PR is absent from a read of PRs"
    );

    let (mergeable, conflicting, draft) = (&prs[0], &prs[1], &prs[2]);

    assert_eq!(mergeable.state, PrState::Open);
    assert_eq!(mergeable.base_branch, fixture.base_branch);
    assert_eq!(mergeable.mergeability, Mergeability::Mergeable);
    assert_eq!(mergeable.review_decision, ReviewDecision::Approved);
    assert!(!mergeable.is_draft);
    assert!(mergeable.changed_files > 0);
    assert_ne!(mergeable.head_branch, "");
    assert!(!mergeable.is_from_fork);
    assert!(
        !mergeable.approved_by.is_empty(),
        "an approved PR names who approved it"
    );
    assert!(mergeable.changes_requested_by.is_empty());
    page_and_check_times(scm, repo, mergeable, fixture);
    assert_eq!(conflicting.mergeability, Mergeability::Conflict);
    assert!(draft.is_draft);
    assert_eq!(draft.mergeability, Mergeability::Blocked);

    let one = scm
        .pull_request(repo, fixture.mergeable_pr, CLASS)
        .await
        .unwrap();

    assert_eq!(
        &one, mergeable,
        "one read gives the same PR as a read of PRs"
    );

    let files = scm
        .pr_files(repo, fixture.mergeable_pr, CLASS)
        .await
        .unwrap();

    assert_eq!(
        u64::try_from(files.len()).unwrap(),
        mergeable.changed_files,
        "the files of a PR are its changed files"
    );

    let base = scm
        .branch_head(repo, &fixture.base_branch, CLASS)
        .await
        .unwrap()
        .expect("the base branch exists");

    assert!(
        scm.is_ancestor(repo, &base, &mergeable.head_sha, CLASS)
            .await
            .unwrap(),
        "the mergeable PR contains the head of its base"
    );
    assert!(
        !scm.is_ancestor(repo, &mergeable.head_sha, &base, CLASS)
            .await
            .unwrap(),
        "the base does not contain the PR"
    );

    let threads = scm
        .unresolved_threads(repo, fixture.mergeable_pr, CLASS)
        .await
        .unwrap();

    assert!(threads.is_empty(), "{threads:?}");
    let missing = scm.pull_request(repo, fixture.missing_pr, CLASS).await;

    assert!(matches!(missing, Err(ScmError::NotFound(_))), "{missing:?}");

    let required = scm
        .required_checks(repo, &fixture.base_branch, CLASS)
        .await
        .unwrap();

    assert_eq!(required, fixture.required);

    let (path, content) = &fixture.file;
    let file = scm.file(repo, &fixture.base_branch, path, CLASS).await;

    assert_eq!(file.unwrap().as_ref(), Some(content));
    let none = scm
        .file(repo, &fixture.base_branch, "cihub-contract-missing", CLASS)
        .await;

    assert_eq!(none.unwrap(), None);

    let admin = scm.permission(repo, &fixture.admin, CLASS).await.unwrap();

    assert_eq!(admin, Permission::Admin);
}

/// The page of a PR, and the times of a check run.
fn page_and_check_times(scm: &dyn Scm, repo: &RepoRef, mergeable: &PrSnapshot, fixture: &Fixture) {
    assert!(
        mergeable
            .url
            .ends_with(&format!("/{}", fixture.mergeable_pr)),
        "the page of a PR ends with its number: {}",
        mergeable.url
    );
    // A replay serves the adapter from a local address, so the host differs
    // from the recorded one: the path is what both must agree on.
    let path = |url: &str| {
        url.split_once("://")
            .and_then(|(_, rest)| rest.split_once('/'))
            .map(|(_, path)| path.to_owned())
    };
    assert_eq!(
        path(&scm.pr_url(repo, fixture.mergeable_pr)),
        path(&mergeable.url),
        "the page that is built without a call is the page that the read gives"
    );
    assert!(
        mergeable
            .checks
            .iter()
            .any(|check| check.kind == CheckKind::Check
                && check.status == CheckStatus::Completed
                && check.started_at.is_some()
                && check.started_at <= check.completed_at),
        "a concluded check run gives when it started and ended: {:?}",
        mergeable.checks
    );
}

async fn branches(scm: &dyn Scm, repo: &RepoRef, fixture: &Fixture) {
    let work = fixture.work_branch.as_str();
    let base = scm
        .branch_head(repo, &fixture.base_branch, CLASS)
        .await
        .unwrap()
        .expect("the base branch exists");

    assert_eq!(scm.branch_head(repo, work, CLASS).await.unwrap(), None);
    for _ in 0..2 {
        scm.set_branch(repo, work, &base, BranchMove::FastForwardOnly, CLASS)
            .await
            .unwrap();
    }

    assert_eq!(
        scm.branch_head(repo, work, CLASS).await.unwrap().as_ref(),
        Some(&base)
    );

    let mergeable = pr_head(scm, repo, fixture.mergeable_pr).await;
    let merged = scm
        .merge_into_branch(repo, work, &mergeable, "contract merge", CLASS)
        .await
        .unwrap();
    let MergeIntoRef::Merged { sha } = merged else {
        panic!("a new commit merges into a new commit: {merged:?}");
    };

    assert_eq!(scm.branch_head(repo, work, CLASS).await.unwrap(), Some(sha));
    let again = scm
        .merge_into_branch(repo, work, &mergeable, "contract merge", CLASS)
        .await
        .unwrap();

    assert_eq!(again, MergeIntoRef::AlreadyContained);
    let conflicting = pr_head(scm, repo, fixture.conflicting_pr).await;
    let conflict = scm
        .merge_into_branch(repo, work, &conflicting, "contract conflict", CLASS)
        .await
        .unwrap();

    assert_eq!(conflict, MergeIntoRef::Conflict);

    let behind = scm
        .set_branch(repo, work, &base, BranchMove::FastForwardOnly, CLASS)
        .await;

    assert_eq!(
        behind,
        Err(ScmError::NotFastForward),
        "a move back without force is refused"
    );

    scm.set_branch(repo, work, &base, BranchMove::Force, CLASS)
        .await
        .unwrap();

    for _ in 0..2 {
        scm.delete_branch(repo, work, CLASS).await.unwrap();
    }

    assert_eq!(scm.branch_head(repo, work, CLASS).await.unwrap(), None);
}

async fn statuses_comments_and_labels(scm: &dyn Scm, repo: &RepoRef, fixture: &Fixture) {
    let head = pr_head(scm, repo, fixture.mergeable_pr).await;
    let status = StatusUpdate {
        sha: head.clone(),
        context: "cihub-contract".into(),
        status: CommitStatus::Pending,
        description: "contract".into(),
        details_url: None,
    };
    for _ in 0..2 {
        scm.set_status(repo, &status, CLASS).await.unwrap();
    }

    let checks = scm.checks(repo, &head, CLASS).await.unwrap();
    let published: Vec<_> = checks
        .iter()
        .filter(|check| check.name == status.context && check.kind == CheckKind::Status)
        .collect();

    assert_eq!(published.len(), 1, "{checks:?}");
    assert_eq!(published[0].status, CheckStatus::InProgress);
    assert_eq!(published[0].conclusion, None);
    let success = StatusUpdate {
        status: CommitStatus::Success,
        ..status
    };
    scm.set_status(repo, &success, CLASS).await.unwrap();

    let number = fixture.mergeable_pr;
    let comment = scm
        .create_comment(repo, number, "contract comment", CLASS)
        .await
        .unwrap();
    scm.update_comment(repo, &comment, "contract comment, updated", CLASS)
        .await
        .unwrap();

    for _ in 0..2 {
        scm.add_label(repo, number, "cihub-contract", CLASS)
            .await
            .unwrap();
    }

    let labelled = scm.pull_request(repo, number, CLASS).await.unwrap();

    assert!(labelled.labels.contains("cihub-contract"));
    for _ in 0..2 {
        scm.remove_label(repo, number, "cihub-contract", CLASS)
            .await
            .unwrap();
    }

    let unlabelled = scm.pull_request(repo, number, CLASS).await.unwrap();

    assert!(!unlabelled.labels.contains("cihub-contract"));
}

async fn draft_prs(scm: &dyn Scm, repo: &RepoRef, fixture: &Fixture) {
    let work = fixture.work_branch.as_str();
    let head = pr_head(scm, repo, fixture.mergeable_pr).await;
    scm.set_branch(repo, work, &head, BranchMove::Force, CLASS)
        .await
        .unwrap();

    let draft = DraftPr {
        head: work.to_owned(),
        base: fixture.base_branch.clone(),
        title: "contract draft".into(),
        body: "contract".into(),
    };
    let number = scm.open_draft_pr(repo, &draft, CLASS).await.unwrap();
    let again = scm.open_draft_pr(repo, &draft, CLASS).await.unwrap();

    assert_eq!(again, number, "an open draft PR is not opened twice");

    let opened = scm.pull_request(repo, number, CLASS).await.unwrap();

    assert!(opened.is_draft);
    assert_eq!(
        (opened.title.as_str(), opened.body.as_str()),
        ("contract draft", "contract")
    );

    for _ in 0..2 {
        scm.close_pr(repo, number, CLASS).await.unwrap();
    }

    let closed = scm.pull_request(repo, number, CLASS).await.unwrap();

    assert_eq!(closed.state, PrState::Closed);

    let fast_forward = PrMerge {
        number,
        head_sha: closed.head_sha.clone(),
        tested_sha: closed.head_sha,
        method: MergeMethod::FastForward,
        title: String::new(),
        message: String::new(),
    };
    let refused = scm.merge_pr(repo, &fast_forward, CLASS).await;

    assert!(
        matches!(refused, Err(ScmError::MergeRejected(_))),
        "a closed PR does not fast forward: {refused:?}"
    );
    scm.delete_branch(repo, work, CLASS).await.unwrap();
}

async fn merge(scm: &dyn Scm, repo: &RepoRef, fixture: &Fixture) {
    let head = pr_head(scm, repo, fixture.mergeable_pr).await;
    let mut merge = PrMerge {
        number: fixture.mergeable_pr,
        head_sha: pr_head(scm, repo, fixture.conflicting_pr).await,
        tested_sha: String::new(),
        method: MergeMethod::Squash,
        title: "contract merge".into(),
        message: String::new(),
    };
    let changed = scm.merge_pr(repo, &merge, CLASS).await;

    assert_eq!(changed, Err(ScmError::HeadChanged));
    merge.head_sha = head;
    let merged = scm.merge_pr(repo, &merge, CLASS).await.unwrap();
    let again = scm.merge_pr(repo, &merge, CLASS).await.unwrap();

    assert_eq!(again, merged, "a merged PR returns its commit");
    let base = scm
        .branch_head(repo, &fixture.base_branch, CLASS)
        .await
        .unwrap();

    assert_eq!(base, Some(merged));
    let pr = scm
        .pull_request(repo, fixture.mergeable_pr, CLASS)
        .await
        .unwrap();

    assert_eq!(pr.state, PrState::Merged);
}

async fn pr_head(scm: &dyn Scm, repo: &RepoRef, number: u64) -> String {
    scm.pull_request(repo, number, CLASS)
        .await
        .unwrap()
        .head_sha
}

/// The repository accepts a bound diagnostic dispatch. Used separately from
/// the ordinary contract because diagnostics require an opted-in workflow.
///
/// # Panics
///
/// The adapter rejects the dispatch.
pub async fn diagnostic(scm: &dyn Scm, repo: &RepoRef) -> cihub_domain::DiagnosticRequest {
    use cihub_domain::{
        DiagnosticAction, DiagnosticRequest, EventId, FailureBinding, ItemId, RunId,
    };
    let request = DiagnosticRequest {
        queue_id: cihub_domain::QueueId::from_ulid(4u128.into()),
        slot: 1,
        binding: FailureBinding {
            run_id: RunId::from_ulid(1u128.into()),
            item_id: ItemId::from_ulid(2u128.into()),
            observation_id: EventId::from_ulid(3u128.into()),
            candidate_branch: "candidate".into(),
            submitted_head: "pr".into(),
            base_sha: "base".into(),
            test_sha: "candidate".into(),
            check: "test".into(),
            check_kind: CheckKind::Check,
            details_url: None,
            required_checks: vec!["test".into()],
        },
        action: DiagnosticAction::Inspect,
        attempt: 1,
        deadline: time::OffsetDateTime::UNIX_EPOCH + time::Duration::minutes(10),
    };

    scm.dispatch_diagnostic(repo, &request, JobClass::Merge)
        .await
        .unwrap();
    request
}
