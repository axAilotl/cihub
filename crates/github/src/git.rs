//! The branches and the commits of a repository, and the content of its
//! files.

use std::collections::{BTreeSet, HashMap};

use cihub_domain::JobClass;
use cihub_scm::{BranchMove, MergeIntoRef, RepoRef, ScmError, UnionMergeOutcome, union_merge_text};
use reqwest::{Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::GithubApp;
use crate::client::{Auth, RAW, encode, repo_path};

/// The commit at the head of `branch`, or `None` when the branch does not
/// exist.
pub(crate) async fn branch_head(
    app: &GithubApp,
    repo: &RepoRef,
    branch: &str,
    class: JobClass,
) -> Result<Option<String>, ScmError> {
    #[derive(Deserialize)]
    struct Ref {
        object: Object,
    }

    #[derive(Deserialize)]
    struct Object {
        sha: String,
    }

    let rest = format!("/git/ref/heads/{}", encode(branch));
    let answer = app.rest(repo, class, Method::GET, &rest, None).await?;
    // GitHub answers 409 "Git Repository is empty" for a repository
    // without a commit: it has no branch.
    if matches!(answer.status, StatusCode::NOT_FOUND | StatusCode::CONFLICT) {
        return Ok(None);
    }

    let answer = answer.expect_status(&[StatusCode::OK])?;
    Ok(Some(answer.json::<Ref>()?.object.sha))
}

/// Moves `branch` to `sha` as `how` says, and creates the branch when it
/// does not exist.
pub(crate) async fn set_branch(
    app: &GithubApp,
    repo: &RepoRef,
    branch: &str,
    sha: &str,
    how: BranchMove,
    class: JobClass,
) -> Result<(), ScmError> {
    let rest = format!("/git/refs/heads/{}", encode(branch));
    let body = json!({ "sha": sha, "force": how == BranchMove::Force });
    let answer = app
        .rest(repo, class, Method::PATCH, &rest, Some(body))
        .await?;
    if answer.status == StatusCode::OK {
        return Ok(());
    }

    if answer.status == StatusCode::UNPROCESSABLE_ENTITY
        && answer.message().contains("not a fast forward")
    {
        return Err(ScmError::NotFastForward);
    }

    if answer.status == StatusCode::UNPROCESSABLE_ENTITY
        && answer.message().contains("Reference does not exist")
    {
        let body = json!({ "ref": format!("refs/heads/{branch}"), "sha": sha });
        let created = app
            .rest(repo, class, Method::POST, "/git/refs", Some(body))
            .await?;
        created.expect_status(&[StatusCode::CREATED])?;
        return Ok(());
    }

    Err(answer.error())
}

/// Deletes `branch`; a branch that does not exist is not an error.
pub(crate) async fn delete_branch(
    app: &GithubApp,
    repo: &RepoRef,
    branch: &str,
    class: JobClass,
) -> Result<(), ScmError> {
    let rest = format!("/git/refs/heads/{}", encode(branch));
    let answer = app.rest(repo, class, Method::DELETE, &rest, None).await?;
    match answer.status {
        StatusCode::NO_CONTENT | StatusCode::NOT_FOUND => Ok(()),
        StatusCode::UNPROCESSABLE_ENTITY if answer.message().contains("does not exist") => Ok(()),
        _ => Err(answer.error()),
    }
}

/// Merges the commit `sha` into `branch`.
pub(crate) async fn merge_into_branch(
    app: &GithubApp,
    repo: &RepoRef,
    branch: &str,
    sha: &str,
    message: &str,
    class: JobClass,
) -> Result<MergeIntoRef, ScmError> {
    #[derive(Deserialize)]
    struct Merge {
        sha: String,
    }

    let body = json!({ "base": branch, "head": sha, "commit_message": message });
    let answer = app
        .rest(repo, class, Method::POST, "/merges", Some(body))
        .await?;
    match answer.status {
        StatusCode::CREATED => Ok(MergeIntoRef::Merged {
            sha: answer.json::<Merge>()?.sha,
        }),
        StatusCode::NO_CONTENT => Ok(MergeIntoRef::AlreadyContained),
        StatusCode::CONFLICT => Ok(MergeIntoRef::Conflict),
        _ => Err(answer.error()),
    }
}

/// Whether `ancestor` is in the history of `descendant`.
pub(crate) async fn is_ancestor(
    app: &GithubApp,
    repo: &RepoRef,
    ancestor: &str,
    descendant: &str,
    class: JobClass,
) -> Result<bool, ScmError> {
    #[derive(Deserialize)]
    struct Comparison {
        status: String,
    }

    let rest = format!(
        "/compare/{}...{}?per_page=1",
        encode(ancestor),
        encode(descendant)
    );
    let answer = app.rest(repo, class, Method::GET, &rest, None).await?;
    if answer.status == StatusCode::NOT_FOUND {
        return Err(ScmError::NotFound(format!(
            "commit {ancestor} or {descendant}"
        )));
    }

    let status = answer
        .expect_status(&[StatusCode::OK])?
        .json::<Comparison>()?
        .status;
    Ok(matches!(status.as_str(), "ahead" | "identical"))
}

/// The content of the file `path` at `git_ref`, or `None` when it does not
/// exist.
pub(crate) async fn file(
    app: &GithubApp,
    repo: &RepoRef,
    git_ref: &str,
    path: &str,
    class: JobClass,
) -> Result<Option<String>, ScmError> {
    let rest = format!("/contents/{}?ref={}", encode(path), encode(git_ref));
    let auth = Auth::Installation(&repo.connection, class);
    let path = repo_path(repo, &rest);
    let answer = app
        .send_accepting(auth, Method::GET, &path, None, RAW)
        .await?;
    if answer.status == StatusCode::NOT_FOUND {
        return Ok(None);
    }

    let answer = answer.expect_status(&[StatusCode::OK])?;
    String::from_utf8(answer.body)
        .map(Some)
        .map_err(|err| ScmError::Protocol(err.to_string()))
}

/// Maximum files GitHub's compare API returns before truncating.
const COMPARE_FILE_LIMIT: usize = 300;

#[derive(Deserialize)]
struct CompareCommit {
    sha: String,
}

#[derive(Deserialize)]
struct CompareFile {
    filename: String,
    status: String,
    sha: Option<String>,
    previous_filename: Option<String>,
}

#[derive(Deserialize)]
struct CompareResponse {
    status: String,
    merge_base_commit: CompareCommit,
    #[serde(default)]
    files: Vec<CompareFile>,
}

#[derive(Serialize)]
struct GitTreeEntry {
    path: String,
    mode: String,
    #[serde(rename = "type")]
    kind: &'static str,
    sha: Option<String>,
}

async fn compare_commits(
    app: &GithubApp,
    repo: &RepoRef,
    base: &str,
    head: &str,
    class: JobClass,
) -> Result<CompareResponse, ScmError> {
    let rest = format!("/compare/{}...{}", encode(base), encode(head));
    let answer = app.rest(repo, class, Method::GET, &rest, None).await?;
    answer.expect_status(&[StatusCode::OK])?.json()
}

async fn commit_tree_sha(
    app: &GithubApp,
    repo: &RepoRef,
    sha: &str,
    class: JobClass,
) -> Result<String, ScmError> {
    #[derive(Deserialize)]
    struct GitCommit {
        tree: CompareCommit,
    }

    let rest = format!("/git/commits/{}", encode(sha));
    let answer = app.rest(repo, class, Method::GET, &rest, None).await?;
    Ok(answer
        .expect_status(&[StatusCode::OK])?
        .json::<GitCommit>()?
        .tree
        .sha)
}

async fn tree_modes(
    app: &GithubApp,
    repo: &RepoRef,
    tree_sha: &str,
    class: JobClass,
) -> Result<(HashMap<String, String>, bool), ScmError> {
    #[derive(Deserialize)]
    struct TreeItem {
        path: String,
        mode: String,
    }
    #[derive(Deserialize)]
    struct GitTree {
        tree: Vec<TreeItem>,
        #[serde(default)]
        truncated: bool,
    }

    let rest = format!("/git/trees/{}?recursive=1", encode(tree_sha));
    let answer = app.rest(repo, class, Method::GET, &rest, None).await?;
    let parsed = answer.expect_status(&[StatusCode::OK])?.json::<GitTree>()?;
    let modes = parsed
        .tree
        .into_iter()
        .map(|item| (item.path, item.mode))
        .collect();
    Ok((modes, parsed.truncated))
}

async fn create_blob(
    app: &GithubApp,
    repo: &RepoRef,
    content: &str,
    class: JobClass,
) -> Result<String, ScmError> {
    let body = json!({ "content": content, "encoding": "utf-8" });
    let answer = app
        .rest(repo, class, Method::POST, "/git/blobs", Some(body))
        .await?;
    Ok(answer
        .expect_status(&[StatusCode::CREATED])?
        .json::<CompareCommit>()?
        .sha)
}

async fn create_tree(
    app: &GithubApp,
    repo: &RepoRef,
    base_tree: &str,
    entries: &[GitTreeEntry],
    class: JobClass,
) -> Result<String, ScmError> {
    let body = json!({ "base_tree": base_tree, "tree": entries });
    let answer = app
        .rest(repo, class, Method::POST, "/git/trees", Some(body))
        .await?;
    Ok(answer
        .expect_status(&[StatusCode::CREATED])?
        .json::<CompareCommit>()?
        .sha)
}

async fn create_commit(
    app: &GithubApp,
    repo: &RepoRef,
    message: &str,
    tree: &str,
    parents: &[&str],
    class: JobClass,
) -> Result<String, ScmError> {
    let body = json!({ "message": message, "tree": tree, "parents": parents });
    let answer = app
        .rest(repo, class, Method::POST, "/git/commits", Some(body))
        .await?;
    Ok(answer
        .expect_status(&[StatusCode::CREATED])?
        .json::<CompareCommit>()?
        .sha)
}

fn touched_paths(files: &[CompareFile]) -> BTreeSet<String> {
    let mut paths = BTreeSet::new();
    for file in files {
        paths.insert(file.filename.clone());
        if let Some(prev) = &file.previous_filename {
            paths.insert(prev.clone());
        }
    }
    paths
}

fn overlap_is_union_only(
    base_files: &[CompareFile],
    head_files: &[CompareFile],
    union_files: &[String],
) -> Option<BTreeSet<String>> {
    if base_files.len() >= COMPARE_FILE_LIMIT || head_files.len() >= COMPARE_FILE_LIMIT {
        return None;
    }
    let base_paths = touched_paths(base_files);
    let head_paths = touched_paths(head_files);
    let overlap: BTreeSet<String> = base_paths.intersection(&head_paths).cloned().collect();
    if overlap.is_empty() {
        return None;
    }
    let allowed: BTreeSet<&str> = union_files.iter().map(String::as_str).collect();
    if !overlap.iter().all(|path| allowed.contains(path.as_str())) {
        return None;
    }
    let modified_only = |files: &[CompareFile]| {
        files.iter().all(|item| {
            !overlap.contains(&item.filename)
                || (item.status == "modified" && item.previous_filename.is_none())
        })
    };
    if !modified_only(base_files) || !modified_only(head_files) {
        return None;
    }
    Some(overlap)
}

fn build_merged_entries(
    head_files: &[CompareFile],
    head_modes: &HashMap<String, String>,
    union_blobs: &HashMap<String, String>,
) -> Option<Vec<GitTreeEntry>> {
    let mut entries = Vec::new();
    for item in head_files {
        if let Some(blob_sha) = union_blobs.get(&item.filename) {
            let mode = head_modes.get(&item.filename)?.clone();
            entries.push(GitTreeEntry {
                path: item.filename.clone(),
                mode,
                kind: "blob",
                sha: Some(blob_sha.clone()),
            });
            continue;
        }
        if item.status == "removed" {
            entries.push(GitTreeEntry {
                path: item.filename.clone(),
                mode: "100644".to_owned(),
                kind: "blob",
                sha: None,
            });
            continue;
        }
        if let Some(previous) = &item.previous_filename {
            entries.push(GitTreeEntry {
                path: previous.clone(),
                mode: "100644".to_owned(),
                kind: "blob",
                sha: None,
            });
        }
        let blob_sha = item.sha.clone()?;
        let mode = head_modes.get(&item.filename)?.clone();
        entries.push(GitTreeEntry {
            path: item.filename.clone(),
            mode,
            kind: "blob",
            sha: Some(blob_sha),
        });
    }
    Some(entries)
}

/// Resolves a base-branch merge conflict onto `branch` (expected at `head_sha`)
/// when every overlapping changed file belongs to `union_files`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_union_conflict(
    app: &GithubApp,
    repo: &RepoRef,
    branch: &str,
    base_sha: &str,
    head_sha: &str,
    union_files: &[String],
    message: &str,
    class: JobClass,
) -> Result<UnionMergeOutcome, ScmError> {
    if union_files.is_empty() {
        return Ok(UnionMergeOutcome::NotUnionResolvable);
    }
    let current_tip = branch_head(app, repo, branch, class).await?;
    let (updating_head, parents) = if current_tip.as_deref() == Some(head_sha) {
        (true, [head_sha, base_sha])
    } else if current_tip.as_deref() == Some(base_sha) {
        (false, [base_sha, head_sha])
    } else {
        return Err(ScmError::NotFastForward);
    };
    let head_cmp = compare_commits(app, repo, base_sha, head_sha, class).await?;
    if updating_head && matches!(head_cmp.status.as_str(), "identical" | "ahead") {
        return Ok(UnionMergeOutcome::AlreadyUpToDate);
    }
    if !updating_head && matches!(head_cmp.status.as_str(), "identical" | "behind") {
        return Ok(UnionMergeOutcome::AlreadyUpToDate);
    }
    let merge_base = head_cmp.merge_base_commit.sha;
    let base_cmp = compare_commits(app, repo, &merge_base, base_sha, class).await?;
    let Some(overlap) = overlap_is_union_only(&base_cmp.files, &head_cmp.files, union_files) else {
        return Ok(UnionMergeOutcome::NotUnionResolvable);
    };

    let mut union_blobs = HashMap::with_capacity(overlap.len());
    for path in &overlap {
        let base_text = file(app, repo, &merge_base, path, class)
            .await?
            .unwrap_or_default();
        let (Some(ours), Some(theirs)) = (
            file(app, repo, base_sha, path, class).await?,
            file(app, repo, head_sha, path, class).await?,
        ) else {
            return Ok(UnionMergeOutcome::NotUnionResolvable);
        };
        let merged = union_merge_text(&base_text, &ours, &theirs);
        let blob_sha = create_blob(app, repo, &merged, class).await?;
        union_blobs.insert(path.clone(), blob_sha);
    }

    let base_tree = commit_tree_sha(app, repo, base_sha, class).await?;
    let head_tree = commit_tree_sha(app, repo, head_sha, class).await?;
    let (head_modes, truncated) = tree_modes(app, repo, &head_tree, class).await?;
    if truncated {
        return Ok(UnionMergeOutcome::NotUnionResolvable);
    }
    let Some(entries) = build_merged_entries(&head_cmp.files, &head_modes, &union_blobs) else {
        return Ok(UnionMergeOutcome::NotUnionResolvable);
    };
    let new_tree = create_tree(app, repo, &base_tree, &entries, class).await?;
    let new_commit = create_commit(app, repo, message, &new_tree, &parents, class).await?;
    set_branch(
        app,
        repo,
        branch,
        &new_commit,
        BranchMove::FastForwardOnly,
        class,
    )
    .await?;
    Ok(UnionMergeOutcome::Updated { sha: new_commit })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmp_file(filename: &str, status: &str, sha: Option<&str>) -> CompareFile {
        CompareFile {
            filename: filename.to_owned(),
            status: status.to_owned(),
            sha: sha.map(str::to_owned),
            previous_filename: None,
        }
    }

    #[test]
    fn overlap_allows_only_configured_modified_union_files() {
        let allowed = vec!["server/src/cissa_server/sql/ORDER".to_owned()];
        let base_files = vec![
            cmp_file("server/src/cissa_server/sql/ORDER", "modified", Some("b1")),
            cmp_file("server/src/cissa_server/sql/a.sql", "added", Some("b2")),
        ];
        let head_files = vec![
            cmp_file("server/src/cissa_server/sql/ORDER", "modified", Some("h1")),
            cmp_file("server/src/cissa_server/sql/b.sql", "added", Some("h2")),
        ];
        let overlap = overlap_is_union_only(&base_files, &head_files, &allowed).unwrap();
        assert_eq!(
            overlap,
            BTreeSet::from(["server/src/cissa_server/sql/ORDER".to_owned()])
        );

        let mixed_head = vec![
            cmp_file("server/src/cissa_server/sql/ORDER", "modified", Some("h1")),
            cmp_file("server/src/cissa_server/sql/a.sql", "added", Some("h3")),
        ];
        assert!(overlap_is_union_only(&base_files, &mixed_head, &allowed).is_none());

        let deleted_head = vec![cmp_file(
            "server/src/cissa_server/sql/ORDER",
            "removed",
            None,
        )];
        assert!(overlap_is_union_only(&base_files, &deleted_head, &allowed).is_none());
    }
}
