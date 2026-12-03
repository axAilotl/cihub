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

/// A contiguous edit replacing `base[base_start..base_end]` with `replacement`.
#[derive(Debug, PartialEq, Eq)]
struct DiffHunk<'a> {
    base_start: usize,
    base_end: usize,
    replacement: Vec<&'a str>,
}

#[derive(Clone, Copy)]
enum DiffStep {
    Equal,
    Delete,
    Insert,
}

/// Myers O((N+M)D) shortest edit script over `a` -> `b`, returning `None` if
/// edit distance exceeds `MAX_DIFF_DISTANCE`.
fn myers_steps(base: &[&str], side: &[&str]) -> Option<Vec<DiffStep>> {
    const MAX_DIFF_DISTANCE: usize = 1024;
    let (base_len, side_len) = (base.len(), side.len());
    let max_dist = (base_len + side_len).min(MAX_DIFF_DISTANCE);
    let mut frontier = vec![0usize; 2 * max_dist + 1];
    let mut trace: Vec<Vec<usize>> = Vec::new();
    let mut found_dist = None;

    'outer: for dist in 0..=max_dist {
        trace.push(frontier.clone());
        let mut diag_idx = max_dist - dist;
        while diag_idx <= max_dist + dist {
            let take_down = diag_idx == max_dist - dist
                || (diag_idx != max_dist + dist && frontier[diag_idx - 1] < frontier[diag_idx + 1]);
            let mut base_pos = if take_down {
                frontier[diag_idx + 1]
            } else {
                frontier[diag_idx - 1] + 1
            };
            let mut side_pos = (base_pos + max_dist).checked_sub(diag_idx)?;
            while base_pos < base_len && side_pos < side_len && base[base_pos] == side[side_pos] {
                base_pos += 1;
                side_pos += 1;
            }
            frontier[diag_idx] = base_pos;
            if base_pos >= base_len && side_pos >= side_len {
                found_dist = Some(dist);
                break 'outer;
            }
            diag_idx += 2;
        }
    }

    let final_dist = found_dist?;
    let mut steps = Vec::with_capacity(base_len + side_len);
    let (mut base_pos, mut side_pos) = (base_len, side_len);
    for dist in (1..=final_dist).rev() {
        let prev = &trace[dist];
        let diag_idx = (base_pos + max_dist).checked_sub(side_pos)?;
        let from_down = diag_idx == max_dist - dist
            || (diag_idx != max_dist + dist && prev[diag_idx - 1] < prev[diag_idx + 1]);
        let prev_diag = if from_down {
            diag_idx + 1
        } else {
            diag_idx - 1
        };
        let prev_base = prev[prev_diag];
        let prev_side = (prev_base + max_dist).checked_sub(prev_diag)?;
        while base_pos > prev_base && side_pos > prev_side {
            steps.push(DiffStep::Equal);
            base_pos -= 1;
            side_pos -= 1;
        }
        if base_pos == prev_base {
            steps.push(DiffStep::Insert);
            side_pos -= 1;
        } else {
            steps.push(DiffStep::Delete);
            base_pos -= 1;
        }
    }
    while base_pos > 0 && side_pos > 0 {
        steps.push(DiffStep::Equal);
        base_pos -= 1;
        side_pos -= 1;
    }
    steps.reverse();
    Some(steps)
}

fn diff_hunks<'a>(base: &[&'a str], side: &[&'a str]) -> Option<Vec<DiffHunk<'a>>> {
    let mut prefix = 0;
    while prefix < base.len() && prefix < side.len() && base[prefix] == side[prefix] {
        prefix += 1;
    }
    let mut suffix = 0;
    while suffix < base.len() - prefix
        && suffix < side.len() - prefix
        && base[base.len() - 1 - suffix] == side[side.len() - 1 - suffix]
    {
        suffix += 1;
    }

    let a = &base[prefix..base.len() - suffix];
    let b = &side[prefix..side.len() - suffix];
    if a.is_empty() && b.is_empty() {
        return Some(Vec::new());
    }

    let steps = myers_steps(a, b)?;
    let mut hunks = Vec::new();
    let (mut bi, mut si) = (prefix, prefix);
    let mut current: Option<DiffHunk<'a>> = None;
    for step in steps {
        match step {
            DiffStep::Equal => {
                if let Some(h) = current.take() {
                    hunks.push(h);
                }
                bi += 1;
                si += 1;
            }
            DiffStep::Delete => {
                let h = current.get_or_insert_with(|| DiffHunk {
                    base_start: bi,
                    base_end: bi,
                    replacement: Vec::new(),
                });
                bi += 1;
                h.base_end = bi;
            }
            DiffStep::Insert => {
                let h = current.get_or_insert_with(|| DiffHunk {
                    base_start: bi,
                    base_end: bi,
                    replacement: Vec::new(),
                });
                h.replacement.push(side[si]);
                si += 1;
            }
        }
    }
    if let Some(h) = current {
        hunks.push(h);
    }
    Some(hunks)
}

/// Strict fail-closed 3-way line merge: succeeds only when every edit hunk from
/// `ours` and `theirs` is either identical or strictly non-overlapping and
/// non-adjacent in `base`.
fn three_way_merge_text(base: &str, ours: &str, theirs: &str) -> Option<String> {
    if ours == theirs {
        return Some(ours.to_owned());
    }
    if ours == base {
        return Some(theirs.to_owned());
    }
    if theirs == base {
        return Some(ours.to_owned());
    }

    let base_lines: Vec<&str> = base.split_inclusive('\n').collect();
    let ours_lines: Vec<&str> = ours.split_inclusive('\n').collect();
    let theirs_lines: Vec<&str> = theirs.split_inclusive('\n').collect();

    let ours_hunks = diff_hunks(&base_lines, &ours_lines)?;
    let theirs_hunks = diff_hunks(&base_lines, &theirs_lines)?;

    let mut out = String::with_capacity(ours.len().max(theirs.len()) + 64);
    let (mut pos, mut i, mut j) = (0usize, 0usize, 0usize);
    let emit_hunk = |out: &mut String, pos: &mut usize, hunk: &DiffHunk<'_>| {
        for line in &base_lines[*pos..hunk.base_start] {
            out.push_str(line);
        }
        for line in &hunk.replacement {
            out.push_str(line);
        }
        *pos = hunk.base_end;
    };

    while i < ours_hunks.len() && j < theirs_hunks.len() {
        let (oh, th) = (&ours_hunks[i], &theirs_hunks[j]);
        if oh == th {
            emit_hunk(&mut out, &mut pos, oh);
            i += 1;
            j += 1;
        } else if oh.base_end < th.base_start {
            emit_hunk(&mut out, &mut pos, oh);
            i += 1;
        } else if th.base_end < oh.base_start {
            emit_hunk(&mut out, &mut pos, th);
            j += 1;
        } else {
            return None;
        }
    }
    for oh in &ours_hunks[i..] {
        emit_hunk(&mut out, &mut pos, oh);
    }
    for th in &theirs_hunks[j..] {
        emit_hunk(&mut out, &mut pos, th);
    }
    for line in &base_lines[pos..] {
        out.push_str(line);
    }
    Some(out)
}

fn resolvable_overlap(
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
    if !overlap.iter().any(|path| allowed.contains(path.as_str())) {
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
    let Some(overlap) = resolvable_overlap(&base_cmp.files, &head_cmp.files, union_files) else {
        return Ok(UnionMergeOutcome::NotUnionResolvable);
    };

    let union_set: BTreeSet<&str> = union_files.iter().map(String::as_str).collect();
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
        let merged = if union_set.contains(path.as_str()) {
            union_merge_text(&base_text, &ours, &theirs)
        } else {
            let Some(clean) = three_way_merge_text(&base_text, &ours, &theirs) else {
                return Ok(UnionMergeOutcome::NotUnionResolvable);
            };
            clean
        };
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
    fn resolvable_overlap_allows_union_plus_modified_shared_files() {
        let allowed = vec!["server/src/cissa_server/sql/ORDER".to_owned()];
        let base_files = vec![
            cmp_file("server/src/cissa_server/sql/ORDER", "modified", Some("b1")),
            cmp_file("server/src/cissa_server/ask.py", "modified", Some("b2")),
            cmp_file("server/src/cissa_server/sql/a.sql", "added", Some("b3")),
        ];
        let head_files = vec![
            cmp_file("server/src/cissa_server/sql/ORDER", "modified", Some("h1")),
            cmp_file("server/src/cissa_server/ask.py", "modified", Some("h2")),
            cmp_file("server/src/cissa_server/sql/b.sql", "added", Some("h3")),
        ];
        let overlap = resolvable_overlap(&base_files, &head_files, &allowed).unwrap();
        assert_eq!(
            overlap,
            BTreeSet::from([
                "server/src/cissa_server/ask.py".to_owned(),
                "server/src/cissa_server/sql/ORDER".to_owned(),
            ])
        );

        let added_both = vec![
            cmp_file("server/src/cissa_server/sql/ORDER", "modified", Some("h1")),
            cmp_file("server/src/cissa_server/sql/a.sql", "added", Some("h3")),
        ];
        assert!(resolvable_overlap(&base_files, &added_both, &allowed).is_none());

        let deleted_head = vec![cmp_file(
            "server/src/cissa_server/sql/ORDER",
            "removed",
            None,
        )];
        assert!(resolvable_overlap(&base_files, &deleted_head, &allowed).is_none());

        let no_union = vec![cmp_file(
            "server/src/cissa_server/ask.py",
            "modified",
            Some("h2"),
        )];
        assert!(resolvable_overlap(&base_files, &no_union, &allowed).is_none());
    }

    #[test]
    fn three_way_merge_combines_disjoint_hunks_and_refuses_conflicts() {
        let base = "a\nb\nc\nd\ne\nf\n";
        let ours = "a\nB\nc\nd\ne\nf\n";
        let theirs = "a\nb\nc\nd\nE\nf\n";
        assert_eq!(
            three_way_merge_text(base, ours, theirs).as_deref(),
            Some("a\nB\nc\nd\nE\nf\n")
        );

        assert_eq!(
            three_way_merge_text(base, ours, ours).as_deref(),
            Some("a\nB\nc\nd\ne\nf\n")
        );

        let conflict = "a\nB2\nc\nd\ne\nf\n";
        assert_eq!(three_way_merge_text(base, ours, conflict), None);

        let adjacent = "a\nb\nC\nd\ne\nf\n";
        assert_eq!(three_way_merge_text(base, ours, adjacent), None);
    }
}
