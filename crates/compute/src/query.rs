//! Read queries over a repository snapshot, and commits made without a
//! push, for an API in front of Enroute.
//!
//! Each function keeps the results, order, limits and truncation flags that
//! the contract promises. Commit graph walks run on the blocking pool. Object
//! reads go through machines, so no thread waits on the object store.
//!
//! - In a repository created by a push, `HEAD` moves to another branch when
//!   its branch is deleted.
//! - Merge bases from one push are ordered by object id, not by the order
//!   the push numbered them in (bases from different pushes keep push order).

mod commit;
mod refs;
mod renames;
mod revision;

use foldhash::{HashMap, HashMapExt, HashSet, HashSetExt};
use std::collections::BTreeSet;
use std::fmt;
use std::ops::Bound;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};

use crate::compute::{Compute, is_not_found};
use crate::git::object::{EntryMode, Signature, parse_commit, tree_entries};
use crate::git::oid::{Kind, ObjectFormat, Oid};
use crate::repo::graph::{first_parents, paint_down_to_common, reaches};
use crate::repo::machine::peel as read_peeled;
use crate::repo::serve::{FetchArgs, Plan, Sink, plan, write_pack};
use crate::repo::view::{DenseId, Snapshot};

pub(crate) use self::commit::{Expected, FileMode, NewCommit, PathChange, PathEdit, create_commit};
pub(crate) use self::refs::RefView;
pub(crate) use self::renames::Similarity;
pub(crate) use self::revision::{peel_tags, resolve_revision};

/// Commits in one history page, at most.
pub(crate) const COMMIT_PAGE_LIMIT: u32 = 100;

/// How many commits one page of a path's history walks at most, whether or
/// not they touched it: a page can come back short, or empty, with a token.
const PATH_SCAN_LIMIT: usize = 100_000;

/// Entries in one tree listing, at most.
const TREE_ENTRY_LIMIT: u32 = 50_000;

/// Changed paths in one diff, at most.
pub(crate) const DIFF_CHANGE_LIMIT: usize = 50_000;

/// Trees one diff reads before it stops and reports what it has.
const DIFF_TREE_READ_LIMIT: usize = 10_000;

/// Commits one merge-base walk reads before it stops.
const MERGE_BASE_MAX_COMMITS: u64 = 250_000;

/// Why a query, a ref update or a commit has no answer.
#[derive(Debug)]
pub enum Error {
    /// The repository is not there.
    NotFound,
    /// The repository has no object with this id.
    Missing(Oid),
    /// The object is not of a kind the call takes.
    WrongKind {
        /// The object the caller named.
        oid: Oid,
        /// What it is.
        kind: Kind,
        /// What the call takes in its place, such as "a diff is of a commit".
        role: &'static str,
    },
    /// The object has no such path under it.
    NoPath(String),
    /// The revision names no ref, or walks past a root commit.
    NoRevision(String),
    /// The request does not describe something git takes.
    Invalid(String),
    /// The branch is not where the request expected it.
    Moved(String),
    /// Other writers kept moving what the call changes: "the branch" or
    /// "the refs".
    Contended(&'static str),
    /// Storage or the ledger failed, or disagreed with itself.
    Failed(anyhow::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NotFound => f.write_str("no such repository"),
            Error::Missing(oid) => write!(f, "no object {oid}"),
            Error::WrongKind { oid, kind, role } => {
                write!(f, "{oid} is a {}, and {role}", kind.name())
            }
            Error::NoPath(path) => write!(f, "no path {path}"),
            Error::NoRevision(rev) => write!(f, "no revision {rev}"),
            Error::Invalid(why) | Error::Moved(why) => f.write_str(why),
            Error::Contended(what) => write!(f, "other writers kept moving {what}"),
            Error::Failed(e) => write!(f, "{e:#}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<anyhow::Error> for Error {
    fn from(e: anyhow::Error) -> Self {
        if is_not_found(&e) {
            Error::NotFound
        } else {
            Error::Failed(e)
        }
    }
}

/// `repo` as of every write committed before the call.
///
/// # Errors
///
/// [`Error::NotFound`] if the repository is not there.
pub(crate) async fn snapshot(compute: &Compute, repo: &str) -> Result<Arc<Snapshot>, Error> {
    Ok(compute
        .repo_for_read(repo, true)
        .await?
        .ok_or(Error::NotFound)?
        .snapshot())
}

/// Whether `descendant` is `ancestor` or has it in its history; `false` when
/// either is not a commit the repository stores.
///
/// # Errors
///
/// The commit graph disagrees with the object tables.
pub(crate) async fn is_ancestor(
    snap: &Arc<Snapshot>,
    ancestor: Oid,
    descendant: Oid,
) -> Result<bool> {
    blocking(snap, move |s| {
        let (Some(a), Some(d)) = (
            s.lookup_kind(&ancestor, Kind::Commit),
            s.lookup_kind(&descendant, Kind::Commit),
        ) else {
            return Ok(false);
        };
        reaches(s, [d], a)
    })
    .await
}

/// The best common ancestors of two commits.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct MergeBases {
    /// Newest first; empty when the histories share nothing.
    pub bases: Vec<Oid>,
    /// The walk stopped at its budget, so `bases` may be incomplete.
    pub exhausted: bool,
}

/// `git merge-base --all` of `a` and `b`, reading at most `max_commits`
/// commits; nothing when either is not a stored commit.
///
/// # Errors
///
/// The commit graph disagrees with the object tables.
pub(crate) async fn merge_bases(snap: &Arc<Snapshot>, a: Oid, b: Oid) -> Result<MergeBases> {
    blocking(snap, move |s| {
        let (Some(a), Some(b)) = (
            s.lookup_kind(&a, Kind::Commit),
            s.lookup_kind(&b, Kind::Commit),
        ) else {
            return Ok(MergeBases::default());
        };
        let budget = usize::try_from(MERGE_BASE_MAX_COMMITS).unwrap_or(usize::MAX);
        let (mut found, exhausted) = paint_down_to_common(s, a, b, budget)?;
        // Ids are given in push order, so newer commits sort first.
        found.sort_unstable_by(|x, y| y.cmp(x));
        Ok(MergeBases {
            bases: found.into_iter().map(|d| s.oid(d)).collect(),
            exhausted,
        })
    })
    .await
}

/// Someone a commit names, as git stored it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Identity {
    /// Raw bytes: git does not require UTF-8.
    pub name: Vec<u8>,
    /// Raw bytes, as `name`.
    pub email: Vec<u8>,
    /// Seconds since the epoch.
    pub seconds: i64,
    /// The time zone, in seconds east of UTC.
    pub offset_seconds: i32,
}

impl Identity {
    /// The identity as a commit writes it.
    fn signature(&self) -> Signature<'_> {
        Signature {
            name: &self.name,
            email: &self.email,
            seconds: self.seconds,
            offset_seconds: self.offset_seconds,
        }
    }
}

impl From<Signature<'_>> for Identity {
    fn from(who: Signature<'_>) -> Self {
        Identity {
            name: who.name.to_vec(),
            email: who.email.to_vec(),
            seconds: who.seconds,
            offset_seconds: who.offset_seconds,
        }
    }
}

/// A commit, parsed for display.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommitDetails {
    /// The commit's own id.
    pub id: Oid,
    /// Its root tree.
    pub tree: Oid,
    /// In the order the commit gives them.
    pub parents: Vec<Oid>,
    /// Who wrote the change.
    pub author: Identity,
    /// Who applied it.
    pub committer: Identity,
    /// The first line of the message.
    pub summary: Vec<u8>,
    /// The rest of the message, less one blank line after the summary.
    pub body: Vec<u8>,
}

/// One page of first-parent history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommitPage {
    /// Newest first.
    pub commits: Vec<CommitDetails>,
    /// Where the next page starts; `None` at the end of history.
    pub next: Option<Oid>,
}

/// The page size for a request that asked for `asked`: zero means `max`.
#[must_use]
pub(crate) fn page_limit(asked: u32, max: u32) -> u32 {
    if asked == 0 { max } else { max.min(asked) }
}

/// `tip` and its first parents, at most `limit` (see [`page_limit`]) commits;
/// with a `path`, only those that changed what is at it, from at most
/// [`PATH_SCAN_LIMIT`] walked.
///
/// # Errors
///
/// `tip` is not a stored commit, `path` is misspelled, or a read failed.
pub(crate) async fn list_commits(
    snap: &Arc<Snapshot>,
    tip: Oid,
    limit: u32,
    path: &[u8],
) -> Result<CommitPage, Error> {
    let limit = usize::try_from(page_limit(limit, COMMIT_PAGE_LIMIT)).unwrap_or(usize::MAX);
    let names = revision::path_names(path)?;
    let walk = if names.is_empty() {
        limit
    } else {
        PATH_SCAN_LIMIT
    };
    let walked = blocking(snap, move |s| match s.lookup_kind(&tip, Kind::Commit) {
        Some(d) => first_parents(s, d, walk.saturating_add(1)),
        None => Ok(Vec::new()),
    })
    .await?;
    if walked.is_empty() {
        return Err(not_a_commit(snap, tip, "a history starts at a commit"));
    }
    let (page, next) = if names.is_empty() {
        let page = walked.get(..limit).unwrap_or(walked.as_slice());
        (page.to_vec(), walked.get(limit).copied())
    } else {
        touching(snap, &walked, &names, limit).await?
    };
    let read = snap.load_many(page.iter().copied()).await?;
    let mut commits = Vec::with_capacity(page.len());
    for d in &page {
        let data = read.get(d).context("commit not read")?;
        commits.push(commit_details(snap.oid(*d), data)?);
    }
    Ok(CommitPage {
        commits,
        next: next.map(|d| snap.oid(d)),
    })
}

/// Of `walked`, a first-parent run, the commits whose entry at the path
/// `names` differs from their first parent's, at most `limit`, and where
/// the walk resumes. A root commit counts when the path is in it. The last
/// of `walked` is compared only when it is a root: otherwise the walk
/// stopped short of its parent, and resumes there. The run is read a window
/// at a time, so a page that fills early reads no further.
async fn touching(
    snap: &Arc<Snapshot>,
    walked: &[DenseId],
    names: &[&[u8]],
    limit: usize,
) -> Result<(Vec<DenseId>, Option<DenseId>)> {
    let window = limit.saturating_mul(2).max(64);
    let mut page = Vec::new();
    let mut start = 0usize;
    loop {
        // One past the window, to compare its last commit with.
        let end = start
            .saturating_add(window)
            .saturating_add(1)
            .min(walked.len());
        let run = walked.get(start..end).unwrap_or_default();
        let at = entries_at(snap, run, names).await?;
        let changed = run
            .iter()
            .zip(at.iter().zip(at.iter().skip(1)))
            .enumerate()
            .filter(|(_, (_, (here, before)))| here != before);
        for (i, (d, _)) in changed {
            page.push(*d);
            if page.len() >= limit {
                return Ok((page, walked.get(start + i + 1).copied()));
            }
        }
        if end < walked.len() {
            // The run's last commit is compared in the next run.
            start = end - 1;
            continue;
        }
        return Ok(match (run.last(), at.last()) {
            (Some(d), _) if snap.commit(*d).is_some_and(|c| !c.parents.is_empty()) => {
                (page, Some(*d))
            }
            (Some(d), Some(Some(_))) => {
                page.push(*d);
                (page, None)
            }
            _ => (page, None),
        });
    }
}

/// The [`Side`] at the path `names` in each of `commits`, one tree level at
/// a time, so each level's trees are read together and each distinct tree
/// once. The mode counts, as `git log -- <path>` counts a `chmod +x`.
async fn entries_at(
    snap: &Arc<Snapshot>,
    commits: &[DenseId],
    names: &[&[u8]],
) -> Result<Vec<Option<Side>>> {
    let mut at: Vec<Option<Side>> = commits
        .iter()
        .map(|d| {
            snap.commit(*d)
                .map(|c| (snap.oid(c.tree), EntryMode::TREE.0))
        })
        .collect();
    for name in names {
        let trees: Vec<Oid> = at
            .iter()
            .flatten()
            .map(|(oid, _)| *oid)
            .collect::<HashSet<Oid>>()
            .into_iter()
            .filter(|o| snap.lookup_kind(o, Kind::Tree).is_some())
            .collect();
        let found: HashMap<Oid, Option<Side>> = read_tree_data(snap, &trees)
            .await?
            .into_iter()
            .map(|(tree, data)| {
                let entry = tree_entries(snap.format(), &data)
                    .filter_map(Result::ok)
                    .find(|e| e.name == *name)
                    .map(|e| (e.oid, e.mode.canonical().0));
                (tree, entry)
            })
            .collect();
        for slot in &mut at {
            *slot = slot.and_then(|(o, _)| found.get(&o).copied().flatten());
        }
    }
    Ok(at)
}

/// Why `oid`, which the call takes as `role`, cannot start a walk over
/// commits.
fn not_a_commit(snap: &Snapshot, oid: Oid, role: &'static str) -> Error {
    match snap.lookup(&oid) {
        None => Error::Missing(oid),
        Some(d) => match snap.kind(d) {
            Kind::Commit => Error::Failed(anyhow!("commit {oid} has no graph node")),
            kind => Error::WrongKind { oid, kind, role },
        },
    }
}

/// An object's kind and content.
///
/// # Errors
///
/// The object is not stored, or a read failed.
pub(crate) async fn get_object(
    snap: &Arc<Snapshot>,
    oid: Oid,
) -> Result<(Kind, Arc<Vec<u8>>), Error> {
    let d = snap.lookup(&oid).ok_or(Error::Missing(oid))?;
    Ok((snap.kind(d), snap.load(d).await?))
}

/// Indexed sizes avoid decoding object contents.
pub(crate) async fn stat_objects(
    snap: &Arc<Snapshot>,
    oids: Vec<Oid>,
) -> Result<Vec<Option<(Kind, u64)>>> {
    blocking(snap, move |snap| {
        Ok(oids
            .iter()
            .map(|oid| snap.lookup(oid).map(|id| (snap.kind(id), snap.size(id))))
            .collect())
    })
    .await
}

/// One path a tree listing names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TreeItem {
    /// From the listing's root, `/`-joined, in git's raw bytes.
    pub path: Vec<u8>,
    /// What the entry names.
    pub oid: Oid,
    /// A tree, a blob, or (a submodule) the commit it pins, which is not
    /// stored here.
    pub kind: Kind,
    /// Git's mode for the entry, as the tree stores it.
    pub mode: u32,
    /// A blob's decoded size; zero for anything else.
    pub size: u64,
}

/// Which part of a tree a listing covers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TreeScope {
    /// The directory to list, `/`-joined from the root; empty is the root.
    pub path: Vec<u8>,
    /// How many levels below `path` to name; zero is all of them.
    pub depth: u32,
    /// Name submodules too.
    pub submodules: bool,
}

/// One page of a tree listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TreePage {
    /// In git's order: each directory just before what is in it.
    pub items: Vec<TreeItem>,
    /// The last of `items` relative to `scope.path`, when more follow it.
    pub next: Option<Vec<u8>>,
}

/// One directory the walk is in: its tree, the path it is at, which of its
/// children comes next, and how deep its children are below the listing.
struct Open {
    tree: Oid,
    prefix: Vec<u8>,
    next: usize,
    depth: u32,
}

/// The tree a listing of `path` in `start` (a tree, or a commit's root tree)
/// lists.
///
/// # Errors
///
/// `start` is not a stored tree or commit, `path` is not a directory in it,
/// or a read failed.
pub(crate) async fn listed_tree(
    snap: &Arc<Snapshot>,
    start: Oid,
    path: &[u8],
) -> Result<Oid, Error> {
    let root = root_tree(snap, start).await?;
    match revision::entry_at(snap, root, path).await? {
        (tree, Kind::Tree) => Ok(tree),
        _ => Err(Error::Invalid(format!(
            "{} is not a directory, and a listing is of one",
            String::from_utf8_lossy(path)
        ))),
    }
}

/// The paths under tree `dir`, which is at `scope.path` (see
/// [`listed_tree`]), in git's order (`git ls-tree -r -t`), `scope.depth`
/// levels of them, at most `limit` (see [`page_limit`]); gitlinks only when
/// `scope.submodules` asks. With `after`, the page starts after that path of
/// an earlier page of `dir`.
///
/// # Errors
///
/// `dir` is not a stored tree, `after` is not a path of this listing, or a
/// read failed.
pub(crate) async fn list_tree(
    snap: &Arc<Snapshot>,
    dir: Oid,
    scope: &TreeScope,
    limit: u32,
    after: Option<Vec<u8>>,
) -> Result<TreePage, Error> {
    let limit = usize::try_from(page_limit(limit, TREE_ENTRY_LIMIT)).unwrap_or(usize::MAX);
    let stale = || Error::Invalid("the page token is not from this listing".into());
    revision::path_names(&scope.path)?;
    // `dir` comes from a page token on every page after the first.
    if snap.lookup_kind(&dir, Kind::Tree).is_none() {
        return Err(stale());
    }
    let mut trees: HashMap<Oid, Vec<Child>> = HashMap::new();
    read_trees(snap, &[dir], &mut trees).await?;
    let mut open = vec![Open {
        tree: dir,
        prefix: scope.path.clone(),
        next: 0,
        depth: 1,
    }];
    if let Some(last) = after {
        // Back to where the last page stopped: in each directory on its path,
        // the child after the one the path goes through.
        let names: Vec<&[u8]> = last.split(|b| *b == b'/').collect();
        for (i, name) in names.iter().enumerate() {
            let top = open.last_mut().ok_or_else(stale)?;
            let at = trees
                .get(&top.tree)
                .and_then(|children| children.iter().position(|c| c.name == *name))
                .ok_or_else(stale)?;
            top.next = at + 1;
            let below = i + 1 < names.len();
            if !enter(snap, &mut trees, &mut open, scope, limit).await? && below {
                return Err(stale());
            }
        }
    }
    let mut page = TreePage {
        items: Vec::new(),
        next: None,
    };
    while let Some(top) = open.last_mut() {
        let Some(c) = trees.get(&top.tree).and_then(|cs| cs.get(top.next)) else {
            open.pop();
            continue;
        };
        top.next += 1;
        if c.is_commit && !scope.submodules {
            continue;
        }
        if page.items.len() == limit {
            page.next = page
                .items
                .last()
                .map(|item| relative(&scope.path, &item.path));
            return Ok(page);
        }
        let kind = EntryMode(c.mode).kind().unwrap_or(Kind::Commit);
        page.items.push(TreeItem {
            path: join(&top.prefix, &c.name),
            oid: c.oid,
            kind,
            mode: c.mode,
            // By kind, a lookup searches one section of the index, not each in turn.
            size: (kind == Kind::Blob)
                .then(|| snap.lookup_kind(&c.oid, Kind::Blob).map(|d| snap.size(d)))
                .flatten()
                .unwrap_or(0),
        });
        let left = limit.saturating_sub(page.items.len());
        enter(snap, &mut trees, &mut open, scope, left).await?;
    }
    Ok(page)
}

/// Open the child of the top directory just passed (`next - 1`) when it is a
/// directory the listing goes into, reading it and the directories after it
/// there in one batch, as many as a page with `room` entries left can reach.
/// Whether it was opened.
async fn enter(
    snap: &Arc<Snapshot>,
    trees: &mut HashMap<Oid, Vec<Child>>,
    open: &mut Vec<Open>,
    scope: &TreeScope,
    room: usize,
) -> Result<bool, Error> {
    let Some(top) = open.last() else {
        return Ok(false);
    };
    let children = trees.get(&top.tree).map_or(&[][..], Vec::as_slice);
    let Some(c) = top.next.checked_sub(1).and_then(|i| children.get(i)) else {
        return Ok(false);
    };
    if !c.is_tree || (scope.depth != 0 && top.depth >= scope.depth) {
        return Ok(false);
    }
    let (tree, prefix, depth) = (c.oid, join(&top.prefix, &c.name), top.depth + 1);
    if !trees.contains_key(&tree) {
        // Each directory is an entry, so a page reaches no more of them.
        let mut budget = room.max(1);
        let mut batch: Vec<Oid> = children
            .get(top.next - 1..)
            .unwrap_or_default()
            .iter()
            .filter(|c| c.is_tree && !trees.contains_key(&c.oid))
            .map(|c| c.oid)
            .take(budget)
            .collect();
        // Read what is below the batch a level at a time too, so a listing
        // costs a read per level rather than one per directory.
        let mut level = depth;
        while !batch.is_empty() {
            read_trees(snap, &batch, trees).await?;
            budget = budget.saturating_sub(batch.len());
            if budget == 0 || (scope.depth != 0 && level >= scope.depth) {
                break;
            }
            let mut seen = HashSet::new();
            batch = batch
                .iter()
                .filter_map(|t| trees.get(t))
                .flatten()
                .filter(|c| c.is_tree && !trees.contains_key(&c.oid) && seen.insert(c.oid))
                .map(|c| c.oid)
                .take(budget)
                .collect();
            level += 1;
        }
    }
    open.push(Open {
        tree,
        prefix,
        next: 0,
        depth,
    });
    Ok(true)
}

/// `path` below the listing's directory `dir`.
fn relative(dir: &[u8], path: &[u8]) -> Vec<u8> {
    if dir.is_empty() {
        path.to_vec()
    } else {
        path.get(dir.len() + 1..).unwrap_or_default().to_vec()
    }
}

/// The tree a listing starts at.
async fn root_tree(snap: &Arc<Snapshot>, start: Oid) -> Result<Oid, Error> {
    let d = snap.lookup(&start).ok_or(Error::Missing(start))?;
    match snap.kind(d) {
        Kind::Tree => Ok(start),
        Kind::Commit => Ok(parse_commit(&snap.load(d).await?)?.tree),
        kind => Err(Error::WrongKind {
            oid: start,
            kind,
            role: "a listing starts at a commit or a tree",
        }),
    }
}

/// One file a diff found changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FileChange {
    /// From the root, `/`-joined, in git's raw bytes.
    pub path: Vec<u8>,
    /// The entry before; `None` when the path is new.
    pub old: Option<ChangedEntry>,
    /// The entry after; `None` when the path is gone.
    pub new: Option<ChangedEntry>,
    /// Where `old` was, for a rename.
    pub old_path: Option<Vec<u8>>,
    /// How alike a rename's sides are, from 1 to 100; zero otherwise.
    pub similarity_percent: u32,
}

/// One side of a [`FileChange`]: a blob, or a submodule's commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ChangedEntry {
    pub oid: Oid,
    /// [`Kind::Blob`], or [`Kind::Commit`] for a submodule.
    pub kind: Kind,
    /// Git's mode, canonical as git compares it.
    pub mode: u32,
    /// A blob's decoded size; `None` for a submodule or a blob not stored.
    pub size: Option<u64>,
}

/// The files that differ between two commits.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct CommitDiff {
    /// Sorted by path, as UTF-8 with invalid bytes replaced.
    pub changes: Vec<FileChange>,
    /// The diff stopped at a limit, so `changes` is a prefix of the answer.
    pub truncated: bool,
    /// Rename pairing stopped comparing contents at a limit.
    pub renames_incomplete: bool,
}

/// The paths a diff is limited to: each, and what is under it; none is
/// every path.
#[derive(Debug, Clone, Default)]
pub(crate) struct Selection(BTreeSet<Vec<u8>>);

impl Selection {
    /// `paths`, each spelled as [`revision::path_names`] takes it.
    ///
    /// # Errors
    ///
    /// A path is misspelled.
    pub(crate) fn new(paths: impl IntoIterator<Item = Vec<u8>>) -> Result<Self, Error> {
        let paths: BTreeSet<Vec<u8>> = paths.into_iter().collect();
        for path in &paths {
            revision::path_names(path)?;
        }
        Ok(Self(paths))
    }

    /// `path` is selected, or under a selected path.
    fn holds(&self, path: &[u8]) -> bool {
        // The root, each directory on the way, and the path itself.
        self.0.is_empty()
            || (0..=path.len())
                .filter(|&end| end == 0 || end == path.len() || path.get(end) == Some(&b'/'))
                .any(|end| path.get(..end).is_some_and(|p| self.0.contains(p)))
    }

    /// The directory at `path` holds something selected.
    fn enters(&self, path: &[u8]) -> bool {
        let mut under = path.to_vec();
        under.push(b'/');
        // Every path under `under` sorts in one run that starts at it.
        self.holds(path)
            || self
                .0
                .range::<[u8], _>((Bound::Included(under.as_slice()), Bound::Unbounded))
                .next()
                .is_some_and(|p| p.starts_with(&under))
    }
}

/// The files that differ between `commit` and `base`, or its first parent
/// when there is no base (a root commit is diffed against nothing), at the
/// paths `selection` holds, with renames at least `renames` alike paired.
///
/// A change of mode alone is a change, and a submodule is a path whose
/// entry names a commit. A path that turns from a file or a submodule to a
/// directory, or back, is both a removal and an addition.
///
/// # Errors
///
/// `commit` or `base` is not a stored commit, a blob to compare is not
/// stored, or a read failed.
pub(crate) async fn diff_commit(
    snap: &Arc<Snapshot>,
    commit: Oid,
    base: Option<Oid>,
    selection: Selection,
    renames: Option<Similarity>,
) -> Result<CommitDiff, Error> {
    const OF: &str = "a diff is of a commit";
    let older = if let Some(base) = base {
        for (oid, role) in [(commit, OF), (base, "a diff is against a commit")] {
            if snap.lookup_kind(&oid, Kind::Commit).is_none() {
                return Err(not_a_commit(snap, oid, role));
            }
        }
        Some(base)
    } else {
        let walked = blocking(snap, move |s| match s.lookup_kind(&commit, Kind::Commit) {
            Some(d) => first_parents(s, d, 2),
            None => Ok(Vec::new()),
        })
        .await?;
        if walked.is_empty() {
            return Err(not_a_commit(snap, commit, OF));
        }
        walked.get(1).map(|d| snap.oid(*d))
    };
    let new_root = commit_tree(snap, commit).await?;
    let old_root = match older {
        Some(o) => Some(commit_tree(snap, o).await?),
        None => None,
    };
    let diff = diff_trees(snap, old_root, new_root, Arc::new(selection)).await?;
    let complete = diff.unreadable.is_empty();
    let mut changes = changed_files(snap, diff);
    let mut renames_incomplete = false;
    if let Some(min) = renames {
        let paired = renames::pair(snap, changes, min).await?;
        (changes, renames_incomplete) = (paired.changes, paired.incomplete);
    }
    // The API sends paths as strings, and sorted them as strings.
    changes.sort_by_cached_key(|c| String::from_utf8_lossy(&c.path).into_owned());
    let truncated = changes.len() > DIFF_CHANGE_LIMIT || !complete;
    changes.truncate(DIFF_CHANGE_LIMIT);
    Ok(CommitDiff {
        changes,
        truncated,
        renames_incomplete,
    })
}

/// The root tree of a stored commit.
async fn commit_tree(snap: &Arc<Snapshot>, commit: Oid) -> Result<Oid> {
    let d = snap
        .lookup_kind(&commit, Kind::Commit)
        .with_context(|| format!("commit {commit} missing"))?;
    Ok(parse_commit(&snap.load(d).await?)?.tree)
}

/// A tree entry, as diffs and listings use it.
#[derive(Debug, Clone)]
struct Child {
    oid: Oid,
    is_tree: bool,
    is_commit: bool,
    mode: u32,
    name: Vec<u8>,
}

/// The entries of a tree of a `format` repository; none for one that does
/// not parse, as before.
fn children(format: ObjectFormat, data: &[u8]) -> Vec<Child> {
    tree_entries(format, data)
        .map(|e| {
            e.map(|e| Child {
                oid: e.oid,
                is_tree: e.mode.is_tree(),
                is_commit: e.mode.is_gitlink(),
                mode: e.mode.0,
                name: e.name.to_vec(),
            })
        })
        .collect::<Result<Vec<_>>>()
        .unwrap_or_default()
}

/// Read `oids` (trees) into `into`, loading what is not local.
async fn read_trees(
    snap: &Arc<Snapshot>,
    oids: &[Oid],
    into: &mut HashMap<Oid, Vec<Child>>,
) -> Result<()> {
    for (oid, data) in read_tree_data(snap, oids).await? {
        into.insert(oid, children(snap.format(), &data));
    }
    Ok(())
}

/// The data of the trees `oids`, each once, loading what is not local.
async fn read_tree_data(snap: &Arc<Snapshot>, oids: &[Oid]) -> Result<HashMap<Oid, Arc<Vec<u8>>>> {
    let ds = oids
        .iter()
        .map(|o| {
            snap.lookup_kind(o, Kind::Tree)
                .with_context(|| format!("tree {o} is missing"))
        })
        .collect::<Result<Vec<_>>>()?;
    let read = snap.load_many(ds).await?;
    Ok(read
        .into_iter()
        .map(|(d, data)| (snap.oid(d), data))
        .collect())
}

/// One pass of a diff over the trees read so far.
#[derive(Debug, Default)]
struct TreeDiff {
    /// Paths whose content or mode differs: (path, is a tree, old, new).
    changes: Vec<(Vec<u8>, bool, Option<Side>, Side)>,
    /// Paths that are gone: (path, was a tree, old).
    removals: Vec<(Vec<u8>, bool, Side)>,
    /// Trees the pass needed and did not have, each once.
    unreadable: Vec<Oid>,
}

/// Diff two trees at the paths `selection` holds, reading what each pass
/// lacked, until a pass needs nothing more or [`DIFF_TREE_READ_LIMIT`] trees
/// are read; the rounds decide where a diff stops.
async fn diff_trees(
    snap: &Arc<Snapshot>,
    old_root: Option<Oid>,
    new_root: Oid,
    selection: Arc<Selection>,
) -> Result<TreeDiff> {
    let mut read: HashMap<Oid, Vec<Child>> = HashMap::new();
    loop {
        let selection = Arc::clone(&selection);
        let (diff, back) = tokio::task::spawn_blocking(move || {
            let diff = diff_pass(&read, old_root, new_root, &selection);
            (diff, read)
        })
        .await?;
        read = back;
        if diff.unreadable.is_empty() || read.len() >= DIFF_TREE_READ_LIMIT {
            return Ok(diff);
        }
        read_trees(snap, &diff.unreadable, &mut read).await?;
    }
}

/// One pass: every path `selection` holds that differs under the trees in
/// `read`, removals included, and the trees it could not descend into.
fn diff_pass(
    read: &HashMap<Oid, Vec<Child>>,
    old_root: Option<Oid>,
    new_root: Oid,
    selection: &Selection,
) -> TreeDiff {
    let mut out = TreeDiff::default();
    if old_root == Some(new_root) {
        return out;
    }
    let mut stack: Vec<(Vec<u8>, Option<Oid>, Option<Oid>)> =
        vec![(Vec::new(), old_root, Some(new_root))];
    while let Some((prefix, old, new)) = stack.pop() {
        let mut fetch = |oid: Option<Oid>| match oid {
            None => Some(&[][..]),
            Some(o) => {
                let got = read.get(&o).map(Vec::as_slice);
                if got.is_none() {
                    out.unreadable.push(o);
                }
                got
            }
        };
        let old_entries = fetch(old);
        let new_entries = fetch(new);
        let (Some(old_entries), Some(new_entries)) = (old_entries, new_entries) else {
            continue;
        };
        let mut previous: HashMap<&[u8], &Child> =
            old_entries.iter().map(|e| (e.name.as_slice(), e)).collect();
        for entry in new_entries {
            let was = previous.remove(entry.name.as_slice());
            if was.is_some_and(|w| side(w) == side(entry)) {
                continue;
            }
            let path = join(&prefix, &entry.name);
            // A file and a submodule at one path are one change, as in
            // git's `T` status; only a directory splits into paths.
            let old = was.filter(|w| w.is_tree == entry.is_tree).map(side);
            if let Some(gone) = was.filter(|w| w.is_tree != entry.is_tree) {
                removed(&mut out, &mut stack, selection, path.clone(), gone);
            }
            if entry.is_tree && selection.enters(&path) {
                stack.push((path.clone(), old.map(|(oid, _)| oid), Some(entry.oid)));
            }
            if selection.holds(&path) {
                out.changes.push((path, entry.is_tree, old, side(entry)));
            }
        }
        let mut gone: Vec<&Child> = previous.into_values().collect();
        gone.sort_by(|a, b| a.name.cmp(&b.name));
        for entry in gone {
            removed(
                &mut out,
                &mut stack,
                selection,
                join(&prefix, &entry.name),
                entry,
            );
        }
    }
    let mut named = HashSet::new();
    out.unreadable.retain(|o| named.insert(*o));
    out
}

/// An entry's id and canonical mode, which is what a diff compares.
type Side = (Oid, u32);

/// The [`Side`] of `entry`.
fn side(entry: &Child) -> Side {
    (entry.oid, EntryMode(entry.mode).canonical().0)
}

/// Record a removed path `selection` holds, and queue a removed tree that
/// holds one so its paths are named.
fn removed(
    out: &mut TreeDiff,
    stack: &mut Vec<(Vec<u8>, Option<Oid>, Option<Oid>)>,
    selection: &Selection,
    path: Vec<u8>,
    entry: &Child,
) {
    if entry.is_tree && selection.enters(&path) {
        stack.push((path.clone(), Some(entry.oid), None));
    }
    if selection.holds(&path) {
        out.removals.push((path, entry.is_tree, side(entry)));
    }
}

/// The files of a diff, in no order.
fn changed_files(snap: &Snapshot, diff: TreeDiff) -> Vec<FileChange> {
    let entry = |(oid, mode): Side| {
        let kind = EntryMode(mode).kind().unwrap_or(Kind::Commit);
        ChangedEntry {
            oid,
            kind,
            mode,
            size: (kind == Kind::Blob)
                .then(|| snap.lookup_kind(&oid, Kind::Blob).map(|d| snap.size(d)))
                .flatten(),
        }
    };
    let added = diff
        .changes
        .into_iter()
        .filter(|(_, is_tree, _, _)| !is_tree)
        .map(|(path, _, old, new)| FileChange {
            path,
            old: old.map(entry),
            new: Some(entry(new)),
            old_path: None,
            similarity_percent: 0,
        });
    let gone = diff
        .removals
        .into_iter()
        .filter(|(_, is_tree, _)| !is_tree)
        .map(|(path, _, old)| FileChange {
            path,
            old: Some(entry(old)),
            new: None,
            old_path: None,
            similarity_percent: 0,
        });
    added.chain(gone).collect()
}

/// `name` under `prefix`.
fn join(prefix: &[u8], name: &[u8]) -> Vec<u8> {
    let mut path = Vec::with_capacity(prefix.len() + 1 + name.len());
    if !prefix.is_empty() {
        path.extend_from_slice(prefix);
        path.push(b'/');
    }
    path.extend_from_slice(name);
    path
}

/// A commit, with its message split into a summary and a body.
fn commit_details(id: Oid, data: &[u8]) -> Result<CommitDetails> {
    let commit = parse_commit(data)?;
    let message = commit.message;
    let end = message
        .iter()
        .position(|b| *b == b'\n')
        .unwrap_or(message.len());
    let rest = message.get(end + 1..).unwrap_or_default();
    Ok(CommitDetails {
        id,
        tree: commit.tree,
        parents: commit.parents,
        author: commit.author.into(),
        committer: commit.committer.into(),
        summary: message.get(..end).unwrap_or_default().to_vec(),
        body: rest.strip_prefix(b"\n").unwrap_or(rest).to_vec(),
    })
}

/// `items` without repeats, in order.
fn unique<T: Copy + Eq + std::hash::Hash>(items: impl IntoIterator<Item = T>) -> Vec<T> {
    let mut seen = HashSet::new();
    items.into_iter().filter(|x| seen.insert(*x)).collect()
}

/// Run `f` on the blocking pool: graph walks are CPU work.
async fn blocking<T: Send + 'static>(
    snap: &Arc<Snapshot>,
    f: impl FnOnce(&Snapshot) -> Result<T> + Send + 'static,
) -> Result<T> {
    let snap = snap.clone();
    tokio::task::spawn_blocking(move || f(&snap)).await?
}

/// A pack for a push to a remote, planned and ready to write.
pub struct PushPack {
    snap: Arc<Snapshot>,
    plan: Plan,
}

impl fmt::Debug for PushPack {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PushPack")
            .field("objects", &self.objects())
            .finish_non_exhaustive()
    }
}

impl PushPack {
    /// The number of objects in the pack.
    #[must_use]
    pub fn objects(&self) -> usize {
        self.plan.objects.len()
    }

    /// Write the whole pack (header, entries, trailer) to `sink`.
    ///
    /// # Errors
    ///
    /// Storage failed, or `sink` did.
    pub async fn write(self, sink: Sink) -> Result<()> {
        write_pack(self.snap, self.plan, sink).await
    }
}

/// The pack a git `receive-pack` needs to move a remote's refs to `wants`,
/// when the remote holds `haves`: every object reachable from `wants` and
/// not from `haves`, as `git send-pack` sends it.
///
/// Haves this repository does not hold are ignored, and tags among them
/// count for what they point at. The pack is never thin: every delta has its
/// base in the pack. Deltas name their bases by object id, as every
/// receiver takes. A push of deletions only sends no pack: that is the
/// caller's choice, as this always plans one.
///
/// # Errors
///
/// [`Error::Missing`] if a want is not in the repository.
pub async fn pack_for_push(
    snap: &Arc<Snapshot>,
    wants: &[Oid],
    haves: &[Oid],
) -> Result<PushPack, Error> {
    if let Some(w) = wants.iter().find(|w| snap.lookup(w).is_none()) {
        return Err(Error::Missing(*w));
    }
    let held: Vec<DenseId> = haves.iter().filter_map(|h| snap.lookup(h)).collect();
    let mut have_oids: Vec<Oid> = haves.to_vec();
    for p in read_peeled(snap, held).await? {
        have_oids.extend(p.end.map(|d| snap.oid(d)));
    }
    let have_set: HashSet<Oid> = have_oids.iter().copied().collect();
    let args = FetchArgs {
        // A want the remote has needs nothing sent, as with git.
        wants: unique(wants.iter().copied().filter(|w| !have_set.contains(w))),
        haves: have_oids,
        ..Default::default()
    };
    let plan = if args.wants.is_empty() {
        Plan::default()
    } else {
        plan(snap, &args).await?
    };
    Ok(PushPack {
        snap: snap.clone(),
        plan,
    })
}

#[cfg(test)]
mod tests {
    use super::revision::tests::{fixture, git, snapshot_of};
    use super::*;

    /// A path's history is `git log --first-parent -- <path>`, whole and a
    /// page at a time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_paths_history_is_what_git_log_lists() {
        let work = tempfile::tempdir().unwrap();
        fixture(work.path());
        let (_store, snap) = snapshot_of(work.path()).await;
        let main = git(work.path(), &["rev-parse", "main"]).unwrap();
        let main = Oid::from_hex_exact(main.trim().as_bytes()).unwrap();
        for (path, limit) in [
            "a.txt",
            "dir",
            "dir/one.txt",
            "dir/two.txt",
            "side.txt",
            "side.txt/inner",
            "nowhere",
            "a.txt/x",
        ]
        .into_iter()
        .flat_map(|path| [0, 1, 2].map(|limit| (path, limit)))
        {
            let want = git(
                work.path(),
                &["log", "--first-parent", "--format=%H", "main", "--", path],
            )
            .unwrap();
            let got = walk(&snap, main, limit, path).await;
            assert_eq!(
                got,
                want.lines().collect::<Vec<_>>(),
                "{path}, pages of {limit}"
            );
        }
        for bad in ["/a.txt", "dir/", "dir//one.txt", "./dir", ".."] {
            let error = list_commits(&snap, main, 0, bad.as_bytes()).await;
            assert!(matches!(error, Err(Error::Invalid(_))), "{bad}: {error:?}");
        }
    }

    /// A diff of some paths is `git diff-tree -- <path>...`, between every
    /// two commits of the fixture, across adds, deletes, edits and a file
    /// that becomes a directory.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_diff_of_some_paths_is_what_git_diff_tree_lists() {
        let work = tempfile::tempdir().unwrap();
        fixture(work.path());
        let (_store, snap) = snapshot_of(work.path()).await;
        let commits = git(work.path(), &["rev-list", "main"]).unwrap();
        let commits: Vec<&str> = commits.lines().collect();
        let selections: [&[&str]; 10] = [
            &["a.txt"],
            &["dir"],
            &["dir/two.txt"],
            &["side.txt"],
            &["side.txt/inner"],
            &["a.txt/x", "nowhere"],
            &["dir", "dir/one.txt"],
            &["a.txt", "side.txt/inner"],
            &["di"],
            &[""],
        ];
        for (commit, base, paths) in commits.iter().flat_map(|c| {
            commits
                .iter()
                .flat_map(move |b| selections.map(move |paths| (*c, *b, paths)))
        }) {
            let mut args = vec![
                "--literal-pathspecs",
                "diff-tree",
                "-r",
                "--no-renames",
                "--name-only",
                base,
                commit,
            ];
            // Git refuses an empty pathspec; here it is the root.
            args.push("--");
            args.extend(paths.iter().filter(|p| !p.is_empty()));
            let want = git(work.path(), &args).unwrap();
            let oid = |hex: &str| Oid::from_hex_exact(hex.as_bytes()).unwrap();
            let selection = Selection::new(paths.iter().map(|p| p.as_bytes().to_vec())).unwrap();
            let got = diff_commit(&snap, oid(commit), Some(oid(base)), selection, None)
                .await
                .unwrap();
            let got: Vec<String> = got
                .changes
                .iter()
                .map(|c| String::from_utf8(c.path.clone()).unwrap())
                .collect();
            assert_eq!(
                got,
                want.lines().collect::<Vec<_>>(),
                "{base}..{commit} -- {paths:?}"
            );
        }
        for bad in ["/a.txt", "dir/", "dir//one.txt", "./dir", ".."] {
            let error = Selection::new([bad.as_bytes().to_vec()]);
            assert!(matches!(error, Err(Error::Invalid(_))), "{bad}: {error:?}");
        }
    }

    /// A diff of some paths does not need the directories that hold none of
    /// them, and a diff of every path does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_diff_of_some_paths_reads_only_the_trees_on_their_way() {
        let work = tempfile::tempdir().unwrap();
        fixture(work.path());
        let (_store, snap) = snapshot_of(work.path()).await;
        let root = |rev: &str| {
            let hex = git(work.path(), &["rev-parse", &format!("{rev}^{{tree}}")]).unwrap();
            Oid::from_hex_exact(hex.trim().as_bytes()).unwrap()
        };
        // `dir/two.txt` and `side.txt` changed, so both directories differ.
        let (old, new) = (root("main~3"), root("main"));
        let mut read = HashMap::new();
        read_trees(&snap, &[old, new], &mut read).await.unwrap();
        let only =
            |paths: &[&str]| Selection::new(paths.iter().map(|p| p.as_bytes().to_vec())).unwrap();

        let diff = diff_pass(&read, Some(old), new, &only(&["a.txt"]));
        assert!(diff.unreadable.is_empty(), "{:?}", diff.unreadable);
        assert_eq!(diff.changes.len(), 1);

        let diff = diff_pass(&read, Some(old), new, &only(&["dir/two.txt"]));
        assert_eq!(diff.unreadable.len(), 2, "both sides of dir, not side.txt");

        let diff = diff_pass(&read, Some(old), new, &Selection::default());
        assert_eq!(diff.unreadable.len(), 3, "both sides of dir, and side.txt");
    }

    /// Every commit of `path`'s history from `tip`, following each page's
    /// next start.
    async fn walk(snap: &Arc<Snapshot>, tip: Oid, limit: u32, path: &str) -> Vec<String> {
        let (mut got, mut tip) = (Vec::new(), Some(tip));
        while let Some(start) = tip {
            let page = list_commits(snap, start, limit, path.as_bytes())
                .await
                .unwrap();
            got.extend(page.commits.iter().map(|c| c.id.to_hex()));
            tip = page.next;
        }
        got
    }
}
