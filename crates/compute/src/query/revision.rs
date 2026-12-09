//! Revisions as git spells them: `main~2`, `v1.0^{tree}`, `HEAD:src/lib.rs`.
//!
//! A subset of `git rev-parse`: a full object id, `HEAD` or a ref name (with
//! git's short-name rules), then any of `^`, `^N`, `~`, `~N`, `^{}` and
//! `^{commit|tree|blob|tag|object}`, then an optional `:path`. Abbreviated
//! object ids, reflogs (`@{1}`), ranges and `:/search` are not taken: each
//! needs an index or a history this store does not keep.

use std::sync::Arc;

use crate::git::object::{parse_commit, tag_target, tree_entries};
use crate::git::oid::{Kind, Oid};
use crate::repo::view::Snapshot;

use super::{Error, get_object};

/// What a revision names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Resolved {
    /// The object.
    pub oid: Oid,
    /// The full name of the ref the revision started from, when it started
    /// from one.
    pub refname: Option<String>,
}

/// The object `rev` names in `snap`.
///
/// # Errors
///
/// `rev` is not spelled as this takes it, or peels to a kind it cannot be
/// (`Invalid`); it names no ref, parent or object (`NoRevision`, `Missing`)
/// or no path (`NoPath`); or a read failed.
pub(crate) async fn resolve_revision(snap: &Arc<Snapshot>, rev: &str) -> Result<Resolved, Error> {
    let (spec, path) = match rev.split_once(':') {
        Some((spec, path)) => (spec, Some(path)),
        None => (rev, None),
    };
    let base_end = spec.find(['^', '~']).unwrap_or(spec.len());
    let (base, mut ops) = spec.split_at(base_end);
    // No ref name holds `..` or `@{`, so these are ranges and reflogs.
    if base.is_empty() || base.contains("..") || base.contains("@{") {
        return Err(Error::Invalid(format!(
            "{rev:?} is not a revision: a ref or a full object id, then `^`, `~` or `^{{type}}`, then an optional `:path`"
        )));
    }
    let (mut oid, refname) = resolve_base(snap, base)?;
    let mut kind = kind_of(snap, oid)?;
    while let Some(op) = ops.chars().next() {
        ops = ops.get(1..).unwrap_or_default();
        if op == '^' && ops.starts_with('{') {
            let close = ops
                .find('}')
                .ok_or_else(|| Error::Invalid(format!("{rev:?} has an unclosed ^{{")))?;
            let want = ops.get(1..close).unwrap_or_default();
            ops = ops.get(close + 1..).unwrap_or_default();
            (oid, kind) = peel_to(snap, oid, kind, want, rev).await?;
            continue;
        }
        let digits = ops.find(|c: char| !c.is_ascii_digit()).unwrap_or(ops.len());
        let (count, rest) = ops.split_at(digits);
        ops = rest;
        let n: usize = if count.is_empty() {
            1
        } else {
            count
                .parse()
                .map_err(|_too_large| Error::Invalid(format!("{rev:?} has a count out of range")))?
        };
        (oid, kind) = peel_to(snap, oid, kind, "commit", rev).await?;
        if op == '^' {
            if n > 0 {
                oid = parent(snap, oid, n - 1, rev).await?;
            }
        } else {
            for _ in 0..n {
                oid = parent(snap, oid, 0, rev).await?;
            }
        }
    }
    if let Some(path) = path {
        (oid, _) = peel_to(snap, oid, kind, "tree", rev).await?;
        (oid, _) = entry_at(snap, oid, path.as_bytes()).await?;
    }
    Ok(Resolved { oid, refname })
}

/// `oid`, or what it tags when it is an annotated tag, to the end of a chain
/// of them. Anything else, stored or not, is `oid` itself.
///
/// # Errors
///
/// A tag does not parse, or a read failed.
pub(crate) async fn peel_tags(snap: &Arc<Snapshot>, mut oid: Oid) -> Result<Oid, Error> {
    while let Some(d) = snap.lookup(&oid).filter(|d| snap.kind(*d) == Kind::Tag) {
        oid = tag_target(&snap.load(d).await?)?;
    }
    Ok(oid)
}

/// The names of `path`, which is spelled one way only: names joined by
/// single slashes, with no leading or trailing slash and no `.` or `..`.
/// Empty is no names.
///
/// # Errors
///
/// `path` is spelled otherwise (`Invalid`).
pub(crate) fn path_names(path: &[u8]) -> Result<Vec<&[u8]>, Error> {
    if path.is_empty() {
        return Ok(Vec::new());
    }
    let names: Vec<&[u8]> = path.split(|b| *b == b'/').collect();
    // One spelling per path, so a caller cannot tell two apart.
    if names.iter().any(|n| matches!(*n, b"" | b"." | b"..")) {
        return Err(Error::Invalid(format!(
            "{:?} is not a path: names joined by single slashes, with no leading or trailing slash and no `.` or `..`",
            String::from_utf8_lossy(path)
        )));
    }
    Ok(names)
}

/// The entry at `path` (see [`path_names`]) under tree `tree`, and its kind
/// (a submodule's is a commit); an empty path is the tree.
///
/// # Errors
///
/// `path` is misspelled (`Invalid`), nothing is at it (`NoPath`), or a read
/// failed.
pub(crate) async fn entry_at(
    snap: &Arc<Snapshot>,
    tree: Oid,
    path: &[u8],
) -> Result<(Oid, Kind), Error> {
    let (mut oid, mut kind) = (tree, Kind::Tree);
    let mut walked = Vec::new();
    for name in path_names(path)? {
        if !walked.is_empty() {
            walked.push(b'/');
        }
        walked.extend_from_slice(name);
        let missing = || Error::NoPath(String::from_utf8_lossy(&walked).into_owned());
        if kind != Kind::Tree {
            return Err(missing());
        }
        let (_, data) = get_object(snap, oid).await?;
        let entry = tree_entries(snap.format(), &data)
            .filter_map(Result::ok)
            .find(|e| e.name == name)
            .ok_or_else(missing)?;
        (oid, kind) = (entry.oid, entry.kind().unwrap_or(Kind::Commit));
    }
    Ok((oid, kind))
}

/// A full object id, `HEAD`, or a ref by git's short-name rules.
fn resolve_base(snap: &Snapshot, base: &str) -> Result<(Oid, Option<String>), Error> {
    let refs = &snap.meta.refs;
    let named = |name: String| refs.get(&name).map(|oid| (*oid, Some(name)));
    if base == "HEAD" {
        let head = &snap.meta.head;
        return named(head.clone())
            .ok_or_else(|| Error::NoRevision(format!("HEAD ({head} has no commits yet)")));
    }
    if let Some(oid) = Oid::from_hex_exact(base.as_bytes()) {
        return Ok((oid, None));
    }
    // `git rev-parse`'s order, from `gitrevisions(7)`.
    [
        base.to_string(),
        format!("refs/{base}"),
        format!("refs/tags/{base}"),
        format!("refs/heads/{base}"),
        format!("refs/remotes/{base}"),
        format!("refs/remotes/{base}/HEAD"),
    ]
    .into_iter()
    .find_map(named)
    .ok_or_else(|| Error::NoRevision(base.to_string()))
}

fn kind_of(snap: &Snapshot, oid: Oid) -> Result<Kind, Error> {
    snap.lookup(&oid)
        .map(|d| snap.kind(d))
        .ok_or(Error::Missing(oid))
}

/// `oid` peeled until it is a `want`: `""` peels tags, `"object"` is
/// anything, `"tree"` takes a commit's tree.
async fn peel_to(
    snap: &Arc<Snapshot>,
    mut oid: Oid,
    mut kind: Kind,
    want: &str,
    rev: &str,
) -> Result<(Oid, Kind), Error> {
    let target = match want {
        "" | "object" => None,
        "commit" => Some(Kind::Commit),
        "tree" => Some(Kind::Tree),
        "blob" => Some(Kind::Blob),
        "tag" => Some(Kind::Tag),
        other => {
            return Err(Error::Invalid(format!(
                "{rev:?} peels to {other:?}, which is not an object kind"
            )));
        }
    };
    loop {
        match (kind, target) {
            (k, Some(t)) if k == t => return Ok((oid, kind)),
            (Kind::Tag, _) if want != "object" => {
                oid = peel_tags(snap, oid).await?;
                kind = kind_of(snap, oid)?;
            }
            (_, None) => return Ok((oid, kind)),
            (Kind::Commit, Some(Kind::Tree)) => {
                oid = match snap.lookup(&oid).and_then(|d| snap.commit(d)) {
                    Some(c) => snap.oid(c.tree),
                    None => parse_commit(&get_object(snap, oid).await?.1)?.tree,
                };
                kind = Kind::Tree;
            }
            (k, Some(t)) => {
                return Err(Error::Invalid(format!(
                    "{rev:?}: {oid} is a {}, not a {}",
                    k.name(),
                    t.name()
                )));
            }
        }
    }
}

/// Parent `index` (from zero) of commit `oid`, from the commit graph when
/// it has a node there.
async fn parent(snap: &Arc<Snapshot>, oid: Oid, index: usize, rev: &str) -> Result<Oid, Error> {
    let found = match snap.lookup(&oid).and_then(|d| snap.links_of(d)) {
        Some(links) => links
            .parents
            .get(index)
            .map(|p| {
                snap.links(*p)
                    .map(|l| snap.oid(l.id))
                    .ok_or(Error::Missing(oid))
            })
            .transpose()?,
        None => parse_commit(&get_object(snap, oid).await?.1)?
            .parents
            .get(index)
            .copied(),
    };
    found.ok_or_else(|| Error::NoRevision(format!("{rev} ({oid} has no parent {})", index + 1)))
}

#[cfg(test)]
pub(super) mod tests {
    use std::path::Path;
    use std::process::Command;

    use super::*;
    use crate::git::io::{Owned, ReadAt};
    use crate::git::oid::ObjectFormat;
    use crate::git::pack::{full_entry, pack_of};
    use crate::meta::RepoState;
    use crate::repo::{Repos, ingest};
    use crate::storage::Storage;
    use enroute_shared::state::LayerMeta;

    /// `git` in `dir`: its stdout when it succeeds.
    pub(in crate::query) fn git(dir: &Path, args: &[&str]) -> Option<String> {
        let out = Command::new("git")
            .args([
                "-c",
                "user.name=A",
                "-c",
                "user.email=a@x",
                "-c",
                "tag.gpgSign=false",
            ])
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap();
        out.status
            .success()
            .then(|| String::from_utf8(out.stdout).unwrap())
    }

    /// A repository with a merge, a tag of a tag, a tag and a branch of one
    /// name, and a remote-tracking HEAD stored as a plain ref, as Enroute
    /// stores every ref but HEAD. After them, `main` edits, deletes and
    /// re-adds files, turns a file into a directory, and changes a mode
    /// alone, for path history.
    pub(in crate::query) fn fixture(dir: &Path) {
        let run = |args: &[&str]| {
            git(dir, args).unwrap_or_else(|| panic!("git {args:?}"));
        };
        let write = |path: &str, body: &str| {
            let file = dir.join(path);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, body).unwrap();
        };
        run(&["init", "-q", "-b", "main", "--object-format=sha1"]);
        write("a.txt", "a\n");
        run(&["add", "."]);
        run(&["commit", "-qm", "root"]);
        write("dir/one.txt", "one\n");
        run(&["add", "."]);
        run(&["commit", "-qm", "second"]);
        run(&["checkout", "-qb", "side", "HEAD~1"]);
        write("side.txt", "side\n");
        run(&["add", "."]);
        run(&["commit", "-qm", "side"]);
        run(&["checkout", "-q", "main"]);
        run(&["merge", "-q", "--no-ff", "-m", "merge", "side"]);
        run(&["tag", "-a", "-m", "v1", "v1.0"]);
        run(&["tag", "-a", "-m", "outer", "outer", "v1.0"]);
        run(&["branch", "x", "HEAD~1"]);
        run(&["tag", "x", "main"]);
        run(&["update-ref", "refs/remotes/origin/main", "side"]);
        run(&[
            "update-ref",
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/main",
        ]);
        let commit = |message: &str| {
            run(&["add", "-A", "."]);
            run(&["commit", "-qm", message]);
        };
        write("dir/one.txt", "edited\n");
        commit("edit one");
        write("dir/two.txt", "two\n");
        commit("add two");
        run(&["rm", "-q", "a.txt"]);
        commit("drop a");
        write("dir/two.txt", "edited\n");
        commit("edit two");
        write("a.txt", "back\n");
        commit("back a");
        run(&["rm", "-q", "side.txt"]);
        write("side.txt/inner", "inner\n");
        commit("side becomes a dir");
        run(&["update-index", "--chmod=+x", "dir/one.txt"]);
        run(&["commit", "-qm", "only the mode"]);
    }

    /// A snapshot holding every object and ref of the repository at `dir`.
    pub(in crate::query) async fn snapshot_of(dir: &Path) -> (tempfile::TempDir, Arc<Snapshot>) {
        let raw = Command::new("git")
            .args(["cat-file", "--batch-all-objects", "--batch"])
            .current_dir(dir)
            .output()
            .unwrap()
            .stdout;
        let mut entries = Vec::new();
        let mut rest = raw.as_slice();
        while let Some(nl) = rest.iter().position(|b| *b == b'\n') {
            let header = std::str::from_utf8(&rest[..nl]).unwrap();
            let mut fields = header.split(' ').skip(1);
            let kind = match fields.next().unwrap() {
                "commit" => Kind::Commit,
                "tree" => Kind::Tree,
                "blob" => Kind::Blob,
                "tag" => Kind::Tag,
                other => panic!("{other}"),
            };
            let size: usize = fields.next().unwrap().parse().unwrap();
            entries.push(full_entry(kind, &rest[nl + 1..nl + 1 + size]));
            rest = &rest[nl + 2 + size..];
        }

        let store = tempfile::tempdir().unwrap();
        let repos = Repos::new(Storage::for_test(store.path()), 16 << 20);
        let pack: Arc<dyn ReadAt> = Arc::new(Owned(pack_of(ObjectFormat::Sha1, &entries)));
        let empty = repos.handle("empty").snapshot();
        let ws = repos.storage().workspace();
        let (sealed, objects) = ingest::ingest_stored(empty, pack, ws, vec![], None, u64::MAX)
            .await
            .unwrap()
            .layer
            .unwrap();
        let layer = LayerMeta {
            id_span: objects,
            first_id: 0,
            ..sealed.meta(objects, 0)
        };
        let layer = LayerMeta {
            data: Some(sealed.into_bytes().await.unwrap()),
            ..layer
        };

        let mut meta = RepoState::new();
        meta.version = 2;
        meta.layers = vec![layer];
        meta.head = "refs/heads/main".into();
        let refs = git(dir, &["for-each-ref", "--format=%(objectname) %(refname)"]).unwrap();
        for line in refs.lines() {
            let (oid, name) = line.split_once(' ').unwrap();
            let oid = Oid::from_hex_exact(oid.as_bytes()).unwrap();
            meta.refs.insert_mut(name.to_string(), oid);
        }
        repos.on_apply("repo", &Arc::new(meta));
        let snap = repos.handle("repo").wait_version(2).await.unwrap();
        (store, snap)
    }

    /// Every revision in a generated set resolves to the object
    /// `git rev-parse --verify` names, or fails where git fails.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn revisions_resolve_as_git_resolves_them() {
        let work = tempfile::tempdir().unwrap();
        fixture(work.path());
        let (_store, snap) = snapshot_of(work.path()).await;

        let main = git(work.path(), &["rev-parse", "main"]).unwrap();
        let tree = git(work.path(), &["rev-parse", "main^{tree}"]).unwrap();
        let bases = [
            "main",
            "HEAD",
            "side",
            "x",
            "v1.0",
            "outer",
            "heads/main",
            "tags/v1.0",
            "refs/heads/side",
            "origin",
            "origin/main",
            "remotes/origin/HEAD",
            "nope",
            main.trim(),
            tree.trim(),
        ];
        let suffixes = [
            "",
            "^",
            "^0",
            "^1",
            "^2",
            "^3",
            "^^",
            "~",
            "~0",
            "~1",
            "~2",
            "~3",
            "~9",
            "^2~1",
            "~1^2",
            "^{}",
            "^{commit}",
            "^{tree}",
            "^{blob}",
            "^{tag}",
            "^{object}",
            "^{commit}^{tree}",
            "^{tree}^{commit}",
            "^{}~1",
            "^{nothing}",
        ];
        let paths = [
            "",
            ":",
            ":a.txt",
            ":dir",
            ":dir/one.txt",
            ":side.txt",
            ":nowhere",
            ":a.txt/b",
        ];

        for rev in cross(&cross(&bases, &suffixes), &paths) {
            let want = git(work.path(), &["rev-parse", "--verify", "-q", &rev]);
            let got = resolve_revision(&snap, &rev).await.ok();
            assert_eq!(
                got.map(|r| r.oid.to_hex()).as_deref(),
                want.as_deref().map(str::trim),
                "{rev}"
            );
        }
    }

    /// Every `a` followed by every `b`.
    fn cross(a: &[impl AsRef<str>], b: &[&str]) -> Vec<String> {
        a.iter()
            .flat_map(|x| b.iter().map(move |y| format!("{}{y}", x.as_ref())))
            .collect()
    }

    /// The ref a revision starts from is the one git's lookup order picks.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_refname_is_the_one_git_picks() {
        let work = tempfile::tempdir().unwrap();
        fixture(work.path());
        let (_store, snap) = snapshot_of(work.path()).await;
        for rev in ["main", "HEAD", "v1.0~1", "origin", "heads/main"] {
            let want = git(
                work.path(),
                &[
                    "rev-parse",
                    "--symbolic-full-name",
                    rev.split(['~', '^']).next().unwrap(),
                ],
            )
            .unwrap();
            let got = resolve_revision(&snap, rev).await.unwrap();
            assert_eq!(got.refname.as_deref(), Some(want.trim()), "{rev}");
        }
        // git names no ref for an ambiguous name, but resolves it to the tag.
        let x = resolve_revision(&snap, "x").await.unwrap();
        assert_eq!(x.refname.as_deref(), Some("refs/tags/x"));
        let main = git(work.path(), &["rev-parse", "main"]).unwrap();
        assert_eq!(
            resolve_revision(&snap, main.trim()).await.unwrap().refname,
            None
        );
    }
}
