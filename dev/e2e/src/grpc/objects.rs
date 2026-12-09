//! Granular reads: naming one object instead of moving a whole history.

use enroute_api::api::v1alpha1::{
    DiffCommitRequest, FileMode, FindMergeBasesRequest, GetObjectRequest, ListCommitsRequest,
    ListTreeRequest, ObjectKind, ResolvedRevision, get_object_response,
};

use crate::contract::{hex, hexes, oid, repo_key, rev};
use crate::support::git;

use super::support::{absent_oid, contract_with_repo, pushed_repo, pushed_repo_serving, status_of};

/// The point of the whole primitive: read a file's contents by object id,
/// without a packfile and without speaking git.
#[tokio::test]
async fn a_blob_reads_back_byte_for_byte() {
    let (client, id, _tmp, local) = pushed_repo("hello from a blob\n").await;
    let oid = git(&["rev-parse", "HEAD:a.txt"], Some(&local)).await;

    let object = client.get_object(&id, oid.trim()).await.unwrap();
    assert_eq!(object.kind, ObjectKind::Blob);
    assert_eq!(object.size, 18);

    let bytes = object.collect().await.unwrap();
    assert_eq!(&bytes[..], b"hello from a blob\n");
}

#[tokio::test]
async fn stat_objects_preserves_order_and_matches_decoded_headers() {
    let (client, id, _tmp, local, _servers) = pushed_repo_serving("body\n").await;
    git(&["tag", "-a", "v1", "-m", "tag body"], Some(&local)).await;
    git(&["push", "origin", "v1"], Some(&local)).await;

    let mut ids = Vec::new();
    for revision in ["HEAD", "HEAD^{tree}", "HEAD:a.txt", "v1"] {
        ids.push(git(&["rev-parse", revision], Some(&local)).await);
    }
    let missing = absent_oid();
    let requested = [
        ids[2].trim(),
        missing.as_str(),
        ids[0].trim(),
        ids[1].trim(),
        ids[2].trim(),
        ids[3].trim(),
    ];
    let headers = client.stat_objects(&id, &requested).await.unwrap();
    assert_eq!(headers.len(), requested.len());
    assert_eq!(headers[1].kind(), ObjectKind::Unspecified);
    assert_eq!(headers[1].size, 0);
    assert_eq!(headers[0], headers[4]);
    for (index, kind) in [
        (0, ObjectKind::Blob),
        (2, ObjectKind::Commit),
        (3, ObjectKind::Tree),
        (5, ObjectKind::Tag),
    ] {
        let object = client.get_object(&id, requested[index]).await.unwrap();
        assert_eq!(headers[index].kind(), kind);
        assert_eq!(headers[index].size, object.size);
        let git_size = git(&["cat-file", "-s", requested[index]], Some(&local)).await;
        assert_eq!(headers[index].size, git_size.trim().parse::<u64>().unwrap());
    }
}

#[tokio::test]
async fn stat_objects_validates_batch_and_repository() {
    let (client, id) = contract_with_repo().await;
    assert!(client.stat_objects(&id, &[]).await.unwrap().is_empty());
    let missing_oid = absent_oid();
    let maximum = vec![missing_oid.as_str(); 10_000];
    assert_eq!(
        client.stat_objects(&id, &maximum).await.unwrap().len(),
        10_000
    );
    let invalid = client.stat_objects(&id, &["zz"]).await.unwrap_err();
    assert_eq!(status_of(&invalid).code(), tonic::Code::InvalidArgument);
    // A SHA-256 id in a SHA-1 repository is malformed there, not missing.
    let other_format = "a".repeat(64);
    let refused = client
        .stat_objects(&id, &[missing_oid.as_str(), other_format.as_str()])
        .await
        .unwrap_err();
    assert_eq!(status_of(&refused).code(), tonic::Code::InvalidArgument);
    let oversized = vec![missing_oid.as_str(); 10_001];
    let error = client.stat_objects(&id, &oversized).await.unwrap_err();
    assert_eq!(status_of(&error).code(), tonic::Code::InvalidArgument);
    let invalid_repo = client.stat_objects("", &[]).await.unwrap_err();
    assert_eq!(
        status_of(&invalid_repo).code(),
        tonic::Code::InvalidArgument
    );
    let missing = client
        .stat_objects("no-such-repository", &[])
        .await
        .unwrap_err();
    assert_eq!(status_of(&missing).code(), tonic::Code::NotFound);
}

/// A commit reads back as the bytes git itself hashes, so the two agree
/// about what the object is — `cat-file` is the reference answer.
#[tokio::test]
async fn a_commit_reads_back_as_git_stores_it() {
    let (client, id, _tmp, local) = pushed_repo("body\n").await;
    let head = git(&["rev-parse", "HEAD"], Some(&local)).await;
    let expected = git(&["cat-file", "commit", head.trim()], Some(&local)).await;

    let object = client.get_object(&id, head.trim()).await.unwrap();
    assert_eq!(object.kind, ObjectKind::Commit);

    let bytes = object.collect().await.unwrap();
    assert_eq!(String::from_utf8(bytes).unwrap(), expected);
}

/// A tree too, which is what a directory listing will be built from.
#[tokio::test]
async fn a_tree_reads_back_with_its_kind() {
    let (client, id, _tmp, local) = pushed_repo("body\n").await;
    let tree = git(&["rev-parse", "HEAD^{tree}"], Some(&local)).await;

    let object = client.get_object(&id, tree.trim()).await.unwrap();
    assert_eq!(object.kind, ObjectKind::Tree);
    let size = object.size;
    let bytes = object.collect().await.unwrap();
    assert_eq!(u64::try_from(bytes.len()).unwrap(), size);
    // A tree entry is `<mode> <name>\0<20-byte oid>`; the name is the
    // only part readable without parsing it.
    assert!(
        bytes.windows(5).any(|w| w == b"a.txt"),
        "the tree does not mention its only file"
    );
}

/// An object nobody pushed is a `NotFound`, not an internal error: the
/// caller asked a well-formed question and the answer is simply no.
#[tokio::test]
async fn an_unknown_object_is_not_found() {
    let (client, id, _tmp, _local) = pushed_repo("body\n").await;
    let absent = absent_oid();

    let error = client
        .get_object(&id, &absent)
        .await
        .expect_err("an object that was never pushed cannot be read");
    // The gRPC code rather than the message: what a caller acts on is the
    // status, and a message is free to be reworded.
    assert_eq!(
        status_of(&error).code(),
        tonic::Code::NotFound,
        "wrong status for a missing object: {error:?}"
    );
}

/// A blob past one message's worth of bytes, which is the case the
/// streaming response exists for.
#[tokio::test]
async fn a_large_blob_crosses_in_several_chunks() {
    let body = "0123456789abcdef".repeat(100_000);
    let (client, id, _tmp, local) = pushed_repo(&body).await;
    let oid = git(&["rev-parse", "HEAD:a.txt"], Some(&local)).await;

    let mut object = client.get_object(&id, oid.trim()).await.unwrap();
    assert_eq!(object.size, 1_600_000);

    let mut chunks = 0;
    let mut total = 0;
    while let Some(chunk) = object.next_chunk().await.unwrap() {
        chunks += 1;
        total += chunk.len();
    }
    assert_eq!(total, 1_600_000);
    assert!(chunks > 1, "a 1.6 MB blob arrived in {chunks} chunk(s)");
}

/// An annotated tag is an object like any other, and reads back as one.
///
/// The one kind no push path has to create, so nothing else here covers it.
#[tokio::test]
async fn an_annotated_tag_reads_back_with_its_kind() {
    let (client, id, _tmp, local, _servers) = pushed_repo_serving("body\n").await;
    git(&["tag", "-a", "v1", "-m", "the first one"], Some(&local)).await;
    git(&["push", "origin", "v1"], Some(&local)).await;
    let oid = git(&["rev-parse", "v1"], Some(&local)).await;

    let object = client.get_object(&id, oid.trim()).await.unwrap();
    assert_eq!(object.kind, ObjectKind::Tag);

    let bytes = object.collect().await.unwrap();
    let text = String::from_utf8(bytes).unwrap();
    assert!(
        text.contains("the first one"),
        "the tag does not carry its message:\n{text}"
    );
}

/// An object id that is not one is the caller's own string, so it comes back
/// as `InvalidArgument` rather than as a repository that has no such object.
#[tokio::test]
async fn a_malformed_object_id_is_an_invalid_argument() {
    let (client, id) = contract_with_repo().await;

    for bad in ["", "zz", &"g".repeat(40), &"0".repeat(41)] {
        let error = client
            .get_object(&id, bad)
            .await
            .expect_err("a malformed object id names nothing");
        assert_eq!(
            status_of(&error).code(),
            tonic::Code::InvalidArgument,
            "wrong status for the object id {bad:?}"
        );
    }
}

/// The listing primitive: every path under a tree, directories included.
///
/// Nested, because a path is only a path once something is above it, and an
/// empty directory would otherwise be invisible.
#[tokio::test]
async fn a_tree_lists_every_path_under_it() {
    let (client, id, _tmp, local, _servers) = pushed_repo_serving("root\n").await;
    std::fs::create_dir_all(local.join("dir/deeper")).unwrap();
    std::fs::write(local.join("dir/one.txt"), "one\n").unwrap();
    std::fs::write(local.join("dir/deeper/two.txt"), "two\n").unwrap();
    git(&["add", "."], Some(&local)).await;
    git(&["commit", "-m", "nested"], Some(&local)).await;
    git(&["push", "origin", "main"], Some(&local)).await;
    let head = git(&["rev-parse", "HEAD"], Some(&local)).await;

    let (entries, truncated) = client.list_tree(&id, head.trim()).await.unwrap();
    assert!(!truncated, "a three-file tree is not a truncated walk");

    let mut paths: Vec<&str> = entries.iter().map(|entry| entry.path.as_str()).collect();
    paths.sort_unstable();
    assert_eq!(
        paths,
        vec![
            "a.txt",
            "dir",
            "dir/deeper",
            "dir/deeper/two.txt",
            "dir/one.txt"
        ],
        "the walk did not list the tree git pushed"
    );

    let kind = |path: &str| {
        entries
            .iter()
            .find(|entry| entry.path == path)
            .map(enroute_api::api::v1alpha1::TreeEntry::kind)
            .expect("the walk listed this path")
    };
    assert_eq!(kind("dir"), ObjectKind::Tree);
    assert_eq!(kind("dir/one.txt"), ObjectKind::Blob);
}

/// One directory lists the entries right under it, with file modes and sizes.
///
/// What a file browser draws. Paths still start at the root, so a path
/// means the same thing however it was listed.
#[tokio::test]
async fn a_directory_lists_one_level_with_file_modes_and_sizes() {
    let (client, id, _tmp, local, _servers) = pushed_repo_serving("root\n").await;
    std::fs::create_dir_all(local.join("dir/deeper")).unwrap();
    std::fs::write(local.join("dir/one.txt"), "one\n").unwrap();
    std::fs::write(local.join("dir/run.sh"), "#!/bin/sh\n").unwrap();
    std::os::unix::fs::symlink("one.txt", local.join("dir/link")).unwrap();
    std::fs::write(local.join("dir/deeper/two.txt"), "two\n").unwrap();
    git(&["add", "."], Some(&local)).await;
    git(&["update-index", "--chmod=+x", "dir/run.sh"], Some(&local)).await;
    git(&["commit", "-m", "nested"], Some(&local)).await;
    git(&["push", "origin", "main"], Some(&local)).await;
    let head = git(&["rev-parse", "HEAD"], Some(&local)).await;

    let (entries, truncated) = client
        .list_tree_scoped(&id, head.trim(), "dir", 1, false)
        .await
        .unwrap();
    assert!(!truncated);
    let mut seen: Vec<(&str, FileMode, u64)> = entries
        .iter()
        .map(|e| (e.path.as_str(), e.file_mode(), e.size))
        .collect();
    seen.sort_unstable();
    assert_eq!(
        seen,
        vec![
            ("dir/deeper", FileMode::Unspecified, 0),
            ("dir/link", FileMode::Symlink, 7),
            ("dir/one.txt", FileMode::Regular, 4),
            ("dir/run.sh", FileMode::Executable, 10),
        ],
        "one level of dir, with each file's mode and size"
    );

    let (root, _) = client
        .list_tree_scoped(&id, head.trim(), "", 1, false)
        .await
        .unwrap();
    let mut top: Vec<&str> = root.iter().map(|e| e.path.as_str()).collect();
    top.sort_unstable();
    assert_eq!(top, vec!["a.txt", "dir"], "depth one of the root");

    let (under, _) = client
        .list_tree_scoped(&id, head.trim(), "dir/deeper", 0, false)
        .await
        .unwrap();
    let under: Vec<&str> = under.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(under, vec!["dir/deeper/two.txt"]);
}

/// A directory that is not there is `NotFound`, and a file or a malformed
/// path is not a directory to list.
#[tokio::test]
async fn listing_a_missing_or_file_path_is_refused() {
    let (client, id, _tmp, local) = pushed_repo("body\n").await;
    let head = git(&["rev-parse", "HEAD"], Some(&local)).await;

    let missing = client
        .list_tree_scoped(&id, head.trim(), "nowhere", 1, false)
        .await
        .expect_err("no such directory");
    assert_eq!(
        status_of(&missing).code(),
        tonic::Code::NotFound,
        "{missing:?}"
    );

    let file = client
        .list_tree_scoped(&id, head.trim(), "a.txt", 1, false)
        .await
        .expect_err("a file is not a directory");
    assert_eq!(
        status_of(&file).code(),
        tonic::Code::InvalidArgument,
        "{file:?}"
    );

    // A malformed path is refused before any tree is read.
    for path in ["/dir", "dir/", "dir//", "./dir", "dir/.", "dir/..", "/"] {
        let bad = client
            .list_tree_scoped(&id, head.trim(), path, 1, false)
            .await
            .expect_err(path);
        assert_eq!(
            status_of(&bad).code(),
            tonic::Code::InvalidArgument,
            "{path}: {bad:?}"
        );
    }
}

/// Pages of a listing add up to the whole listing, whatever the page size.
///
/// The order is `git ls-tree -r -t`'s, where a directory sorts as its name
/// with a `/` after it.
#[tokio::test]
async fn pages_of_a_listing_add_up_to_it_in_git_s_order() {
    let (client, id, _tmp, local, _servers) = pushed_repo_serving("root\n").await;
    for (path, body) in [
        ("a/x.txt", "x\n"),
        ("a/b/y.txt", "y\n"),
        ("a-b", "dash\n"),
        ("c/z.txt", "z\n"),
        ("c/d/e/w.txt", "w\n"),
        ("c/d/v.txt", "v\n"),
    ] {
        let file = local.join(path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, body).unwrap();
    }
    git(&["add", "."], Some(&local)).await;
    git(&["commit", "-m", "nested"], Some(&local)).await;
    git(&["push", "origin", "main"], Some(&local)).await;
    let head = git(&["rev-parse", "HEAD"], Some(&local)).await;
    let head = head.trim();

    for (dir, depth, args) in [
        ("", 0, vec!["ls-tree", "-r", "-t", "--name-only", head]),
        (
            "c",
            2,
            vec!["ls-tree", "-r", "-t", "--name-only", head, "c/"],
        ),
    ] {
        // git also names `c` itself, and every level below it.
        let below = |p: &str| match p.strip_prefix(dir).and_then(|r| r.strip_prefix('/')) {
            _ if dir.is_empty() => Some(p.matches('/').count() + 1),
            Some(rest) => Some(rest.matches('/').count() + 1),
            None => None,
        };
        let expected: Vec<String> = git(&args, Some(&local))
            .await
            .lines()
            .filter(|p| {
                below(p).is_some_and(|d| depth == 0 || d <= usize::try_from(depth).unwrap())
            })
            .map(str::to_string)
            .collect();
        let (whole, _, last) = client
            .list_tree_page(&id, head, (dir, depth), 0, "")
            .await
            .unwrap();
        assert!(last.is_empty(), "{dir}: one page holds it all");
        let whole: Vec<String> = whole.into_iter().map(|e| e.path).collect();
        assert_eq!(whole, expected, "{dir}: git's order");

        for limit in 1..=whole.len() + 1 {
            let pages = client
                .list_tree_pages(&id, head, (dir, depth), u32::try_from(limit).unwrap())
                .await
                .unwrap();
            assert!(
                pages.iter().all(|p| !p.is_empty() && p.len() <= limit),
                "{dir}: pages of {limit}: {pages:?}"
            );
            assert_eq!(pages.concat(), whole, "{dir}: pages of {limit}");
        }
    }
}

/// A page token resumes only the listing it came from.
#[tokio::test]
async fn a_page_token_from_another_listing_is_refused() {
    let (client, id, _tmp, local, _servers) = pushed_repo_serving("root\n").await;
    std::fs::create_dir_all(local.join("dir")).unwrap();
    std::fs::write(local.join("dir/one.txt"), "one\n").unwrap();
    std::fs::write(local.join("dir/two.txt"), "two\n").unwrap();
    git(&["add", "."], Some(&local)).await;
    git(&["commit", "-m", "dir"], Some(&local)).await;
    git(&["push", "origin", "main"], Some(&local)).await;
    let head = git(&["rev-parse", "HEAD"], Some(&local)).await;
    let head = head.trim();

    let (_, _, token) = client
        .list_tree_page(&id, head, ("", 0), 1, "")
        .await
        .unwrap();
    assert!(!token.is_empty());
    for (dir, token) in [("dir", token.as_str()), ("", "not a token"), ("", "00:a")] {
        let bad = client
            .list_tree_page(&id, head, (dir, 0), 1, token)
            .await
            .expect_err(token);
        assert_eq!(
            status_of(&bad).code(),
            tonic::Code::InvalidArgument,
            "{dir} {token}: {bad:?}"
        );
    }
}

/// A large page comes in batches small enough for a gRPC client's default
/// message limit.
#[tokio::test]
async fn a_large_page_comes_in_batches() {
    let (client, id, _tmp, local, _servers) = pushed_repo_serving("root\n").await;
    std::fs::create_dir_all(local.join("many")).unwrap();
    for i in 0..2_500 {
        std::fs::write(local.join(format!("many/{i:04}")), "").unwrap();
    }
    git(&["add", "."], Some(&local)).await;
    git(&["commit", "-m", "many"], Some(&local)).await;
    git(&["push", "origin", "main"], Some(&local)).await;
    let head = git(&["rev-parse", "HEAD"], Some(&local)).await;

    let (entries, batches, next) = client
        .list_tree_page(&id, head.trim(), ("many", 1), 0, "")
        .await
        .unwrap();
    assert_eq!((entries.len(), batches, next.as_str()), (2_500, 3, ""));
}

/// A submodule is left out unless asked for, and then names the commit it
/// pins, which this repository need not store.
#[tokio::test]
async fn submodules_are_listed_when_asked() {
    let (client, id, _tmp, local, _servers) = pushed_repo_serving("root\n").await;
    let pinned = "1".repeat(40);
    git(
        &[
            "update-index",
            "--add",
            "--cacheinfo",
            &format!("160000,{pinned},vendor/lib"),
        ],
        Some(&local),
    )
    .await;
    git(&["commit", "-m", "submodule"], Some(&local)).await;
    git(&["push", "origin", "main"], Some(&local)).await;
    let head = git(&["rev-parse", "HEAD"], Some(&local)).await;

    let (without, _) = client
        .list_tree_scoped(&id, head.trim(), "vendor", 1, false)
        .await
        .unwrap();
    assert!(without.is_empty(), "{without:?}");

    let (with, _) = client
        .list_tree_scoped(&id, head.trim(), "vendor", 1, true)
        .await
        .unwrap();
    assert_eq!(with.len(), 1, "{with:?}");
    assert_eq!(with[0].path, "vendor/lib");
    assert_eq!(with[0].kind(), ObjectKind::Commit);
    assert_eq!(with[0].file_mode(), FileMode::Unspecified);
    assert_eq!(
        with[0].object_id.as_ref().map(|o| o.hex.as_str()),
        Some(pinned.as_str())
    );
}

/// A commit resolves to its root tree, so a caller holding a branch tip needs
/// no round trip to turn one into the other.
#[tokio::test]
async fn a_commit_lists_as_its_root_tree() {
    let (client, id, _tmp, local) = pushed_repo("body\n").await;
    let head = git(&["rev-parse", "HEAD"], Some(&local)).await;
    let tree = git(&["rev-parse", "HEAD^{tree}"], Some(&local)).await;

    let (from_commit, _) = client.list_tree(&id, head.trim()).await.unwrap();
    let (from_tree, _) = client.list_tree(&id, tree.trim()).await.unwrap();

    let paths = |entries: &[enroute_api::api::v1alpha1::TreeEntry]| {
        entries.iter().map(|e| e.path.clone()).collect::<Vec<_>>()
    };
    assert_eq!(paths(&from_commit), paths(&from_tree));
    assert_eq!(paths(&from_commit), vec!["a.txt".to_string()]);
}

/// A blob has nothing under it, so listing one is a question with no answer
/// rather than one whose answer is empty.
#[tokio::test]
async fn listing_a_blob_is_refused() {
    let (client, id, _tmp, local) = pushed_repo("body\n").await;
    let blob = git(&["rev-parse", "HEAD:a.txt"], Some(&local)).await;

    let error = client
        .list_tree(&id, blob.trim())
        .await
        .expect_err("a blob is not a tree");
    assert_eq!(
        status_of(&error).code(),
        tonic::Code::InvalidArgument,
        "wrong status for listing a blob: {error:?}"
    );
}

/// And a tree nobody pushed is a `NotFound`, as reading it would be.
#[tokio::test]
async fn listing_an_unknown_object_is_not_found() {
    let (client, id) = contract_with_repo().await;
    let absent = absent_oid();

    let error = client
        .list_tree(&id, &absent)
        .await
        .expect_err("an object that was never pushed has no listing");
    assert_eq!(status_of(&error).code(), tonic::Code::NotFound, "{error:?}");
}

/// The first message of a `GetObject` by revision: what it resolved to.
async fn resolve(
    client: &crate::contract::Client,
    repo: &str,
    rev: &str,
) -> Result<ResolvedRevision, tonic::Status> {
    let mut stream = client
        .objects()
        .get_object(GetObjectRequest {
            repo: Some(repo_key(repo)),
            revision: crate::contract::rev(rev),
            ..GetObjectRequest::default()
        })
        .await?
        .into_inner();
    let first = stream.message().await?.and_then(|m| m.chunk);
    let Some(get_object_response::Chunk::Header(header)) = first else {
        panic!("{rev}: the stream did not open with a header");
    };
    Ok(header.resolved.expect("a revision is echoed"))
}

/// A repository with a merge, an annotated tag, and a branch `side`.
async fn branched_repo() -> (
    crate::contract::Client,
    String,
    tempfile::TempDir,
    std::path::PathBuf,
    crate::support::Stack,
) {
    let (client, id, tmp, local, servers) = pushed_repo_serving("root\n").await;
    std::fs::create_dir_all(local.join("dir")).unwrap();
    std::fs::write(local.join("dir/one.txt"), "one\n").unwrap();
    git(&["add", "."], Some(&local)).await;
    git(&["commit", "-m", "second"], Some(&local)).await;
    git(&["checkout", "-b", "side", "HEAD~1"], Some(&local)).await;
    std::fs::write(local.join("side.txt"), "side\n").unwrap();
    git(&["add", "."], Some(&local)).await;
    git(&["commit", "-m", "side"], Some(&local)).await;
    git(&["checkout", "main"], Some(&local)).await;
    git(&["merge", "--no-ff", "-m", "merge", "side"], Some(&local)).await;
    git(&["tag", "-a", "-m", "v1", "v1.0"], Some(&local)).await;
    // A tag and a branch of one name, which git resolves to the tag.
    git(&["branch", "x", "HEAD~1"], Some(&local)).await;
    git(&["tag", "x", "main"], Some(&local)).await;
    git(
        &[
            "push",
            "origin",
            "main",
            "side",
            "v1.0",
            "refs/heads/x",
            "refs/tags/x",
        ],
        Some(&local),
    )
    .await;
    (client, id, tmp, local, servers)
}

/// A revision reaches the resolver over gRPC.
///
/// Whether it matches git, form by form, is `query::revision`'s own test.
#[tokio::test]
async fn revisions_resolve_as_git_resolves_them() {
    let (client, id, _tmp, local, _servers) = branched_repo().await;

    for rev in ["main~1", "v1.0", "main:dir/one.txt", "x"] {
        let want = git(&["rev-parse", rev], Some(&local)).await;
        let got = resolve(&client, &id, rev)
            .await
            .unwrap_or_else(|e| panic!("{rev}: {e:?}"));
        // Only the first line: git warns on stderr about `x`.
        let want = want.lines().next().unwrap_or_default();
        assert_eq!(hex(got.object_id.as_ref()), want, "{rev}");
    }

    let full = git(&["rev-parse", "main"], Some(&local)).await;
    for (rev, refname) in [
        (full.trim(), ""),
        ("HEAD", "refs/heads/main"),
        ("main~1", "refs/heads/main"),
        ("v1.0", "refs/tags/v1.0"),
        ("x", "refs/tags/x"),
    ] {
        let got = resolve(&client, &id, rev).await.unwrap();
        assert_eq!(got.refname, refname, "{rev}");
    }

    for (rev, code) in [
        ("nope", tonic::Code::NotFound),
        ("main~9", tonic::Code::NotFound),
        ("main:nowhere", tonic::Code::NotFound),
        ("main:dir/one.txt^{tree}", tonic::Code::NotFound),
        ("main^{nothing}", tonic::Code::InvalidArgument),
        ("~1", tonic::Code::InvalidArgument),
        ("main..side", tonic::Code::InvalidArgument),
        ("main@{1}", tonic::Code::InvalidArgument),
        ("main:/dir", tonic::Code::InvalidArgument),
        ("main:dir/", tonic::Code::InvalidArgument),
        ("v1.0^{tree}^{commit}", tonic::Code::InvalidArgument),
    ] {
        let error = resolve(&client, &id, rev).await.expect_err(rev);
        assert_eq!(error.code(), code, "{rev}: {error:?}");
    }
}

/// An object is named by id or by revision: both, or neither, is refused.
#[tokio::test]
async fn an_object_is_named_one_way() {
    let (client, id, _tmp, local) = pushed_repo("body\n").await;
    let head = git(&["rev-parse", "HEAD"], Some(&local)).await;
    for (object_id, revision) in [(oid(head.trim()), rev("main")), (None, None)] {
        let error = client
            .objects()
            .get_object(GetObjectRequest {
                repo: Some(repo_key(&id)),
                object_id,
                revision,
            })
            .await
            .expect_err("one of the two");
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error:?}");
    }
}

/// Every read that takes a commit takes a revision, peels a tag to its
/// commit, and echoes what it resolved.
#[tokio::test]
async fn reads_take_a_revision_and_peel_tags() {
    let (client, id, _tmp, local, _servers) = branched_repo().await;
    let ids = git(
        &["rev-parse", "main", "side", "v1.0", "main~1", "main~2"],
        Some(&local),
    )
    .await;
    let [main, side, tag, main_1, main_2] = ids.lines().collect::<Vec<_>>()[..] else {
        panic!("rev-parse: {ids}");
    };
    let mut objects = client.objects();

    // ListTree of a tag lists its commit's tree.
    let mut stream = objects
        .list_tree(ListTreeRequest {
            repo: Some(repo_key(&id)),
            revision: rev("v1.0"),
            depth: 1,
            ..ListTreeRequest::default()
        })
        .await
        .unwrap()
        .into_inner();
    let first = stream.message().await.unwrap().unwrap();
    let resolved = first.resolved.unwrap();
    assert_eq!(hex(resolved.object_id.as_ref()), tag);
    assert_eq!(resolved.refname, "refs/tags/v1.0");
    let paths: Vec<_> = first.entries.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(paths, ["a.txt", "dir", "side.txt"]);
    // By id too: a tag is accepted however it is named.
    let (by_id, _) = client
        .list_tree_scoped(&id, tag, "", 1, false)
        .await
        .unwrap();
    assert_eq!(by_id.len(), 3);

    let page = objects
        .list_commits(ListCommitsRequest {
            repo: Some(repo_key(&id)),
            revision: rev("v1.0"),
            ..ListCommitsRequest::default()
        })
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hex(page.commits[0].commit_id.as_ref()), main);
    assert_eq!(page.resolved.unwrap().refname, "refs/tags/v1.0");

    let diff = objects
        .diff_commit(DiffCommitRequest {
            repo: Some(repo_key(&id)),
            revision: rev("side"),
            base_revision: rev("main^1"),
            ..DiffCommitRequest::default()
        })
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();
    let paths: Vec<_> = diff.changes.iter().map(|c| c.path.as_str()).collect();
    assert_eq!(paths, ["dir/one.txt", "side.txt"]);
    assert_eq!(hex(diff.resolved.unwrap().object_id.as_ref()), side);
    assert_eq!(diff.base_resolved.unwrap().refname, "refs/heads/main");
    let of = |path: &str| DiffCommitRequest {
        repo: Some(repo_key(&id)),
        revision: rev("side"),
        base_revision: rev("main^1"),
        paths: vec![path.to_owned()],
        ..DiffCommitRequest::default()
    };
    let diff = objects
        .diff_commit(of("side.txt"))
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();
    let paths: Vec<_> = diff.changes.iter().map(|c| c.path.as_str()).collect();
    assert_eq!(paths, ["side.txt"]);
    let error = objects.diff_commit(of("dir/")).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error:?}");

    let bases = objects
        .find_merge_bases(FindMergeBasesRequest {
            repo: Some(repo_key(&id)),
            revision_a: rev("v1.0^2"),
            revision_b: rev("main~1"),
            ..FindMergeBasesRequest::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(hexes(&bases.base_commit_ids), [main_2]);
    assert_eq!(bases.resolved_a.unwrap().refname, "refs/tags/v1.0");
    assert_eq!(hex(bases.resolved_b.unwrap().object_id.as_ref()), main_1);
}

/// Later pages read what the first page resolved, so a branch that moves
/// between pages does not change the listing.
#[tokio::test]
async fn pages_hold_to_what_the_first_page_resolved() {
    let (client, id, _tmp, local, _servers) = pushed_repo_serving("root\n").await;
    for name in ["b.txt", "c.txt"] {
        std::fs::write(local.join(name), "x\n").unwrap();
        git(&["add", "."], Some(&local)).await;
        git(&["commit", "-m", name], Some(&local)).await;
    }
    git(&["push", "origin", "main"], Some(&local)).await;
    let mut objects = client.objects();
    let tree_page = |token: String| ListTreeRequest {
        repo: Some(repo_key(&id)),
        revision: rev("main"),
        limit: 1,
        page_token: token,
        ..ListTreeRequest::default()
    };
    let commit_page = |token: String| ListCommitsRequest {
        repo: Some(repo_key(&id)),
        revision: rev("main"),
        limit: 1,
        page_token: token,
        ..ListCommitsRequest::default()
    };

    let first = objects.list_tree(tree_page(String::new())).await.unwrap();
    let first = first.into_inner().message().await.unwrap().unwrap();
    let commits = objects
        .list_commits(commit_page(String::new()))
        .await
        .unwrap();
    let commits = commits.into_inner().message().await.unwrap().unwrap();

    // Move main to a commit whose tree holds none of the same paths.
    git(&["rm", "-q", "a.txt", "b.txt", "c.txt"], Some(&local)).await;
    std::fs::write(local.join("z.txt"), "z\n").unwrap();
    git(&["add", "."], Some(&local)).await;
    git(&["commit", "-m", "moved"], Some(&local)).await;
    git(&["push", "origin", "main"], Some(&local)).await;

    let (mut paths, mut token) = (vec![first.entries[0].path.clone()], first.next_page_token);
    while !token.is_empty() {
        let page = objects.list_tree(tree_page(token)).await.unwrap();
        let page = page.into_inner().message().await.unwrap().unwrap();
        assert!(page.resolved.is_none(), "only the first page echoes");
        paths.extend(page.entries.into_iter().map(|e| e.path));
        token = page.next_page_token;
    }
    assert_eq!(paths, ["a.txt", "b.txt", "c.txt"]);

    let next = objects
        .list_commits(commit_page(commits.next_page_token))
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.commits[0].summary, "b.txt");
}

/// An empty answer by id sends nothing, as it always has; by revision it
/// sends one message, to carry what the revision resolved to.
#[tokio::test]
async fn an_empty_answer_sends_a_message_only_to_echo() {
    let (client, id, _tmp, local) = pushed_repo("body\n").await;
    let head = git(&["rev-parse", "HEAD"], Some(&local)).await;
    let mut objects = client.objects();
    for (by_revision, request) in [
        (
            false,
            DiffCommitRequest {
                repo: Some(repo_key(&id)),
                commit_id: oid(head.trim()),
                base_commit_id: oid(head.trim()),
                ..DiffCommitRequest::default()
            },
        ),
        (
            true,
            DiffCommitRequest {
                repo: Some(repo_key(&id)),
                revision: rev("main"),
                base_revision: rev("main"),
                ..DiffCommitRequest::default()
            },
        ),
    ] {
        let mut stream = objects.diff_commit(request).await.unwrap().into_inner();
        let mut messages = Vec::new();
        while let Some(message) = stream.message().await.unwrap() {
            messages.push(message);
        }
        if by_revision {
            assert_eq!(messages.len(), 1, "{messages:?}");
            assert!(messages[0].changes.is_empty() && !messages[0].truncated);
            assert_eq!(
                hex(messages[0].resolved.as_ref().unwrap().object_id.as_ref()),
                head.trim()
            );
        } else {
            assert!(messages.is_empty(), "{messages:?}");
        }
    }
}
