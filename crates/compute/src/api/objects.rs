//! `ObjectService`.

use std::sync::Arc;

use tonic::{Request, Response, Status};

use enroute_api::api::v1alpha1::object_service_server::ObjectService;
use enroute_api::api::v1alpha1::{
    Commit, DiffCommitRequest, DiffCommitResponse, FileChange, FileMode, FindMergeBasesRequest,
    FindMergeBasesResponse, GetObjectRequest, GetObjectResponse, Identity, ListCommitsRequest,
    ListCommitsResponse, ListTreeRequest, ListTreeResponse, ObjectHeader, ObjectKind,
    ResolvedRevision, Revision, StatObject, StatObjectsRequest, StatObjectsResponse, TreeEntry,
    get_object_response,
};
use enroute_api::common::v1alpha1::ObjectId as WireObjectId;

use crate::contract::wire::{parse_hex, parse_oid, wire_oid, wire_time};
use crate::git::object::EntryMode;
use crate::git::oid::{Kind, ObjectFormat, Oid};
use crate::query;
use crate::repo::view::Snapshot;

use super::{Api, ResponseStream, streamed};

/// How much of an object's bytes go in one message.
const OBJECT_CHUNK_BYTES: usize = 512 * 1024;

/// How many tree entries go in one message: well under the 4 MiB most
/// gRPC clients take by default.
const TREE_BATCH_ENTRIES: usize = 1_000;

/// How many IDs one `StatObjects` request takes: well under the 4 MiB most
/// gRPC servers decode by default, even with SHA-256 IDs.
const STAT_OBJECTS_LIMIT: usize = 10_000;

/// How many changed paths go in one message.
const DIFF_BATCH_CHANGES: usize = 1_000;

/// What a tree entry of `kind` and git's `mode` is as a file: a symbolic
/// link, an executable when the owner may run it, as git checks one out, or
/// a regular file; nothing for a tree or a submodule.
fn file_mode(kind: Kind, mode: u32) -> FileMode {
    match kind {
        Kind::Blob if EntryMode(mode).is_symlink() => FileMode::Symlink,
        Kind::Blob if EntryMode(mode).is_executable() => FileMode::Executable,
        Kind::Blob => FileMode::Regular,
        Kind::Tree | Kind::Commit | Kind::Tag => FileMode::Unspecified,
    }
}

/// What a request named by revision resolved to.
type Named = (Oid, Option<ResolvedRevision>);

/// The object a request names by `id` or by `revision`, whichever is set,
/// and, for a revision, what it resolved to. `field` is the id's name. With
/// `peel`, an annotated tag is what it tags, for a call that takes a commit
/// or a tree; the echo is still what the revision named.
async fn named(
    snap: &Arc<Snapshot>,
    id: Option<&WireObjectId>,
    revision: Option<&Revision>,
    field: &str,
    peel: bool,
) -> Result<Option<Named>, Status> {
    let (oid, resolved) = match (id, revision) {
        (Some(_), Some(_)) => {
            return Err(Status::invalid_argument(format!(
                "{field} and its revision are both set"
            )));
        }
        (Some(id), None) => (parse_oid(id, snap.format())?, None),
        (None, Some(revision)) => {
            let found = query::resolve_revision(snap, &revision.spec).await?;
            let resolved = ResolvedRevision {
                object_id: Some(wire_oid(found.oid)),
                refname: found.refname.unwrap_or_default(),
            };
            (found.oid, Some(resolved))
        }
        (None, None) => return Ok(None),
    };
    let oid = if peel {
        query::peel_tags(snap, oid).await?
    } else {
        oid
    };
    Ok(Some((oid, resolved)))
}

/// [`named`], for an object the call cannot proceed without.
async fn required(
    snap: &Arc<Snapshot>,
    id: Option<&WireObjectId>,
    revision: Option<&Revision>,
    field: &str,
    peel: bool,
) -> Result<Named, Status> {
    named(snap, id, revision, field, peel)
        .await?
        .ok_or_else(|| Status::invalid_argument(format!("{field} or its revision is required")))
}

/// A `ListTree` page token: the listed directory's tree, its path, then the
/// last path sent, below that directory.
fn tree_token(dir: Oid, path: &[u8], last: &[u8]) -> String {
    let encode = |b| percent_encoding::percent_encode(b, percent_encoding::NON_ALPHANUMERIC);
    format!("{}:{}:{}", dir.to_hex(), encode(path), encode(last))
}

/// The tree, directory path and last path a [`tree_token`] names.
fn parse_tree_token(token: &str, format: ObjectFormat) -> Result<(Oid, Vec<u8>, Vec<u8>), Status> {
    let bad = || Status::invalid_argument(format!("not a page token: {token}"));
    let (dir, rest) = token.split_once(':').ok_or_else(bad)?;
    let (path, last) = rest.split_once(':').ok_or_else(bad)?;
    let decode = |s| percent_encoding::percent_decode_str(s).collect();
    Ok((
        parse_hex(dir, "a page token", format)?,
        decode(path),
        decode(last),
    ))
}

/// Git's raw bytes as the contract's string.
fn lossy(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn object_kind(kind: Kind) -> ObjectKind {
    match kind {
        Kind::Commit => ObjectKind::Commit,
        Kind::Tree => ObjectKind::Tree,
        Kind::Blob => ObjectKind::Blob,
        Kind::Tag => ObjectKind::Tag,
    }
}

#[tonic::async_trait]
impl ObjectService for Api {
    type GetObjectStream = ResponseStream<GetObjectResponse>;
    type ListTreeStream = ResponseStream<ListTreeResponse>;
    type ListCommitsStream = ResponseStream<ListCommitsResponse>;
    type DiffCommitStream = ResponseStream<DiffCommitResponse>;

    #[tracing::instrument(name = "enroute::grpc::get_object", skip(self, request))]
    async fn get_object(
        &self,
        request: Request<GetObjectRequest>,
    ) -> Result<Response<Self::GetObjectStream>, Status> {
        let request = request.into_inner();
        let (_, snap) = self.snapshot(request.repo.as_ref()).await?;
        let (oid, resolved) = required(
            &snap,
            request.object_id.as_ref(),
            request.revision.as_ref(),
            "object_id",
            false,
        )
        .await?;
        let (kind, data) = query::get_object(&snap, oid).await?;
        let header = GetObjectResponse {
            chunk: Some(get_object_response::Chunk::Header(ObjectHeader {
                kind: object_kind(kind).into(),
                size: u64::try_from(data.len()).unwrap_or(u64::MAX),
                resolved,
            })),
        };
        let mut rest = bytes::Bytes::from(Arc::unwrap_or_clone(data));
        let mut messages = vec![header];
        while !rest.is_empty() {
            let chunk = rest.split_to(OBJECT_CHUNK_BYTES.min(rest.len()));
            messages.push(GetObjectResponse {
                chunk: Some(get_object_response::Chunk::Data(chunk)),
            });
        }
        Ok(Response::new(streamed(messages)))
    }

    #[tracing::instrument(name = "enroute::grpc::stat_objects", skip(self, request))]
    async fn stat_objects(
        &self,
        request: Request<StatObjectsRequest>,
    ) -> Result<Response<StatObjectsResponse>, Status> {
        let request = request.into_inner();
        if request.object_ids.len() > STAT_OBJECTS_LIMIT {
            return Err(Status::invalid_argument(
                "too many object_ids (maximum 10000)",
            ));
        }
        let (_, snap) = self.snapshot(request.repo.as_ref()).await?;
        let oids = request
            .object_ids
            .iter()
            .map(|id| parse_oid(id, snap.format()))
            .collect::<Result<Vec<_>, _>>()?;
        let objects = query::stat_objects(&snap, oids)
            .await
            .map_err(query::Error::from)?
            .into_iter()
            .map(|entry| match entry {
                Some((kind, size)) => StatObject {
                    kind: object_kind(kind).into(),
                    size,
                },
                None => StatObject {
                    kind: ObjectKind::Unspecified.into(),
                    size: 0,
                },
            })
            .collect();
        Ok(Response::new(StatObjectsResponse { objects }))
    }

    async fn list_tree(
        &self,
        request: Request<ListTreeRequest>,
    ) -> Result<Response<Self::ListTreeStream>, Status> {
        let request = request.into_inner();
        let (_, snap) = self.snapshot(request.repo.as_ref()).await?;
        let scope = query::TreeScope {
            path: request.path.into_bytes(),
            depth: request.depth,
            submodules: request.submodules,
        };
        // A later page lists the tree the first one did, wherever the
        // revision has moved since.
        let (dir, after, resolved) = if request.page_token.is_empty() {
            let (start, resolved) = required(
                &snap,
                request.object_id.as_ref(),
                request.revision.as_ref(),
                "object_id",
                true,
            )
            .await?;
            let dir = query::listed_tree(&snap, start, &scope.path).await?;
            (dir, None, resolved)
        } else {
            let (dir, path, last) = parse_tree_token(&request.page_token, snap.format())?;
            if path != scope.path {
                return Err(Status::invalid_argument(
                    "the page token is not from this listing",
                ));
            }
            (dir, Some(last), None)
        };
        let page = query::list_tree(&snap, dir, &scope, request.limit, after).await?;
        let next_page_token = page
            .next
            .map_or_default(|last| tree_token(dir, &scope.path, &last));
        let mut batches: Vec<ListTreeResponse> = page
            .items
            .chunks(TREE_BATCH_ENTRIES)
            .map(|items| ListTreeResponse {
                entries: items
                    .iter()
                    .map(|item| TreeEntry {
                        path: lossy(&item.path),
                        kind: object_kind(item.kind).into(),
                        object_id: Some(wire_oid(item.oid)),
                        file_mode: file_mode(item.kind, item.mode).into(),
                        size: item.size,
                    })
                    .collect(),
                ..ListTreeResponse::default()
            })
            .collect();
        // An empty listing sends nothing, as before, unless it has an echo.
        if batches.is_empty() && resolved.is_some() {
            batches.push(ListTreeResponse::default());
        }
        if let Some(first) = batches.first_mut() {
            first.resolved = resolved;
        }
        if let Some(last) = batches.last_mut() {
            last.truncated = !next_page_token.is_empty();
            last.next_page_token = next_page_token;
        }
        Ok(Response::new(streamed(batches)))
    }

    async fn list_commits(
        &self,
        request: Request<ListCommitsRequest>,
    ) -> Result<Response<Self::ListCommitsStream>, Status> {
        let request = request.into_inner();
        let (_, snap) = self.snapshot(request.repo.as_ref()).await?;
        // A page token, when set, is the only start read.
        let (tip, resolved) = if request.page_token.is_empty() {
            required(
                &snap,
                request.commit_id.as_ref(),
                request.revision.as_ref(),
                "commit_id",
                true,
            )
            .await?
        } else {
            let format = snap.format();
            (
                parse_hex(&request.page_token, "a page token", format)?,
                None,
            )
        };
        let page = query::list_commits(&snap, tip, request.limit, request.path.as_bytes()).await?;
        let identity = |who: &query::Identity| Identity {
            name: lossy(&who.name),
            email: lossy(&who.email),
            timestamp: Some(wire_time(who.seconds)),
            utc_offset_seconds: who.offset_seconds,
        };
        let response = ListCommitsResponse {
            commits: page
                .commits
                .iter()
                .map(|commit| Commit {
                    commit_id: Some(wire_oid(commit.id)),
                    parent_commit_ids: commit.parents.iter().copied().map(wire_oid).collect(),
                    tree_id: Some(wire_oid(commit.tree)),
                    author: Some(identity(&commit.author)),
                    committer: Some(identity(&commit.committer)),
                    summary: lossy(&commit.summary),
                    body: lossy(&commit.body),
                })
                .collect(),
            next_page_token: page.next.map_or_default(|oid| oid.to_hex()),
            resolved,
        };
        Ok(Response::new(streamed(vec![response])))
    }

    async fn diff_commit(
        &self,
        request: Request<DiffCommitRequest>,
    ) -> Result<Response<Self::DiffCommitStream>, Status> {
        let request = request.into_inner();
        let (_, snap) = self.snapshot(request.repo.as_ref()).await?;
        let (oid, resolved) = required(
            &snap,
            request.commit_id.as_ref(),
            request.revision.as_ref(),
            "commit_id",
            true,
        )
        .await?;
        let (base, base_resolved) = named(
            &snap,
            request.base_commit_id.as_ref(),
            request.base_revision.as_ref(),
            "base_commit_id",
            true,
        )
        .await?
        .map_or((None, None), |(base, resolved)| (Some(base), resolved));
        let selection = query::Selection::new(request.paths.into_iter().map(String::into_bytes))?;
        let renames = request
            .renames
            .map(|r| query::Similarity::from_percent(r.min_similarity_percent))
            .transpose()?;
        let diff = query::diff_commit(&snap, oid, base, selection, renames).await?;
        let mut batches: Vec<DiffCommitResponse> = diff
            .changes
            .chunks(DIFF_BATCH_CHANGES)
            .map(|chunk| DiffCommitResponse {
                changes: chunk
                    .iter()
                    .map(|change| FileChange {
                        path: lossy(&change.path),
                        old_object_id: change.old.map(|e| wire_oid(e.oid)),
                        new_object_id: change.new.map(|e| wire_oid(e.oid)),
                        old_kind: change.old.map_or_default(|e| object_kind(e.kind).into()),
                        new_kind: change.new.map_or_default(|e| object_kind(e.kind).into()),
                        old_mode: change
                            .old
                            .map_or_default(|e| file_mode(e.kind, e.mode).into()),
                        new_mode: change
                            .new
                            .map_or_default(|e| file_mode(e.kind, e.mode).into()),
                        old_size: change.old.and_then(|e| e.size),
                        new_size: change.new.and_then(|e| e.size),
                        old_path: change.old_path.as_deref().map_or_default(lossy),
                        similarity_percent: change.similarity_percent,
                    })
                    .collect(),
                ..DiffCommitResponse::default()
            })
            .collect();
        // An empty diff sends nothing, as before, unless it has a flag or an
        // echo to carry.
        if batches.is_empty()
            && (diff.truncated
                || diff.renames_incomplete
                || resolved.is_some()
                || base_resolved.is_some())
        {
            batches.push(DiffCommitResponse::default());
        }
        if let Some(first) = batches.first_mut() {
            first.resolved = resolved;
            first.base_resolved = base_resolved;
        }
        if let Some(last) = batches.last_mut() {
            last.truncated = diff.truncated;
            last.renames_incomplete = diff.renames_incomplete;
        }
        Ok(Response::new(streamed(batches)))
    }

    #[tracing::instrument(name = "enroute::grpc::find_merge_bases", skip(self, request))]
    async fn find_merge_bases(
        &self,
        request: Request<FindMergeBasesRequest>,
    ) -> Result<Response<FindMergeBasesResponse>, Status> {
        let request = request.into_inner();
        let (_, snap) = self.snapshot(request.repo.as_ref()).await?;
        let (a, resolved_a) = required(
            &snap,
            request.commit_id_a.as_ref(),
            request.revision_a.as_ref(),
            "commit_id_a",
            true,
        )
        .await?;
        let (b, resolved_b) = required(
            &snap,
            request.commit_id_b.as_ref(),
            request.revision_b.as_ref(),
            "commit_id_b",
            true,
        )
        .await?;
        let found = query::merge_bases(&snap, a, b)
            .await
            .map_err(query::Error::from)?;
        Ok(Response::new(FindMergeBasesResponse {
            base_commit_ids: found.bases.into_iter().map(wire_oid).collect(),
            exhausted: found.exhausted,
            resolved_a,
            resolved_b,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Modes old git wrote read as the file git checks them out as.
    #[test]
    fn a_tree_mode_reads_as_the_file_git_checks_out() {
        let blob = |mode| file_mode(Kind::Blob, mode);
        assert_eq!(blob(0o100_644), FileMode::Regular);
        assert_eq!(blob(0o100_664), FileMode::Regular);
        assert_eq!(blob(0o100_755), FileMode::Executable);
        assert_eq!(blob(0o100_775), FileMode::Executable);
        assert_eq!(blob(0o120_000), FileMode::Symlink);
        assert_eq!(file_mode(Kind::Tree, 0o040_000), FileMode::Unspecified);
        assert_eq!(file_mode(Kind::Commit, 0o160_000), FileMode::Unspecified);
    }
}
