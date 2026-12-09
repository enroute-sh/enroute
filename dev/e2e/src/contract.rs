//! Calling the contract from a test.
//!
//! The generated `tonic` clients with the `Option`s unwrapped. A test
//! convenience and not a client library: this repository ships none, and one
//! that grew here would be a client with a dependency on the engine.

#![allow(
    dead_code,
    reason = "compiled separately per test binary, so not every helper is used by every one"
)]

use anyhow::{Context as _, Result};
use tonic::transport::Channel;

use enroute_api::api::v1alpha1::commit_service_client::CommitServiceClient;
use enroute_api::api::v1alpha1::object_service_client::ObjectServiceClient;
use enroute_api::api::v1alpha1::ref_service_client::RefServiceClient;
use enroute_api::api::v1alpha1::ref_update_outcome::Rejection;
use enroute_api::api::v1alpha1::ref_update_outcome::rejection::Reason;
use enroute_api::api::v1alpha1::repository_service_client::RepositoryServiceClient;
use enroute_api::api::v1alpha1::sync_service_client::SyncServiceClient;
use enroute_api::api::v1alpha1::{
    Commit, CreateCommitRequest, CreateCommitResponse, CreateRepositoryRequest,
    DeleteRepositoryRequest, DiffCommitRequest, DiffCommitResponse, FetchFromRemoteRequest,
    FetchRef, FileChange, FindMergeBasesRequest, FindMergeBasesResponse, GetObjectRequest,
    GetRepositoryRequest, IsAncestorRequest, ListCommitsRequest, ListRefsRequest, ListRefsResponse,
    ListRemoteRefsRequest, ListRemoteRefsResponse, ListRepositoriesRequest, ListTreeRequest,
    ObjectFormat, ObjectKind, PushToRemoteRequest, RefFetchOutcome, RefPushOutcome, RefSpec,
    RefUpdate, Remote, Repository, Revision, SetDefaultBranchRequest, StatObject,
    StatObjectsRequest, TreeEntry, UpdateRefsRequest, get_object_response,
};
use enroute_api::common::v1alpha1::{ObjectId, RepoKey};

/// The hex out of an object id the contract sent.
///
/// Unset reads as empty, which is what a test asserting a side of a diff is
/// absent compares against.
pub(crate) fn hex(id: Option<&ObjectId>) -> String {
    id.map_or_default(|id| id.hex.clone())
}

/// The hex out of every id in a list, for comparing against git's own.
pub(crate) fn hexes(ids: &[ObjectId]) -> Vec<&str> {
    ids.iter().map(|id| id.hex.as_str()).collect()
}

/// A hex object id as the contract carries it, or unset when empty.
///
/// Empty is how a test spells "no object", the way the contract spells it
/// with an unset field.
pub(crate) fn oid(hex: impl Into<String>) -> Option<ObjectId> {
    let hex = hex.into();
    (!hex.is_empty()).then_some(ObjectId { hex })
}

/// A revision as the contract carries it, or unset when empty, as [`oid`].
pub(crate) fn rev(spec: impl Into<String>) -> Option<Revision> {
    let spec = spec.into();
    (!spec.is_empty()).then_some(Revision { spec })
}

/// A repository key as the contract carries it.
///
/// A sibling of [`oid`], so no call site builds the wire wrapper by hand.
pub(crate) fn repo_key(key: impl Into<String>) -> RepoKey {
    RepoKey { key: key.into() }
}

/// Everything these tests ask Enroute for.
pub(crate) struct Client {
    refs: RefServiceClient<Channel>,
    repositories: RepositoryServiceClient<Channel>,
    objects: ObjectServiceClient<Channel>,
    sync: SyncServiceClient<Channel>,
    commits: CommitServiceClient<Channel>,
    /// What must live as long as this client, such as the deployment it calls.
    held: Option<Box<dyn std::any::Any + Send + Sync>>,
}

impl Client {
    /// Keep `held` alive for as long as this client is.
    ///
    /// A helper that starts a deployment and returns only a client must keep
    /// the deployment up.
    pub(crate) fn holding(mut self, held: impl std::any::Any + Send + Sync) -> Self {
        self.held = Some(Box::new(held));
        self
    }

    /// The object service, for a test that builds its own request.
    pub(crate) fn objects(&self) -> ObjectServiceClient<Channel> {
        self.objects.clone()
    }

    /// Connect to Enroute at `endpoint`.
    ///
    /// # Errors
    ///
    /// Returns an error if the endpoint is unusable or unreachable.
    pub(crate) async fn connect(endpoint: String) -> Result<Self> {
        let channel = Channel::from_shared(endpoint)
            .context("not a usable endpoint URL")?
            .connect()
            .await
            .context("connecting to the contract")?;
        Ok(Self {
            refs: RefServiceClient::new(channel.clone()),
            repositories: RepositoryServiceClient::new(channel.clone()),
            objects: ObjectServiceClient::new(channel.clone()),
            sync: SyncServiceClient::new(channel.clone()),
            commits: CommitServiceClient::new(channel),
            held: None,
        })
    }

    /// Push refs to a git server somewhere else.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails, which is a push that never got as
    /// far as an outcome to report.
    pub(crate) async fn push_to_remote(
        &self,
        repo: &str,
        url: &str,
        refs: Vec<RefSpec>,
    ) -> Result<Vec<RefPushOutcome>> {
        Ok(self
            .sync
            .clone()
            .push_to_remote(PushToRemoteRequest {
                repo: Some(repo_key(repo)),
                remote: Some(Remote {
                    url: url.to_string(),
                    credentials: None,
                    address_overrides: Vec::new(),
                }),
                refs,
                atomic: false,
            })
            .await
            .context("calling push_to_remote")?
            .into_inner()
            .outcomes)
    }

    /// Make `repo` match the remote at `url` under `prefixes`.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn fetch_from_remote(
        &self,
        repo: &str,
        url: &str,
        prefixes: &[&str],
    ) -> Result<Vec<RefFetchOutcome>> {
        Ok(self
            .sync
            .clone()
            .fetch_from_remote(FetchFromRemoteRequest {
                repo: Some(repo_key(repo)),
                remote: Some(Remote {
                    url: url.to_string(),
                    credentials: None,
                    address_overrides: Vec::new(),
                }),
                prefixes: prefixes.iter().map(|&prefix| prefix.to_owned()).collect(),
                ..FetchFromRemoteRequest::default()
            })
            .await
            .context("calling fetch_from_remote")?
            .into_inner()
            .outcomes)
    }

    /// `FetchFromRemote` of `refs`: each a ref here, the object to set it to
    /// (empty deletes), and what it is expected to hold (empty: absent).
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn fetch_refs(
        &self,
        repo: &str,
        url: &str,
        refs: &[(&str, &str, &str)],
    ) -> Result<Vec<RefFetchOutcome>> {
        self.fetch_with(FetchFromRemoteRequest {
            repo: Some(repo_key(repo)),
            remote: Some(Remote {
                url: url.to_string(),
                credentials: None,
                address_overrides: Vec::new(),
            }),
            refs: refs
                .iter()
                .map(|&(refname, object, expected)| FetchRef {
                    refname: refname.to_owned(),
                    object_id: oid(object),
                    expected_object_id: oid(expected),
                })
                .collect(),
            ..FetchFromRemoteRequest::default()
        })
        .await
    }

    /// `FetchFromRemote` of `request` as it is.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn fetch_with(
        &self,
        request: FetchFromRemoteRequest,
    ) -> Result<Vec<RefFetchOutcome>> {
        Ok(self
            .sync
            .clone()
            .fetch_from_remote(request)
            .await?
            .into_inner()
            .outcomes)
    }

    /// `ListRemoteRefs` of `url` under `prefixes`.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn list_remote_refs(
        &self,
        url: &str,
        prefixes: &[&str],
    ) -> Result<ListRemoteRefsResponse> {
        Ok(self
            .sync
            .clone()
            .list_remote_refs(ListRemoteRefsRequest {
                remote: Some(Remote {
                    url: url.to_string(),
                    credentials: None,
                    address_overrides: Vec::new(),
                }),
                prefixes: prefixes.iter().map(|&prefix| prefix.to_owned()).collect(),
            })
            .await?
            .into_inner())
    }

    /// Create a repository under a key no other test will pick.
    ///
    /// An empty `default_branch` means `refs/heads/main`.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails or answers with no repository.
    ///
    /// Most tests are not about the key and only need a repository; the ones
    /// that are call [`Client::create_repository_as`].
    pub(crate) async fn create_repository(&self, default_branch: &str) -> Result<Repository> {
        let key = format!("e2e-{}", uuid::Uuid::new_v4());
        self.create_repository_as(&key, default_branch).await
    }

    /// Point `repo`'s `HEAD` at `default_branch`.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails or answers with no repository.
    pub(crate) async fn set_default_branch(
        &self,
        repo: &str,
        default_branch: &str,
    ) -> Result<Repository> {
        self.repositories
            .clone()
            .set_default_branch(SetDefaultBranchRequest {
                repo: Some(repo_key(repo)),
                default_branch: default_branch.to_string(),
            })
            .await?
            .into_inner()
            .repository
            .context("set_default_branch answered with no repository")
    }

    /// Creates one under the key the test chose.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails or answers with no repository.
    pub(crate) async fn create_repository_as(
        &self,
        key: &str,
        default_branch: &str,
    ) -> Result<Repository> {
        self.create_repository_in(key, default_branch, ObjectFormat::Unspecified)
            .await
    }

    /// Creates one under the key the test chose, naming its objects in
    /// `format`.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails or answers with no repository.
    pub(crate) async fn create_repository_in(
        &self,
        key: &str,
        default_branch: &str,
        format: ObjectFormat,
    ) -> Result<Repository> {
        self.repositories
            .clone()
            .create_repository(CreateRepositoryRequest {
                default_branch: default_branch.to_string(),
                repo: Some(repo_key(key)),
                object_format: format.into(),
            })
            .await?
            .into_inner()
            .repository
            .context("create returned no repository")
    }

    /// # Errors
    ///
    /// Returns an error if the call fails or answers with no repository.
    pub(crate) async fn get_repository(&self, repo: &str) -> Result<Repository> {
        self.repositories
            .clone()
            .get_repository(GetRepositoryRequest {
                repo: Some(repo_key(repo)),
            })
            .await?
            .into_inner()
            .repository
            .context("get returned no repository")
    }

    /// One page of the caller's repositories, and where to resume.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn list_repositories(
        &self,
        limit: u32,
        page_token: &str,
    ) -> Result<(Vec<Repository>, String)> {
        self.list_repositories_under("", limit, page_token).await
    }

    /// The same, narrowed to the keys starting with `prefix`.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn list_repositories_under(
        &self,
        prefix: &str,
        limit: u32,
        page_token: &str,
    ) -> Result<(Vec<Repository>, String)> {
        let page = self
            .repositories
            .clone()
            .list_repositories(ListRepositoriesRequest {
                limit,
                page_token: page_token.to_string(),
                prefix: prefix.to_string(),
            })
            .await?
            .into_inner();
        Ok((page.repositories, page.next_page_token))
    }

    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn delete_repository(&self, repo: &str) -> Result<()> {
        self.repositories
            .clone()
            .delete_repository(DeleteRepositoryRequest {
                repo: Some(repo_key(repo)),
            })
            .await?;
        Ok(())
    }

    /// Make a commit on the server from file changes.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails, which is a commit that did not land.
    pub(crate) async fn create_commit(
        &self,
        request: CreateCommitRequest,
    ) -> Result<CreateCommitResponse> {
        Ok(self
            .commits
            .clone()
            .create_commit(request)
            .await
            .context("calling create_commit")?
            .into_inner())
    }

    /// Every ref, whatever its prefix.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn list_refs(&self, repo: &str) -> Result<ListRefsResponse> {
        self.list_refs_under(repo, Vec::new()).await
    }

    /// The refs under `prefixes`, or every one of them when it is empty.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn list_refs_under(
        &self,
        repo: &str,
        prefixes: Vec<String>,
    ) -> Result<ListRefsResponse> {
        Ok(self
            .refs
            .clone()
            .list_refs(ListRefsRequest {
                repo: Some(repo_key(repo)),
                prefixes,
            })
            .await?
            .into_inner())
    }

    /// Whether `descendant` has `ancestor` in its history.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn is_ancestor(
        &self,
        repo: &str,
        ancestor: &str,
        descendant: &str,
    ) -> Result<bool> {
        Ok(self
            .refs
            .clone()
            .is_ancestor(IsAncestorRequest {
                repo: Some(repo_key(repo)),
                ancestor_commit_id: oid(ancestor),
                descendant_commit_id: oid(descendant),
            })
            .await
            .context("calling is_ancestor")?
            .into_inner()
            .is_ancestor)
    }

    /// Where two commits' histories last agreed, and whether the walk
    /// proved it — both, so a test can hold the contract to either.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn find_merge_bases(
        &self,
        repo: &str,
        a: &str,
        b: &str,
    ) -> Result<FindMergeBasesResponse> {
        Ok(self
            .objects
            .clone()
            .find_merge_bases(FindMergeBasesRequest {
                repo: Some(repo_key(repo)),
                commit_id_a: oid(a),
                commit_id_b: oid(b),
                ..FindMergeBasesRequest::default()
            })
            .await
            .context("calling find_merge_bases")?
            .into_inner())
    }

    /// Ask for `updates`, and read back what each one did.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn update_refs(
        &self,
        repo: &str,
        updates: Vec<RefUpdate>,
    ) -> Result<Vec<RefOutcome>> {
        self.update_refs_with(repo, updates, false).await
    }

    /// [`Self::update_refs`], all or none if `atomic`.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn update_refs_with(
        &self,
        repo: &str,
        updates: Vec<RefUpdate>,
        atomic: bool,
    ) -> Result<Vec<RefOutcome>> {
        let response = self
            .refs
            .clone()
            .update_refs(UpdateRefsRequest {
                repo: Some(repo_key(repo)),
                updates,
                atomic,
            })
            .await
            .context("calling update_refs")?
            .into_inner();

        Ok(response
            .outcomes
            .into_iter()
            .map(|outcome| RefOutcome {
                refname: outcome.refname,
                reason: outcome.rejection.as_ref().map(Rejection::reason),
                rejection: outcome.rejection.map(|rejection| rejection.message),
            })
            .collect())
    }

    /// One page of history from `start`, and the token for the page after it.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails, or the stream carries no page.
    pub(crate) async fn list_commits(
        &self,
        repo: &str,
        start: &str,
        limit: u32,
        page_token: &str,
    ) -> Result<(Vec<Commit>, String)> {
        let mut stream = self
            .objects
            .clone()
            .list_commits(ListCommitsRequest {
                repo: Some(repo_key(repo)),
                commit_id: oid(start),
                limit,
                page_token: page_token.to_string(),
                ..ListCommitsRequest::default()
            })
            .await
            .context("calling list_commits")?
            .into_inner();

        let page = stream
            .message()
            .await
            .context("reading a history page")?
            .context("list_commits carried no page")?;
        Ok((page.commits, page.next_page_token))
    }

    /// Which files a commit changed, in the path order Enroute sends.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn diff_commit(
        &self,
        repo: &str,
        object_id: &str,
        base: &str,
    ) -> Result<Vec<FileChange>> {
        let diff = self
            .diff(DiffCommitRequest {
                repo: Some(repo_key(repo)),
                commit_id: oid(object_id),
                base_commit_id: oid(base),
                ..DiffCommitRequest::default()
            })
            .await?;
        Ok(diff.changes)
    }

    /// The diff `request` asks for, its batches and their flags folded into
    /// one.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn diff(&self, request: DiffCommitRequest) -> Result<DiffCommitResponse> {
        let mut stream = self
            .objects
            .clone()
            .diff_commit(request)
            .await
            .context("calling diff_commit")?
            .into_inner();

        let mut whole = DiffCommitResponse::default();
        while let Some(batch) = stream.message().await? {
            whole.changes.extend(batch.changes);
            whole.truncated |= batch.truncated;
            whole.renames_incomplete |= batch.renames_incomplete;
        }
        Ok(whole)
    }

    /// Every path under a commit or a tree, and whether the walk was cut short.
    ///
    /// The batches are concatenated and their `truncated` flags folded into
    /// one: a caller drawing a listing wants the walk, not how it arrived.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn list_tree(
        &self,
        repo: &str,
        object_id: &str,
    ) -> Result<(Vec<TreeEntry>, bool)> {
        self.list_tree_scoped(repo, object_id, "", 0, false).await
    }

    /// `ListTree` of the directory at `path`, `depth` levels of it (zero is
    /// all), with submodules when asked, folded as [`Self::list_tree`] does.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails.
    pub(crate) async fn list_tree_scoped(
        &self,
        repo: &str,
        object_id: &str,
        path: &str,
        depth: u32,
        submodules: bool,
    ) -> Result<(Vec<TreeEntry>, bool)> {
        let mut stream = self
            .objects
            .clone()
            .list_tree(ListTreeRequest {
                repo: Some(repo_key(repo)),
                object_id: oid(object_id),
                path: path.to_string(),
                depth,
                submodules,
                ..ListTreeRequest::default()
            })
            .await
            .context("calling list_tree")?
            .into_inner();

        let mut entries = Vec::new();
        let mut truncated = false;
        while let Some(batch) = stream.message().await? {
            entries.extend(batch.entries);
            truncated |= batch.truncated;
        }
        Ok((entries, truncated))
    }

    /// One `ListTree` page: its entries, its batch count, and the next token.
    ///
    /// The page is of the directory at `path`, `depth` levels of it, at most
    /// `limit` entries, from `page_token`. The token is empty on the last page.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails, or `truncated` disagrees with the
    /// token.
    pub(crate) async fn list_tree_page(
        &self,
        repo: &str,
        object_id: &str,
        (path, depth): (&str, u32),
        limit: u32,
        page_token: &str,
    ) -> Result<(Vec<TreeEntry>, usize, String)> {
        let mut stream = self
            .objects
            .clone()
            .list_tree(ListTreeRequest {
                repo: Some(repo_key(repo)),
                object_id: oid(object_id),
                path: path.to_string(),
                depth,
                limit,
                page_token: page_token.to_string(),
                ..ListTreeRequest::default()
            })
            .await
            .context("calling list_tree")?
            .into_inner();

        let (mut entries, mut batches, mut next) = (Vec::new(), 0, String::new());
        while let Some(batch) = stream.message().await? {
            entries.extend(batch.entries);
            batches += 1;
            anyhow::ensure!(
                batch.truncated != batch.next_page_token.is_empty(),
                "truncated is set without a next page token, or the other way round"
            );
            next = batch.next_page_token;
        }
        Ok((entries, batches, next))
    }

    /// Every page of a listing, `limit` entries at most each, following
    /// [`Self::list_tree_page`]'s tokens: the paths of each page.
    ///
    /// # Errors
    ///
    /// Returns an error if a call fails.
    pub(crate) async fn list_tree_pages(
        &self,
        repo: &str,
        object_id: &str,
        scope: (&str, u32),
        limit: u32,
    ) -> Result<Vec<Vec<String>>> {
        let (mut pages, mut token) = (Vec::new(), String::new());
        loop {
            let (entries, _, next) = self
                .list_tree_page(repo, object_id, scope, limit, &token)
                .await?;
            pages.push(entries.into_iter().map(|e| e.path).collect());
            if next.is_empty() {
                return Ok(pages);
            }
            token = next;
        }
    }

    pub(crate) async fn stat_objects(
        &self,
        repo: &str,
        object_ids: &[&str],
    ) -> Result<Vec<StatObject>> {
        Ok(self
            .objects
            .clone()
            .stat_objects(StatObjectsRequest {
                repo: Some(repo_key(repo)),
                object_ids: object_ids
                    .iter()
                    .map(|hex| ObjectId { hex: (*hex).into() })
                    .collect(),
            })
            .await?
            .into_inner()
            .objects)
    }

    /// One object's kind and size, and a handle on its bytes.
    ///
    /// The header arrives first and the bytes follow, so this reads only the
    /// header, leaving the rest to be pulled — making chunking observable.
    ///
    /// # Errors
    ///
    /// Returns an error if the call fails, or the stream does not open with a
    /// header.
    pub(crate) async fn get_object(&self, repo: &str, object_id: &str) -> Result<Object> {
        let mut stream = self
            .objects
            .clone()
            .get_object(GetObjectRequest {
                repo: Some(repo_key(repo)),
                object_id: oid(object_id),
                ..GetObjectRequest::default()
            })
            .await?
            .into_inner();

        let first = stream
            .message()
            .await?
            .and_then(|message| message.chunk)
            .context("the object stream ended before its header")?;
        let get_object_response::Chunk::Header(header) = first else {
            anyhow::bail!("the object stream did not open with a header");
        };

        Ok(Object {
            kind: header.kind(),
            size: header.size,
            stream,
        })
    }
}

/// What one requested ref update did.
#[derive(Debug)]
pub(crate) struct RefOutcome {
    pub(crate) refname: String,
    /// `None` if it landed, else what the client is told — which for a hook's
    /// refusal is the reason the hook gave, verbatim.
    pub(crate) rejection: Option<String>,
    /// Why it did not land, if it did not.
    pub(crate) reason: Option<Reason>,
}

/// A resolved repository, as the contract describes it.
///
/// `Debug` reports the header rather than the stream, so a test asserting a
/// call failed can print what it got instead.
pub(crate) struct Object {
    pub(crate) kind: ObjectKind,
    /// What Enroute says the object is, before any of it has been read.
    pub(crate) size: u64,
    stream: tonic::Streaming<enroute_api::api::v1alpha1::GetObjectResponse>,
}

impl std::fmt::Debug for Object {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Object")
            .field("kind", &self.kind)
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

impl Object {
    /// The next chunk of bytes, or `None` at the end.
    ///
    /// # Errors
    ///
    /// Returns an error if the stream fails mid-object.
    pub(crate) async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>> {
        while let Some(message) = self.stream.message().await? {
            if let Some(get_object_response::Chunk::Data(data)) = message.chunk {
                return Ok(Some(data.to_vec()));
            }
        }
        Ok(None)
    }

    /// Every remaining byte, for a caller that wanted the whole object.
    ///
    /// # Errors
    ///
    /// Returns an error if the stream fails mid-object.
    pub(crate) async fn collect(mut self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        while let Some(chunk) = self.next_chunk().await? {
            out.extend_from_slice(&chunk);
        }
        Ok(out)
    }
}
