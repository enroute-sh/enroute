# Fetch from a remote

`SyncService.FetchFromRemote` makes refs in an Enroute repository match the
refs on another Git server, or sets refs you name to objects it fetches by ID.
Enroute acts as the Git client and speaks protocol v2.

Each call supplies its remote URL and either basic or bearer credentials, in
the same `Remote` message as `PushToRemote`. Credentials are sent for the call
and then discarded; remotes are not stored.

Set `prefixes` or `refs`, not both.

## Mirror refs under prefixes

Each prefix must start with `refs/`. Under each prefix, refs are created,
moved, or deleted to match the remote. A move does not have to be a
fast-forward: a rewound branch on the remote rewinds here. Refs outside the
prefixes are not read or changed.

## Fetch objects by ID into refs you name

To choose what to fetch and where it lands, list the remote's refs with
`ListRemoteRefs` first, then send `refs`. For a worked example that renames
refs on the way in, see [Importing from another host](../patterns/importing.md). Each `FetchRef` names a ref here, the
object to set it to, and the object the ref holds now:

| Field | Description |
| --- | --- |
| `refname` | The ref here, such as `refs/imports/origin/main`. Named as a push names a ref. |
| `object_id` | The object to fetch and set `refname` to. Unset deletes `refname`. |
| `expected_object_id` | What `refname` holds now. Unset means the ref must not exist. |

The remote is asked for each object by ID. A Git server gives any object its
refs reach, so an object listed by `ListRemoteRefs` can still be fetched after
the remote's ref moves on, unless a force-push made it unreachable.

As with `UpdateRefs`, no ref moves unless it still holds `expected_object_id`:
a ref that holds anything else is `STATUS_REJECTED`, and the other refs still
land. An entry whose `object_id` equals its `expected_object_id` changes
nothing and has no outcome. The call fails with `INVALID_ARGUMENT` if two
entries name the same ref, or an entry deletes a ref without
`expected_object_id`.

## List a remote's refs

`SyncService.ListRemoteRefs` takes a `Remote` and optional `prefixes`, and
fetches nothing. As in `FetchFromRemote`, each prefix must start with
`refs/`; a prefix that does not is `INVALID_ARGUMENT`. It returns the
remote's refs in name order, with `peeled_object_id` set for an annotated
tag, and `head`, the ref the remote's `HEAD` points at, such as
`refs/heads/master`. `head` is reported whether or not it is under the
prefixes, and is empty when `HEAD` is detached or missing. It fails the same
ways as `FetchFromRemote`.

## Default branch

The call does not change the repository's default branch. To mirror a remote
whose default branch is not `main`, read `head` from `ListRemoteRefs` and
create the repository with that default branch, for example
`refs/heads/master`, or call `SetDefaultBranch` after the fetch. Otherwise a
clone finds `HEAD` pointing at a ref that does not exist, and checks out
nothing.

## Checks and failures

A Git host that hides private repositories answers a missing repository the
same way as a bad credential, so a wrong URL can also fail with
`PERMISSION_DENIED`.

Fetched objects pass the same checks as a push, including the object checks.
All ref changes land as one log entry. No hooks run, the same as `UpdateRefs`
and `CreateCommit`: the caller is the application.

`outcomes` lists only refs that changed or tried to change, in name order. An
empty list means the repository already matched. `STATUS_UPDATED` and
`STATUS_DELETED` are successful outcomes. `STATUS_REJECTED` includes the
message from the check that refused the ref; other refs still land.

The call fails and changes no refs when:

- The remote cannot be reached (`UNAVAILABLE`).
- The remote refuses the credentials (`PERMISSION_DENIED`).
- The remote does not speak protocol v2 with `ls-refs` and `fetch`, uses
  another object format than the repository, or does not give an object asked
  for by ID (`FAILED_PRECONDITION`).
- The pack the remote sends is refused (`ABORTED`), for example because it is
  over `git.max_pack_size`.

The call has a 30-second ref-discovery limit, a one-hour total limit, and a
one-minute no-output timeout. Retrying is safe: a second call fetches only what
is still missing.

## URL restrictions

The rules are the same as for [Push to a remote](push-to-a-remote.md#url-restrictions),
including [Override address resolution](push-to-a-remote.md#override-address-resolution):
a call that sets `Remote.address_overrides` is not bound by
`git.allow_private_remotes`.
