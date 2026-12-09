# Importing from another host

Importing brings another Git host's branches and tags into a repository here,
under names your app chooses, and keeps them in step.

## Use this pattern when

Use importing when the refs you fetch should land under other names than the
remote gives them: a vendor's branches next to your own, several upstreams in
one repository, or a fork's commit under a ref of its own.

When the names stay the same, you do not need this page. `FetchFromRemote`
with `prefixes` makes the refs under each prefix match the remote's in one
call, as [Fetch from a remote](../reference/fetch-from-a-remote.md) describes.

Enroute has no mapping language for fetched refs: no `+refs/heads/*:refs/…`
refspecs. A rule such as "these branches but not those, renamed like this"
reads better as code than as patterns, so the mapping is yours, between two
calls:

1. `ListRemoteRefs` reads what the remote holds. It fetches nothing.
2. Your code decides which refs to keep, and what each is called here.
3. `FetchFromRemote` with `refs` fetches those objects by ID and sets your
   refs to them.

## Implement the pattern

Extend `lib/enroute.ts` with the sync client and two helpers:

```ts
import { SyncServiceClient } from "./gen/enroute/api/v1alpha1/sync";
import type {
  FetchFromRemoteResponse, FetchRef, ListRemoteRefsResponse, Remote,
} from "./gen/enroute/api/v1alpha1/sync";

const sync = new SyncServiceClient(ADDRESS, credentials.createInsecure());

export function listRemoteRefs(remote: Remote, prefixes: string[]) {
  return new Promise<ListRemoteRefsResponse>((resolve, reject) => {
    sync.listRemoteRefs({ remote, prefixes }, (err, res) =>
      err ? reject(err) : resolve(res),
    );
  });
}

export function fetchRefs(key: string, remote: Remote, refs: FetchRef[]) {
  return new Promise<FetchFromRemoteResponse>((resolve, reject) => {
    sync.fetchFromRemote({ repo: { key }, remote, prefixes: [], refs }, (err, res) =>
      err ? reject(err) : resolve(res),
    );
  });
}
```

Then the import job. It brings an upstream's branches and tags in under
`refs/imports/<source>/`, so `refs/heads/main` there becomes
`refs/imports/<source>/heads/main` here, and anything else the remote holds,
such as `refs/pull/`, stays out:

```ts
import { RefFetchOutcome_Status as Status } from "@/lib/gen/enroute/api/v1alpha1/sync";
import type { FetchRef } from "@/lib/gen/enroute/api/v1alpha1/sync";
import { fetchRefs, listRefs, listRemoteRefs } from "@/lib/enroute";

const KINDS = ["heads", "tags"];

// The name a remote ref gets here, or undefined to leave it out.
function nameHere(source: string, nameThere: string) {
  for (const kind of KINDS) {
    const prefix = `refs/${kind}/`;
    if (nameThere.startsWith(prefix)) {
      return `refs/imports/${source}/${kind}/${nameThere.slice(prefix.length)}`;
    }
  }
  return undefined;
}

export async function importFrom(repoId: string, source: string) {
  const remote = {
    url: await upstreamUrl(repoId, source),
    basic: { username: "x-access-token", password: await upstreamToken(source) },
  };
  const there = await listRemoteRefs(remote, KINDS.map((k) => `refs/${k}/`));
  const { refs: here } = await listRefs(repoId, [`refs/imports/${source}/`]);

  const wanted = new Map<string, string>();
  for (const r of there.refs) {
    const name = nameHere(source, r.name);
    if (name) wanted.set(name, r.objectId!.hex);
  }
  const held = new Map(here.map((r) => [r.name, r.objectId!.hex]));

  const refs: FetchRef[] = [];
  for (const [refname, hex] of wanted) {
    const current = held.get(refname);
    if (current === hex) continue;
    refs.push({
      refname,
      objectId: { hex },
      expectedObjectId: current ? { hex: current } : undefined,
    });
  }
  for (const [refname, hex] of held) {        // gone there, gone here
    if (!wanted.has(refname)) {
      refs.push({ refname, objectId: undefined, expectedObjectId: { hex } });
    }
  }
  if (refs.length === 0) return;

  const { outcomes } = await fetchRefs(repoId, remote, refs);
  for (const o of outcomes) {
    if (o.status === Status.STATUS_REJECTED) {
      await recordFailure(repoId, o.name, o.message);
    }
  }
  await recordUpstreamDefault(repoId, source, there.head);
}
```

Like a [mirror](mirroring.md), this is a statement of what should be true, not
a log of events, so it is safe to run again, in any order, and on a timer.

### Know what the calls check

**Every entry says what it expects to replace.** `expectedObjectId` is what
`listRefs` read, and Enroute moves the ref only if it still holds that. Unset
means the ref must not exist yet. A ref that something else moved in between,
such as another import or an `UpdateRefs`, comes back `STATUS_REJECTED`, and
the other refs in the call still land. The next pass reads the new value and
tries again. A delete always needs `expectedObjectId`, or the call fails with
`INVALID_ARGUMENT`.

**The fetch asks for objects, not names.** The remote is asked for the IDs
`listRemoteRefs` returned, so a branch that moves on between the two calls
does not change what lands: you get what you decided on. If the remote
force-pushed in between and the listed commit is no longer reachable there,
the call fails with `FAILED_PRECONDITION` and nothing lands. List again.

**An entry that already matches is skipped.** It has no outcome, which is why
the job compares before it sends anything.

**Your names follow the push rules.** A `refname` must be fully qualified
under `refs/` and be a name a push could create, or that entry is rejected.

**`head` tells you the upstream's default branch.** It is the ref the remote's
`HEAD` points at, such as `refs/heads/master`, reported even when the prefixes
leave it out, and empty when `HEAD` is detached. The fetch never moves this
repository's `HEAD`. For a fresh copy that should check out what the upstream
checks out, read `head` first and pass it as `default_branch` to
`CreateRepository`. When the upstream's default branch changes later, pass the
new `head` to `SetDefaultBranch`.

## Fetch one commit by ID

A fork's commit, or any other single object, needs no list call when you
already know its ID, for example from a pull request record:

```ts
await fetchRefs(repoId, { url: forkUrl }, [
  { refname: `refs/forks/${forkId}/${commit}`, objectId: { hex: commit } },
]);
```

The entry has no `expectedObjectId`, so it creates the ref. A ref of that name
that already exists comes back `STATUS_REJECTED` and keeps its value. The commit arrives with
everything it reaches that this repository does not already hold.

## See also

- [Mirroring](mirroring.md) — the other direction: keep another host in step
  with this repository.
- [Fetch from a remote](../reference/fetch-from-a-remote.md) — every field,
  status, and failure of `ListRemoteRefs` and `FetchFromRemote`.
- [Namespacing repositories](namespacing.md) — namespaces for repositories,
  rather than for the refs inside one.
