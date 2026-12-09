# Import from another host under names of your own

Bringing another Git host's branches and tags into a repository here, renamed
on the way in, and keeping them in step.

If the refs keep the names the remote gives them, this is not the recipe:
`fetchFromRemote` with `prefixes` mirrors them in one call. For the other
direction, keeping GitHub in step with this repository, see
[mirroring.md](mirroring.md).

## The problem

An application wants a vendor's branches next to its own, several upstreams
in one repository, or a fork's commit under a ref of its own. Git's answer is
a refspec, `+refs/heads/*:refs/remotes/upstream/*`, and the natural request is
for Enroute to take one.

It does not, on purpose. A refspec is a small pattern language, and the rules
applications actually need ("these branches but not those, tags too, nothing
under `refs/pull/`") outgrow it at once. So the mapping is the application's,
in code, between two calls:

1. `listRemoteRefs` reads what the remote holds, and where its `HEAD` points.
   It fetches nothing and names no repository.
2. The application decides which refs to keep, and what each is called here.
3. `fetchFromRemote` with `refs` fetches those objects by id and sets the
   chosen refs to them, each only if it still holds what the application
   expected.

## The solution

Import the upstream's branches and tags under `refs/imports/<source>/`:
`refs/heads/main` there becomes `refs/imports/<source>/heads/main` here.

```ts
import { create } from "@bufbuild/protobuf";
import {
  FetchRefSchema, RefFetchOutcome_Status as Status,
} from "./gen/enroute/api/v1alpha1/sync_pb";

const KINDS = ["heads", "tags"];

// The name a remote ref gets here, or undefined to leave it out.
function nameHere(source: string, nameThere: string): string | undefined {
  for (const kind of KINDS) {
    const prefix = `refs/${kind}/`;
    if (nameThere.startsWith(prefix)) {
      return `refs/imports/${source}/${kind}/${nameThere.slice(prefix.length)}`;
    }
  }
  return undefined;
}

async function importFrom(repo: RepoKey, source: string): Promise<void> {
  const remote = {
    url: await upstreamUrl(repo, source),
    credentials: {
      case: "basic" as const,
      value: { username: "x-access-token", password: await upstreamToken(source) },
    },
  };
  const there = await sync.listRemoteRefs({
    remote,
    prefixes: KINDS.map((k) => `refs/${k}/`),
  });
  const { refs: here } = await refs.listRefs({
    repo,
    prefixes: [`refs/imports/${source}/`],
  });

  const wanted = new Map<string, string>();
  for (const r of there.refs) {
    const name = nameHere(source, r.name);
    if (name) wanted.set(name, r.objectId!.hex);
  }
  const held = new Map(here.map((r) => [r.name, r.objectId!.hex]));

  const changes: FetchRef[] = [];
  for (const [refname, hex] of wanted) {
    const current = held.get(refname);
    if (current === hex) continue;
    changes.push(create(FetchRefSchema, {
      refname,
      objectId: { hex },
      expectedObjectId: current ? { hex: current } : undefined,
    }));
  }
  for (const [refname, hex] of held) {       // gone there, gone here
    if (!wanted.has(refname)) {
      changes.push(create(FetchRefSchema, { refname, expectedObjectId: { hex } }));
    }
  }
  if (changes.length === 0) return;

  const { outcomes } = await sync.fetchFromRemote({ repo, remote, refs: changes });
  for (const o of outcomes) {
    if (o.status === Status.REJECTED) {
      await recordFailure(repo, o.name, o.message);
    }
  }
  await recordUpstreamDefault(repo, source, there.head);
}
```

It compares what should be true with what is, like the mirror job, so it is
safe to run twice, in any order, and on a timer. Run it from a timer: no hook
says that another host's refs moved.

**Every entry says what it expects to replace.** `expectedObjectId` is what
`listRefs` read; unset means the ref must not exist yet. A ref that moved here
in between comes back `Status.REJECTED`, the others still land, and the next
pass reads the new value and retries. A delete without `expectedObjectId`
fails the call with `INVALID_ARGUMENT`.

**The fetch asks for objects, not names.** The remote is asked for the ids it
listed, so a branch that moves on between the two calls does not change what
lands. If a force-push there made a listed commit unreachable, the call fails
with `FAILED_PRECONDITION`, nothing lands, and the next pass lists again.

**Set `prefixes` or `refs`, never both.** Both is `INVALID_ARGUMENT`. A server
older than 0.4.2 ignores `refs`, sees no prefix, and refuses the call, so a
client never gets a fetch that silently did less.

**Each `refname` follows the push rules.** Fully qualified under `refs/`, and
a name a push could create, or that entry is rejected.

**`head` names the upstream's default branch.** It is reported even when the
prefixes leave it out, and is empty when `HEAD` is detached. The fetch never
moves this repository's `HEAD`. For a fresh copy that should check out what
the upstream does, read `head` first and pass it as `defaultBranch` to
`createRepository`.

### One commit by id

A fork's commit needs no list call when the application already has its id:

```ts
await sync.fetchFromRemote({
  repo,
  remote: { url: forkUrl },
  refs: [create(FetchRefSchema, {
    refname: `refs/forks/${forkId}/${commit}`,
    objectId: { hex: commit },
  })],
});
```

No `expectedObjectId`, so it creates the ref. One of that name that already
exists comes back `Status.REJECTED` and keeps its value. The commit arrives
with everything it reaches that the repository does not already hold.

## See also

- [mirroring.md](mirroring.md): the other direction, with the same
  desired-state shape.
- [../contract.md](../contract.md): `ListRemoteRefs` and `FetchFromRemote` in
  the table of every call.
- [../recipes.md](../recipes.md): the rules every recipe here takes as read.
