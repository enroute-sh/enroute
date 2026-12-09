# Push to a remote

`SyncService.PushToRemote` sends refs from an Enroute repository to another
Git server. Enroute builds the pack and acts as the Git client.

Each call supplies its remote URL and either basic or bearer credentials.
Credentials are sent for the call and then discarded; remotes are not stored.

`refs` cannot be empty. An empty `source` deletes `destination`; an empty
`destination` uses the source name. Set `force` per ref when Enroute cannot
prove a fast-forward. Set `atomic` to require all refs to succeed; the call is
rejected if the remote does not support atomic pushes.

`outcomes` match request order. `STATUS_UPDATED`, `STATUS_DELETED`, and
`STATUS_UP_TO_DATE` are successful outcomes. `STATUS_REJECTED` includes a
message from the remote or Enroute's fast-forward check.

A call that fails before it has outcomes fails the RPC. `UNAVAILABLE` means
that Enroute could not reach the remote. `UNKNOWN` means that Enroute sent the
push and could not read the remote's answer, so the push may have landed. List
the remote's refs before you act on an `UNKNOWN` failure.

The call has a 30-second ref-discovery limit, a one-hour total limit, and a
one-minute no-output timeout. Retrying a timeout is safe if the remote already
has the requested values.

## URL restrictions

- Use `https`; `http` requires `git.allow_private_remotes`, or
  `address_overrides`.
- Do not include a username, password, query, or fragment in the URL.
- Hosts must resolve to public addresses unless private remotes are enabled
  or the call sets `address_overrides`. Enroute checks the addresses that the
  connection dials, not an earlier lookup.
- Redirects are rejected so credentials cannot reach an unnamed host.

## Override address resolution

To decide which addresses Enroute may dial, resolve the URL's host in your
application, check the addresses against your own allow list, and send them in
`Remote.address_overrides` as IP literals, such as `203.0.113.7` or
`2001:db8::7`. The overrides replace DNS resolution for the call: Enroute does
no lookup, does not check that the host resolves to them, and dials only those
addresses, at the URL's port. TLS still verifies the certificate against the
URL's host, and the `Host` header still names it.

> **Important:** `git.allow_private_remotes` does not apply to a call that sets
> `address_overrides`. Such a call may use `http` and dial addresses that are
> not on the public internet, including loopback, link-local, and cloud
> metadata addresses. Your application is responsible for refusing every
> address that it must not reach. Set `address_overrides` only from a lookup
> that your application checked, never from a value that its user supplied.

The other URL checks still apply. A URL whose host is an IP literal must list
that address in `address_overrides`. An entry that is not an IP literal fails
the call with `INVALID_ARGUMENT`.

Enroute 0.4.1 and earlier ignore `address_overrides` and resolve the host
themselves, under `git.allow_private_remotes`.
