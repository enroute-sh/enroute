//! Fetching a remote's refs, over git protocol v2's `ls-refs` and `fetch`.
//!
//! Version 2 only: it lets the fetch name the ref prefixes it reads, so a
//! remote with many `refs/pull/` refs does not list them all, and the hosts
//! this is for all speak it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Buf as _, Bytes, BytesMut};
use reqwest::RequestBuilder;
use reqwest::header::{ACCEPT, CONTENT_TYPE};

use crate::git::oid::{ObjectFormat, Oid};
use crate::meta::Map;
use crate::protocol::pktline::{self, Pkt};
use crate::protocol::receive_pack::PushCommand;
use crate::protocol::{AGENT, oid_prefix, parse_format, same_format};
use crate::repo::view::Snapshot;

use super::advertise::ref_line;
use super::endpoint::Endpoint;
use super::{
    Client, Credentials, Error, PackStream, Remote, authorize, check_status, next_chunk, packets,
    read_capped, refuse_redirect, text,
};

/// The header that asks a smart-HTTP server for protocol v2.
const GIT_PROTOCOL: &str = "Git-Protocol";

/// The largest `ls-refs` answer this reads. Bounded by how many refs the
/// remote holds under the prefixes, not by a repository's size.
const MAX_REFS: usize = 64 << 20;

/// How long a fetch may take, end to end: a backstop against a remote that
/// sends a pack slowly for ever.
const FETCH_TIMEOUT: Duration = Duration::from_hours(1);

/// What a fetch asks for.
#[derive(Debug, Clone)]
pub(crate) struct FetchRequest {
    /// Where it comes from.
    pub(crate) remote: Remote,
    /// What it brings, and the refs it sets here.
    pub(crate) wanted: Wanted,
}

/// What a fetch brings, and the refs it sets here.
#[derive(Debug, Clone)]
pub(crate) enum Wanted {
    /// Make the refs under these prefixes match the remote's.
    Prefixes(Vec<String>),
    /// Set these refs here to objects fetched by id.
    Refs(Vec<FetchRef>),
}

/// One ref here, set to an object the remote is asked for by id.
#[derive(Debug, Clone)]
pub(crate) struct FetchRef {
    pub(crate) refname: String,
    /// What to set it to; `None` deletes it.
    pub(crate) object: Option<Oid>,
    /// What it holds now; `None`: it must not exist.
    pub(crate) expected: Option<Oid>,
}

/// One ref a remote lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RemoteRef {
    pub(crate) name: String,
    pub(crate) oid: Oid,
    /// For an annotated tag, what it tags.
    pub(crate) peeled: Option<Oid>,
}

/// What a remote holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RemoteRefs {
    /// Without `HEAD`.
    pub(crate) refs: Vec<RemoteRef>,
    /// The ref `HEAD` points at, unless it is detached or missing.
    pub(crate) head: Option<String>,
}

/// The prefixes whose tips a fetch of named refs offers as `have`s: what a
/// fork, or an earlier copy, most likely shares with the remote.
const SHARED: [&str; 2] = ["refs/heads/", "refs/tags/"];

/// A fetch's result before it lands: the changes, and the pack carrying the
/// objects they need.
pub(crate) struct Fetched {
    /// The refs to change here, in name order. The all-zero id is no value,
    /// as on the wire: an `old` of zero creates the ref, a `new` of zero
    /// deletes it.
    pub(crate) changes: Vec<PushCommand>,
    /// The pack's bytes, without the side-band framing. `None` when this
    /// repository already holds every object the changes name.
    pub(crate) pack: Option<PackStream>,
    /// Why `pack` stopped early, once it has.
    pub(crate) failure: Failure,
}

impl std::fmt::Debug for Fetched {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("Fetched")
            .field("changes", &self.changes)
            .finish_non_exhaustive()
    }
}

/// The error that stopped a pack's stream.
///
/// The stream's reader gets only an I/O error, and the caller needs to know
/// whether the remote or the transport was at fault.
#[derive(Debug, Clone, Default)]
pub(crate) struct Failure(Arc<Mutex<Option<Error>>>);

impl Failure {
    /// The error, if the stream stopped early.
    pub(crate) fn take(&self) -> Option<Error> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    fn record(&self, error: Error) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(error);
    }
}

/// What the remote offers over v2: each capability's name, with its value
/// if it has one.
type Capabilities = BTreeMap<String, String>;

impl Client {
    /// The remote's refs under `prefixes` (every ref when there are none),
    /// and where its `HEAD` points.
    ///
    /// # Errors
    ///
    /// Returns an error if the remote cannot be reached or dialed, or does
    /// not answer git v2.
    #[tracing::instrument(
        name = "enroute::remote::list_refs",
        skip(self, remote),
        fields(remote = tracing::field::Empty)
    )]
    pub(crate) async fn list_refs(
        &self,
        remote: &Remote,
        prefixes: &[String],
    ) -> Result<RemoteRefs, Error> {
        check_under_refs(prefixes)?;
        let credentials = remote.credentials.as_ref();
        let endpoint = self.endpoint(remote)?;
        tracing::Span::current().record("remote", tracing::field::display(endpoint.url()));
        let capabilities = self.capabilities(&endpoint, credentials).await?;
        if !capabilities.contains_key("ls-refs") {
            return Err(Error::Unsupported("ls-refs".into()));
        }
        let format = remote_format(&capabilities)?;
        let mut arguments = vec!["symrefs".to_owned(), "peel".to_owned()];
        // `HEAD` is asked for by name, or a server that honors the prefixes
        // leaves it out.
        if !prefixes.is_empty() {
            for prefix in prefixes.iter().map(String::as_str).chain(["HEAD"]) {
                arguments.push(format!("ref-prefix {prefix}"));
            }
        }
        let listed = self
            .ls_refs(&endpoint, credentials, format, &arguments)
            .await?;
        Ok(RemoteRefs {
            refs: by_name(prefixes, listed.refs)?.into_values().collect(),
            head: listed.head,
        })
    }

    /// Work out the ref changes `request` asks for, against the remote's refs
    /// for prefixes, and start the pack carrying what `snap` lacks.
    ///
    /// # Errors
    ///
    /// Returns an error if the request names no prefix, a prefix outside
    /// `refs/`, a ref twice, or a delete with no expected object, or if the
    /// remote cannot be reached or dialed, or does not answer git v2.
    #[tracing::instrument(
        name = "enroute::remote::fetch",
        skip(self, snap, request),
        fields(remote = tracing::field::Empty)
    )]
    pub(crate) async fn fetch(
        &self,
        snap: &Arc<Snapshot>,
        request: &FetchRequest,
    ) -> Result<Fetched, Error> {
        check_wanted(&request.wanted)?;
        let credentials = request.remote.credentials.as_ref();
        let endpoint = self.endpoint(&request.remote)?;
        tracing::Span::current().record("remote", tracing::field::display(endpoint.url()));

        let capabilities = self.capabilities(&endpoint, credentials).await?;
        for needed in ["ls-refs", "fetch"] {
            if !capabilities.contains_key(needed) {
                return Err(Error::Unsupported(needed.into()));
            }
        }
        let local = snap.format();
        let format = object_format(&capabilities, local)?;
        // With the changes, the prefixes of the tips this repository most
        // likely shares with the remote: every other one costs the remote a
        // walk.
        let (changes, shared) = match &request.wanted {
            Wanted::Prefixes(prefixes) => {
                let arguments: Vec<String> = prefixes
                    .iter()
                    .map(|prefix| format!("ref-prefix {prefix}"))
                    .collect();
                let listed = self
                    .ls_refs(&endpoint, credentials, format, &arguments)
                    .await?;
                let remote = by_name(prefixes, listed.refs)?
                    .into_iter()
                    .map(|(name, listed)| (name, listed.oid))
                    .collect();
                (
                    plan(local, prefixes, &snap.meta.refs, &remote),
                    prefixes.clone(),
                )
            }
            Wanted::Refs(refs) => {
                let changes = refs
                    .iter()
                    .filter(|r| r.object != r.expected)
                    .map(|r| PushCommand {
                        name: r.refname.clone(),
                        old: r.expected.unwrap_or(local.zero()),
                        new: r.object.unwrap_or(local.zero()),
                    })
                    .collect();
                (changes, SHARED.map(String::from).to_vec())
            }
        };
        let wants: BTreeSet<Oid> = changes
            .iter()
            .map(|change| change.new)
            .filter(|new| !new.is_zero() && snap.lookup(new).is_none())
            .collect();
        if wants.is_empty() {
            return Ok(Fetched {
                changes,
                pack: None,
                failure: Failure::default(),
            });
        }
        let haves: BTreeSet<Oid> = snap
            .meta
            .refs
            .iter()
            .filter(|&(name, _)| under(&shared, name))
            .map(|(_, &oid)| oid)
            // And what each changed ref holds here, wherever it is named.
            .chain(changes.iter().map(|change| change.old))
            .filter(|old| !old.is_zero() && snap.lookup(old).is_some())
            .collect();
        let body = fetch_request(format, &wants, &haves)?;
        let response = command(&endpoint, credentials)?
            .timeout(FETCH_TIMEOUT)
            .body(body)
            .send()
            .await?;
        check_status(&response)?;
        let failure = Failure::default();
        Ok(Fetched {
            changes,
            pack: Some(demux(response, failure.clone())),
            failure,
        })
    }

    /// Read what the remote offers, and that it speaks v2 at all.
    async fn capabilities(
        &self,
        endpoint: &Endpoint,
        credentials: Option<&Credentials>,
    ) -> Result<Capabilities, Error> {
        let response = authorize(
            endpoint.http.get(endpoint.upload_pack_capabilities()?),
            credentials,
        )
        .header(ACCEPT, "application/x-git-upload-pack-advertisement")
        .header(GIT_PROTOCOL, "version=2")
        .timeout(super::DISCOVERY_TIMEOUT)
        .send()
        .await?;

        refuse_redirect(&response)?;
        check_status(&response)?;
        let body = read_capped(response, super::MAX_ADVERTISEMENT).await?;
        parse_capabilities(&body)
    }

    /// The remote's answer to `ls-refs` with `arguments`.
    async fn ls_refs(
        &self,
        endpoint: &Endpoint,
        credentials: Option<&Credentials>,
        format: Option<ObjectFormat>,
        arguments: &[String],
    ) -> Result<RemoteRefs, Error> {
        let mut encoded = Vec::new();
        for argument in arguments {
            line(&mut encoded, argument)?;
        }
        let body = request("ls-refs", format, &encoded)?;
        let response = command(endpoint, credentials)?
            .timeout(super::DISCOVERY_TIMEOUT)
            .body(body)
            .send()
            .await?;
        check_status(&response)?;
        let body = read_capped(response, MAX_REFS).await?;
        parse_listing(format.unwrap_or_default(), &body)
    }
}

/// Refuse what cannot land as asked.
fn check_wanted(wanted: &Wanted) -> Result<(), Error> {
    let refs = match wanted {
        Wanted::Prefixes(prefixes) => return check_prefixes(prefixes),
        Wanted::Refs(refs) => refs,
    };
    let mut names = BTreeSet::new();
    for r in refs {
        if !names.insert(r.refname.as_str()) {
            return Err(Error::Request(format!("a fetch names {} twice", r.refname)));
        }
        // As in a push, no change deletes a ref it has not seen.
        if r.object.is_none() && r.expected.is_none() {
            return Err(Error::Request(format!(
                "deleting {} needs the object it is expected to hold",
                r.refname
            )));
        }
    }
    Ok(())
}

/// Refuse prefixes that are not under `refs/`.
///
/// A prefix outside `refs/` would let a fetch write `HEAD` or a name git
/// does not read as a ref.
fn check_prefixes(prefixes: &[String]) -> Result<(), Error> {
    if prefixes.is_empty() {
        return Err(Error::Request("a fetch names no ref prefix".into()));
    }
    check_under_refs(prefixes)
}

/// Refuse a prefix that is not under `refs/`, which a listing refuses too,
/// so that one spelling is right for both.
fn check_under_refs(prefixes: &[String]) -> Result<(), Error> {
    match prefixes.iter().find(|prefix| !prefix.starts_with("refs/")) {
        Some(prefix) => Err(Error::Request(format!(
            "the ref prefix {prefix:?} is not under refs/"
        ))),
        None => Ok(()),
    }
}

/// The `object-format` to name in each command, if the remote names one.
/// A remote that names none speaks SHA-1, as git assumes.
fn remote_format(capabilities: &Capabilities) -> Result<Option<ObjectFormat>, Error> {
    capabilities
        .get("object-format")
        .map(|name| parse_format(name))
        .transpose()
        .map_err(|refusal| Error::Unsupported(refusal.to_string()))
}

/// [`remote_format`], refused when it is not the repository's, `local`: the
/// remote's objects would have other names here.
fn object_format(
    capabilities: &Capabilities,
    local: ObjectFormat,
) -> Result<Option<ObjectFormat>, Error> {
    let remote = remote_format(capabilities)?;
    same_format(remote.unwrap_or_default(), local)
        .map_err(|refusal| Error::Unsupported(refusal.to_string()))?;
    Ok(remote)
}

/// A POST of one v2 command.
fn command(
    endpoint: &Endpoint,
    credentials: Option<&Credentials>,
) -> Result<RequestBuilder, Error> {
    let post = endpoint.http.post(endpoint.upload_pack()?);
    Ok(authorize(post, credentials)
        .header(CONTENT_TYPE, "application/x-git-upload-pack-request")
        .header(ACCEPT, "application/x-git-upload-pack-result")
        .header(GIT_PROTOCOL, "version=2"))
}

/// Read a v2 capability advertisement.
///
/// git's `http-backend` leaves out the `# service=` line for v2 and other
/// servers send it, so it is read when it is there, as git's client does.
fn parse_capabilities(body: &[u8]) -> Result<Capabilities, Error> {
    let lines: Vec<Pkt<'_>> = packets(body).collect::<Result<_, _>>()?;
    let mut lines = lines.into_iter().peekable();
    if let Some(&Pkt::Data(first)) = lines.peek()
        && pktline::chomp(first) == b"# service=git-upload-pack"
    {
        lines.next();
        if lines.next() != Some(Pkt::Flush) {
            return Err(Error::Protocol(
                "the remote's service line was not closed".into(),
            ));
        }
    }
    match lines.next() {
        Some(Pkt::Data(version)) if pktline::chomp(version) == b"version 2" => {}
        _ => return Err(Error::Unsupported("git protocol version 2".into())),
    }
    let mut capabilities = Capabilities::default();
    for packet in lines {
        let line = match packet {
            Pkt::Data(line) => pktline::chomp(line),
            Pkt::Flush => return Ok(capabilities),
            Pkt::Delim | Pkt::ResponseEnd => {
                return Err(Error::Protocol(
                    "invalid packet in the capability advertisement".into(),
                ));
            }
        };
        let line = String::from_utf8_lossy(line);
        let (name, value) = line.split_once('=').unwrap_or((&line, ""));
        capabilities.insert(name.to_owned(), value.to_owned());
    }
    Err(Error::Protocol(
        "the remote's capabilities ended before their flush".into(),
    ))
}

/// One v2 command: its name, the capabilities it is sent with, then its
/// arguments.
fn request(name: &str, format: Option<ObjectFormat>, arguments: &[u8]) -> Result<Vec<u8>, Error> {
    let mut body = Vec::new();
    line(&mut body, &format!("command={name}"))?;
    line(&mut body, &format!("agent={AGENT}"))?;
    if let Some(format) = format {
        line(&mut body, &format!("object-format={format}"))?;
    }
    pktline::delim(&mut body);
    body.extend_from_slice(arguments);
    pktline::flush(&mut body);
    Ok(body)
}

/// Append `text` and a newline as one pkt-line.
fn line(out: &mut Vec<u8>, text: &str) -> Result<(), Error> {
    pktline::try_data(out, format!("{text}\n").as_bytes())
        .map_err(|error| Error::Request(format!("{error:#}")))
}

/// The `fetch` command: the pack holds `wants` and leaves out what `haves`
/// reach.
///
/// `done` ends the negotiation in this one round. The haves are the tips of
/// a repository that is usually a copy of the remote, so a second round
/// would rarely save anything.
fn fetch_request(
    format: Option<ObjectFormat>,
    wants: &BTreeSet<Oid>,
    haves: &BTreeSet<Oid>,
) -> Result<Vec<u8>, Error> {
    let mut arguments = Vec::new();
    for argument in ["thin-pack", "ofs-delta", "no-progress"] {
        line(&mut arguments, argument)?;
    }
    for want in wants {
        line(&mut arguments, &format!("want {want}"))?;
    }
    for have in haves {
        line(&mut arguments, &format!("have {have}"))?;
    }
    line(&mut arguments, "done")?;
    request("fetch", format, &arguments)
}

/// Read an `ls-refs` answer: `<oid> <name>` lines, each perhaps with
/// `peeled:` and `symref-target:` attributes after it, to a flush. The refs
/// come in the remote's order; `HEAD` gives only its target.
fn parse_listing(format: ObjectFormat, body: &[u8]) -> Result<RemoteRefs, Error> {
    let mut listed = RemoteRefs::default();
    for packet in packets(body) {
        let line = match packet? {
            Pkt::Data(line) => pktline::chomp(line),
            Pkt::Flush => return Ok(listed),
            Pkt::Delim | Pkt::ResponseEnd => {
                return Err(Error::Protocol("invalid packet in the ref listing".into()));
            }
        };
        let bad = || Error::Protocol(format!("not a ref listing line: {}", text(line)));
        let (oid, rest) = ref_line(format, line).ok_or_else(bad)?;
        let rest = std::str::from_utf8(rest)
            .map_err(|_utf8| Error::Protocol(format!("a ref name is not UTF-8: {}", text(line))))?;
        let mut words = rest.split(' ');
        let name = words.next().unwrap_or_default().to_owned();
        let (mut peeled, mut target) = (None, None);
        for attribute in words {
            if let Some(hex) = attribute.strip_prefix("peeled:") {
                let exact = hex.len() == format.hex_len();
                peeled = Some(
                    exact
                        .then(|| oid_prefix(format, hex.as_bytes()))
                        .flatten()
                        .ok_or_else(bad)?,
                );
            } else if let Some(to) = attribute.strip_prefix("symref-target:") {
                target = Some(to.to_owned());
            }
        }
        if name == "HEAD" {
            listed.head = target;
        } else {
            listed.refs.push(RemoteRef { name, oid, peeled });
        }
    }
    Err(Error::Protocol(
        "the remote's ref listing ended before its flush".into(),
    ))
}

/// The listed refs under `prefixes` (all of them when there are none), by
/// name.
///
/// A ref outside them is dropped: a server may treat `ref-prefix` as a hint,
/// and a fetch changes nothing outside them.
fn by_name(
    prefixes: &[String],
    listed: Vec<RemoteRef>,
) -> Result<BTreeMap<String, RemoteRef>, Error> {
    let mut refs = BTreeMap::new();
    for listed in listed {
        if !prefixes.is_empty() && !under(prefixes, &listed.name) {
            continue;
        }
        let name = listed.name.clone();
        if refs.insert(name.clone(), listed).is_some() {
            return Err(Error::Protocol(format!("the remote lists {name} twice")));
        }
    }
    Ok(refs)
}

fn under(prefixes: &[String], name: &str) -> bool {
    prefixes
        .iter()
        .any(|prefix| name.starts_with(prefix.as_str()))
}

/// The changes that make `local` match `remote` under `prefixes`, in name
/// order, with ids of `format`.
fn plan(
    format: ObjectFormat,
    prefixes: &[String],
    local: &Map<Oid>,
    remote: &BTreeMap<String, Oid>,
) -> Vec<PushCommand> {
    let local: BTreeMap<&str, Oid> = local
        .iter()
        .filter(|&(name, _)| under(prefixes, name))
        .map(|(name, &oid)| (name.as_str(), oid))
        .collect();
    let names: BTreeSet<&str> = local
        .keys()
        .copied()
        .chain(remote.keys().map(String::as_str))
        .collect();
    names
        .into_iter()
        .filter_map(|name| {
            let old = local.get(name).copied().unwrap_or(format.zero());
            let new = remote.get(name).copied().unwrap_or(format.zero());
            (old != new).then(|| PushCommand {
                name: name.to_owned(),
                old,
                new,
            })
        })
        .collect()
}

/// The pack in a `fetch` answer, out of its side-band packets as they
/// arrive. The error that ends it early goes to `failure` too.
fn demux(response: reqwest::Response, failure: Failure) -> PackStream {
    let state = (response, BytesMut::new(), false, failure);
    let stream = futures::stream::try_unfold(
        state,
        |(mut response, mut buf, mut in_pack, failure)| async move {
            match next_piece(&mut response, &mut buf, &mut in_pack).await {
                Ok(piece) => Ok(piece.map(|piece| (piece, (response, buf, in_pack, failure)))),
                Err(error) => {
                    let io = std::io::Error::other(error.to_string());
                    failure.record(error);
                    Err(io)
                }
            }
        },
    );
    Box::pin(stream)
}

/// The next piece of the pack, or `None` at its end. `in_pack` is whether
/// the `packfile` line has gone by.
async fn next_piece(
    response: &mut reqwest::Response,
    buf: &mut BytesMut,
    in_pack: &mut bool,
) -> Result<Option<Bytes>, Error> {
    loop {
        let Some(packet) = take_packet(buf)? else {
            match next_chunk(response).await? {
                Some(chunk) => buf.extend_from_slice(&chunk),
                None => {
                    return Err(Error::Protocol(
                        "the remote's pack ended before its flush".into(),
                    ));
                }
            }
            continue;
        };
        match (*in_pack, packet) {
            // Git's error packet, such as a `want` it will not serve. Within
            // the pack no data line starts so: its first byte is the band.
            (_, Packet::Data(line)) if line.starts_with(b"ERR ") => {
                return Err(Error::Remote(format!(
                    "the remote refused the fetch: {}",
                    text(&line.slice(4..))
                )));
            }
            (false, Packet::Data(line)) if pktline::chomp(&line) == b"packfile" => {
                *in_pack = true;
            }
            (false, Packet::Data(line)) => {
                return Err(Error::Protocol(format!(
                    "expected the packfile section, got: {}",
                    text(&line)
                )));
            }
            (true, Packet::Data(payload)) => {
                let Some((&band, data)) = payload.split_first() else {
                    continue;
                };
                match band {
                    1 => return Ok(Some(payload.slice(1..))),
                    // Progress, though none was asked for.
                    2 => {}
                    3 => {
                        return Err(Error::Remote(format!(
                            "the remote failed the fetch: {}",
                            text(data)
                        )));
                    }
                    other => {
                        return Err(Error::Protocol(format!("unknown side-band {other}")));
                    }
                }
            }
            (true, Packet::Flush) => return Ok(None),
            (false, Packet::Flush) | (_, Packet::Special) => {
                return Err(Error::Protocol("invalid packet in the fetch answer".into()));
            }
        }
    }
}

/// One packet taken off the front of `buf`.
enum Packet {
    Data(Bytes),
    Flush,
    /// A delimiter or a response end, which a pack answer does not hold.
    Special,
}

/// The packet at the front of `buf`, or `None` until all of it is there.
fn take_packet(buf: &mut BytesMut) -> Result<Option<Packet>, Error> {
    let Some(prefix) = buf.get(..4) else {
        return Ok(None);
    };
    let length = pktline::length(prefix).map_err(|error| Error::Protocol(format!("{error:#}")))?;
    let packet = match length {
        0 => Packet::Flush,
        1 | 2 => Packet::Special,
        3 => return Err(Error::Protocol("invalid pkt-line length 3".into())),
        length if buf.len() < length => return Ok(None),
        length => {
            let mut packet = buf.split_to(length).freeze();
            packet.advance(4);
            return Ok(Some(Packet::Data(packet)));
        }
    };
    buf.advance(4);
    Ok(Some(packet))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::pktline::{delim, flush, try_data};

    fn oid(byte: char) -> Oid {
        Oid::from_hex(&String::from(byte).repeat(40)).expect("hex")
    }

    fn packets_of(lines: &[&[u8]]) -> Vec<u8> {
        let mut body = Vec::new();
        for line in lines {
            if line.is_empty() {
                flush(&mut body);
            } else {
                try_data(&mut body, line).expect("encoded");
            }
        }
        body
    }

    #[test]
    fn reads_capabilities_with_and_without_the_service_line() {
        let bare = packets_of(&[b"version 2\n", b"ls-refs=unborn\n", b"fetch\n", b""]);
        let mut served = packets_of(&[b"# service=git-upload-pack\n", b""]);
        served.extend_from_slice(&bare);

        for body in [bare, served] {
            let capabilities = parse_capabilities(&body).expect("read");
            assert!(capabilities.contains_key("ls-refs"));
            assert!(capabilities.contains_key("fetch"));
            assert!(!capabilities.contains_key("object-format"));
        }
    }

    /// A v0 server answers with its refs; that is not an answer to read
    /// as v2.
    #[test]
    fn a_remote_without_v2_is_refused() {
        let body = packets_of(&[
            b"# service=git-upload-pack\n",
            b"",
            format!("{} refs/heads/main\0multi_ack\n", oid('a')).as_bytes(),
            b"",
        ]);
        assert!(matches!(
            parse_capabilities(&body),
            Err(Error::Unsupported(_))
        ));
    }

    #[test]
    fn another_object_format_is_refused() {
        let mut capabilities = Capabilities::default();
        capabilities.insert("object-format".into(), "sha256".into());
        assert!(matches!(
            object_format(&capabilities, ObjectFormat::Sha1),
            Err(Error::Unsupported(_))
        ));
    }

    #[test]
    fn reads_refs_under_the_prefixes_with_tags_peeled() {
        let body = packets_of(&[
            format!("{} refs/heads/main\n", oid('a')).as_bytes(),
            format!("{} refs/tags/v1 peeled:{}\n", oid('b'), oid('c')).as_bytes(),
            format!("{} refs/pull/1/head\n", oid('d')).as_bytes(),
            b"",
        ]);
        let prefixes = vec!["refs/heads/".to_owned(), "refs/tags/".to_owned()];

        let listed = parse_listing(ObjectFormat::Sha1, &body).expect("read");
        let refs = by_name(&prefixes, listed.refs).expect("once each");

        let oids = |name| refs.get(name).map(|r| (r.oid, r.peeled));
        assert_eq!(oids("refs/heads/main"), Some((oid('a'), None)));
        assert_eq!(oids("refs/tags/v1"), Some((oid('b'), Some(oid('c')))));
        assert_eq!(refs.len(), 2);
    }

    /// A listing cut off before its flush is not read as the remote's refs:
    /// the missing ones would be deleted here.
    #[test]
    fn a_ref_listing_without_its_flush_is_refused() {
        let body = packets_of(&[format!("{} refs/heads/main\n", oid('a')).as_bytes()]);
        parse_listing(ObjectFormat::Sha1, &body).unwrap_err();
    }

    #[test]
    fn the_plan_creates_moves_and_deletes_only_under_the_prefixes() {
        let prefixes = vec!["refs/heads/".to_owned()];
        let local: Map<Oid> = [
            ("refs/heads/gone".to_owned(), oid('a')),
            ("refs/heads/main".to_owned(), oid('b')),
            ("refs/heads/same".to_owned(), oid('c')),
            ("refs/notes/x".to_owned(), oid('d')),
        ]
        .into_iter()
        .collect();
        let remote = BTreeMap::from([
            ("refs/heads/main".to_owned(), oid('e')),
            ("refs/heads/new".to_owned(), oid('f')),
            ("refs/heads/same".to_owned(), oid('c')),
        ]);

        let changes: Vec<_> = plan(ObjectFormat::Sha1, &prefixes, &local, &remote)
            .into_iter()
            .map(|change| (change.name, change.old, change.new))
            .collect();

        assert_eq!(
            changes,
            [
                ("refs/heads/gone".to_owned(), oid('a'), Oid::ZERO),
                ("refs/heads/main".to_owned(), oid('b'), oid('e')),
                ("refs/heads/new".to_owned(), Oid::ZERO, oid('f')),
            ]
        );
    }

    #[test]
    fn prefixes_outside_refs_are_refused() {
        check_prefixes(&[]).unwrap_err();
        check_prefixes(&["HEAD".to_owned()]).unwrap_err();
        check_prefixes(&["refs/heads/".to_owned()]).unwrap();
    }

    #[test]
    fn the_fetch_command_ends_its_one_round_with_done() {
        let body = fetch_request(
            Some(ObjectFormat::Sha1),
            &BTreeSet::from([oid('a')]),
            &BTreeSet::from([oid('b')]),
        )
        .expect("encoded");

        let mut expected = Vec::new();
        for line in [
            "command=fetch\n".to_owned(),
            format!("agent={AGENT}\n"),
            "object-format=sha1\n".to_owned(),
        ] {
            try_data(&mut expected, line.as_bytes()).expect("encoded");
        }
        delim(&mut expected);
        for line in [
            "thin-pack\n".to_owned(),
            "ofs-delta\n".to_owned(),
            "no-progress\n".to_owned(),
            format!("want {}\n", oid('a')),
            format!("have {}\n", oid('b')),
            "done\n".to_owned(),
        ] {
            try_data(&mut expected, line.as_bytes()).expect("encoded");
        }
        flush(&mut expected);
        assert_eq!(body, expected);
    }

    #[test]
    fn packets_are_taken_only_once_they_have_fully_arrived() {
        let mut buf = BytesMut::from(&b"0009\x01pack0000"[..]);
        buf.truncate(6);
        assert!(take_packet(&mut buf).expect("framed").is_none());

        let mut buf = BytesMut::from(&b"0009\x01pack0000"[..]);
        let Some(Packet::Data(data)) = take_packet(&mut buf).expect("framed") else {
            panic!("a data packet")
        };
        assert_eq!(&data[..], b"\x01pack");
        assert!(matches!(take_packet(&mut buf), Ok(Some(Packet::Flush))));
        assert!(buf.is_empty());
    }
}
