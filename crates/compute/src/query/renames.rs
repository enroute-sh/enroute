//! Renames among a diff's deletes and adds, paired as `git diff -M` pairs them.
//!
//! Identical blobs pair first. Then a delete and an add whose base names are
//! each unique on their side pair at a bar halfway to identical, and then the
//! most alike of the rest pair, best first, among the four deletes each add
//! keeps as git keeps them, so equals pair as git pairs them. How alike two
//! blobs are is git's `diffcore-delta` estimate, so a pair scores here what
//! it scores in git.
//!
//! As in git, only regular files are compared by content. A symbolic link
//! or a submodule pairs only with an identical one of its own kind, and never
//! with a regular file.
//!
//! Both limits are checked on sizes alone, before any blob is read, so a diff
//! over them reads nothing and reports the identical pairs.

use std::sync::Arc;

use anyhow::{Context, Result};
use foldhash::{HashMap, HashMapExt, HashSet};

use crate::git::object::EntryMode;
use crate::git::oid::{Kind, Oid};
use crate::repo::view::{DenseId, Snapshot};

use super::{ChangedEntry, Error, FileChange};

/// Git's scale for how alike two blobs are, where identical scores this.
const MAX_SCORE: u64 = 60_000;

/// Deletes times adds compared by content, at most: git's default
/// `diff.renameLimit`, squared, as git applies it.
const CANDIDATE_LIMIT: usize = 1_000 * 1_000;

/// The deletes each add keeps as candidates: git's `NUM_CANDIDATE_PER_DST`.
const CANDIDATES_PER_ADD: usize = 4;

/// Bytes of distinct blobs read to compare by content, at most.
const READ_BYTE_LIMIT: u64 = 256 * 1024 * 1024;

/// Chunk steps taken to score candidates, at most, about half a second.
/// Only chunks two blobs share cost anything, so this bounds the work
/// near-identical files make, which no exact method avoids: a thousand
/// such files of 250 lines each fit.
const INDEX_WORK_LIMIT: u64 = 256 * 1024 * 1024;

/// Git's `diffcore-delta` hashes a chunk modulo this prime.
const SPAN_HASH_BASE: u32 = 107_927;

/// The longest chunk, in bytes, when no newline ends it sooner.
const SPAN_MAX_LEN: u64 = 64;

/// Git reads a blob as binary when its first this many bytes hold a NUL.
const BINARY_SNIFF_LEN: usize = 8_000;

/// How alike a delete and an add must be to pair, on git's scale.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Similarity(u64);

impl Similarity {
    /// `-M<percent>%`, where zero is git's default of 50.
    ///
    /// # Errors
    ///
    /// `percent` is over 100.
    pub(crate) fn from_percent(percent: u32) -> Result<Self, Error> {
        match percent {
            0 => Ok(Self(MAX_SCORE / 2)),
            1..=100 => Ok(Self(u64::from(percent) * MAX_SCORE / 100)),
            _ => Err(Error::Invalid(format!(
                "a similarity of {percent}% is over 100%"
            ))),
        }
    }

    fn identical_only(self) -> bool {
        self.0 >= MAX_SCORE
    }

    fn halfway_to_identical(self) -> Self {
        Self(self.0 + (MAX_SCORE - self.0) / 2)
    }

    /// Whether blobs of these sizes could score this, which git checks before
    /// it reads either.
    fn sizes_allow(self, a: u64, b: u64) -> bool {
        let (small, large) = (u128::from(a.min(b)), u128::from(a.max(b)));
        large * u128::from(MAX_SCORE - self.0) >= (large - small) * u128::from(MAX_SCORE)
    }
}

/// A diff's changes with renames paired.
#[derive(Debug)]
pub(super) struct Renamed {
    pub changes: Vec<FileChange>,
    /// A limit stopped the comparison of contents.
    pub incomplete: bool,
}

/// Pair the deletes and adds among `changes` that are at least `min` alike.
///
/// # Errors
///
/// A blob the diff names is not stored, or a read failed.
pub(super) async fn pair(
    snap: &Arc<Snapshot>,
    changes: Vec<FileChange>,
    min: Similarity,
) -> Result<Renamed> {
    let mut pairing = Pairing::new(changes);
    pairing.pair_identical();
    if min.identical_only() {
        return Ok(pairing.finish(false));
    }
    let mut contents = Contents::new(snap);

    let bar = min.halfway_to_identical();
    let same_name = pairing.unique_name_candidates();
    let Some(scored) = contents.score(&pairing, same_name, bar).await? else {
        return Ok(pairing.finish(true));
    };
    pairing.accept(&scored, bar);

    let Some(every) = pairing.every_candidate() else {
        return Ok(pairing.finish(true));
    };
    let Some(scored) = contents.score(&pairing, every, min).await? else {
        return Ok(pairing.finish(true));
    };
    pairing.accept(&scored, min);
    Ok(pairing.finish(false))
}

/// A deleted or added path, the index of the path it pairs with, and how
/// alike they are.
#[derive(Debug)]
struct Side {
    path: Vec<u8>,
    entry: ChangedEntry,
    partner: Option<usize>,
    score: u64,
}

impl Side {
    fn new(path: Vec<u8>, entry: ChangedEntry) -> Self {
        Side {
            path,
            entry,
            partner: None,
            score: 0,
        }
    }

    /// A regular file, which git alone compares by content.
    fn regular(&self) -> bool {
        self.entry.kind == Kind::Blob && !EntryMode(self.entry.mode).is_symlink()
    }

    fn name(&self) -> &[u8] {
        self.path
            .rsplit(|b| *b == b'/')
            .next()
            .unwrap_or(&self.path)
    }
}

/// A delete and an add that may be a rename.
#[derive(Debug, Clone, Copy)]
struct Candidate {
    deleted: usize,
    added: usize,
    same_name: bool,
}

/// A candidate and its score on git's scale.
#[derive(Debug, Clone, Copy)]
struct Scored {
    candidate: Candidate,
    score: u64,
}

/// The changes of a diff, split into what can pair and what cannot.
#[derive(Debug)]
struct Pairing {
    modified: Vec<FileChange>,
    deleted: Vec<Side>,
    added: Vec<Side>,
}

impl Pairing {
    fn new(changes: Vec<FileChange>) -> Self {
        let mut pairing = Pairing {
            modified: Vec::new(),
            deleted: Vec::new(),
            added: Vec::new(),
        };
        for change in changes {
            match (change.old, change.new) {
                (Some(old), None) => pairing.deleted.push(Side::new(change.path, old)),
                (None, Some(new)) => pairing.added.push(Side::new(change.path, new)),
                _ => pairing.modified.push(change),
            }
        }
        pairing.deleted.sort_by(|a, b| a.path.cmp(&b.path));
        pairing.added.sort_by(|a, b| a.path.cmp(&b.path));
        pairing
    }

    fn link(&mut self, Candidate { deleted, added, .. }: Candidate, score: u64) {
        if let (Some(d), Some(a)) = (self.deleted.get_mut(deleted), self.added.get_mut(added))
            && d.partner.is_none()
            && a.partner.is_none()
        {
            d.partner = Some(added);
            a.partner = Some(deleted);
            a.score = score;
        }
    }

    /// Each add takes an unpaired delete of the same id, one with its base
    /// name if there is one. A regular file and anything else never pair, as
    /// in git, even with one id.
    fn pair_identical(&mut self) {
        let mut by_id: HashMap<(Oid, bool), Vec<usize>> = HashMap::new();
        for (i, d) in self.deleted.iter().enumerate() {
            by_id.entry((d.entry.oid, d.regular())).or_default().push(i);
        }
        for added in 0..self.added.len() {
            if let Some(deleted) = self.identical_delete(added, &by_id) {
                let same = Candidate {
                    deleted,
                    added,
                    same_name: false,
                };
                self.link(same, MAX_SCORE);
            }
        }
    }

    fn identical_delete(
        &self,
        added: usize,
        by_id: &HashMap<(Oid, bool), Vec<usize>>,
    ) -> Option<usize> {
        let add = self.added.get(added)?;
        let free: Vec<(usize, &Side)> = by_id
            .get(&(add.entry.oid, add.regular()))?
            .iter()
            .filter_map(|&i| Some((i, self.deleted.get(i)?)))
            .filter(|(_, d)| d.partner.is_none())
            .collect();
        free.iter()
            .find(|(_, d)| d.name() == add.name())
            .or(free.first())
            .map(|(i, _)| *i)
    }

    /// The sides that have not paired yet. Git counts every kind for unique
    /// base names, for its limit, and for its candidate slots, though only
    /// regular files score.
    fn unpaired(sides: &[Side]) -> impl Iterator<Item = (usize, &Side)> {
        sides
            .iter()
            .enumerate()
            .filter(|(_, side)| side.partner.is_none())
    }

    /// The unpaired delete and add for each base name that each side has
    /// exactly once.
    fn unique_name_candidates(&self) -> Vec<Candidate> {
        fn unique(sides: &[Side]) -> HashMap<&[u8], Option<usize>> {
            let mut names: HashMap<&[u8], Option<usize>> = HashMap::new();
            for (i, side) in Pairing::unpaired(sides) {
                names
                    .entry(side.name())
                    .and_modify(|seen| *seen = None)
                    .or_insert(Some(i));
            }
            names
        }
        let added = unique(&self.added);
        let mut candidates: Vec<Candidate> = unique(&self.deleted)
            .into_iter()
            .filter_map(|(name, deleted)| {
                Some(Candidate {
                    deleted: deleted?,
                    added: (*added.get(name)?)?,
                    same_name: true,
                })
            })
            .collect();
        candidates.sort_by_key(|c| c.deleted);
        candidates
    }

    /// Every unpaired delete against every unpaired add; `None` past
    /// [`CANDIDATE_LIMIT`].
    fn every_candidate(&self) -> Option<Vec<Candidate>> {
        let deleted: Vec<(usize, &Side)> = Self::unpaired(&self.deleted).collect();
        let added: Vec<(usize, &Side)> = Self::unpaired(&self.added).collect();
        if deleted.len().saturating_mul(added.len()) > CANDIDATE_LIMIT {
            return None;
        }
        Some(
            added
                .iter()
                .filter(|(_, add)| add.regular())
                .flat_map(|&(a, add)| {
                    deleted.iter().map(move |&(d, del)| Candidate {
                        deleted: d,
                        added: a,
                        same_name: del.name() == add.name(),
                    })
                })
                .collect(),
        )
    }

    /// Pair the best of `scored` that reach `bar` first, as git's
    /// `diffcore-rename` does: each add keeps only its best
    /// [`CANDIDATES_PER_ADD`] deletes, in the slots git keeps them in, and
    /// a stable sort by score, then by a shared base name, leaves equals in
    /// that order. `scored` holds each add's candidates together, in delete
    /// order.
    fn accept(&mut self, scored: &[Scored], bar: Similarity) {
        let mut kept = Vec::new();
        for candidates in scored.chunk_by(|x, y| x.candidate.added == y.candidate.added) {
            let mut slots = [None; CANDIDATES_PER_ADD];
            for &s in candidates {
                record_if_better(&mut slots, s);
            }
            kept.extend(slots.into_iter().flatten());
        }
        kept.sort_by(|x, y| {
            y.score
                .cmp(&x.score)
                .then(y.candidate.same_name.cmp(&x.candidate.same_name))
        });
        for s in kept.into_iter().take_while(|s| s.score >= bar.0) {
            self.link(s.candidate, s.score);
        }
    }

    fn finish(self, incomplete: bool) -> Renamed {
        let mut changes = self.modified;
        for add in &self.added {
            let from = add.partner.and_then(|d| self.deleted.get(d));
            changes.push(FileChange {
                path: add.path.clone(),
                old: from.map(|d| d.entry),
                new: Some(add.entry),
                old_path: from.map(|d| d.path.clone()),
                // Git's similarity index, as `R087` shows it.
                similarity_percent: from.map_or(0, |_| {
                    u32::try_from(add.score * 100 / MAX_SCORE).unwrap_or(100)
                }),
            });
        }
        changes.extend(
            self.deleted
                .into_iter()
                .filter(|d| d.partner.is_none())
                .map(|d| FileChange {
                    path: d.path,
                    old: Some(d.entry),
                    new: None,
                    old_path: None,
                    similarity_percent: 0,
                }),
        );
        Renamed {
            changes,
            incomplete,
        }
    }
}

/// The blobs read so far, and what is left of each limit.
struct Contents<'a> {
    snap: &'a Arc<Snapshot>,
    spans: HashMap<Oid, Spans>,
    read_budget: u64,
    work_budget: u64,
}

impl<'a> Contents<'a> {
    fn new(snap: &'a Arc<Snapshot>) -> Self {
        Contents {
            snap,
            spans: HashMap::new(),
            read_budget: READ_BYTE_LIMIT,
            work_budget: INDEX_WORK_LIMIT,
        }
    }

    /// The score of each of `candidates` of `pairing`, in order: zero, as
    /// in git, unless both sides are regular files whose sizes allow `bar`.
    /// `None` when reading them would pass [`READ_BYTE_LIMIT`], or scoring
    /// them [`INDEX_WORK_LIMIT`].
    async fn score(
        &mut self,
        pairing: &Pairing,
        candidates: Vec<Candidate>,
        bar: Similarity,
    ) -> Result<Option<Vec<Scored>>> {
        let mut work = Vec::new();
        let mut sizes = HashMap::new();
        for c in candidates {
            let (Some(old), Some(new)) =
                (pairing.deleted.get(c.deleted), pairing.added.get(c.added))
            else {
                continue;
            };
            if !old.regular() || !new.regular() {
                work.push((c, None));
                continue;
            }
            let size = |side: &Side| {
                let oid = side.entry.oid;
                side.entry
                    .size
                    .with_context(|| format!("blob {oid} is missing"))
            };
            let (old_size, new_size) = (size(old)?, size(new)?);
            if bar.sizes_allow(old_size, new_size) {
                sizes.insert(old.entry.oid, old_size);
                sizes.insert(new.entry.oid, new_size);
                let larger = old_size.max(new_size);
                work.push((c, Some((old.entry.oid, new.entry.oid, larger))));
            } else {
                work.push((c, None));
            }
        }

        sizes.retain(|oid, _| !self.spans.contains_key(oid));
        let unread_bytes = sizes
            .values()
            .fold(0u64, |sum, &size| sum.saturating_add(size));
        if unread_bytes > self.read_budget {
            return Ok(None);
        }
        self.read_budget -= unread_bytes;

        let unread = sizes
            .into_keys()
            .map(|oid| {
                self.snap
                    .lookup_kind(&oid, Kind::Blob)
                    .with_context(|| format!("blob {oid} is missing"))
            })
            .collect::<Result<Vec<DenseId>>>()?;
        let read: Vec<(Oid, Arc<Vec<u8>>)> = self
            .snap
            .load_many(unread)
            .await?
            .into_iter()
            .map(|(d, data)| (self.snap.oid(d), data))
            .collect();
        let mut spans = std::mem::take(&mut self.spans);
        let budget = self.work_budget;
        let (spans, outcome) = tokio::task::spawn_blocking(move || {
            for (oid, data) in read {
                spans.insert(oid, Spans::of(&data));
            }
            let outcome = shared_by_index(&spans, &work, budget)
                .map(|(shared, done)| (scores(work, &shared), done));
            (spans, outcome)
        })
        .await?;
        self.spans = spans;
        let Some((scored, done)) = outcome else {
            return Ok(None);
        };
        self.work_budget -= done;
        Ok(Some(scored))
    }
}

/// The work items of one scoring: a candidate, and the blobs to compare with
/// the larger one's size when its sizes allow the bar.
type Work = Vec<(Candidate, Option<(Oid, Oid, u64)>)>;

/// The bytes compared pairs share, keyed by add and deleted blob.
type Shared = HashMap<(usize, Oid), u64>;

/// The bytes each compared pair shares and the chunk steps taken; `None`
/// past `budget`, checked before any step is taken.
///
/// Each add takes the cheaper of two exact ways: merging its chunk list with
/// each candidate's, as git does, which suits an add with few candidates, or
/// looking each of its chunks up in an index of the deletes' chunks, where a
/// delete that shares none costs nothing.
fn shared_by_index(spans: &HashMap<Oid, Spans>, work: &Work, budget: u64) -> Option<(Shared, u64)> {
    // Blobs, not paths, so a blob deleted at two paths is indexed once,
    // and by number, so scoring an add sums into an array.
    let mut indexed = HashSet::default();
    let mut olds: Vec<Oid> = Vec::new();
    let mut index: HashMap<u32, Vec<(usize, u64)>> = HashMap::new();
    // Candidates arrive grouped by add.
    let mut adds: Vec<(usize, &Spans, Vec<Oid>)> = Vec::new();
    for &(c, read) in work {
        let Some((old, new, _)) = read else { continue };
        if indexed.insert(old) {
            for &(hash, bytes) in &spans.get(&old)?.0 {
                index.entry(hash).or_default().push((olds.len(), bytes));
            }
            olds.push(old);
        }
        match adds.last_mut() {
            Some((added, _, candidates)) if *added == c.added => candidates.push(old),
            _ => adds.push((c.added, spans.get(&new)?, vec![old])),
        }
    }
    let postings = |hash: &u32| index.get(hash).map_or(&[][..], Vec::as_slice);
    let len = |oid: &Oid| spans.get(oid).map_or(0, |s| count(s.0.len()));
    let mut done = 0u64;
    let mut by_index = Vec::with_capacity(adds.len());
    for (_, theirs, candidates) in &adds {
        let merge: u64 = candidates
            .iter()
            .map(|old| count(theirs.0.len()) + len(old))
            .sum();
        let visit: u64 = theirs
            .0
            .iter()
            .map(|(h, _)| 1 + count(postings(h).len()))
            .sum();
        done = done.saturating_add(merge.min(visit));
        by_index.push(visit < merge);
    }
    if done > budget {
        return None;
    }

    let mut shared = HashMap::new();
    let mut sums = vec![0u64; olds.len()];
    let mut touched = Vec::new();
    for ((added, theirs, candidates), by_index) in adds.into_iter().zip(by_index) {
        if !by_index {
            for old in candidates {
                let copied = spans.get(&old).map_or(0, |o| o.shared(theirs));
                shared.insert((added, old), copied);
            }
            continue;
        }
        let found = theirs.0.iter().flat_map(|(hash, ours)| {
            postings(hash)
                .iter()
                .map(move |&(n, bytes)| (n, bytes.min(*ours)))
        });
        for (n, copied) in found {
            let Some(sum) = sums.get_mut(n) else { continue };
            if *sum == 0 {
                touched.push(n);
            }
            *sum += copied;
        }
        for n in touched.drain(..) {
            let (Some(old), Some(sum)) = (olds.get(n), sums.get_mut(n)) else {
                continue;
            };
            shared.insert((added, *old), std::mem::take(sum));
        }
    }
    Some((shared, done))
}

/// Put `s` in the worst of `slots` if it ranks above it, as git's
/// `record_if_better` does.
///
/// An empty slot is the worst, and of equally bad slots the first is
/// replaced, which decides how git orders equals.
fn record_if_better(slots: &mut [Option<Scored>], s: Scored) {
    let worst = slots
        .iter()
        .enumerate()
        .skip(1)
        .fold(0, |worst, (i, &slot)| {
            if slots.get(worst).is_some_and(|&w| worse(slot, w)) {
                i
            } else {
                worst
            }
        });
    if let Some(slot) = slots.get_mut(worst)
        && worse(*slot, Some(s))
    {
        *slot = Some(s);
    }
}

/// Whether `a` ranks below `b` in git's `score_compare`, an empty slot below
/// any candidate.
fn worse(a: Option<Scored>, b: Option<Scored>) -> bool {
    match (a, b) {
        (None, b) => b.is_some(),
        (Some(_), None) => false,
        (Some(a), Some(b)) => {
            a.score < b.score
                || (a.score == b.score && !a.candidate.same_name && b.candidate.same_name)
        }
    }
}

/// Each work item scored from the bytes its pair shares.
fn scores(work: Work, shared: &Shared) -> Vec<Scored> {
    work.into_iter()
        .map(|(candidate, read)| {
            let score = read.map_or(0, |(old, _, larger)| {
                score(
                    shared.get(&(candidate.added, old)).copied().unwrap_or(0),
                    larger,
                )
            });
            Scored { candidate, score }
        })
        .collect()
}

/// A length as a count of chunk steps.
fn count(len: usize) -> u64 {
    u64::try_from(len).unwrap_or(u64::MAX)
}

/// How alike two blobs are, on git's scale, given the bytes they share and
/// the size of the larger.
fn score(copied: u64, larger: u64) -> u64 {
    if larger == 0 {
        return 0;
    }
    copied.saturating_mul(MAX_SCORE) / larger
}

/// A blob as git's rename estimate sees it: how many bytes fall in chunks of
/// each hash, sorted by hash.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Spans(Vec<(u32, u64)>);

impl Spans {
    /// Chunks end at a newline or at [`SPAN_MAX_LEN`] bytes. In text, a
    /// carriage return before a newline is skipped, so line endings do not
    /// count as content.
    fn of(data: &[u8]) -> Self {
        let text = !data.iter().take(BINARY_SNIFF_LEN).any(|b| *b == 0);
        let mut bytes: HashMap<u32, u64> = HashMap::new();
        let mut chunk = Chunk::default();
        let mut rest = data.iter().copied().peekable();
        while let Some(c) = rest.next() {
            if text && c == b'\r' && rest.peek() == Some(&b'\n') {
                continue;
            }
            chunk.push(c);
            if chunk.len == SPAN_MAX_LEN || c == b'\n' {
                *bytes.entry(chunk.hash()).or_default() += chunk.len;
                chunk = Chunk::default();
            }
        }
        if chunk.len > 0 {
            *bytes.entry(chunk.hash()).or_default() += chunk.len;
        }
        let mut spans: Vec<(u32, u64)> = bytes.into_iter().collect();
        spans.sort_unstable();
        Spans(spans)
    }

    /// The bytes of `self` that `other` also holds, per hash.
    fn shared(&self, other: &Spans) -> u64 {
        let mut theirs = other.0.iter().peekable();
        let mut copied = 0;
        for (hash, ours) in &self.0 {
            while theirs.next_if(|(h, _)| h < hash).is_some() {}
            if let Some((_, theirs)) = theirs.next_if(|(h, _)| h == hash) {
                copied += ours.min(theirs);
            }
        }
        copied
    }
}

/// The rolling state of git's chunk hash.
#[derive(Debug, Default)]
struct Chunk {
    high: u32,
    low: u32,
    len: u64,
}

impl Chunk {
    fn push(&mut self, c: u8) {
        let high = self.high;
        self.high = ((self.high << 7) ^ (self.low >> 25)).wrapping_add(u32::from(c));
        self.low = (self.low << 7) ^ (high >> 25);
        self.len += 1;
    }

    fn hash(&self) -> u32 {
        self.high.wrapping_add(self.low.wrapping_mul(0x61)) % SPAN_HASH_BASE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(n: usize, line: impl Fn(usize) -> String) -> Vec<u8> {
        (0..n).map(line).collect::<String>().into_bytes()
    }

    fn plain(i: usize) -> String {
        format!("line {i}\n")
    }

    fn percent(a: &[u8], b: &[u8]) -> u64 {
        let larger = u64::try_from(a.len().max(b.len())).unwrap_or(u64::MAX);
        score(Spans::of(a).shared(&Spans::of(b)), larger) * 100 / MAX_SCORE
    }

    #[test]
    fn similarity_is_what_git_reports() {
        let base = lines(20, plain);
        let cases: [(&str, Vec<u8>, Vec<u8>, u64); 7] = [
            (
                "one line edited",
                base.clone(),
                lines(20, |i| {
                    if i == 5 {
                        "changed 5\n".into()
                    } else {
                        plain(i)
                    }
                }),
                93,
            ),
            ("doubled in length", base.clone(), lines(40, plain), 48),
            (
                "CRLF to LF",
                lines(20, |i| format!("line {i}\r\n")),
                base.clone(),
                88,
            ),
            (
                "lines past the chunk limit",
                lines(10, |i| format!("{} {i}\n", "x".repeat(150))),
                lines(10, |i| {
                    let c = if i == 3 { "y" } else { "x" };
                    format!("{} {i}\n", c.repeat(150))
                }),
                98,
            ),
            (
                "lines reordered",
                base.clone(),
                lines(20, |i| plain(19 - i)),
                100,
            ),
            (
                "every other line rewritten",
                base.clone(),
                lines(20, |i| {
                    if i % 2 == 1 {
                        format!("other {i}\n")
                    } else {
                        plain(i)
                    }
                }),
                46,
            ),
            (
                "one unterminated chunk",
                b"abcdef".to_vec(),
                b"abcdefg".to_vec(),
                0,
            ),
        ];
        for (what, a, b, git) in cases {
            assert_eq!(
                percent(&a, &b),
                git,
                "{what}: git diff -M1% reports R{git:03}"
            );
        }
    }

    #[test]
    fn sizes_too_far_apart_are_never_read() {
        let half = Similarity::from_percent(50).unwrap();
        assert!(half.sizes_allow(100, 200), "half the larger can be shared");
        assert!(!half.sizes_allow(100, 201), "less than half can be shared");
        assert!(!half.sizes_allow(0, 1), "an empty blob shares nothing");
        assert_eq!(
            Similarity::from_percent(0).ok(),
            Some(half),
            "zero asks for git's default"
        );
        assert_eq!(
            half.halfway_to_identical(),
            Similarity::from_percent(75).unwrap(),
            "git's bar for a shared base name"
        );
    }

    fn change(path: &str, old: Option<u8>, new: Option<u8>) -> FileChange {
        moded(
            path,
            old.map(|b| (b, 0o100_644)),
            new.map(|b| (b, 0o100_644)),
        )
    }

    /// A change whose sides are an id's byte and a mode.
    fn moded(path: &str, old: Option<(u8, u32)>, new: Option<(u8, u32)>) -> FileChange {
        let entry = |(b, mode): (u8, u32)| ChangedEntry {
            oid: Oid::from_slice(crate::git::oid::ObjectFormat::Sha1, &[b; 20]),
            kind: EntryMode(mode).kind().unwrap_or(Kind::Commit),
            mode,
            size: Some(1),
        };
        FileChange {
            path: path.into(),
            old: old.map(entry),
            new: new.map(entry),
            old_path: None,
            similarity_percent: 0,
        }
    }

    fn renames(renamed: &Renamed) -> Vec<(&str, &str)> {
        let mut pairs: Vec<(&str, &str)> = renamed
            .changes
            .iter()
            .filter_map(|c| {
                let from = std::str::from_utf8(c.old_path.as_deref()?).ok()?;
                Some((from, std::str::from_utf8(&c.path).ok()?))
            })
            .collect();
        pairs.sort_unstable();
        pairs
    }

    #[test]
    fn an_identical_blob_pairs_with_its_own_base_name_first() {
        let mut pairing = Pairing::new(vec![
            change("a/other.txt", Some(1), None),
            change("a/kept.txt", Some(1), None),
            change("b/kept.txt", None, Some(1)),
            change("b/new.txt", None, Some(1)),
            change("edited.txt", Some(2), Some(3)),
        ]);
        pairing.pair_identical();
        let renamed = pairing.finish(false);
        assert_eq!(
            renames(&renamed),
            [("a/kept.txt", "b/kept.txt"), ("a/other.txt", "b/new.txt")],
            "the shared name decides between two copies of one blob"
        );
        assert_eq!(renamed.changes.len(), 3, "a modification is left as it was");
    }

    /// `git diff -M` pairs an identical symbolic link or submodule with one of
    /// its own kind, keeps a mode change on a rename, and never pairs a
    /// regular file with anything else.
    #[test]
    fn identical_entries_pair_only_with_their_own_kind() {
        let (file, exe, link, sub) = (0o100_644, 0o100_755, 0o120_000, 0o160_000);
        let mut pairing = Pairing::new(vec![
            moded("file", Some((1, file)), None),
            moded("as-link", None, Some((1, link))),
            moded("link", Some((2, link)), None),
            moded("link2", None, Some((2, link))),
            moded("sub", Some((3, sub)), None),
            moded("sub2", None, Some((3, sub))),
            moded("run", Some((4, file)), None),
            moded("run2", None, Some((4, exe))),
        ]);
        pairing.pair_identical();
        let renamed = pairing.finish(false);
        assert_eq!(
            renames(&renamed),
            [("link", "link2"), ("run", "run2"), ("sub", "sub2")]
        );
        let run = renamed.changes.iter().find(|c| c.path == b"run2").unwrap();
        assert_eq!((run.old.unwrap().mode, run.new.unwrap().mode), (file, exe));
    }

    #[test]
    fn the_best_score_pairs_first_and_each_side_pairs_once() {
        let mut pairing = Pairing::new(vec![
            change("x", Some(1), None),
            change("y", Some(2), None),
            change("p", None, Some(3)),
            change("q", None, Some(4)),
        ]);
        let every = pairing.every_candidate().unwrap();
        let table: HashMap<(usize, usize), u64> =
            HashMap::from_iter([((0, 0), 50_000), ((0, 1), 55_000), ((1, 1), 59_000)]);
        let scored: Vec<Scored> = every
            .into_iter()
            .map(|candidate| Scored {
                candidate,
                score: table
                    .get(&(candidate.deleted, candidate.added))
                    .copied()
                    .unwrap_or(0),
            })
            .collect();
        pairing.accept(&scored, Similarity::from_percent(50).unwrap());
        assert_eq!(
            renames(&pairing.finish(false)),
            [("x", "p"), ("y", "q")],
            "y takes q first, which leaves x its second best"
        );
    }

    /// `git diff -M` keeps four candidates for each add, the first four of
    /// equals, so an add whose four pair elsewhere stays an add even though a
    /// fifth delete is as alike and free.
    #[test]
    fn an_add_keeps_four_candidates_as_git_does() {
        let mut changes: Vec<FileChange> = (0..5u8)
            .map(|i| change(&format!("d{i}"), Some(i), None))
            .collect();
        changes.push(change("p", None, Some(10)));
        changes.extend((0..4u8).map(|i| change(&format!("q{i}"), None, Some(11 + i))));
        let mut pairing = Pairing::new(changes);
        let scored: Vec<Scored> = pairing
            .every_candidate()
            .unwrap()
            .into_iter()
            .map(|candidate| {
                let q = candidate.added.checked_sub(1);
                let score = match q {
                    None => 50_000,
                    Some(q) if q == candidate.deleted => 55_000,
                    Some(_) => 0,
                };
                Scored { candidate, score }
            })
            .collect();
        pairing.accept(&scored, Similarity::from_percent(50).unwrap());
        assert_eq!(
            renames(&pairing.finish(false)),
            [("d0", "q0"), ("d1", "q1"), ("d2", "q2"), ("d3", "q3")],
            "p and d4 stay an add and a delete"
        );
    }

    #[test]
    fn the_chunk_index_counts_what_merging_counts() {
        let oid = |b: u8| Oid::from_slice(crate::git::oid::ObjectFormat::Sha1, &[b; 20]);
        let deleted: Vec<Vec<u8>> = (0..6)
            .map(|k| {
                let mut blob = lines(30, plain);
                blob.extend("dup\n".repeat(k).into_bytes());
                blob.extend(format!("own {k}\n").into_bytes());
                blob
            })
            .collect();
        let mut edited = deleted.get(2).cloned().unwrap_or_default();
        edited.extend(b"added\n");
        let added = [
            // Mostly new: cheaper through the index.
            [
                lines(200, |i| format!("other {i}\n")),
                lines(3, plain),
                b"dup\ndup\n".to_vec(),
            ]
            .concat(),
            // One candidate: cheaper to merge.
            edited,
            // Every chunk shared with every delete: still through the index.
            deleted.get(3).cloned().unwrap_or_default(),
        ];
        let candidates: [&[usize]; 3] = [&[0, 1, 2, 3, 4, 5], &[2], &[0, 1, 2, 3, 4, 5]];

        let mut spans = HashMap::new();
        let mut work = Work::new();
        for (a, (blob, olds)) in added.iter().zip(candidates).enumerate() {
            let new = oid(100 + u8::try_from(a).unwrap_or(0));
            spans.insert(new, Spans::of(blob));
            for &d in olds {
                let old = oid(u8::try_from(d).unwrap_or(0));
                spans.insert(
                    old,
                    Spans::of(deleted.get(d).map_or(&[][..], Vec::as_slice)),
                );
                let c = Candidate {
                    deleted: d,
                    added: a,
                    same_name: false,
                };
                work.push((c, Some((old, new, 0))));
            }
        }

        let (shared, _) = shared_by_index(&spans, &work, u64::MAX).unwrap_or_default();
        for (c, read) in &work {
            let Some((old, new, _)) = *read else { continue };
            let merged = spans
                .get(&old)
                .zip(spans.get(&new))
                .map_or(0, |(o, n)| o.shared(n));
            assert_eq!(
                shared.get(&(c.added, old)).copied().unwrap_or(0),
                merged,
                "add {} and delete {}",
                c.added,
                c.deleted
            );
        }
        assert!(
            shared_by_index(&spans, &work, 0).is_none(),
            "a budget too small for the work scores nothing"
        );
    }
}
