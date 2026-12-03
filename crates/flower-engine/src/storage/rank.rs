//! Counted, path-compressed radix pages. Each child covers a disjoint byte
//! interval. A small leaf holds up to FANOUT sorted (total key, primary) pairs.
use super::{
    ReadTxn, SnapshotTable, WriteTxn,
    keys::{Reader, index_prefix, push_sized},
};
use crate::{
    error::{Error, Result},
    pagination::{self, MARKER},
};

const FANOUT: usize = 32;
type Entry = (Vec<u8>, Vec<u8>);
type Children = Vec<(u8, u64)>;

#[derive(Debug)]
enum Node {
    Leaf(Vec<Entry>),
    Branch { prefix: Vec<u8>, children: Children },
}

fn bad() -> Error {
    Error::corrupt("invalid counted SQL index page")
}

impl Node {
    fn count(&self) -> u64 {
        match self {
            Self::Leaf(rows) => rows.len() as u64,
            Self::Branch { children, .. } => children.iter().map(|(_, n)| n).sum(),
        }
    }
    fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        match self {
            Self::Leaf(rows) => {
                out.push(0);
                for (key, id) in rows {
                    push_sized(&mut out, key)?;
                    push_sized(&mut out, id)?;
                }
            }
            Self::Branch { prefix, children } => {
                out.push(1);
                push_sized(&mut out, prefix)?;
                for (b, n) in children {
                    out.push(*b);
                    out.extend_from_slice(&n.to_be_bytes());
                }
            }
        }
        Ok(out)
    }
    fn decode(bytes: &[u8]) -> Result<Self> {
        let mut r = Reader::new(bytes);
        match r.byte()? {
            0 => {
                let mut rows = Vec::new();
                while r.remaining() > 0 {
                    if rows.len() == FANOUT {
                        return Err(bad());
                    }
                    rows.push((r.sized()?, r.sized()?));
                }
                Ok(Self::Leaf(rows))
            }
            1 => {
                let prefix = r.sized()?;
                let mut children = Vec::new();
                let mut total = 0u64;
                while r.remaining() > 0 {
                    let b = r.byte()?;
                    let n = r.u64()?;
                    total = total.checked_add(n).ok_or_else(bad)?;
                    if n == 0 || children.last().is_some_and(|(last, _)| *last >= b) {
                        return Err(bad());
                    }
                    children.push((b, n));
                }
                if children.len() < 2 || prefix.len() >= pagination::KEY_BYTES {
                    return Err(bad());
                }
                Ok(Self::Branch { prefix, children })
            }
            _ => Err(bad()),
        }
    }
}

fn node_key(scope: &[u8], path: &[u8]) -> Vec<u8> {
    [scope, path].concat()
}
fn child(prefix: &[u8], b: u8) -> Vec<u8> {
    let mut path = prefix.to_vec();
    path.push(b);
    path
}
fn common(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}
struct Writer<'a> {
    txn: &'a WriteTxn,
    scope: Vec<u8>,
}
impl Writer<'_> {
    fn load(&self, path: &[u8]) -> Result<Option<Node>> {
        self.txn
            .get_db_raw(SnapshotTable::IndexEntries, &node_key(&self.scope, path))?
            .as_deref()
            .map(Node::decode)
            .transpose()
    }
    fn put(&self, path: &[u8], node: &Node) -> Result<()> {
        self.txn.put_db_raw(
            SnapshotTable::IndexEntries,
            &node_key(&self.scope, path),
            &node.encode()?,
        )
    }
    fn delete(&self, path: &[u8]) -> Result<()> {
        self.txn
            .delete_db_raw(SnapshotTable::IndexEntries, &node_key(&self.scope, path))
            .map(drop)
    }
    /// A split chooses the longest common prefix. Distinct total keys are
    /// prefix-free, so at least two child groups are nonempty.
    fn split_leaf(&self, rows: Vec<Entry>) -> Result<Node> {
        let prefix_len = common(&rows[0].0, &rows[rows.len() - 1].0);
        let prefix = rows[0].0[..prefix_len].to_vec();
        let mut children = Vec::new();
        for group in rows.chunk_by(|a, b| a.0.get(prefix_len) == b.0.get(prefix_len)) {
            let byte = *group[0].0.get(prefix_len).ok_or_else(bad)?;
            self.put(&child(&prefix, byte), &Node::Leaf(group.to_vec()))?;
            children.push((byte, group.len() as u64));
        }
        Ok(Node::Branch { prefix, children })
    }
    fn change(&self, path: &[u8], key: &[u8], primary: &[u8], present: bool) -> Result<u64> {
        let node = self.load(path)?.unwrap_or_else(|| Node::Leaf(Vec::new()));
        let node = match node {
            Node::Leaf(mut rows) => {
                match (
                    rows.binary_search_by(|(k, _)| k.as_slice().cmp(key)),
                    present,
                ) {
                    (Ok(_), true) | (Err(_), false) => return Ok(rows.len() as u64),
                    (Ok(i), false) => {
                        rows.remove(i);
                    }
                    (Err(i), true) => rows.insert(i, (key.to_vec(), primary.to_vec())),
                }
                if rows.len() > FANOUT {
                    self.split_leaf(rows)?
                } else {
                    Node::Leaf(rows)
                }
            }
            Node::Branch {
                prefix,
                mut children,
            } => {
                let shared = common(key, &prefix);
                if shared < prefix.len() {
                    let count = children.iter().map(|(_, n)| n).sum();
                    if !present {
                        return Ok(count);
                    }
                    let base = prefix[..shared].to_vec();
                    let a = prefix[shared];
                    let b = *key.get(shared).ok_or_else(bad)?;
                    self.put(&child(&base, a), &Node::Branch { prefix, children })?;
                    self.put(
                        &child(&base, b),
                        &Node::Leaf(vec![(key.to_vec(), primary.to_vec())]),
                    )?;
                    let mut children = vec![(a, count), (b, 1)];
                    children.sort_unstable();
                    Node::Branch {
                        prefix: base,
                        children,
                    }
                } else {
                    let byte = *key.get(prefix.len()).ok_or_else(bad)?;
                    let address = child(&prefix, byte);
                    let pos = children.binary_search_by_key(&byte, |(b, _)| *b);
                    if !present && pos.is_err() {
                        return Ok(children.iter().map(|(_, n)| n).sum());
                    }
                    let n = self.change(&address, key, primary, present)?;
                    match pos {
                        Ok(i) if children[i].1 == n => {
                            return Ok(children.iter().map(|(_, n)| n).sum());
                        }
                        Ok(i) if n == 0 => {
                            children.remove(i);
                        }
                        Ok(i) => children[i].1 = n,
                        Err(i) => children.insert(i, (byte, n)),
                    }
                    if children.len() == 1 {
                        let address = child(&prefix, children[0].0);
                        let only = self.load(&address)?.ok_or_else(bad)?;
                        self.delete(&address)?;
                        only
                    } else {
                        Node::Branch { prefix, children }
                    }
                }
            }
        };
        let count = node.count();
        if count == 0 {
            self.delete(path)?;
        } else {
            self.put(path, &node)?;
        }
        Ok(count)
    }
}

fn ready_key(db: &[u8], index: u32) -> Result<Vec<u8>> {
    index_prefix(db, index, &[b"complete"])
}

impl ReadTxn {
    pub(crate) fn rank_ready(&self, db: &[u8], index: u32) -> Result<bool> {
        if self.rank_node(&ready_key(db, index)?)?.as_deref() != Some(&[1]) {
            return Ok(false);
        }
        let prefix = index_prefix(db, index, &[b"incompatible"])?;
        Ok(self
            .scan_raw_prefix(SnapshotTable::IndexEntries, &prefix, None, 1)?
            .is_empty())
    }
}

impl WriteTxn {
    pub(crate) fn finish_rank(&self, db: &[u8], index: u32) -> Result<()> {
        self.put_db_raw(SnapshotTable::IndexEntries, &ready_key(db, index)?, &[1])
    }

    pub(crate) fn update_rank(
        &self,
        db: &[u8],
        index: u32,
        components: &[Vec<u8>],
        primary: &[u8],
        present: bool,
    ) -> Result<()> {
        let (sort, partition) = components.split_last().ok_or_else(bad)?;
        if partition.first().map(Vec::as_slice) != Some(MARKER) {
            return Err(bad());
        }
        let parts: Vec<_> = partition.iter().map(Vec::as_slice).collect();
        let scope = index_prefix(db, index, &parts)?;
        let key = match pagination::total_key(sort, primary) {
            Ok(key) => key,
            // A live staging still accepts writes under the preceding schema.
            // Track each incompatible historical row idempotently; backfill can
            // resume and the read plan stays disabled until all are repaired.
            Err(Error::Manifest(_)) => {
                use sha2::{Digest, Sha256};
                let bad_key =
                    index_prefix(db, index, &[b"incompatible", &Sha256::digest(primary)])?;
                return if present {
                    self.put_db_raw(SnapshotTable::IndexEntries, &bad_key, &[])
                } else {
                    self.delete_db_raw(SnapshotTable::IndexEntries, &bad_key)
                        .map(drop)
                };
            }
            Err(error) => return Err(error),
        };
        Writer { txn: self, scope }
            .change(&[], &key, primary, present)
            .map(drop)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Directions<'a> {
    pub sort_desc: bool,
    pub key_desc: bool,
    pub tag: &'a str,
}

pub(crate) struct RankedRead<'a> {
    txn: &'a ReadTxn,
    scope: Vec<u8>,
    pub bytes: usize,
    pub nodes: u32,
    budget: usize,
}
impl<'a> RankedRead<'a> {
    pub fn new(
        txn: &'a ReadTxn,
        db: &[u8],
        index: u32,
        partition: &[Vec<u8>],
        budget: usize,
    ) -> Result<Self> {
        let parts: Vec<_> = partition.iter().map(Vec::as_slice).collect();
        Ok(Self {
            txn,
            scope: index_prefix(db, index, &parts)?,
            bytes: 0,
            nodes: 0,
            budget,
        })
    }
    fn load(&mut self, path: &[u8]) -> Result<Node> {
        self.nodes += 1;
        let key = node_key(&self.scope, path);
        let raw = self.txn.rank_node(&key)?;
        self.bytes = self
            .bytes
            .saturating_add(raw.as_ref().map_or(0, Vec::len) + key.len());
        if self.bytes > self.budget {
            return Err(Error::Budget);
        }
        match raw {
            Some(data) => Node::decode(&data),
            None if path.is_empty() => Ok(Node::Leaf(vec![])),
            None => Err(bad()),
        }
    }
    pub fn total(&mut self) -> Result<u64> {
        Ok(self.load(&[])?.count())
    }
    /// Strict upper bound, including when a cursor row was deleted or moved.
    pub fn bound(&mut self, key: &[u8], inclusive: bool) -> Result<u64> {
        let mut rank = 0;
        let mut path = Vec::new();
        loop {
            match self.load(&path)? {
                Node::Leaf(rows) => {
                    return Ok(rank
                        + rows.partition_point(|(k, _)| {
                            k.as_slice() < key || (inclusive && k.as_slice() == key)
                        }) as u64);
                }
                Node::Branch { prefix, children } => {
                    if !key.starts_with(&prefix) {
                        if key > prefix.as_slice() {
                            rank += children.iter().map(|(_, n)| n).sum::<u64>();
                        }
                        return Ok(rank);
                    }
                    let Some(&next) = key.get(prefix.len()) else {
                        return Ok(rank);
                    };
                    let i = children.partition_point(|(b, _)| *b < next);
                    rank += children[..i].iter().map(|(_, n)| n).sum::<u64>();
                    if children.get(i).map(|(b, _)| *b) != Some(next) {
                        return Ok(rank);
                    }
                    path = child(&prefix, next);
                }
            }
        }
    }
    /// Reversing the primary key within a tie group preserves the group's
    /// size and position. Its two byte bounds give the rank of either end.
    fn tie_span(&mut self, key: &[u8], tag: &str, total: u64) -> Result<(u64, u64)> {
        let n = match key.first() {
            Some(0) => 1,
            Some(1) => match tag {
                "number" | "i64" | "u64" => 9,
                "bool" => 2,
                "string" => {
                    let mut i = 1;
                    loop {
                        match key.get(i) {
                            Some(0) => match key.get(i + 1) {
                                Some(0) => break i + 2,
                                Some(255) => i += 2,
                                _ => return Err(bad()),
                            },
                            Some(_) => i += 1,
                            None => return Err(bad()),
                        }
                    }
                }
                _ => return Err(bad()),
            },
            _ => return Err(bad()),
        };
        let prefix = key.get(..n).ok_or_else(bad)?;
        let lo = self.bound(prefix, false)?;
        let hi = match super::keys::prefix_end(prefix) {
            Some(end) => self.bound(&end, false)?,
            None => total,
        };
        Ok((lo, hi))
    }
    pub fn after_key(&mut self, key: &[u8], order: Directions<'_>, total: u64) -> Result<u64> {
        let upper = self.bound(key, !order.key_desc)?;
        if order.sort_desc == order.key_desc {
            return Ok(if order.sort_desc {
                total - upper
            } else {
                upper
            });
        }
        let (lo, hi) = self.tie_span(key, order.tag, total)?;
        Ok(if order.sort_desc {
            total - hi + (upper - lo)
        } else {
            lo + (hi - upper)
        })
    }
    pub fn ordered_window(
        &mut self,
        skip: u64,
        take: usize,
        order: Directions<'_>,
        total: u64,
    ) -> Result<Vec<Entry>> {
        let remaining = total.saturating_sub(skip).min(take as u64) as usize;
        let mut out = Vec::with_capacity(remaining);
        while out.len() < remaining {
            let at = skip + out.len() as u64;
            let (mut offset, mut n) = if order.sort_desc {
                (total - 1 - at, remaining - out.len())
            } else {
                (at, remaining - out.len())
            };
            if order.sort_desc != order.key_desc {
                let one = self.window(offset, 1)?;
                let key = &one.first().ok_or_else(bad)?.0;
                let (lo, hi) = self.tie_span(key, order.tag, total)?;
                offset = lo + (hi - 1 - offset);
                let in_group = if order.key_desc {
                    offset - lo + 1
                } else {
                    hi - offset
                };
                n = n.min(in_group as usize);
            }
            if order.key_desc {
                offset -= n as u64 - 1;
            }
            let mut rows = self.window(offset, n)?;
            if rows.len() != n {
                return Err(bad());
            }
            if order.key_desc {
                rows.reverse();
            }
            out.append(&mut rows);
        }
        Ok(out)
    }
    /// Seek directly to an exclusive total key. All subtrees before that key
    /// are skipped; a same-direction sequential traversal needs no rank/count.
    pub fn seek(
        &mut self,
        after: Option<&[u8]>,
        take: usize,
        descending: bool,
    ) -> Result<Vec<Entry>> {
        let mut out = Vec::with_capacity(take);
        self.collect_after(&[], after, take, descending, &mut out)?;
        Ok(out)
    }
    fn collect_after(
        &mut self,
        path: &[u8],
        after: Option<&[u8]>,
        take: usize,
        descending: bool,
        out: &mut Vec<Entry>,
    ) -> Result<()> {
        match self.load(path)? {
            Node::Leaf(rows) => {
                let left = take - out.len();
                if descending {
                    let end = after.map_or(rows.len(), |key| {
                        rows.partition_point(|(k, _)| k.as_slice() < key)
                    });
                    out.extend(rows.into_iter().take(end).rev().take(left));
                } else {
                    let start =
                        after.map_or(0, |key| rows.partition_point(|(k, _)| k.as_slice() <= key));
                    out.extend(rows.into_iter().skip(start).take(left));
                }
            }
            Node::Branch { prefix, children } => {
                let mut start = 0;
                let mut end = children.len();
                let mut boundary = None;
                if let Some(key) = after {
                    if key.starts_with(&prefix) {
                        if let Some(&next) = key.get(prefix.len()) {
                            boundary = Some(next);
                            if descending {
                                end = children.partition_point(|(b, _)| *b <= next);
                            } else {
                                start = children.partition_point(|(b, _)| *b < next);
                            }
                        } else if descending {
                            return Ok(());
                        }
                    } else if (descending && prefix.as_slice() > key)
                        || (!descending && prefix.as_slice() < key)
                    {
                        return Ok(());
                    }
                }
                for n in 0..end - start {
                    let i = if descending { end - 1 - n } else { start + n };
                    let b = children[i].0;
                    let bound = if boundary == Some(b) { after } else { None };
                    self.collect_after(&child(&prefix, b), bound, take, descending, out)?;
                    if out.len() == take {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    pub fn window(&mut self, skip: u64, take: usize) -> Result<Vec<Entry>> {
        let mut out = Vec::with_capacity(take);
        self.collect(&[], skip, take, &mut out)?;
        Ok(out)
    }
    fn collect(
        &mut self,
        path: &[u8],
        mut skip: u64,
        take: usize,
        out: &mut Vec<Entry>,
    ) -> Result<()> {
        if take == out.len() {
            return Ok(());
        }
        match self.load(path)? {
            Node::Leaf(rows) => out.extend(
                rows.into_iter()
                    .skip(usize::try_from(skip).unwrap_or(usize::MAX))
                    .take(take - out.len()),
            ),
            Node::Branch { prefix, children } => {
                for (b, n) in children {
                    if skip >= n {
                        skip -= n;
                        continue;
                    }
                    self.collect(&child(&prefix, b), skip, take, out)?;
                    if out.len() == take {
                        break;
                    }
                    skip = 0;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
