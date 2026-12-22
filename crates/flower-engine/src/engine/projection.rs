//! Durable coverage for a declared equality bucket. Membership before
//! the first change is used only to decide what to erase. Values sent
//! to callers always come from the current, authorized view.
use super::{CallOptions, EngineReader, ReadView, serving};
use crate::access::{Folded, Rows, caller_view};
use crate::descriptors::{ModuleDef, ProjectionDef};
use crate::error::{Error, HostResult, Result};
use crate::host::{OpResult, qualify_collection, qualify_index};
use crate::json::{parse_value, render};
use crate::patch::Patch;
use crate::storage::{
    WriteTxn,
    keys::{Reader, push_sized},
    meta,
};
use flower_protocol::projection::{Change, Kind, Request, Reset};
use flower_sdk::{Value, fail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};

const WINDOW: u64 = 256;
const SLOT_BYTES: usize = 64 << 10;
const KEY_BYTES: usize = 1024;
const PAGE_BYTES: usize = 512 << 10;
pub type Route = [u8; 32];

fn route(db: &[u8], index: u32, parts: &[Vec<u8>]) -> Route {
    let mut hash = Sha256::new();
    hash.update((db.len() as u64).to_be_bytes());
    hash.update(db);
    hash.update(index.to_be_bytes());
    for part in parts {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part);
    }
    hash.finalize().into()
}

// Resolve once at activation and reload. All projections using the same
// index share one journal entry, regardless of subscriber count.
pub(super) fn bind(
    module: &str,
    def: &ModuleDef,
    lookup: impl Fn(&[u8]) -> Result<Option<u32>>,
) -> Result<Vec<(u32, u32)>> {
    let id = |name: String| {
        lookup(name.as_bytes())?.ok_or_else(|| Error::corrupt("unbound projection index"))
    };
    def.projections
        .values()
        .map(|plan| {
            Ok((
                id(qualify_index(module, &plan.collection, &plan.index.name))?,
                id(qualify_collection(module, &plan.collection))?,
            ))
        })
        .collect()
}

fn slot(revision: u64) -> [u8; 15] {
    let mut key = *b"projection_v1\0\0";
    key[14] = (revision % WINDOW) as u8;
    key
}

pub(super) fn clear(write: &WriteTxn, db: &[u8]) -> Result<()> {
    for revision in 0..WINDOW {
        write.delete_meta(db, &slot(revision))?;
    }
    Ok(())
}

pub(super) fn record(
    write: &WriteTxn,
    patch: &Patch,
    revision: u64,
    indexes: &HashMap<u32, (String, u32)>,
) -> Result<()> {
    if indexes.is_empty() || write.is_scratch() || patch.failed {
        return Ok(());
    }
    let db = &patch.db;
    let mut bytes = revision.to_be_bytes().to_vec();
    // maintain_indexes_from stages both buckets on reassignment and a
    // present entry even if only a non-indexed field changed.
    for entry in &patch.indexes {
        let Some(&(_, collection)) = indexes.get(&entry.index) else {
            continue;
        };
        let remaining = SLOT_BYTES.checked_sub(bytes.len() + 40 + entry.primary.len());
        let Some(old) = remaining
            .map(|budget| write.get_record_bounded(db, collection, &entry.primary, budget))
            .transpose()?
            .flatten()
        else {
            // Missing proof, never a partial revision. A large mutation
            // still succeeds and a later bootstrap can start at its cut.
            write.delete_meta(db, &slot(revision))?;
            return Ok(());
        };
        bytes.extend(route(db, entry.index, &entry.components));
        push_sized(&mut bytes, &entry.primary)?;
        push_sized(&mut bytes, old.as_deref().unwrap_or_default())?;
    }
    write.set_meta(db, &slot(revision), &bytes)
}

// Every prefix through a fence has already been staged at its revision.
// The suffix is either unscanned (bootstrap) or at the last durable cut.
// Successive pages usually need only one fence. When a write behind the
// scan consumes a whole page we split the prefix and repair it first.
#[derive(Serialize, Deserialize)]
pub struct Cursor {
    scope: [u8; 32],
    base: Option<u64>,
    fences: Vec<(String, u64)>,
}

fn order(key: &[u8]) -> (usize, &[u8]) {
    (key.len(), key)
}

impl Cursor {
    fn covered(&self, key: &[u8]) -> Option<u64> {
        let n = self
            .fences
            .partition_point(|(end, _)| order(end.as_bytes()) < order(key));
        self.fences.get(n).map(|(_, r)| *r).or(self.base)
    }

    fn advance(&mut self, through: String, revision: u64) {
        self.fences
            .retain(|(end, _)| order(end.as_bytes()) > order(through.as_bytes()));
        self.fences.insert(0, (through, revision));
    }
}

pub struct Batch {
    pub route: Route,
    pub kind: Kind,
    pub cursor: Cursor,
    pub revision: u64,
    pub complete: bool,
    pub changes: Vec<Change>,
    pub examined: usize,
}

struct Local;
impl Rows for Local {
    fn row(&mut self, _: &str, _: &Value) -> OpResult<Option<Value>> {
        Err(fail("projection_policy", "unsupported policy dependency").into())
    }
}

struct Slice<'a> {
    plan: &'a ProjectionDef,
    args: &'a Value,
    policy: Option<Folded>,
}

impl Slice<'_> {
    fn select(&self, key: &Value, bytes: &[u8]) -> HostResult<Option<String>> {
        if bytes.is_empty() {
            return Ok(None);
        }
        let row = parse_value(bytes)?;
        let fields = &self.plan.index.fields;
        let object = row
            .as_object()
            .ok_or_else(|| Error::corrupt("non-object projection source"))?;
        if fields
            .iter()
            .any(|name| object.get(name) != self.args.as_object().and_then(|a| a.get(name)))
        {
            return Ok(None);
        }
        let visible = match &self.policy {
            Some(policy) => policy
                .shown(key, row, fields, &mut Local, &mut false)
                .map_err(|e| e.failure)?,
            None => Some(row),
        };
        let Some(Value::Object(mut object)) = visible else {
            return Ok(None);
        };
        object.retain(|name, _| self.plan.fields.contains(name));
        Value::Object(object).canonical_json().map(Some)
    }
}

// Keep only the first before-image of each of the next page's keys.
// The extra candidate proves whether another page is required.
type Candidates = BTreeMap<(usize, Vec<u8>), Vec<u8>>;

impl ReadView {
    fn changes(
        &self,
        db: &[u8],
        route: Route,
        cursor: &Cursor,
        revision: u64,
        limit: usize,
    ) -> Result<Option<Candidates>> {
        let mut keys = BTreeMap::new();
        let start = cursor
            .base
            .or_else(|| cursor.fences.last().map(|(_, r)| *r))
            .unwrap_or(revision);
        if start > revision
            || revision - start > WINDOW
            || cursor.fences.first().is_some_and(|(_, r)| *r > revision)
        {
            return Ok(None);
        }
        for at in (start..revision).map(|r| r + 1) {
            let Some(bytes) = self.read.meta(db, &slot(at))? else {
                return Ok(None);
            };
            let mut reader = Reader::new(&bytes);
            if reader.u64()? != at {
                return Ok(None);
            }
            while reader.remaining() != 0 {
                let bucket = reader.take(32)?;
                let key = reader.slice()?;
                let before = reader.slice()?;
                if bucket == route && cursor.covered(key).is_some_and(|r| r < at) {
                    if key.len() > KEY_BYTES {
                        return Ok(None);
                    }
                    keys.entry((key.len(), key.to_vec()))
                        .or_insert_with(|| before.to_vec());
                    if keys.len() > limit + 1 {
                        keys.pop_last();
                    }
                }
            }
        }
        Ok(Some(keys))
    }

    /// The caller must fence the read and authenticate the cursor envelope.
    pub fn projection(
        &self,
        group: &str,
        request: &Request,
        args: &Value,
        options: &CallOptions,
        cursor: Option<Cursor>,
    ) -> HostResult<std::result::Result<Batch, Reset>> {
        let call = &request.call;
        let db = call.db.as_bytes();
        let module = &call.module;
        let name = &call.name;
        serving(&self.read, db)?;
        let authorized = self.authorize(db, module, name, args, options)?;
        self.catalog
            .policy
            .allow_invoke(authorized.principal(), module, name)?;
        let defs = self.catalog.modules(db);
        let Some(def) = defs.descriptors.get(module) else {
            return Ok(Err(Reset::Scope));
        };
        let Some(plan) = def
            .projections
            .get(name)
            .filter(|p| p.version == request.projection_version)
        else {
            return Ok(Err(Reset::Scope));
        };
        def.args[name]
            .parse(args)
            .map_err(|_| fail("projection_args", "invalid projection parameters"))?;
        let parts =
            crate::host::index_parts(args, &plan.index.fields, plan.index.fields.len(), render)?
                .ok_or_else(|| fail("projection_args", "missing equality parameter"))?;
        let index = self
            .read
            .intern_id(
                db,
                qualify_index(module, &plan.collection, &plan.index.name).as_bytes(),
            )?
            .ok_or_else(|| Error::corrupt("projection index missing"))?;
        let (_, collection) = defs
            .projected
            .get(&index)
            .ok_or_else(|| Error::corrupt("projection not bound"))?;
        let route = route(db, index, &parts);
        let caller = caller_view(authorized.principal());
        let history = self.read.meta_u64(db, meta::HISTORY_INCARNATION)?;
        if history == 0 {
            return Err(fail("projection_history", "history not established"));
        }
        let mut hash = Sha256::new();
        hash.update(route);
        hash.update(history.to_be_bytes());
        hash.update(self.read.meta_u64(db, meta::CODE_ERAS)?.to_be_bytes());
        hash.update(request.projection_version.to_be_bytes());
        for part in [group, module, name] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part.as_bytes());
        }
        hash.update(self.read.meta(db, meta::PLACEMENT)?.unwrap_or_default());
        // The access hook runs again. Token metadata such as exp or iat
        // does not change visibility unless a read rule references it.
        for path in &plan.visibility {
            let value = crate::access::lookup(&caller, path).unwrap_or(&Value::Null);
            let bytes = render(value)?;
            hash.update((bytes.len() as u64).to_be_bytes());
            hash.update(bytes);
        }
        let scope = hash.finalize().into();
        let mut cursor = cursor.unwrap_or(Cursor {
            scope,
            base: None,
            fences: Vec::new(),
        });
        if cursor.scope != scope {
            return Ok(Err(Reset::Scope));
        }
        let revision = self.revision(db)?;
        let limit = request.limit.unwrap_or(128);
        let Some(mut keys) = self.changes(db, route, &cursor, revision, limit)? else {
            return Ok(Err(Reset::Expired));
        };
        let kind = if cursor.base.is_some() {
            Kind::Delta
        } else {
            Kind::Bootstrap
        };
        if kind == Kind::Bootstrap && keys.len() <= limit {
            let refs: Vec<_> = parts.iter().map(Vec::as_slice).collect();
            let after = cursor.fences.last().map(|(key, _)| key.as_bytes());
            for key in self.read.projection_keys(
                db,
                index,
                &refs,
                after,
                limit + 1 - keys.len(),
                KEY_BYTES,
            )? {
                keys.insert((key.len(), key), Vec::new());
            }
        }
        let source = def.collection(&plan.collection).expect("bound projection");
        let slice = Slice {
            plan,
            args,
            policy: source
                .access
                .as_ref()
                .map(|p| Folded::new(p, &caller, 0., &|_| None)),
        };
        let mut changes = Vec::new();
        let mut used = 0;
        let mut examined = 0;
        let mut last = String::new();
        let mut complete = keys.len() <= limit;
        for ((_, key), before) in keys.into_iter().take(limit) {
            let current = self
                .read
                .get_record_bounded(db, *collection, &key, SLOT_BYTES)?
                .ok_or_else(|| fail("projection_row_limit", "projection row exceeds 64 KiB"))?
                .unwrap_or_default();
            if used + key.len() + current.len() > PAGE_BYTES {
                complete = false;
                break;
            }
            used += key.len() + current.len();
            examined += 1;
            let primary = parse_value(&key)?;
            let new = slice.select(&primary, &current)?;
            if slice.select(&primary, &before)? != new {
                let Value::String(id) = primary else {
                    return Err(Error::corrupt("non-string projection key").into());
                };
                changes.push((
                    id,
                    new.map(serde_json::value::RawValue::from_string)
                        .transpose()
                        .map_err(|_| Error::corrupt("invalid projected value"))?,
                ));
            }
            last = String::from_utf8(key).map_err(|_| Error::corrupt("invalid projection key"))?;
        }
        if complete {
            cursor.base = Some(revision);
            cursor.fences.clear();
        } else {
            cursor.advance(last, revision);
        }
        Ok(Ok(Batch {
            route,
            kind,
            cursor,
            revision,
            complete,
            changes,
            examined,
        }))
    }
}

impl EngineReader {
    /// Routing is only a wake hint. A missing journal entry wakes everyone
    /// and replay still has to prove coverage from durable storage.
    pub fn projection_routes(
        &self,
        db: &[u8],
        revision: u64,
        mut visit: impl FnMut(Route),
    ) -> bool {
        let Some(changes) = self.shared.journal.at(db, revision) else {
            return false;
        };
        if changes.is_everything() {
            return false;
        }
        for (index, parts) in changes.buckets() {
            visit(route(db, index, parts));
        }
        true
    }
}
