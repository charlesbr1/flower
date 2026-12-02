use super::*;
use crate::access::{Folded, Rows};

mod write;

struct SqlInput {
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
    bytes: usize,
}

/// A stored/readable lookup in a JOIN policy shares the SQL budget and
/// observes exactly the same committed and staged data as the parent probe.
struct JoinPolicyRows<'s, 'h, 'p> {
    host: &'s mut Host<'h>,
    module: &'s str,
    evaluator: &'s mut flower_sql::JoinEvaluator<'p>,
}

impl Rows for JoinPolicyRows<'_, '_, '_> {
    fn row(&mut self, collection: &str, key: &Value) -> OpResult<Option<Value>> {
        // The ordinary policy reader treats malformed composite lookup keys
        // as absent. Keep that rule while metering every actual read.
        let Ok(key) = render(key) else {
            return Ok(None);
        };
        let Ok(collection) = self.host.collection_id(self.module, collection) else {
            return Ok(None);
        };
        self.host.sql_join_point(collection, &key, self.evaluator)
    }
}

fn scan_failure() -> OpError {
    fail(
        flower_sql::SQL_BUDGET,
        "SQL input candidate or byte budget exceeded",
    )
    .into()
}

// Keep the allocation within the same ceiling as the encoded bytes.
fn append_json_fragment(out: &mut Vec<u8>, part: &str, limit: usize) {
    let end = out.len() + part.len();
    debug_assert!(end <= limit);
    if end > out.capacity() {
        let capacity = out.capacity().saturating_mul(2).max(8).max(end).min(limit);
        out.reserve_exact(capacity - out.len());
    }
    out.extend_from_slice(part.as_bytes());
}

fn encode_selector(value: &Value, limit: usize) -> OpResult<Vec<u8>> {
    let mut out = Vec::new();
    value
        .write_canonical_json(&mut |part| {
            if part.len() > limit - out.len() {
                return Err(scan_failure().failure);
            }
            append_json_fragment(&mut out, part, limit);
            Ok(())
        })
        .map_err(|error| {
            if error.code == flower_sql::SQL_BUDGET {
                OpError::from(error)
            } else {
                Error::corrupt(format!("cannot render canonical JSON: {}", error.message)).into()
            }
        })?;
    Ok(out)
}

/// An index component has a four-byte length prefix. Stop formatting at the
/// first excess byte, before allocating or debiting the rest of the component.
pub(crate) fn bounded_index_part(
    value: &Value,
    remaining: usize,
    charge: impl FnOnce(usize) -> OpResult<()>,
) -> OpResult<Vec<u8>> {
    let rendered = match remaining.checked_sub(4) {
        Some(limit) => encode_selector(value, limit),
        None => Err(scan_failure()),
    };
    let spent = match &rendered {
        Ok(part) => 4 + part.len(),
        Err(error) if error.failure.code == flower_sql::SQL_BUDGET => remaining.saturating_add(1),
        Err(_) => return rendered,
    };
    charge(spent)?;
    rendered
}

impl Host<'_> {
    pub(super) fn op_sql(&mut self, args: Value) -> OpResult<Value> {
        let args = expect_array(args, 3, "SQL takes [plan, params, explain]")?;
        let name = expect_str(&args[0], "SQL plan")?;
        let plan = self
            .descriptors
            .get(&self.session.module)
            .and_then(|module| module.sql.get(name))
            .ok_or_else(|| {
                OpError::from(fail(
                    flower_sql::SQL_INVALID,
                    "SQL plan is not declared by the calling module",
                ))
            })?;
        let explain = match args[2] {
            Value::Bool(explain) => explain,
            _ => {
                return Err(OpError::from(fail(
                    flower_sql::SQL_INVALID,
                    "SQL explain must be boolean",
                )));
            }
        };
        if explain {
            return Ok(plan.explain());
        }
        self.execute_sql(plan, &args[1])
    }

    pub(super) fn op_sql_dynamic(&mut self, args: Value) -> OpResult<Value> {
        let args = expect_array(
            args,
            4,
            "dynamic SQL takes [endpoint, statement, params, explain]",
        )?;
        let endpoint = expect_str(&args[0], "SQL endpoint")?;
        let endpoint = self
            .descriptors
            .get(&self.session.module)
            .and_then(|module| module.sql_endpoints.get(endpoint))
            .cloned()
            .ok_or_else(|| {
                OpError::from(fail(
                    flower_sql::SQL_INVALID,
                    "SQL endpoint is not declared by the calling module",
                ))
            })?;
        let statement = expect_str(&args[1], "SQL statement")?;
        let explain = match args[3] {
            Value::Bool(explain) => explain,
            _ => return Err(fail(flower_sql::SQL_INVALID, "SQL explain must be boolean").into()),
        };
        let work = flower_sql::binding_work(statement, &args[2]);
        self.session.spend(work.min(endpoint.budget.work.into()))?;
        if work >= u64::from(endpoint.budget.work)
            || statement.len() >= endpoint.budget.bytes as usize
        {
            return Err(fail(
                flower_sql::SQL_BUDGET,
                "SQL binding exceeds endpoint ceilings",
            )
            .into());
        }
        let collection = flower_sql::collection(statement)?;
        if !endpoint.collections.contains(&collection) {
            return Err(fail(
                codes::ACCESS_DENIED,
                "SQL source is outside this endpoint's collection scope",
            )
            .into());
        }
        let source = self.collection_def(&self.session.module, &collection)?;
        let budget = flower_sdk::SqlBudget::scan(
            endpoint.budget.candidates,
            endpoint.budget.bytes - statement.len() as u32,
            endpoint.budget.work - work as u32,
        );
        let indexes = source
            .indexes
            .iter()
            .map(|index| flower_sql::Index {
                name: index.name.clone(),
                fields: index.fields.clone(),
            })
            .collect::<Vec<_>>();
        let plan = flower_sql::Plan::bind_dynamic(
            statement,
            source.key_schema,
            source.value_schema,
            &args[2],
            budget,
            source.access.is_some(),
        )?
        .with_indexes(&indexes, endpoint.allow_scan)?;
        if explain {
            let Value::Object(mut info) = plan.explain() else {
                unreachable!("EXPLAIN is an object")
            };
            info.insert("binding_work".into(), Value::Number(work as f64));
            info.insert(
                "endpoint_max_work".into(),
                Value::Number(endpoint.budget.work.into()),
            );
            info.insert(
                "endpoint_max_bytes".into(),
                Value::Number(endpoint.budget.bytes.into()),
            );
            Ok(Value::Object(info))
        } else {
            self.execute_sql(&plan, &args[2])
        }
    }

    fn execute_sql(&mut self, plan: &flower_sql::Plan, params: &Value) -> OpResult<Value> {
        let access = plan.access(params)?;
        let module = self.session.module.clone();
        let name = plan.collection();
        self.check_read(&module, name, false)?;
        let collection = self.collection_id(&module, name)?;
        let budget = plan.budget();
        let bytes = plan.input_bytes_limit(params)?.min(budget.work as usize);
        let input = self.sql_input(&module, name, collection, access, budget, bytes);
        // Joining has not yet started when its bounded driving input fails.
        let charge = if plan.join().is_some() {
            (bytes as u64).min(self.session.fuel_left())
        } else {
            budget.work.into()
        };
        let input = self.charge_failed_sql_input(input, charge)?;
        if let Some(join) = plan.join() {
            return self.execute_sql_join(plan, join, params, &module, input);
        }
        let mut evaluator = plan.evaluator(params, input.bytes)?;
        let guard = self.guard(&module, name);
        let outcome = (|| {
            for (key, row) in input.rows {
                let key = parse_value(&key)?;
                let row = parse_value(&row)?;
                let row = match guard.as_deref() {
                    Some(policy) => {
                        self.session.spend(FUEL_ROW)?;
                        match self.shown(&module, policy, &key, row, &[])? {
                            Some(row) => row,
                            None => continue,
                        }
                    }
                    None => row,
                };
                evaluator.limit_work(self.session.fuel_left());
                evaluator.push(key, row)?;
            }
            evaluator.limit_work(self.session.fuel_left());
            evaluator.finish().map_err(OpError::from)
        })();
        // SQL's work ceiling is in addition to the invocation's shared fuel.
        self.session.spend(evaluator.work().into())?;
        Ok(Value::Array(outcome?))
    }

    fn sql_input(
        &mut self,
        module: &str,
        name: &str,
        collection: u32,
        access: flower_sql::Access<'_>,
        budget: flower_sdk::SqlBudget,
        bytes: usize,
    ) -> OpResult<SqlInput> {
        match access {
            flower_sql::Access::CollectionScan => {
                self.sql_scan(collection, budget.candidates as usize, bytes)
            }
            flower_sql::Access::PrimaryKey(key) => self.sql_key(collection, key, bytes),
            flower_sql::Access::IndexEquality { index, components } => {
                let (index, arity) = self.index_id(module, name, index)?;
                if arity != components.len() {
                    return Err(fail(flower_sql::SQL_INVALID, "SQL index arity changed").into());
                }
                self.sql_index(
                    collection,
                    index,
                    &components,
                    budget.candidates as usize,
                    bytes,
                )
            }
            flower_sql::Access::Empty => Ok(SqlInput {
                rows: BTreeMap::new(),
                bytes: 0,
            }),
        }
    }

    fn charge_failed_sql_input(
        &mut self,
        input: OpResult<SqlInput>,
        work: u64,
    ) -> OpResult<SqlInput> {
        match input {
            Ok(input) => Ok(input),
            Err(error) => {
                // A failed scan may already have decoded a prefix of its input.
                // Charge its work ceiling so catching the failure cannot evade
                // the invocation's shared fuel through repeated partial scans.
                if error.failure.code == flower_sql::SQL_BUDGET {
                    self.session.spend(work)?;
                }
                Err(error)
            }
        }
    }

    fn execute_sql_join(
        &mut self,
        plan: &flower_sql::Plan,
        join: &flower_sql::JoinSource,
        params: &Value,
        module: &str,
        input: SqlInput,
    ) -> OpResult<Value> {
        self.check_read(module, &join.collection, false)?;
        let target = self.collection_id(module, &join.collection)?;
        let right_guard = self.guard(module, &join.collection);
        let left_guard = self.guard(module, plan.collection());
        let mut evaluator = plan.join_evaluator(params, input.bytes)?;
        // This cache belongs to one evaluation under one principal. A miss or
        // a denied parent occupies one entry too. At most one entry per left
        // candidate can be retained; each probe charges its key, data and
        // per-entry overhead to the same budget as the intermediate results.
        let mut parents = HashMap::new();
        let outcome = (|| {
            for (key, row) in input.rows {
                let key = parse_value(&key)?;
                let row = parse_value(&row)?;
                let Some(row) =
                    self.sql_join_shown(module, left_guard.as_deref(), &key, row, &mut evaluator)?
                else {
                    evaluator.limit_work(self.session.fuel_left());
                    evaluator.reject_candidate()?;
                    continue;
                };
                let reference = row
                    .as_object()
                    .and_then(|fields| fields.get(&join.foreign_key));
                let matched = match reference {
                    Some(foreign @ Value::String(id)) => cached_parent(&mut parents, id, || {
                        let Some(row) =
                            self.sql_join_point(target, &render(foreign)?, &mut evaluator)?
                        else {
                            return Ok(None);
                        };
                        self.sql_join_shown(
                            module,
                            right_guard.as_deref(),
                            foreign,
                            row,
                            &mut evaluator,
                        )
                    })?
                    .map(|parent| (foreign, parent)),
                    // Masking, omission and NULL all suppress the probe.
                    _ => None,
                };
                evaluator.limit_work(self.session.fuel_left());
                if let Some((foreign, parent)) = matched {
                    evaluator.push_joined(key, &row, foreign, parent)?;
                } else {
                    evaluator.push_unmatched(key, &row)?;
                }
            }
            evaluator.limit_work(self.session.fuel_left());
            evaluator.finish().map_err(OpError::from)
        })();
        self.session.spend(evaluator.work().into())?;
        Ok(Value::Array(outcome?))
    }

    fn sql_join_shown(
        &mut self,
        module: &str,
        policy: Option<&Folded>,
        key: &Value,
        row: Value,
        evaluator: &mut flower_sql::JoinEvaluator<'_>,
    ) -> OpResult<Option<Value>> {
        let Some(policy) = policy else {
            return Ok(Some(row));
        };
        self.session.spend(FUEL_ROW)?;
        let mut timed = false;
        let result = policy.shown(
            key,
            row,
            &[],
            &mut JoinPolicyRows {
                host: self,
                module,
                evaluator,
            },
            &mut timed,
        );
        if timed {
            self.session.poll_time();
        }
        result
    }

    fn sql_join_point(
        &mut self,
        collection: u32,
        key: &[u8],
        evaluator: &mut flower_sql::JoinEvaluator<'_>,
    ) -> OpResult<Option<Value>> {
        // The point seek itself consumes one unit of invocation fuel. A
        // bounded lookup that overflows reports no size; reserve its input
        // allowance, not the unrelated ceiling for projection and sorting.
        evaluator.limit_work(self.session.fuel_left().saturating_sub(1));
        let available = evaluator.remaining_input_bytes();
        let bytes = self.sql_point_budget(available)?;
        let (row, size) = match self.sql_point(collection, key, bytes) {
            Err(error) if error.failure.code == flower_sql::SQL_BUDGET => {
                evaluator.charge_input(available)?;
                return Err(error);
            }
            outcome => outcome?,
        };
        evaluator.charge_input(size)?;
        row.as_deref()
            .map(parse_value)
            .transpose()
            .map_err(OpError::from)
    }

    fn sql_record(&self, collection: u32, key: &[u8], bytes: usize) -> OpResult<Option<Vec<u8>>> {
        if let Some(value) = self.session.staged.staged_record_view(collection, key) {
            if value.as_ref().is_some_and(|v| v.len() > bytes) {
                return Err(scan_failure());
            }
            return Ok(value.clone());
        }
        self.read
            .get_record_bounded(&self.session.db, collection, key, bytes)?
            .ok_or_else(scan_failure)
    }

    fn sql_point_budget(&mut self, bytes: usize) -> OpResult<usize> {
        self.session.spend(1)?;
        Ok(bytes.min(self.session.fuel_left().min(usize::MAX as u64) as usize))
    }

    fn sql_point(
        &mut self,
        collection: u32,
        key: &[u8],
        bytes: usize,
    ) -> OpResult<(Option<Vec<u8>>, usize)> {
        let base = key.len().saturating_add(128);
        let available = bytes.checked_sub(base).ok_or_else(scan_failure)?;
        self.session.record_dep(encode_record_dep(collection, key)?);
        let value = self.sql_record(collection, key, available)?;
        let size = base + value.as_ref().map_or(0, Vec::len);
        Ok((value, size))
    }

    fn sql_key(&mut self, collection: u32, key: &Value, bytes: usize) -> OpResult<SqlInput> {
        let bytes = self.sql_point_budget(bytes)?;
        let key = encode_selector(key, bytes.checked_sub(128).ok_or_else(scan_failure)?)?;
        let (value, size) = self.sql_point(collection, &key, bytes)?;
        let mut rows = BTreeMap::new();
        if let Some(value) = value {
            rows.insert(key, value);
        }
        Ok(SqlInput { rows, bytes: size })
    }

    fn sql_scan(&mut self, collection: u32, candidates: usize, bytes: usize) -> OpResult<SqlInput> {
        // Errors can be cached too: observe the scope before scanning it.
        self.session.record_dep(encode_collection_range_dep(
            collection,
            &RangeDep::default(),
        )?);
        self.session.spend(candidates as u64)?;
        let bytes = bytes.min(self.session.fuel_left().min(usize::MAX as u64) as usize);
        let staged = self
            .session
            .staged
            .bounded_records_for(collection, candidates, bytes)
            .ok_or_else(scan_failure)?;
        let staged_bytes = staged
            .iter()
            .map(|(key, row)| key.len() + row.as_ref().map_or(0, Vec::len) + 128)
            .sum::<usize>();
        let committed = self
            .read
            .scan_records_bounded(
                &self.session.db,
                collection,
                candidates - staged.len(),
                bytes - staged_bytes,
            )?
            .ok_or_else(scan_failure)?;
        let used = staged_bytes
            + committed
                .iter()
                .map(|(key, row)| key.len() + row.len() + 128)
                .sum::<usize>();
        let mut rows: BTreeMap<_, _> = committed.into_iter().collect();
        for (key, value) in staged {
            match value {
                Some(value) => {
                    rows.insert(key, value);
                }
                None => {
                    rows.remove(&key);
                }
            }
        }
        Ok(SqlInput { rows, bytes: used })
    }

    fn sql_index(
        &mut self,
        collection: u32,
        index: u32,
        values: &[&Value],
        candidates: usize,
        bytes: usize,
    ) -> OpResult<SqlInput> {
        // One seek plus at most one row probe per candidate; reserve even on
        // exhaustion. A nonunique equality bucket has no cardinality proof.
        self.session.spend((2 * candidates + 1) as u64)?;
        let bytes = bytes.min(self.session.fuel_left().min(usize::MAX as u64) as usize);
        let mut components = Vec::new();
        let mut used = 0usize;
        for value in values {
            let remaining = (bytes - used).checked_sub(4).ok_or_else(scan_failure)?;
            let part = encode_selector(value, remaining)?;
            used += 4 + part.len();
            components.push(part);
        }
        self.session.record_dep(encode_range_dep(
            index,
            &RangeDep {
                prefix: components.clone(),
                ..Default::default()
            },
        )?);
        let staged = self
            .session
            .staged
            .bounded_index_keys(index, &components, candidates, bytes - used)
            .ok_or_else(scan_failure)?;
        used += staged.iter().map(|(key, _)| key.len() + 128).sum::<usize>();
        let refs: Vec<_> = components.iter().map(Vec::as_slice).collect();
        let committed = self
            .read
            .index_keys_bounded(
                &self.session.db,
                index,
                &refs,
                candidates - staged.len(),
                bytes - used,
            )?
            .ok_or_else(scan_failure)?;
        used += committed.iter().map(|key| key.len() + 128).sum::<usize>();
        let mut keys: BTreeMap<_, _> = committed.into_iter().map(|key| (key, true)).collect();
        keys.extend(staged);
        let mut rows = BTreeMap::new();
        for (key, present) in keys {
            if !present {
                continue;
            }
            // Non-indexed field changes do not necessarily touch an index entry.
            self.session
                .record_dep(encode_record_dep(collection, &key)?);
            let available = bytes
                .checked_sub(used.saturating_add(128))
                .ok_or_else(scan_failure)?;
            if let Some(row) = self.sql_record(collection, &key, available)? {
                used += row.len() + 128;
                rows.insert(key, row);
            }
        }
        Ok(SqlInput { rows, bytes: used })
    }
}

/// Reuse both visible rows and misses. A failed probe is never cached as a
/// miss. The borrowed lookup avoids copying a shared parent's ID on hits.
fn cached_parent<'a>(
    parents: &'a mut HashMap<String, Option<Value>>,
    id: &str,
    probe: impl FnOnce() -> OpResult<Option<Value>>,
) -> OpResult<Option<&'a Value>> {
    if !parents.contains_key(id) {
        let visible = probe()?;
        parents.insert(id.to_owned(), visible);
    }
    Ok(parents.get(id).and_then(Option::as_ref))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_probe_per_distinct_key_even_for_repeated_misses() {
        for distinct in [1, 10, 100] {
            for visible in [true, false] {
                let mut parents = HashMap::new();
                let mut probes = 0;
                for child in 0..100 {
                    let id = (child % distinct).to_string();
                    let parent = cached_parent(&mut parents, &id, || {
                        probes += 1;
                        Ok(visible.then(|| Value::from(id.as_str())))
                    })
                    .unwrap();
                    assert_eq!(parent.is_some(), visible);
                }
                assert_eq!(probes, distinct);
                assert_eq!(parents.len(), distinct);
            }
        }
    }
}
