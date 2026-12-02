//! Bound SQL writes share the SQL reader's bounded probes and the mutation
//! lane's ordinary admission, indexes, savepoints and commit-time effects.

use super::*;
use flower_sdk::schema::Schema;
use flower_sql::WriteOperation;

struct Target {
    key: Vec<u8>,
    parsed_key: Value,
    stored: Vec<u8>,
}

impl Host<'_> {
    pub(in crate::host) fn op_sql_write(&mut self, args: Value) -> OpResult<Value> {
        let args = expect_array(args, 3, "SQL write takes [plan, params, explain]")?;
        let name = expect_str(&args[0], "SQL write plan")?;
        let Value::Bool(explain) = args[2] else {
            return Err(fail(flower_sql::SQL_INVALID, "SQL explain must be boolean").into());
        };
        if !explain {
            self.session.check_write()?;
        }
        let module = self.session.module.clone();
        let plan = self
            .descriptors
            .get(&module)
            .and_then(|module| module.sql_writes.get(name))
            .cloned()
            .ok_or_else(|| {
                fail(
                    flower_sql::SQL_INVALID,
                    "SQL write plan is not declared by the calling module",
                )
            })?;
        if explain {
            return Ok(plan.explain());
        }
        let name = plan.collection();
        self.check_read(&module, name, false)?;
        self.check_write_target(&module, name)?;
        self.policy
            .allow_write(self.session.principal.as_ref(), &module, name)?;
        let params = &args[1];
        let budget = plan.budget();
        // route charged the actual argument bytes before decoding; rejecting
        // a small invalid argument need not consume a large plan's ceiling.
        let access = plan.access(params)?;
        if matches!(access, flower_sql::Access::CollectionScan) {
            return Err(fail(
                flower_sql::SQL_INVALID,
                "SQL writes require an exact access path",
            )
            .into());
        }
        let collection = self.collection_id(&module, name)?;
        let bytes = plan.input_bytes_limit(params)?.min(budget.work as usize);
        let input = self.sql_input(&module, name, collection, access, budget, bytes)?;
        let mut selector = match plan.selector(params, input.bytes) {
            Ok(selector) => selector,
            Err(error) => {
                self.session.spend(input.bytes as u64)?;
                return Err(error.into());
            }
        };
        let guard = self.guard(&module, name);
        let def = self.collection_def(&module, name)?;
        let mut undo = self.session.staged.write_undo();
        self.session.push_savepoint();
        let outcome = (|| {
            let assignments = plan.assignments(params)?;
            let preserve_wire = plan.operation() == WriteOperation::Update
                && match def.value_schema {
                    Schema::Object { fields } => fields.iter().any(|field| {
                        can_contain_number(field.schema)
                            && !assignments.iter().any(|(name, _)| *name == field.name)
                    }),
                    _ => false,
                };
            let mut targets = Vec::new();
            // The input is ordered by canonical primary key. Finish testing
            // every WHERE on the same overlay, before admission or staging.
            for (key, stored) in input.rows {
                let parsed_key = parse_value(&key)?;
                let row = parse_value(&stored)?;
                let shown = match guard.as_deref() {
                    Some(policy) => {
                        self.session.spend(FUEL_ROW)?;
                        let Some(shown) = self.shown(&module, policy, &parsed_key, row, &[])?
                        else {
                            continue;
                        };
                        shown
                    }
                    None => row,
                };
                selector.limit_work(self.session.fuel_left());
                if selector.matches(&parsed_key, &shown)? {
                    selector.retain_target(&parsed_key)?;
                    targets.push(Target {
                        key,
                        parsed_key,
                        stored,
                    });
                }
            }
            let count = targets.len();
            for target in targets {
                self.session.spend(FUEL_OP)?;
                selector.limit_work(self.session.fuel_left());
                let previous = parse_value(&target.stored)?;
                let json = match plan.operation() {
                    WriteOperation::Update => {
                        // An index can still contain keys admitted by a former
                        // module version. A unitary set checks today's schema.
                        // A decoded string already proves the unconstrained
                        // string contract without allocating a validation path.
                        if !matches!(
                            (&def.key_schema, &target.parsed_key),
                            (
                                Schema::String {
                                    min_length: None,
                                    max_length: None,
                                    pattern: None
                                },
                                Value::String(_)
                            )
                        ) {
                            Self::validate_record_key(def, &target.parsed_key)?;
                        }
                        let credit = selector.charge_update_with_credit(&previous, &assignments)?;
                        let next = assigned_value(previous.clone(), &assignments)?;
                        if let Some(policy) = guard.as_deref() {
                            self.admit_assignments(
                                &module,
                                name,
                                policy,
                                &target.parsed_key,
                                &previous,
                                &next,
                                &assignments,
                            )?;
                        }
                        plan.validate_update_patterns(&target.parsed_key, &next)?;
                        Self::validate_record(def, &next)?;
                        Some(encode_update(
                            &next,
                            &assignments,
                            preserve_wire.then_some(&target.stored[..]),
                            credit,
                            &mut selector,
                        )?)
                    }
                    WriteOperation::Delete => {
                        selector.charge_delete(&previous)?;
                        if let Some(policy) = guard.as_deref()
                            && !self.admit_delete(
                                &module,
                                name,
                                policy,
                                &target.parsed_key,
                                Some(&previous),
                            )?
                        {
                            // This row was visible to the frozen selection. A
                            // subsequent admission failure must abort the batch.
                            return Err(fail(
                                codes::ACCESS_DENIED,
                                "access policy denies this delete",
                            )
                            .into());
                        }
                        None
                    }
                };
                if !def.indexes.is_empty() {
                    // Index the stored representation just as a unitary set
                    // does. The storage decoder and the ABI need not round an
                    // arbitrary binary floating-point value in the same way.
                    let indexed = json.as_deref().map(parse_value).transpose()?;
                    self.maintain_indexes_from(
                        &module,
                        def,
                        &target.key,
                        Some(&previous),
                        indexed.as_ref(),
                        |image, fields| {
                            // Even one secondary index can repeat a large component.
                            selector.charge_index_bytes(target.key.len().saturating_add(128))?;
                            index_parts(image, fields, fields.len().min(8), |bytes| {
                                Ok(selector.charge_index_bytes(bytes)?)
                            })
                        },
                        |old| undo.index(old),
                    )?;
                }
                let displaced = match json {
                    Some(value) => {
                        self.session
                            .staged
                            .replace_record(collection, target.key, Some(value))
                    }
                    None => self.stage_deletion_from(
                        collection,
                        target.key,
                        Some(target.stored),
                        false,
                        true,
                    ),
                };
                undo.record(displaced);
            }
            Ok(Value::Number(count as f64))
        })();
        // Roll back even when final accounting exhausts invocation fuel.
        // pop_savepoint restores staged effects; work and observed reads stay.
        let outcome = self
            .session
            .spend(selector.work().into())
            .map_err(OpError::from)
            .and(outcome);
        self.session.finish_write_statement(outcome.is_err(), undo);
        outcome
    }
}

fn assigned_value(mut previous: Value, assignments: &[(&str, &Value)]) -> OpResult<Value> {
    let Value::Object(ref mut fields) = previous else {
        return Err(fail(codes::SCHEMA_MISMATCH, "UPDATE requires a stored object").into());
    };
    for &(name, value) in assignments {
        fields.insert(name.to_owned(), value.clone());
    }
    Ok(previous)
}

fn can_contain_number(schema: Schema) -> bool {
    match schema {
        Schema::Number { .. } | Schema::Int { .. } | Schema::Json => true,
        Schema::Array { element } | Schema::Nullable { inner: element } => {
            can_contain_number(*element)
        }
        Schema::Object { fields } => fields.iter().any(|f| can_contain_number(f.schema)),
        Schema::Tuple { elements } => elements.iter().copied().any(can_contain_number),
        _ => false,
    }
}

/// Render directly into the staging buffer. charge_update already reserved
/// the logical image. Charge only the part that grows beyond it on the wire,
/// before retaining each fragment (escaped strings and expanded floats).
fn encode_update(
    next: &Value,
    assignments: &[(&str, &Value)],
    original: Option<&[u8]>,
    mut credit: usize,
    selector: &mut flower_sql::WriteSelector<'_>,
) -> OpResult<Vec<u8>> {
    let limit = credit.saturating_add(selector.remaining_staged_bytes());
    let mut out = Vec::new();
    let mut write = |part: &str| {
        let covered = credit.min(part.len());
        credit -= covered;
        if part.len() > covered {
            selector.charge_staged_bytes(part.len() - covered)?;
        }
        append_json_fragment(&mut out, part, limit);
        Ok(())
    };
    if let Some(stored) = original {
        patch_wire_fields(stored, assignments, &mut write)?;
    } else {
        next.write_canonical_json(&mut write).map_err(|failure| {
            if failure.code == flower_sql::SQL_BUDGET {
                failure
            } else {
                fail(codes::INVALID_VALUE, "value is not storable")
            }
        })?;
    }
    Ok(out)
}

/// Some stored floats change by one ULP on each decode/re-encode cycle.
/// Carry over untouched fields verbatim so assigning another column cannot
/// change their values, indexes or policy visibility.
fn patch_wire_fields(
    stored: &[u8],
    assignments: &[(&str, &Value)],
    write: &mut impl FnMut(&str) -> flower_sdk::Result<()>,
) -> OpResult<()> {
    use serde_json::value::RawValue;
    enum Field<'a> {
        Raw(&'a str),
        Assigned(&'a Value),
    }

    let original: BTreeMap<String, &RawValue> = serde_json::from_slice(stored)
        .map_err(|_| Error::corrupt("bound UPDATE row is not a JSON object"))?;
    let mut fields: BTreeMap<_, _> = original
        .into_iter()
        .map(|(name, field)| (name, Field::Raw(field.get())))
        .collect();
    for &(name, value) in assignments {
        fields.insert(name.to_owned(), Field::Assigned(value));
    }
    write("{")?;
    for (i, (name, field)) in fields.into_iter().enumerate() {
        if i != 0 {
            write(",")?;
        }
        Value::String(name).write_canonical_json(write)?;
        write(":")?;
        match field {
            Field::Raw(raw) => write(raw)?,
            Field::Assigned(value) => value.write_canonical_json(write)?,
        }
    }
    write("}")?;
    Ok(())
}
