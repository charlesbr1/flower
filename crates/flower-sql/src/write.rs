//! Binding and metering for named write statements. The host supplies only
//! policy-visible data for WHERE and retains control of actual record writes.

mod patterns;

use alloc::{string::String, vec::Vec};
use flower_sdk::{Result, SqlBudget, Value, error::codes, fail, schema::Schema};

use crate::{
    Access, Evaluator, Index, Parameters, Plan, Truth,
    access::Path,
    exhausted, invalid,
    parse::{self, Ast, Expr, WriteAction},
    payload_size, validate_budget,
};

/// Collection named by a syntactically valid write. Read-only entry points
/// deliberately use the SELECT parser instead.
pub fn write_collection(statement: &str) -> Result<String> {
    Ok(parse::parse_write(statement)?.collection)
}

// Flower stores -0 and 0 as distinct keys and index component bytes. SQL
// compares them equal, so a one-bucket write cannot select on numeric zero.
// A proven nonzero domain on either side suffices, including inside tuple keys.
fn may_match_both_zeros(target: Schema, parameter: Schema) -> bool {
    match (crate::inner(target), crate::inner(parameter)) {
        (
            a @ (Schema::Int { .. } | Schema::Number { .. }),
            b @ (Schema::Int { .. } | Schema::Number { .. }),
        ) => a.is(&Value::Number(0.0)) && b.is(&Value::Number(0.0)),
        (Schema::Tuple { elements: a }, Schema::Tuple { elements: b }) => {
            a.iter().zip(b).any(|(&a, &b)| may_match_both_zeros(a, b))
        }
        _ => false,
    }
}

// Legacy primary key bytes are rendered after a JSON decode. A subsequent
// decode can round an unconstrained fractional f64 again on builds without
// serde_json's float_roundtrip feature. Integer keys use exact safe integers.
pub(super) fn stable_write_key(schema: Schema) -> bool {
    match crate::inner(schema) {
        Schema::Number { .. } => false,
        Schema::Tuple { elements } => elements.iter().all(|&part| stable_write_key(part)),
        _ => true,
    }
}

impl Plan {
    pub(super) fn exact_write_selector(&self, target: Schema, rhs: &Expr) -> bool {
        match rhs {
            Expr::Literal(Value::Number(n)) => *n != 0.0 || !target.is(&Value::Number(0.0)),
            Expr::Literal(_) => true,
            Expr::Param(_) => self
                .expr_schema(rhs)
                .is_ok_and(|(parameter, _, _)| !may_match_both_zeros(target, parameter)),
            Expr::Path(_) => false,
        }
    }
}

/// Operation fixed by the named statement at deployment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteOperation {
    /// Assign stored top-level fields on the selected rows.
    Update,
    /// Delete selected rows under the collection's ordinary deletion rules.
    Delete,
}

/// A closed, deployment-bound write plan. Its internal read plan shares the
/// predicate binder, logical comparisons and proof of indexed access with SELECT.
#[derive(Clone, Debug, PartialEq)]
pub struct WritePlan {
    filter: Plan,
    action: WriteAction,
    targets: u32,
    patterns: patterns::Patterns,
}

impl WritePlan {
    /// Bind one named statement to the declaring module's local collection.
    /// No scan fallback is permitted. Values must fit the entire target field
    /// schema, including nullability, bounds and nested shape.
    pub fn bind(
        statement: &str,
        key: Schema,
        value: Schema,
        params: Schema,
        budget: SqlBudget,
        targets: u32,
        indexes: &[Index],
    ) -> Result<Self> {
        validate_budget(budget)?;
        if targets == 0 || targets > budget.candidates {
            return Err(invalid(
                "SQL write targets must be between one and the candidate ceiling",
            ));
        }
        if !matches!(params, Schema::Object { .. } | Schema::Null) {
            return Err(invalid(
                "SQL write parameters require a closed object or unit",
            ));
        }
        let write = parse::parse_write(statement)?;
        let fields = match value {
            Schema::Object { fields } => fields,
            _ if matches!(write.action, WriteAction::Delete) => &[],
            _ => {
                return Err(invalid(
                    "UPDATE requires a collection with stored object fields",
                ));
            }
        };
        if fields.iter().any(|f| f.name == "_key") {
            return Err(invalid("SQL reserves `_key` for the collection key"));
        }
        let filter = Plan {
            ast: Ast {
                collection: write.collection,
                predicate: Some(write.predicate),
                // Writes consume the predicate evaluator directly. They never
                // sort, project or truncate results to a SQL LIMIT.
                projection: Vec::new(),
                star: false,
                order: Vec::new(),
                limit: Expr::Literal(Value::Number(budget.candidates.into())),
            },
            key,
            value,
            params: Parameters::Declared(params),
            row: Schema::Object { fields: &[] },
            budget,
            access: Path::Scan,
        };
        if let Some(predicate) = &filter.ast.predicate {
            filter.bind_predicate(predicate)?;
        }
        let filter = filter.with_write_indexes(indexes)?;
        let mut patterns = patterns::Patterns::default();
        patterns.compile(params)?;
        for (name, rhs) in write.action.assignments() {
            let field = fields
                .iter()
                .find(|f| f.name == name)
                .ok_or_else(|| invalid(alloc::format!("unknown SET field `{name}`")))?;
            let fits = match rhs {
                Expr::Literal(v) => {
                    patterns.compile(field.schema)?;
                    field.schema.is(v) && patterns.matches(field.schema, v)
                }
                Expr::Param(_) => field.schema.accepts(&filter.expr_schema(rhs)?.0),
                Expr::Path(_) => false,
            };
            if !fits {
                return Err(invalid(alloc::format!(
                    "SET value does not fit field `{name}`"
                )));
            }
        }
        Ok(Self {
            filter,
            action: write.action,
            targets,
            patterns,
        })
    }

    /// The host dispatches by the bound operation, never by caller-supplied SQL.
    pub fn operation(&self) -> WriteOperation {
        match self.action {
            WriteAction::Update(_) => WriteOperation::Update,
            WriteAction::Delete => WriteOperation::Delete,
        }
    }

    /// The local target collection.
    pub fn collection(&self) -> &str {
        self.filter.collection()
    }

    /// Limits on input candidates, logical bytes and work.
    pub fn budget(&self) -> SqlBudget {
        self.filter.budget()
    }

    /// Maximum number of directly targeted rows. Overflow fails the whole statement.
    pub fn targets(&self) -> u32 {
        self.targets
    }

    /// Validate parameters and resolve an exact primary key or index bucket.
    pub fn access<'a>(&'a self, params: &'a Value) -> Result<Access<'a>> {
        let bytes = payload_size(params);
        if bytes > self.budget().bytes as usize {
            return Err(exhausted("bytes"));
        }
        if bytes > self.budget().work as usize {
            return Err(exhausted("work"));
        }
        let path = self.filter.access(params)?;
        let Parameters::Declared(schema) = self.filter.params else {
            unreachable!("write parameters are always declared")
        };
        if !self.patterns.matches(schema, params) {
            return Err(fail(
                codes::INVALID_ARGUMENT,
                "SQL write parameter violates a string pattern",
            ));
        }
        Ok(path)
    }

    /// Remaining byte allowance for the candidate reader.
    pub fn input_bytes_limit(&self, params: &Value) -> Result<usize> {
        self.filter.input_bytes_limit(params)
    }

    /// Values for the SET clause, borrowed from the plan or the validated arguments.
    pub fn assignments<'a>(&'a self, params: &'a Value) -> Result<Vec<(&'a str, &'a Value)>> {
        self.action
            .assignments()
            .iter()
            .map(|(name, rhs)| {
                let value = crate::access::value(rhs, params)?;
                Ok((name.as_str(), value))
            })
            .collect()
    }

    /// Describe the proof and ceilings without touching data or exposing arguments.
    pub fn explain(&self) -> Value {
        let Value::Object(mut info) = self.filter.explain() else {
            unreachable!("EXPLAIN is an object")
        };
        let operation = match self.operation() {
            WriteOperation::Update => "update",
            WriteOperation::Delete => "delete",
        };
        info.insert("operation".into(), Value::from(operation));
        info.insert("max_targets".into(), Value::Number(self.targets.into()));
        info.insert("sort".into(), Value::from("canonical_key_bytes"));
        Value::Object(info)
    }

    /// Start metering predicate evaluation and temporary storage. The host
    /// accounts for all raw candidates in `input_bytes`, including hidden rows.
    pub fn selector<'a>(
        &'a self,
        params: &'a Value,
        input_bytes: usize,
    ) -> Result<WriteSelector<'a>> {
        let mut filter = self.filter.evaluator(params, input_bytes)?;
        filter.spend(payload_size(params).min(u32::MAX as usize) as u32)?;
        Ok(WriteSelector {
            filter,
            remaining: self.targets,
        })
    }
}

/// Evaluates the same three-valued WHERE as SELECT. A selector never writes.
pub struct WriteSelector<'a> {
    filter: Evaluator<'a>,
    remaining: u32,
}

impl WriteSelector<'_> {
    /// Test a policy-visible row. Redacted fields are missing and participate
    /// in three-valued comparisons exactly as they do for a query.
    pub fn matches(&mut self, key: &Value, shown: &Value) -> Result<bool> {
        self.filter.candidates += 1;
        if self.filter.candidates > self.filter.plan.budget.candidates {
            return Err(exhausted("candidates"));
        }
        self.filter.spend(1)?;
        let predicate = self
            .filter
            .plan
            .ast
            .predicate
            .as_ref()
            .expect("writes require WHERE");
        Ok(self.filter.predicate(predicate, key, shown)? == Truth::True)
    }

    fn reserve(&mut self, bytes: usize) -> Result<()> {
        self.filter.spend(bytes.min(u32::MAX as usize) as u32)?;
        self.filter.bytes = self.filter.bytes.saturating_add(bytes);
        if self.filter.bytes > self.filter.plan.budget.bytes as usize {
            return Err(exhausted("bytes"));
        }
        Ok(())
    }

    /// Charge the key and an entry in the frozen target list before retaining it.
    pub fn retain_target(&mut self, key: &Value) -> Result<()> {
        self.remaining = self
            .remaining
            .checked_sub(1)
            .ok_or_else(|| exhausted("targets"))?;
        self.reserve(payload_size(key).saturating_add(128))
    }

    /// Bound the temporary post-image and staging work before cloning any
    /// assignment values. Reusing the same parameter for several fields costs
    /// its full size for every assignment, on every target.
    pub fn charge_update(&mut self, row: &Value, assignments: &[(&str, &Value)]) -> Result<()> {
        self.reserve(payload_size(row).saturating_add(128))?;
        for (name, value) in assignments {
            // Stop before traversing another (possibly repeated) nested value.
            self.reserve(
                4usize
                    .saturating_add(name.len())
                    .saturating_add(payload_size(value)),
            )?;
        }
        Ok(())
    }

    /// Reserve the directly deleted image for the transaction's deletion
    /// journal before it is staged. Retention and cascades run during settle.
    pub fn charge_delete(&mut self, row: &Value) -> Result<()> {
        self.reserve(payload_size(row).saturating_add(128))
    }

    /// Reserve logical bytes for staged index keys and each encoded component.
    pub fn charge_index_bytes(&mut self, bytes: usize) -> Result<()> {
        self.reserve(bytes)
    }

    /// Work spent, including failed predicates or reservation attempts.
    pub fn work(&self) -> u32 {
        self.filter.work()
    }

    /// Restrict work to the remaining invocation fuel.
    pub fn limit_work(&mut self, available: u64) {
        self.filter.limit_work(available);
    }
}
