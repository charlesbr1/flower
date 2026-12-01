//! A named SQL plan is a component; an ordinary query chooses its public API.
extern crate alloc;

#[flower_sdk::application]
mod shop {

    use alloc::{string::String, vec::Vec};
    use flower_sdk::{SqlBudget, SqlEndpoint, SqlQuery, Value, prelude::*, typed::DecimalI64};

    #[derive(FlowerType)]
    pub struct Project {
        pub name: Omittable<String>,
        pub owner: String,
        pub shared: bool,
        pub show_name: bool,
    }

    fn project_access() -> flower_sdk::access::Policy {
        use flower_sdk::access::{FieldAccess, Operand, Policy, Rule};
        let owner = Operand::row(&["owner"]).eq(Operand::subject());
        Policy::new()
            .read(
                owner
                    .clone()
                    .or(Operand::row(&["shared"]).eq(Operand::literal(true))),
            )
            .write(Rule::allow())
            .field(
                "name",
                FieldAccess::new()
                    .read(owner.or(Operand::row(&["show_name"]).eq(Operand::literal(true))))
                    .write(Rule::allow()),
            )
    }

    #[collection(name = "projects", key = String, value = Project, access = project_access)]
    pub struct Projects;

    #[derive(FlowerType)]
    pub struct Task {
        pub title: String,
        pub owner: String,
        pub project: Option<String>,
    }

    #[collection(name = "tasks", key = String, value = Task,
        index(name = "by_owner", fields(owner), types(String)),
        index(name = "by_project", fields(project), types(String)),
        reference(target = Projects, fields(project), on_delete = cascade))]
    pub struct Tasks;

    // ANCHOR: project-tasks
    #[derive(FlowerType)]
    pub struct TaskFilter {
        pub owner: String,
        pub limit: u32,
    }

    #[derive(FlowerType)]
    pub struct ProjectTask {
        pub task_title: String,
        pub project_name: Omittable<String>,
    }

    #[component]
    static PROJECT_TASKS_PLAN: SqlQuery<TaskFilter, ProjectTask> = SqlQuery::new(
        "tasks.with_project",
        "SELECT t.title AS task_title, p.name AS project_name
         FROM tasks AS t INNER JOIN projects AS p ON t.project = p._key
         WHERE t.owner = :owner ORDER BY t._key ASC LIMIT :limit",
        SqlBudget::new(1_000, 1_048_576, 1_000_000),
    )
    .require_index();

    #[query(http)]
    pub fn project_tasks(
        ctx: &mut QueryCtx<'_, '_>,
        owner: String,
        limit: u32,
    ) -> Result<Vec<ProjectTask>> {
        PROJECT_TASKS_PLAN.run(ctx, &TaskFilter { owner, limit })
    }

    // ANCHOR_END: project-tasks

    #[mutation(http)]
    pub fn put_project(ctx: &mut MutationCtx<'_, '_>, id: String, project: Project) -> Result<()> {
        Projects::set(ctx, &id, &project)
    }

    #[mutation(http)]
    pub fn put_task(ctx: &mut MutationCtx<'_, '_>, id: String, task: Task) -> Result<()> {
        Tasks::set(ctx, &id, &task)
    }

    #[derive(FlowerType)]
    pub struct Order {
        pub owner: String,
        pub status: String,
        pub total: DecimalI64,
    }

    #[collection(name = "orders", key = String, value = Order,
             index(name = "by_owner_status", fields(owner, status)))]
    pub struct Orders;

    // One capability enables many request-time statements over this collection.
    #[component]
    static SQL_ENDPOINT: SqlEndpoint = SqlEndpoint::new(
        "orders.sql",
        &[Orders::NAME],
        SqlBudget::scan(1_000, 1_048_576, 1_000_000),
    );

    #[query(http)]
    pub fn sql(ctx: &mut QueryCtx<'_, '_>, statement: String, params: Value) -> Result<Vec<Value>> {
        SQL_ENDPOINT.run(ctx, &statement, &params)
    }

    #[query(http)]
    pub fn sql_explain(
        ctx: &mut QueryCtx<'_, '_>,
        statement: String,
        params: Value,
    ) -> Result<Value> {
        SQL_ENDPOINT.explain(ctx, &statement, &params)
    }

    #[derive(FlowerType)]
    pub struct OpenOrder {
        pub id: String,
        pub total: DecimalI64,
    }

    #[derive(FlowerType)]
    pub struct OpenOrdersParams {
        pub owner: String,
        pub min_total: DecimalI64,
        pub limit: u32,
    }

    #[component]
    static OPEN_ORDERS_PLAN: SqlQuery<OpenOrdersParams, OpenOrder> = SqlQuery::new(
        "orders.open",
        "SELECT _key AS id, total FROM orders
     WHERE owner = :owner AND status = 'open' AND total >= :min_total
     ORDER BY total DESC, _key ASC LIMIT :limit",
        SqlBudget::scan(1_000, 1_048_576, 1_000_000),
    )
    .require_index();

    #[query(http)]
    pub fn open_orders(
        ctx: &mut QueryCtx<'_, '_>,
        owner: String,
        min_total: DecimalI64,
        limit: u32,
    ) -> Result<Vec<OpenOrder>> {
        OPEN_ORDERS_PLAN.run(
            ctx,
            &OpenOrdersParams {
                owner,
                min_total,
                limit,
            },
        )
    }

    #[query]
    pub fn explain_open_orders(ctx: &mut QueryCtx<'_, '_>) -> Result<Value> {
        OPEN_ORDERS_PLAN.explain(ctx)
    }

    #[mutation(http)]
    pub fn put_order(ctx: &mut MutationCtx<'_, '_>, id: String, order: Order) -> Result<()> {
        Orders::set(ctx, &id, &order)
    }
}
flower_sdk::export!(shop::APP);
