import { createClient, type OfflineView } from "@flower-local/browser";
import type { Mutations, Queries } from "./goblin-pizza.js";
import type { Mutations as TaskMutations, Queries as TaskQueries } from "./provider.js";

export async function checkTypes(endpoint: string) {
  const app = createClient<Queries, Mutations>({ endpoint, db: "test", module: "pizza" });
  const found = await app.query("pizza.shop", ["tenant-1", "store-0"]);
  if (found.ok) {
    const tips: number = found.value.tips;
    // @ts-expect-error The Rust result has no title field.
    found.value.title;
    void tips;
  }
  await app.query("pizza.world", {});
  await app.query("pizza.world", { after: null });
  await app.query("pizza.world", { after: "page" });
  // @ts-expect-error With exactOptionalPropertyTypes, omit the cursor to leave it absent.
  await app.query("pizza.world", { after: undefined });
  // @ts-expect-error A shop query takes a (tenant, shop) tuple.
  await app.query("pizza.shop", "store-0");
  // @ts-expect-error Mutation aliases cannot be queried.
  await app.query("pizza.tip", { shop: ["a", "b"], amount: 1 });
  // @ts-expect-error A query cannot be submitted as a mutation.
  await app.mutate("pizza.shop", ["a", "b"]);
  // @ts-expect-error The tip is a number.
  app.prepareMutation("pizza.tip", { shop: ["a", "b"], amount: "1" });

  const watch = app.watch("pizza.shop", ["tenant-1", "store-0"], {
    onSnapshot({ value, revision, reset }) {
      const current: [number, bigint, boolean] = [value.tips, revision, reset];
      void current;
    },
  });
  watch.cancel();
  // @ts-expect-error Only public query aliases can be watched.
  app.watch("pizza.tip", { shop: ["a", "b"], amount: 1 }, { onSnapshot() {} });
  // @ts-expect-error The watched query requires its own argument shape.
  app.watch("pizza.shop", "a", { onSnapshot() {} });
  const alias = Math.random() > 0.5 ? "pizza.world" : "pizza.shop";
  // @ts-expect-error The same dynamic alias must also be narrowed before subscribing.
  app.watch(alias, {}, { onSnapshot() {} });
  // @ts-expect-error Offline watches require arguments valid for every possible query alias.
  app.watchOffline(alias, {}, { scope: { account: "a" }, version: "1", onState() {} });
  const provider = createClient<TaskQueries, TaskMutations>({
    endpoint,
    db: "sdk",
    module: "provider",
  });
  provider.watch(
    "get_task",
    { id: "one" },
    {
      // @ts-expect-error This observer cannot handle a missing task.
      onSnapshot: (s: { value: { owner: string } }) => console.log(s.value.owner),
    },
  );
  provider.watchOffline(
    "get_task",
    { id: "one" },
    {
      scope: { account: "account-a" },
      version: "1",
      // @ts-expect-error The cached or confirmed value may be null.
      onState: (state: OfflineView<NonNullable<TaskQueries["get_task"]["result"]>>) => void state,
    },
  );
  // @ts-expect-error A possibly selected shop method cannot receive world arguments.
  await app.query(alias, {});
  const tips = await app.mutate("pizza.tip", { shop: ["a", "b"], amount: 1 });
  if (tips.ok) {
    const ordering: [bigint, bigint] = [tips.revision, tips.position];
    void ordering;
  }

  const offline = app.watchOffline("pizza.shop", ["tenant-1", "store-0"], {
    scope: { account: "account-a", organization: "org-1" },
    version: "shop-v1",
    onState(state) {
      if (state.kind === "empty") {
        // @ts-expect-error An empty state has no snapshot.
        state.snapshot;
        return;
      }
      const result: Queries["pizza.shop"]["result"] = state.snapshot.value;
      const counters: [bigint, bigint | undefined] = [state.snapshot.revision, state.snapshot.id];
      const confirmedAt: number = state.confirmedAt;
      void [result, counters, confirmedAt];
    },
  });
  offline.cancel();
  // @ts-expect-error Offline views require an explicit contract version.
  app.watchOffline("pizza.world", {}, { scope: { account: "a" }, onState() {} });
  // @ts-expect-error The scope needs a stable account identifier.
  await app.invalidateOfflineScope({ organization: "o" });
  app.watchOffline(
    // @ts-expect-error Only query aliases can opt in to offline storage.
    "pizza.tip",
    { shop: ["a", "b"], amount: 1 },
    { scope: { account: "a" }, version: "1", onState() {} },
  );

  const tasks = createClient<TaskQueries, TaskMutations>({ endpoint, db: "test", module: "tasks" });
  const outcome = await tasks.mutate("put_task", {
    id: "a",
    task: { owner: "a", title: "Review", done: true },
  });
  if (!outcome.ok && outcome.error.kind === "business") {
    const failure = outcome.error.declared("TASK_DONE", "PROVIDER_WRITE_FAILED");
    if (failure) {
      const code: "TASK_DONE" | "PROVIDER_WRITE_FAILED" = failure.code;
      void code;
    }
    // @ts-expect-error This code is not declared by the Rust method.
    outcome.error.declared("SOME_OTHER_CODE");
  }
}
