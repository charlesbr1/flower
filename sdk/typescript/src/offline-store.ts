import {
  type EraseTarget,
  finishErasures,
  pendingErasures,
  rememberErasure,
} from "./offline-erasure.js";
import { isLegacyOriginScope } from "./offline-key.js";
import { decimalCounter } from "./protocol.js";
import type { WatchSnapshot } from "./watch.js";

export interface StoredView<T> {
  readonly snapshot: WatchSnapshot<T>;
  readonly confirmedAt: number;
}

export interface ViewLease {
  readonly scope: string;
  readonly key: string;
  readonly generation: string;
}

export class StaleView extends Error {
  constructor() {
    super("The offline view has been invalidated");
  }
}

const DB_NAME = "flower.offline-views";
const LEASES = "leases";
const VIEWS = "views";
const CONFIRMATIONS = "confirmations";
const MAX_VIEWS = 64;
const MAX_LEASES = 512;
const TIMEOUT_MS = 5_000;

let connection: Promise<IDBDatabase> | undefined;
let openedV2 = false;

function discardAmbiguousScopes(store: IDBObjectStore) {
  // Examine only primary keys. Full snapshots may be several megabytes each.
  const scan = store.openKeyCursor();
  scan.onsuccess = () => {
    const cursor = scan.result;
    if (!cursor) return;
    const key = cursor.primaryKey;
    if (Array.isArray(key) && typeof key[0] === "string" && isLegacyOriginScope(key[0])) {
      store.delete(key);
    }
    cursor.continue();
  };
}

function open(): Promise<IDBDatabase> {
  if (connection) return connection;
  const opening = new Promise<IDBDatabase>((resolve, reject) => {
    const request = indexedDB.open(DB_NAME, 2);
    let abandoned = false;
    function fail(error: unknown) {
      abandoned = true;
      clearTimeout(timer);
      reject(error);
    }
    const timer = setTimeout(
      () => fail(new Error("Opening offline storage timed out")),
      TIMEOUT_MS,
    );
    request.onerror = () => fail(request.error);
    request.onblocked = () => fail(new Error("Opening offline storage is blocked"));
    request.onupgradeneeded = ({ oldVersion }) => {
      if (abandoned) {
        request.transaction?.abort();
        return;
      }
      const db = request.result;
      if (oldVersion === 0) {
        // Both stores are keyed by [scope, view]. Only the views store holds payloads.
        db.createObjectStore(LEASES);
        db.createObjectStore(VIEWS).createIndex(CONFIRMATIONS, "confirmedAt");
      } else if (request.transaction) {
        // Strip ambiguous origin-only entries and their write generations atomically.
        discardAmbiguousScopes(request.transaction.objectStore(LEASES));
        discardAmbiguousScopes(request.transaction.objectStore(VIEWS));
      }
    };
    request.onsuccess = () => {
      clearTimeout(timer);
      const db = request.result;
      if (abandoned) {
        db.close();
        return;
      }
      openedV2 = true;
      function disconnect() {
        db.close();
        if (connection === opening) {
          connection = undefined;
          openedV2 = false;
        }
      }
      db.onversionchange = disconnect;
      db.onclose = disconnect;
      resolve(db);
    };
  });
  connection = opening;
  void opening.catch(() => {
    if (connection === opening) connection = undefined;
  });
  return opening;
}

function result<T>(request: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}

// Work may await only IndexedDB requests inside this transaction. A successful
// request can still be rolled back, e.g. if the browser reports a quota failure.
async function transaction<T>(
  stores: string[],
  mode: IDBTransactionMode,
  work: (tx: IDBTransaction) => Promise<T>,
): Promise<T> {
  const db = await open();
  const tx = db.transaction(stores, mode);
  let timer: ReturnType<typeof setTimeout> | undefined;
  const done = new Promise<void>((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onabort = () => reject(tx.error ?? new Error("Offline storage transaction aborted"));
    timer = setTimeout(() => {
      try {
        tx.abort();
      } catch {
        // The transaction may already have committed.
      }
      reject(new Error("Offline storage transaction timed out"));
    }, TIMEOUT_MS);
  });
  try {
    const [value] = await Promise.all([work(tx), done]);
    return value;
  } catch (error) {
    try {
      tx.abort();
    } catch {
      // Already aborted or completed.
    }
    throw error;
  } finally {
    clearTimeout(timer);
  }
}

type Address = Pick<ViewLease, "scope" | "key">;

function address({ scope, key }: Address) {
  return [scope, key];
}

interface LeaseRecord {
  generation: string;
  // Only an identified history gives revisions a common ordering.
  history?: NonNullable<WatchSnapshot<unknown>["history"]>;
  revision?: bigint;
}

async function leaseRecord(tx: IDBTransaction, view: Address): Promise<LeaseRecord | undefined> {
  return result(tx.objectStore(LEASES).get(address(view)));
}

async function targetsCurrent(tx: IDBTransaction, target: EraseTarget) {
  if (!target.guard) return true;
  const record = await leaseRecord(tx, { scope: target.scope, key: target.guard.key });
  return record?.generation === target.guard.generation;
}

async function checkedRecord(tx: IDBTransaction, lease: ViewLease) {
  const record = await leaseRecord(tx, lease);
  if (!record || record.generation !== lease.generation) return undefined;
  for (const target of pendingErasures(lease.scope, lease.key)) {
    if (await targetsCurrent(tx, target)) return undefined;
  }
  return record;
}

async function matches(tx: IDBTransaction, lease: ViewLease) {
  return (await checkedRecord(tx, lease)) !== undefined;
}

async function requireCurrent(tx: IDBTransaction, lease: ViewLease) {
  const record = await checkedRecord(tx, lease);
  if (!record) throw new StaleView();
  return record;
}

function erase(tx: IDBTransaction, { scope, key }: EraseTarget) {
  // All string view keys sort below the empty array at the upper bound.
  const range =
    key === undefined ? IDBKeyRange.bound([scope], [scope, []], false, true) : [scope, key];
  tx.objectStore(LEASES).delete(range);
  tx.objectStore(VIEWS).delete(range);
}

async function replay(tx: IDBTransaction, pending: EraseTarget[]) {
  // Check all conditional generations before deleting any of them. A queued
  // view erase must not hide an earlier scope erase authorized by that view.
  const allowed = await Promise.all(pending.map((target) => targetsCurrent(tx, target)));
  pending.forEach((target, i) => {
    if (allowed[i]) erase(tx, target);
  });
}

async function invalidate(target: EraseTarget, stillCurrent = () => true): Promise<boolean> {
  const operation = transaction([LEASES, VIEWS], "readwrite", async (tx) => {
    // Wait until this transaction actually holds the lock before checking
    // an unleased caller's session (another tab may have invalidated it).
    await result(
      tx.objectStore(LEASES).getKey([target.scope, target.guard?.key ?? target.key ?? ""]),
    );
    const valid = await targetsCurrent(tx, target);
    const pending = pendingErasures(target.scope, target.key);
    if (pending.length) await replay(tx, pending);
    const removed = valid && stillCurrent();
    if (removed) erase(tx, target);
    return { removed, pending };
  });
  const outcome = await operation.catch(async (error: unknown) => {
    if (!stillCurrent()) return { removed: false, pending: [] };
    try {
      await rememberErasure(target, stillCurrent, openedV2);
    } catch (journalError) {
      throw new AggregateError(
        [error, journalError],
        "Offline erasure failed and could not be queued. Retry invalidation.",
      );
    }
    throw error; // The caller can only report completion after a physical erase.
  });
  if (outcome.pending.length) await finishErasures(outcome.pending);
  return outcome.removed;
}

function u64(value: unknown): value is bigint {
  return typeof value === "bigint" && value >= 0n && value <= 0xffff_ffff_ffff_ffffn;
}

function storedView<T>(record: StoredView<T> | undefined): StoredView<T> | undefined {
  if (!record) return undefined;
  const { snapshot, confirmedAt } = record;
  if (
    !Number.isSafeInteger(confirmedAt) ||
    confirmedAt < 0 ||
    confirmedAt > 8_640_000_000_000_000 ||
    !snapshot ||
    typeof snapshot !== "object" ||
    !Object.hasOwn(snapshot, "value")
  )
    return undefined;
  const { value, revision, id, reset, history } = snapshot;
  if (!u64(revision) || (id !== undefined && !u64(id)) || typeof reset !== "boolean")
    return undefined;
  if (history != null) {
    if (typeof history.group !== "string" || !history.group) return undefined;
    try {
      if (decimalCounter(history.incarnation) === "0") return undefined;
    } catch {
      return undefined;
    }
  }
  // Expose only the wire fields understood by this SDK, even for an entry
  // written by another version of the application in the same browser origin.
  return {
    confirmedAt,
    snapshot: {
      value,
      revision,
      reset,
      ...(id === undefined ? {} : { id }),
      ...(history === undefined
        ? {}
        : { history: history && { group: history.group, incarnation: history.incarnation } }),
    },
  };
}

export const offlineStore = {
  async claim(scope: string, key: string): Promise<ViewLease> {
    for (;;) {
      const outcome = await transaction([LEASES, VIEWS], "readwrite", async (tx) => {
        const leases = tx.objectStore(LEASES);
        const existing = await leaseRecord(tx, { scope, key });
        // Read the journal under the IDB lock. A claimant cannot get a new
        // generation until the committed erase has left the journal. If the
        // erasing tab crashes before cleanup, repeating it is safe.
        const pending = pendingErasures(scope, key);
        if (pending.length) {
          await replay(tx, pending);
          return { pending };
        }
        if (existing) return { generation: existing.generation };
        if ((await result(leases.count())) >= MAX_LEASES) {
          throw new Error("Offline view limit reached. Invalidate unused scopes to release space.");
        }
        const generation = crypto.getRandomValues(new Uint32Array(4)).join("-");
        await result(leases.add({ generation }, [scope, key]));
        return { generation };
      });
      if (outcome.pending === undefined) return { scope, key, generation: outcome.generation };
      // Remove only the intents this transaction observed, after commit.
      await finishErasures(outcome.pending);
    }
  },

  current(lease: ViewLease): Promise<boolean> {
    return transaction([LEASES], "readonly", (tx) => matches(tx, lease));
  },

  // Run a synchronous delivery while this read transaction still holds its
  // lock. A revocation in another tab cannot commit between check and callback.
  ifCurrent(lease: ViewLease, effect: () => void): Promise<boolean> {
    return transaction([LEASES], "readonly", async (tx) => {
      if (!(await matches(tx, lease))) return false;
      effect();
      return true;
    });
  },

  read<T>(lease: ViewLease): Promise<StoredView<T> | undefined> {
    return transaction([LEASES, VIEWS], "readonly", async (tx) => {
      await requireCurrent(tx, lease);
      const record: StoredView<T> | undefined = await result(
        tx.objectStore(VIEWS).get(address(lease)),
      );
      return storedView(record);
    });
  },

  save<T>(lease: ViewLease, view: StoredView<T>, resetBaseline = false): Promise<boolean> {
    return transaction([LEASES, VIEWS], "readwrite", async (tx) => {
      const previous = await requireCurrent(tx, lease);
      const { history, revision, reset } = view.snapshot;
      const sameHistory =
        history &&
        previous.history &&
        history.group === previous.history.group &&
        history.incarnation === previous.history.incarnation;
      if (
        !resetBaseline &&
        !reset &&
        sameHistory &&
        previous.revision !== undefined &&
        revision < previous.revision
      ) {
        return false;
      }
      const key = address(lease);
      // Keep just enough ordering metadata alongside the generation. Comparing
      // snapshots in different tabs never needs to clone the previous payload.
      if (history ? !sameHistory || revision !== previous.revision : previous.history) {
        const record: LeaseRecord = {
          generation: lease.generation,
          ...(history && { history, revision }),
        };
        tx.objectStore(LEASES).put(record, key);
      }
      const views = tx.objectStore(VIEWS);
      await result(views.put(view, key));
      if ((await result(views.count())) > MAX_VIEWS) {
        const [first, second] = await result(views.index(CONFIRMATIONS).getAllKeys(undefined, 2));
        if (first === undefined || second === undefined)
          throw new Error("Missing offline view confirmations");
        // A clock adjustment or a timestamp tie can make this very write the
        // oldest. Always keep it and evict the oldest other confirmed view.
        await result(views.delete(indexedDB.cmp(first, key) === 0 ? second : first));
      }
      return true;
    });
  },

  invalidateView(lease: ViewLease): Promise<boolean> {
    const { scope, key, generation } = lease;
    return invalidate({ scope, key, guard: { key, generation } });
  },

  invalidateScope(scope: string, lease?: ViewLease): Promise<boolean> {
    if (lease && lease.scope !== scope) return Promise.resolve(false);
    return invalidate({
      scope,
      ...(lease && { guard: { key: lease.key, generation: lease.generation } }),
    });
  },

  invalidateUnleased(
    scope: string,
    key: string | undefined,
    stillCurrent: () => boolean,
  ): Promise<boolean> {
    return invalidate({ scope, ...(key === undefined ? {} : { key }) }, stillCurrent);
  },
};
