import {
  type EraseTarget,
  finishErasures,
  pendingErasures,
  rememberErasure,
} from "./offline-erasure.js";
import { isLegacyNumericView, isLegacyOriginScope } from "./offline-key.js";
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
const MIGRATED_GUARDS = "migratedGuards";
const VIEWS = "views";
const CONFIRMATIONS = "confirmations";
const MAX_VIEWS = 64;
const MAX_LEASES = 512;
const TIMEOUT_MS = 5_000;

let connection: Promise<IDBDatabase> | undefined;
let openedCurrentSchema = false;

function discardAmbiguousViews(store: IDBObjectStore, witnesses: IDBObjectStore) {
  // Examine only primary keys. Full snapshots may be several megabytes each.
  const scan = store.openKeyCursor();
  scan.onsuccess = () => {
    const cursor = scan.result;
    if (!cursor) return;
    const key = cursor.primaryKey;
    if (Array.isArray(key) && typeof key[0] === "string" && typeof key[1] === "string") {
      const [scope, view] = key;
      if (isLegacyOriginScope(scope)) {
        store.delete(key);
      } else if (isLegacyNumericView(view)) {
        if (store.name === LEASES) {
          const lease = store.get(key);
          lease.onsuccess = () => {
            const generation = lease.result?.generation;
            if (typeof generation === "string" && generation) {
              // v2 tabs can queue a scope denial after this upgrade. Retain
              // only the generation, bounded by the old 512-lease limit.
              witnesses.put(true, [scope, generation]);
            }
          };
        }
        store.delete(key);
      }
    }
    cursor.continue();
  };
}

function open(): Promise<IDBDatabase> {
  if (connection) return connection;
  const opening = new Promise<IDBDatabase>((resolve, reject) => {
    const request = indexedDB.open(DB_NAME, 3);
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
      const witnesses = db.createObjectStore(MIGRATED_GUARDS);
      if (oldVersion === 0) {
        // Both stores are keyed by [scope, view]. Only the views store holds payloads.
        db.createObjectStore(LEASES);
        db.createObjectStore(VIEWS).createIndex(CONFIRMATIONS, "confirmedAt");
      } else if (request.transaction) {
        // Upgrading directly from v1 must perform both scoped migrations.
        discardAmbiguousViews(request.transaction.objectStore(LEASES), witnesses);
        discardAmbiguousViews(request.transaction.objectStore(VIEWS), witnesses);
      }
    };
    request.onsuccess = () => {
      clearTimeout(timer);
      const db = request.result;
      if (abandoned) {
        db.close();
        return;
      }
      openedCurrentSchema = true;
      function disconnect() {
        db.close();
        if (connection === opening) {
          connection = undefined;
          openedCurrentSchema = false;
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
  // A deferred scope denial can be guarded by a pre-upgrade numeric lease.
  const tx = db.transaction([...stores, MIGRATED_GUARDS], mode);
  let timer: ReturnType<typeof setTimeout> | undefined;
  const done = new Promise<void>((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onabort = () => reject(tx.error ?? new Error("Offline storage transaction aborted"));
    timer = setTimeout(() => {
      try {
        tx.abort();
      } catch {
        // A commit can win the timer race before its completion event runs.
        // Only the ensuing complete/abort event can tell us its outcome.
        return;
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
  // A denied view with an unreadable journal keeps only a witness for an
  // already-queued, conditional scope erase. It cannot authorize reads/writes.
  retired?: true;
  // null records an established history-less stream; only identified
  // histories give their revisions a common ordering.
  history?: WatchSnapshot<unknown>["history"];
  revision?: bigint;
}

async function leaseRecord(tx: IDBTransaction, view: Address): Promise<LeaseRecord | undefined> {
  const record: LeaseRecord | undefined = await result(tx.objectStore(LEASES).get(address(view)));
  return typeof record?.generation === "string" && record.generation.length ? record : undefined;
}

async function targetsCurrent(tx: IDBTransaction, target: EraseTarget) {
  if (!target.guard) return true;
  const record = await leaseRecord(tx, { scope: target.scope, key: target.guard.key });
  if (record?.generation === target.guard.generation) return true;
  if (target.key !== undefined || !isLegacyNumericView(target.guard.key)) return false;
  return (
    (await result(
      tx.objectStore(MIGRATED_GUARDS).getKey([target.scope, target.guard.generation]),
    )) !== undefined
  );
}

async function journalAllows(tx: IDBTransaction, lease: ViewLease, effect?: () => void) {
  let pending = pendingErasures(lease.scope, lease.key);
  while (pending.length) {
    for (const target of pending) {
      if (await targetsCurrent(tx, target)) return false;
    }
    // A tab unable to open IndexedDB can queue a logout while we await a
    // stale guard. Keep checking until every remaining intent was examined.
    const current = pendingErasures(lease.scope, lease.key);
    if (current.every((item) => pending.some((seen) => seen.id === item.id))) break;
    pending = current;
  }
  effect?.();
  return true;
}

async function checkedRecord(tx: IDBTransaction, lease: ViewLease, effect?: () => void) {
  const record = await leaseRecord(tx, lease);
  if (!record || record.retired || record.generation !== lease.generation) return undefined;
  return (await journalAllows(tx, lease, effect)) ? record : undefined;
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
  if (key === undefined) tx.objectStore(MIGRATED_GUARDS).delete(range);
}

async function replay(tx: IDBTransaction, pending: EraseTarget[]) {
  // Check all conditional generations before deleting any of them. A queued
  // view erase must not hide an earlier scope erase authorized by that view.
  const allowed = await Promise.all(pending.map((target) => targetsCurrent(tx, target)));
  pending.forEach((target, i) => {
    if (allowed[i]) erase(tx, target);
  });
}

type BeforeErase = (inTransaction: boolean) => void;

async function invalidate(
  target: EraseTarget,
  stillCurrent = () => true,
  beforeErase?: BeforeErase,
): Promise<boolean> {
  function notify(inTransaction: boolean) {
    beforeErase?.(inTransaction);
    beforeErase = undefined;
  }

  const operation = transaction([LEASES, VIEWS], "readwrite", async (tx) => {
    // Wait until this transaction actually holds the lock before checking
    // an unleased caller's session (another tab may have invalidated it).
    const issuer = await leaseRecord(tx, {
      scope: target.scope,
      key: target.guard?.key ?? target.key ?? "",
    });
    const valid =
      !target.guard || (!issuer?.retired && issuer?.generation === target.guard.generation);
    let pending: ReturnType<typeof pendingErasures> = [];
    let journalUnreadable = false;
    try {
      pending = pendingErasures(target.scope, target.key);
    } catch {
      journalUnreadable = true;
    }
    if (pending.length) await replay(tx, pending);
    const removed = valid && stillCurrent();
    if (removed) {
      notify(true);
      erase(tx, target);
      if (journalUnreadable && target.key !== undefined && issuer) {
        // The payload is gone. Preserve only the proof needed to replay a wider
        // outstanding erasure once Web Storage is accessible again.
        tx.objectStore(LEASES).put({ generation: issuer.generation, retired: true }, [
          target.scope,
          target.key,
        ]);
      }
    }
    return { removed, pending };
  });
  const outcome = await operation.catch(async (error: unknown) => {
    if (!stillCurrent()) return { removed: false, pending: [] };
    try {
      notify(false);
      await rememberErasure(target, stillCurrent, openedCurrentSchema);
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

async function evictionKey(views: IDBObjectStore, savedKey: string[], count: number) {
  const ordered = views.index(CONFIRMATIONS);
  if ((await result(ordered.count())) < count) {
    // An incompatible row with no indexable timestamp is not an eviction
    // candidate in the date index. Find it by primary key without loading values.
    const [all, dated] = await Promise.all([
      result(views.getAllKeys()),
      result(ordered.getAllKeys()),
    ]);
    return all.find(
      (key) =>
        indexedDB.cmp(key, savedKey) !== 0 &&
        !dated.some((other) => indexedDB.cmp(key, other) === 0),
    );
  }
  const [first, second] = await result(ordered.getAllKeys(undefined, 2));
  // A clock adjustment or a timestamp tie can make this very write the
  // oldest. Always keep it and evict the oldest other confirmed view.
  return first !== undefined && indexedDB.cmp(first, savedKey) === 0 ? second : first;
}

type SnapshotOrder = Pick<WatchSnapshot<unknown>, "history" | "revision" | "reset">;

function sameHistory(a: SnapshotOrder["history"], b: SnapshotOrder["history"]) {
  return a?.group === b?.group && a?.incarnation === b?.incarnation;
}

// Only a reset may switch subscriptions, including to/from a server without
// history metadata. Two unidentified revisions are incomparable.
export function superseded(
  snapshot: SnapshotOrder,
  previous: { history?: SnapshotOrder["history"]; revision?: bigint },
  resetBaseline = false,
): boolean {
  return (
    !snapshot.reset &&
    !resetBaseline &&
    previous.history !== undefined &&
    (!sameHistory(snapshot.history, previous.history) ||
      (!!snapshot.history &&
        previous.revision !== undefined &&
        snapshot.revision < previous.revision))
  );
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
        if (existing && !existing.retired) return { generation: existing.generation };
        const id = [scope, key];
        if (
          !existing &&
          (await result(leases.count())) >= MAX_LEASES &&
          (await result(leases.getKey(id))) === undefined
        ) {
          throw new Error("Offline view limit reached. Invalidate unused scopes to release space.");
        }
        const generation = crypto.getRandomValues(new Uint32Array(4)).join("-");
        // An orphaned payload (e.g. incompatible lease metadata) belongs to
        // a different generation even if the scope and view address match.
        tx.objectStore(VIEWS).delete(id);
        await result(leases.put({ generation }, id));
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
      return (await checkedRecord(tx, lease, effect)) !== undefined;
    });
  },

  read<T>(lease: ViewLease): Promise<StoredView<T> | undefined> {
    return transaction([LEASES, VIEWS], "readonly", async (tx) => {
      await requireCurrent(tx, lease);
      const record: StoredView<T> | undefined = await result(
        tx.objectStore(VIEWS).get(address(lease)),
      );
      if (!(await journalAllows(tx, lease))) throw new StaleView();
      return storedView(record);
    });
  },

  save<T>(lease: ViewLease, view: StoredView<T>, resetBaseline = false): Promise<boolean> {
    return transaction([LEASES, VIEWS], "readwrite", async (tx) => {
      const previous = await requireCurrent(tx, lease);
      const { history = null, revision, reset } = view.snapshot;
      const key = address(lease);
      const views = tx.objectStore(VIEWS);
      let baseline: Pick<LeaseRecord, "history" | "revision"> = previous;
      if (!reset && !resetBaseline && previous.history === undefined) {
        // Older leases did not always record a baseline. Recover it from the
        // full snapshot on the first ordinary write to such a view.
        const cached = storedView(await result(views.get(key)))?.snapshot;
        if (cached) baseline = { history: cached.history ?? null, revision: cached.revision };
      }
      if (superseded(view.snapshot, baseline, resetBaseline)) return false;
      if (
        previous.history === undefined ||
        !sameHistory(history, previous.history) ||
        (history && revision !== previous.revision)
      ) {
        const record: LeaseRecord = {
          generation: lease.generation,
          history,
          ...(history && { revision }),
        };
        tx.objectStore(LEASES).put(record, key);
      }
      await result(views.put(view, key));
      const count = await result(views.count());
      if (count > MAX_VIEWS) {
        const remove = await evictionKey(views, key, count);
        if (remove === undefined) throw new Error("Missing offline eviction candidate");
        await result(views.delete(remove));
      }
      // A fallback erase does not take this database lock. Abort the pending
      // payload and ordering updates together if it arrived during the write.
      if (!(await journalAllows(tx, lease))) throw new StaleView();
      return true;
    });
  },

  invalidateView(lease: ViewLease, beforeErase?: BeforeErase): Promise<boolean> {
    const { scope, key, generation } = lease;
    return invalidate({ scope, key, guard: { key, generation } }, undefined, beforeErase);
  },

  invalidateScope(scope: string, lease?: ViewLease, beforeErase?: BeforeErase): Promise<boolean> {
    if (lease && lease.scope !== scope) return Promise.resolve(false);
    return invalidate(
      {
        scope,
        ...(lease && { guard: { key: lease.key, generation: lease.generation } }),
      },
      undefined,
      beforeErase,
    );
  },

  invalidateUnleased(
    scope: string,
    key: string | undefined,
    stillCurrent: () => boolean,
    beforeErase?: BeforeErase,
  ): Promise<boolean> {
    return invalidate({ scope, ...(key === undefined ? {} : { key }) }, stillCurrent, beforeErase);
  },
};
