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

function open(): Promise<IDBDatabase> {
  if (connection) return connection;
  const opening = new Promise<IDBDatabase>((resolve, reject) => {
    const request = indexedDB.open(DB_NAME, 1);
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
    request.onupgradeneeded = () => {
      if (abandoned) {
        request.transaction?.abort();
        return;
      }
      const db = request.result;
      // Both stores are keyed by [scope, view]. Only the views store holds payloads.
      db.createObjectStore(LEASES);
      db.createObjectStore(VIEWS).createIndex(CONFIRMATIONS, "confirmedAt");
    };
    request.onsuccess = () => {
      clearTimeout(timer);
      const db = request.result;
      if (abandoned) {
        db.close();
        return;
      }
      function disconnect() {
        db.close();
        if (connection === opening) connection = undefined;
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

async function matches(tx: IDBTransaction, lease: ViewLease) {
  return (await result(tx.objectStore(LEASES).get(address(lease)))) === lease.generation;
}

async function requireCurrent(tx: IDBTransaction, lease: ViewLease) {
  if (!(await matches(tx, lease))) throw new StaleView();
}

function usable<T>(record: StoredView<T> | undefined): record is StoredView<T> {
  const snapshot = record?.snapshot;
  if (!snapshot || !Number.isSafeInteger(record?.confirmedAt)) return false;
  const history = snapshot.history;
  return (
    Object.hasOwn(snapshot, "value") &&
    typeof snapshot.reset === "boolean" &&
    typeof snapshot.revision === "bigint" &&
    (snapshot.id === undefined || typeof snapshot.id === "bigint") &&
    (history == null ||
      (typeof history.group === "string" && typeof history.incarnation === "string"))
  );
}

export const offlineStore = {
  claim(scope: string, key: string): Promise<ViewLease> {
    return transaction([LEASES], "readwrite", async (tx) => {
      const leases = tx.objectStore(LEASES);
      const id = [scope, key];
      let generation: string | undefined = await result(leases.get(id));
      if (generation === undefined) {
        if ((await result(leases.count())) >= MAX_LEASES) {
          throw new Error("Offline view limit reached. Invalidate unused scopes to release space.");
        }
        generation = crypto.getRandomValues(new Uint32Array(4)).join("-");
        await result(leases.add(generation, id));
      }
      return { scope, key, generation };
    });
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
      return usable(record) ? record : undefined;
    });
  },

  save<T>(lease: ViewLease, view: StoredView<T>): Promise<void> {
    return transaction([LEASES, VIEWS], "readwrite", async (tx) => {
      await requireCurrent(tx, lease);
      const views = tx.objectStore(VIEWS);
      await result(views.put(view, address(lease)));
      if ((await result(views.count())) > MAX_VIEWS) {
        const oldest = await result(views.index(CONFIRMATIONS).openKeyCursor());
        if (oldest) await result(views.delete(oldest.primaryKey));
      }
    });
  },

  invalidateView(lease: ViewLease): Promise<boolean> {
    return transaction([LEASES, VIEWS], "readwrite", async (tx) => {
      if (!(await matches(tx, lease))) return false;
      const key = address(lease);
      tx.objectStore(LEASES).delete(key);
      tx.objectStore(VIEWS).delete(key);
      return true;
    });
  },

  invalidateScope(scope: string, lease?: ViewLease): Promise<boolean> {
    return transaction([LEASES, VIEWS], "readwrite", async (tx) => {
      if (lease && (lease.scope !== scope || !(await matches(tx, lease)))) return false;
      // IndexedDB string keys sort before array keys, including the empty array.
      const range = IDBKeyRange.bound([scope], [scope, []], false, true);
      tx.objectStore(LEASES).delete(range);
      tx.objectStore(VIEWS).delete(range);
      return true;
    });
  },
};
