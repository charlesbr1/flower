import { isLegacyOriginScope } from "./offline-key.js";

/** Durable fallback for a failed IndexedDB erase. Entries contain only local
 * view addresses and generation stamps; snapshot data stays in IndexedDB. */
export interface EraseTarget {
  scope: string;
  key?: string;
  guard?: { key: string; generation: string };
}

interface Intent extends EraseTarget {
  id: string;
}

const JOURNAL = "flower.offline-pending-erasures.v1";
const LIMIT = 64;

function nonempty(value: unknown): value is string {
  return typeof value === "string" && value.length > 0;
}

function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function validIntent(item: unknown): item is Intent {
  if (!record(item) || !nonempty(item.id) || !nonempty(item.scope)) return false;
  const { key, guard } = item;
  if (key !== undefined && !nonempty(key)) return false;
  return (
    guard === undefined ||
    (record(guard) &&
      nonempty(guard.key) &&
      nonempty(guard.generation) &&
      (key === undefined || guard.key === key))
  );
}

function read(storage: Storage): Intent[] {
  const value = storage.getItem(JOURNAL);
  if (value === null) return [];
  const intents: unknown = JSON.parse(value);
  if (
    !Array.isArray(intents) ||
    intents.length > LIMIT ||
    !intents.every(validIntent) ||
    new Set(intents.map((item) => item.id)).size !== intents.length
  )
    throw new Error("Invalid offline erasure journal");
  return intents;
}

export function pendingErasures(scope: string, key?: string): Intent[] {
  // The pending erase may have been recorded by another tab while IndexedDB
  // was down. An unreadable journal provides no evidence that a lease is safe.
  const storage = globalThis.localStorage;
  if (!storage) throw new Error("Offline erasure journal is unavailable");
  return read(storage).filter(
    (item) =>
      item.scope === scope && (key === undefined || item.key === undefined || item.key === key),
  );
}

// localStorage has no compare-and-swap. Serialize changes to the single
// bounded journal; normal IndexedDB operations never need a Web Lock.
async function update(openedV2: boolean, edit: (items: Intent[]) => Intent[]) {
  const locks = globalThis.navigator?.locks;
  if (!locks || !globalThis.localStorage)
    throw new Error("Durable offline erasure retry is unavailable");
  await locks.request(JOURNAL, { signal: AbortSignal.timeout(5_000) }, () => {
    const storage = globalThis.localStorage;
    const items = read(storage);
    // A v1 tab can still enqueue an origin-only erase after its connection
    // closes. Once v2 has removed those scopes, discard their obsolete intents
    // under the same lock as admission to the bounded journal.
    const live = openedV2 ? items.filter((item) => !isLegacyOriginScope(item.scope)) : items;
    const next = edit(live.length === items.length ? items : live);
    if (next === items) return;
    if (next.length) storage.setItem(JOURNAL, JSON.stringify(next));
    else storage.removeItem(JOURNAL);
  });
}

export function rememberErasure(
  target: EraseTarget,
  stillCurrent: () => boolean,
  openedV2: boolean,
) {
  return update(openedV2, (items) => {
    if (
      !stillCurrent() ||
      items.some(
        (item) =>
          item.scope === target.scope &&
          item.key === target.key &&
          item.guard?.key === target.guard?.key &&
          item.guard?.generation === target.guard?.generation,
      )
    )
      return items;
    if (items.length >= LIMIT) throw new Error("Offline erasure retry limit reached");
    return [...items, { ...target, id: crypto.getRandomValues(new Uint32Array(4)).join("-") }];
  });
}

export function finishErasures(done: Intent[]) {
  const ids = new Set(done.map((item) => item.id));
  return update(true, (items) => items.filter((item) => !ids.has(item.id)));
}
