import { markRevocation, revocationStamp } from "./offline-invalidation.js";

// While a tab is waiting for its scope lock, a revocation in another tab can
// overtake it. Keep a bounded history of erasures, identified by opaque digests
// of their addresses. A gap in that history requires a fresh subscription.
const historyKey = "flower.offline-admissions.v1";
const limit = 64;
const unlockedKey = "flower.offline-unlocked-revocation.v1";
type Erasure = [id: string, address: string];

function validErasure(value: unknown): value is Erasure {
  return (
    Array.isArray(value) &&
    value.length === 2 &&
    typeof value[0] === "string" &&
    /^[0-9a-f-]{36}$/.test(value[0]) &&
    typeof value[1] === "string" &&
    /^[0-9a-f]{64}$/.test(value[1])
  );
}

function history(): Erasure[] {
  const raw = window.localStorage.getItem(historyKey);
  if (raw === null) return [];
  const entries: unknown = JSON.parse(raw);
  if (
    !Array.isArray(entries) ||
    entries.length > limit ||
    !entries.every(validErasure) ||
    new Set(entries.map(([id]) => id)).size !== entries.length
  )
    throw new Error("Invalid offline admission history");
  return entries;
}

async function digest(scope: string, key?: string) {
  const bytes = new TextEncoder().encode(JSON.stringify([scope, key ?? null]));
  const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
  return Array.from(hash, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

export async function recordErasure(scope: string, key?: string) {
  try {
    const address = await digest(scope, key);
    // Different scope locks can be held concurrently. Serialize appends so one
    // erasure can never hide another. Only digests and random IDs go to disk.
    await navigator.locks.request(historyKey, { signal: AbortSignal.timeout(5_000) }, () => {
      const entries = history();
      if (entries.length === limit) entries.shift();
      entries.push([crypto.randomUUID(), address]);
      window.localStorage.setItem(historyKey, JSON.stringify(entries));
    });
  } catch {
    markRevocation(unlockedKey);
  }
}

export function captureAdmission() {
  const unlocked = revocationStamp(unlockedKey);
  if (unlocked === undefined) return;
  try {
    return { last: history().at(-1)?.[0], unlocked };
  } catch {
    // When the log cannot be read, use the origin-wide revocation stamp.
    return;
  }
}

type Admission = NonNullable<ReturnType<typeof captureAdmission>>;

export function stillCoordinated(admission: Admission): boolean {
  return admission.unlocked === revocationStamp(unlockedKey);
}

export async function canAdmit(admission: Admission, scope: string, key: string): Promise<boolean> {
  try {
    if (!stillCoordinated(admission)) return false;
    const entries = history();
    if (admission.last === entries.at(-1)?.[0]) return true;
    const last = entries.findIndex(([id]) => id === admission.last);
    if (last < 0 && (admission.last !== undefined || entries.length === limit)) return false;
    const [scopeAddress, viewAddress] = await Promise.all([digest(scope), digest(scope, key)]);
    return entries
      .slice(last + 1)
      .every(([, address]) => address !== scopeAddress && address !== viewAddress);
  } catch {
    return false;
  }
}

export async function withScopeLock<T>(
  scope: string,
  mode: LockMode,
  work: (locked: boolean) => Promise<T>,
): Promise<T> {
  let entered = false;
  try {
    const locks =
      typeof window !== "undefined" || typeof indexedDB !== "undefined"
        ? globalThis.navigator?.locks
        : undefined;
    if (locks) {
      return await locks.request(
        `flower.offline-admission.v1:${scope}`,
        { mode, signal: AbortSignal.timeout(5_000) },
        () => {
          entered = true;
          return work(true);
        },
      );
    }
  } catch (error) {
    // A user-held lock or restricted context must not block watching forever.
    // Once entered, a storage failure belongs to the operation, never rerun it.
    if (entered) throw error;
  }
  if (mode === "exclusive") markRevocation(unlockedKey);
  return work(false);
}
