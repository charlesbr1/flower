import {
  type ActionDecision,
  isActionDecision,
  isRetryIdentity,
  isScopedKey,
  type RetryIdentity,
  usableIdentity,
} from "./action-protocol.js";
import { parseSortedJson } from "./json.js";
import { decimalCounter } from "./protocol.js";

/** Only data crossing this boundary may be written to the journal. */
export interface ActionInput {
  scope: string;
  id: string;
  alias: string;
  contract: string;
  argsJson: string;
  digest: string;
  precondition?: string;
  intentId?: string;
  orderKey?: string;
}

export type ActionStatus =
  | "queued"
  | "sending"
  | "retry"
  | "auth"
  | "confirmed"
  | "rejected"
  | "verify"
  | "blocked"
  | "retired"
  | "cancelled";

export interface StoredAction extends ActionInput {
  version: number;
  birth: string;
  sequence: number;
  generation: number;
  source?: RetryIdentity;
  key?: string;
  attempts: number;
  uncertainBeforeSend?: boolean;
  neverSentBeforeSend?: true;
  nextAt?: number;
  status: ActionStatus;
  certainty: "never-sent" | "not-executed" | "unknown" | "decided";
  reason: string;
  receipt?: ActionDecision;
  proof?: string;
}

export interface ActionPageOptions {
  after?: number;
  limit?: number;
}

export const actionLimits = {
  entries: 4096,
  bytes: 32 * 1024 * 1024,
  page: 100,
  dispatches: 4,
} as const;

const DATABASE = "flower.offline-actions";
const SCHEMA_VERSION = 2;
const RECORDS = "records";
const META = "scopes";
const states = [
  "queued",
  "sending",
  "retry",
  "auth",
  "confirmed",
  "rejected",
  "verify",
  "blocked",
  "retired",
  "cancelled",
];
const certainties = ["never-sent", "not-executed", "unknown", "decided"];

type Guard = () => boolean;
const allowed = () => true;
function guard(current: Guard) {
  if (!current()) throw new Error("Action session changed");
}

interface Envelope {
  scope: string;
  id: string;
  sequence: number;
  intentId?: string;
  /** Present only while this row blocks later actions in its lane. */
  lane?: string;
  /** Present only for runnable heads. An expired sending lease is runnable. */
  due?: number;
  data: StoredAction;
  checksum: number;
  bytes: number;
  /** Capacity for binding a key, claiming, blocking and retiring this particular row. */
  reserved?: number;
  header?: string;
  quarantined?: true;
}

export interface ActionGate {
  reason: string;
  nextAt: number;
  failures: number;
  /** A shorter server floor which survives an early credential refresh. */
  retryAfterUntil?: number;
}

export interface ScopeProbe {
  generation: string;
  identity?: RetryIdentity;
  gate?: ActionGate;
}

interface DispatchLease {
  id: string;
  birth: string;
  generation: number;
  until: number;
}

interface Scope {
  generation?: string;
  dispatches?: DispatchLease[];
  gate?: ActionGate;
  count: number;
  bytes: number;
  last: number;
  identity?: RetryIdentity;
}

let connection: Promise<IDBDatabase> | undefined;
function open(): Promise<IDBDatabase> {
  if (connection) return connection;
  const opening = new Promise<IDBDatabase>((resolve, reject) => {
    const req = indexedDB.open(DATABASE, SCHEMA_VERSION);
    let abandoned = false;
    const fail = () => {
      abandoned = true;
      clearTimeout(timer);
      reject(new Error("Cannot open the offline action journal"));
    };
    const timer = setTimeout(fail, 5_000);
    req.onerror = req.onblocked = fail;
    req.onupgradeneeded = ({ oldVersion }) => {
      if (abandoned) {
        req.transaction?.abort();
        return;
      }
      // Version 2 changes atomic gate/claim semantics. Keep all v1 records and
      // close older writers before they can clear a newer server hold.
      if (oldVersion === 1) return;
      const db = req.result;
      const records = db.createObjectStore(RECORDS, { keyPath: ["scope", "id"] });
      records.createIndex("page", ["scope", "sequence"], { unique: true });
      records.createIndex("intent", ["scope", "intentId"], { unique: true });
      records.createIndex("lane", ["scope", "lane", "sequence"]);
      records.createIndex("status", ["scope", "data.status", "sequence"]);
      records.createIndex("due", ["scope", "due", "sequence"]);
      db.createObjectStore(META);
    };
    req.onsuccess = () => {
      clearTimeout(timer);
      const db = req.result;
      if (abandoned) {
        db.close();
        return;
      }
      db.onversionchange = db.onclose = () => {
        if (connection === opening) connection = undefined;
        db.close();
      };
      resolve(db);
    };
  });
  connection = opening;
  void opening.catch(() => {
    if (connection === opening) connection = undefined;
  });
  return opening;
}

function read<T>(req: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(new Error("Action journal request failed"));
  });
}

async function transaction<T>(
  mode: IDBTransactionMode,
  work: (tx: IDBTransaction) => Promise<T>,
): Promise<T> {
  const db = await open();
  const tx = db.transaction(
    [META, RECORDS],
    mode,
    mode === "readwrite" ? { durability: "strict" } : {},
  );
  const done = new Promise<void>((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onabort = () => reject(new Error("Action journal transaction aborted"));
  });
  // An individual put can succeed even if quota/disk failure aborts the commit.
  try {
    const [value] = await Promise.all([work(tx), done]);
    return value;
  } catch (error) {
    try {
      tx.abort();
    } catch {
      /* Already settled. */
    }
    throw error;
  }
}

function uint(n: unknown): n is number {
  return typeof n === "number" && Number.isSafeInteger(n) && n >= 0;
}
function name(s: unknown): s is string {
  return typeof s === "string" && s.length > 0;
}

function validGate(gate: ActionGate) {
  return (
    gate &&
    name(gate.reason) &&
    uint(gate.nextAt) &&
    uint(gate.failures) &&
    (gate.retryAfterUntil === undefined ||
      (uint(gate.retryAfterUntil) && gate.retryAfterUntil <= gate.nextAt))
  );
}

function hardDeadline(gate: ActionGate) {
  return gate.reason === "retry_after" ? gate.nextAt : (gate.retryAfterUntil ?? 0);
}

function mergeGate(
  previous: ActionGate | undefined,
  incoming: ActionGate,
  now: number,
): ActionGate {
  if (!previous || previous.nextAt <= now) return incoming;
  const winner = previous.nextAt >= incoming.nextAt ? previous : incoming;
  const hard = Math.max(hardDeadline(previous), hardDeadline(incoming));
  if (hard <= now) return winner;
  if (hard === winner.nextAt)
    return { reason: "retry_after", nextAt: hard, failures: winner.failures };
  return { ...winner, retryAfterUntil: hard };
}

async function meta(tx: IDBTransaction, scope: string): Promise<Scope> {
  const m = await read(tx.objectStore(META).get(scope));
  if (m === undefined) {
    // Missing accounting/identity evidence must never make an existing scope look fresh.
    if (await read(tx.objectStore(RECORDS).getKey(range([scope]))))
      throw new Error("Missing action journal metadata");
    return { count: 0, bytes: 0, last: 0 };
  }
  if (
    !m ||
    typeof m !== "object" ||
    (m.generation !== undefined && !name(m.generation)) ||
    (m.dispatches !== undefined &&
      (!Array.isArray(m.dispatches) ||
        m.dispatches.length > actionLimits.dispatches ||
        !m.dispatches.every(
          (l: DispatchLease) =>
            l && name(l.id) && name(l.birth) && uint(l.generation) && uint(l.until),
        ))) ||
    (m.gate !== undefined && !validGate(m.gate)) ||
    !uint(m.last) ||
    !uint(m.bytes) ||
    !uint(m.count) ||
    m.last < m.count ||
    (m.identity !== undefined && (!isRetryIdentity(m.identity) || !usableIdentity(m.identity)))
  ) {
    throw new Error("Invalid action journal metadata");
  }
  return m;
}

function range(prefix: (string | number)[]) {
  return IDBKeyRange.bound(prefix, [...prefix, []], false, true);
}

function terminal(r: StoredAction) {
  return (
    r.status === "confirmed" ||
    r.status === "rejected" ||
    r.status === "cancelled" ||
    r.status === "retired"
  );
}

function dueAt(r: StoredAction) {
  if (r.status === "queued") return r.nextAt ?? 0;
  if (r.status === "retry" || r.status === "sending" || r.status === "auth") return r.nextAt;
  return undefined;
}

function validInput(r: ActionInput) {
  if (
    ![r.scope, r.id, r.alias, r.contract].every(name) ||
    typeof r.digest !== "string" ||
    !/^[0-9a-f]{64}$/.test(r.digest) ||
    typeof r.argsJson !== "string" ||
    (r.intentId !== undefined && !name(r.intentId)) ||
    (r.orderKey !== undefined && !name(r.orderKey))
  )
    return false;
  try {
    if (r.precondition !== undefined) decimalCounter(r.precondition);
    JSON.parse(r.argsJson);
    return true;
  } catch {
    return false;
  }
}

function valid(r: StoredAction) {
  if (
    r.version !== 1 ||
    !validInput(r) ||
    !name(r.birth) ||
    !uint(r.sequence) ||
    !r.sequence ||
    !uint(r.generation) ||
    !r.generation ||
    !uint(r.attempts) ||
    !name(r.reason) ||
    !states.includes(r.status) ||
    !certainties.includes(r.certainty) ||
    (r.nextAt !== undefined && !uint(r.nextAt)) ||
    (r.proof !== undefined && !name(r.proof)) ||
    (r.receipt !== undefined && !isActionDecision(r.receipt)) ||
    (r.source !== undefined && (!isRetryIdentity(r.source) || !usableIdentity(r.source)))
  )
    return false;
  if (
    r.key !== undefined &&
    (!r.source ||
      !isScopedKey(r.key) ||
      r.key !== `f1:${r.source.incarnation}:${r.source.epoch}:${r.digest}`)
  )
    return false;
  if (
    (r.certainty === "unknown" || r.certainty === "not-executed" || r.status === "sending") &&
    !r.key
  )
    return false;
  if (
    r.status === "sending" &&
    (r.certainty !== "unknown" ||
      r.nextAt === undefined ||
      typeof r.uncertainBeforeSend !== "boolean")
  )
    return false;
  if (
    r.neverSentBeforeSend !== undefined &&
    (r.status !== "sending" || r.neverSentBeforeSend !== true || r.uncertainBeforeSend !== false)
  )
    return false;
  if (r.status !== "sending" && r.uncertainBeforeSend !== undefined) return false;
  if (r.status === "queued" && r.certainty !== "never-sent") return false;
  if (r.status === "verify" && r.certainty !== "unknown") return false;
  if (r.status === "cancelled" && r.certainty !== "never-sent") return false;
  if (r.status === "retired" && r.certainty !== "not-executed") return false;
  if (r.status === "confirmed" || r.status === "rejected")
    return (
      r.certainty === "decided" &&
      r.key !== undefined &&
      r.receipt?.state === r.status &&
      (r.receipt.metadata !== undefined || !!r.proof)
    );
  return r.certainty !== "decided" && r.receipt === undefined && r.proof === undefined;
}

// Accidental corruption protection, not an authentication boundary. JSON produced by
// the application cannot contain BigInt; the internal metadata can. Check all fields,
// including the uncertainty marker (losing it could make a replay unsafe).
function fingerprint(r: StoredAction) {
  const json = JSON.stringify(r, (_, v) => (typeof v === "bigint" ? `#bigint:${v}` : v));
  const bytes = new TextEncoder().encode(json);
  let hash = 0x811c9dc5;
  for (const byte of bytes) hash = Math.imul(hash ^ byte, 0x01000193);
  return { bytes: bytes.length, checksum: hash >>> 0 };
}

function pack(r: StoredAction, head: boolean): Envelope {
  const due = dueAt(r);
  return {
    scope: r.scope,
    id: r.id,
    sequence: r.sequence,
    data: r,
    ...fingerprint(r),
    ...(r.intentId === undefined ? {} : { intentId: r.intentId }),
    ...(terminal(r) || !r.orderKey ? {} : { lane: r.orderKey }),
    ...(head && due !== undefined ? { due } : {}),
  };
}

// The optional stamp makes accidental loss of an index field visible on read.
// Rows written before the stamp still carry their checked data and stable keys.
function header(e: Envelope) {
  return JSON.stringify([e.checksum, e.due ?? null, e.reserved ?? null]);
}

function seal(e: Envelope) {
  e.header = header(e);
  return e;
}

// Read unrecognized formats only through their stable address. Do not expose
// unknown payloads, persist a guessed conversion or manufacture a new command.
function unpack(e: Envelope): StoredAction {
  try {
    const r = e.data;
    if (
      r &&
      e.quarantined === undefined &&
      (e.header === undefined || e.header === header(e)) &&
      (e.reserved === undefined || uint(e.reserved)) &&
      (e.due === undefined ? !!r.orderKey || dueAt(r) === undefined : e.due === dueAt(r)) &&
      e.scope === r.scope &&
      e.id === r.id &&
      e.sequence === r.sequence &&
      e.intentId === r.intentId &&
      e.lane === (terminal(r) ? undefined : r.orderKey) &&
      valid(r)
    ) {
      const expected = fingerprint(r);
      if (e.bytes === expected.bytes && e.checksum === expected.checksum) return r;
    }
  } catch {
    /* Unknown or malformed data is inspectable by opaque address. */
  }
  return {
    scope: name(e.scope) ? e.scope : "",
    id: name(e.id) ? e.id : "",
    sequence: uint(e.sequence) ? e.sequence : 0,
    version: 0,
    generation: 0,
    birth: "",
    contract: "",
    alias: "",
    argsJson: "null",
    digest: "",
    attempts: 0,
    status: "blocked",
    certainty: "unknown",
    reason: "unreadable-envelope",
  };
}

function charge(e: Envelope) {
  return Math.max(e.bytes, e.reserved ?? 0);
}

function checkLimit(m: Scope) {
  if (!uint(m.count) || !uint(m.bytes)) throw new Error("Invalid action journal accounting");
  if (m.count > actionLimits.entries || m.bytes > actionLimits.bytes)
    throw new Error("Action journal limit reached");
}

function canonicalArgs(wire: string) {
  // Compare across runtimes, including older browsers reopening raw numeric
  // tokens written by a newer browser. Tag strings (including keys) and encode
  // numbers as text before parsing, so even 2^53 and 2^53+1 stay distinct.
  const tagged = wire.replace(/"(?:[^"\\]|\\.)*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g, (token) =>
    token[0] === '"' ? `"s${token.slice(1)}` : `"n${token}"`,
  );
  return JSON.stringify(parseSortedJson(tagged));
}

function sameContent(a: ActionInput, b: ActionInput, compareObjects = false) {
  // The gesture ID (and therefore its digest) can differ for repeated enqueue
  // with an application-supplied idempotency key.
  return (
    a.scope === b.scope &&
    a.alias === b.alias &&
    a.contract === b.contract &&
    (a.argsJson === b.argsJson ||
      (compareObjects && canonicalArgs(a.argsJson) === canonicalArgs(b.argsJson))) &&
    a.orderKey === b.orderKey &&
    a.precondition === b.precondition
  );
}

function size(limit: number) {
  if (!uint(limit) || !limit || limit > actionLimits.page)
    throw new RangeError("Invalid action page size");
  return limit;
}

export const actionStore = {
  async enqueue(input: ActionInput, current: Guard = allowed): Promise<StoredAction> {
    if (!validInput(input)) throw new TypeError("Invalid action intent");
    return transaction("readwrite", async (tx) => {
      const records = tx.objectStore(RECORDS);
      const m = await meta(tx, input.scope);
      if (input.intentId !== undefined) {
        const previous = await read(records.index("intent").get([input.scope, input.intentId]));
        if (previous) {
          const existing = unpack(previous);
          guard(current);
          if (!existing.version || !sameContent(existing, input, true))
            throw new Error("Action intent ID conflict");
          return existing;
        }
      }
      const r: StoredAction = {
        ...input,
        version: 1,
        generation: 1,
        birth: crypto.randomUUID(),
        sequence: m.last + 1,
        ...(m.identity === undefined ? {} : { source: m.identity }),
        attempts: 0,
        status: "queued",
        certainty: "never-sent",
        reason: m.identity ? "recorded" : "awaiting-retry-identity",
      };
      if (!uint(r.sequence)) throw new Error("Action sequence exhausted");
      const head =
        !r.orderKey || !(await read(records.index("lane").getKey(range([r.scope, r.orderKey]))));
      const e = pack(r, head);
      // Another row's large receipt cannot consume the space needed for this
      // gesture's ordinary lifecycle (in particular, cancellation at the cap).
      e.reserved = e.bytes + 1024;
      m.count++;
      m.bytes += charge(e);
      m.last = r.sequence;
      checkLimit(m);
      guard(current);
      records.add(seal(e));
      tx.objectStore(META).put(m, r.scope);
      return r;
    });
  },

  get(scope: string, id: string): Promise<StoredAction | undefined> {
    return transaction("readonly", async (tx) => {
      const e = await read(tx.objectStore(RECORDS).get([scope, id]));
      return e ? unpack(e) : undefined;
    });
  },

  page(
    scope: string,
    { after = 0, limit = 32 }: ActionPageOptions = {},
  ): Promise<{ items: StoredAction[]; next?: number }> {
    if (!uint(after)) throw new RangeError("Invalid action page cursor");
    return transaction("readonly", async (tx) => {
      const index = tx.objectStore(RECORDS).index("page");
      const envelopes: Envelope[] = await read(
        index.getAll(IDBKeyRange.bound([scope, after], [scope, []], true, true), size(limit) + 1),
      );
      const more = envelopes.length > limit;
      if (more) envelopes.pop();
      const items = envelopes.map(unpack);
      const last = items.at(-1);
      return more && last ? { items, next: last.sequence } : { items };
    });
  },

  head(scope: string, orderKey: string): Promise<StoredAction | undefined> {
    return transaction("readonly", async (tx) => {
      const first: Envelope | undefined = await read(
        tx
          .objectStore(RECORDS)
          .index("lane")
          .get(range([scope, orderKey])),
      );
      return first ? unpack(first) : undefined;
    });
  },

  due(scope: string, now: number, limit: number): Promise<StoredAction[]> {
    return transaction("readwrite", async (tx) => {
      const records = tx.objectStore(RECORDS);
      const rows: Envelope[] = await read(
        records.index("due").getAll(IDBKeyRange.bound([scope], [scope, now, []]), size(limit)),
      );
      const ready: StoredAction[] = [];
      for (const e of rows) {
        const r = unpack(e);
        if (r.version && e.due === dueAt(r)) ready.push(r);
        else {
          // Quarantine an unreadable head without altering its contents or
          // releasing its lane. Independent sequences remain reachable.
          delete e.due;
          // Removing the bad index field alone could make a damaged lane head
          // look like a healthy unscheduled follower on subsequent reads.
          e.quarantined = true;
          records.put(e);
        }
      }
      return ready;
    });
  },

  /** A stale generation cannot commit, including after explicit erase/recreation. */
  update(
    snapshot: StoredAction,
    edit: (r: StoredAction) => StoredAction | undefined,
    current: Guard = allowed,
    gate?: ActionGate,
  ): Promise<StoredAction | undefined> {
    if (gate !== undefined && !validGate(gate)) throw new Error("Invalid action queue gate");
    return transaction("readwrite", async (tx) => {
      const records = tx.objectStore(RECORDS);
      const e: Envelope | undefined = await read(records.get([snapshot.scope, snapshot.id]));
      if (!e) return undefined;
      const r = unpack(e);
      if (
        !r.version ||
        r.birth !== snapshot.birth ||
        r.generation !== snapshot.generation ||
        terminal(r)
      )
        return undefined;
      const proposed = edit(structuredClone(r));
      if (!proposed) return undefined;
      const next = { ...proposed, generation: r.generation + 1 };
      if (next.status === "retired" && (r.status !== "blocked" || r.certainty !== "not-executed"))
        throw new Error("Cannot retire an undecided action");
      if (next.status === "sending") {
        next.uncertainBeforeSend = r.certainty === "unknown";
        if (r.certainty === "never-sent") next.neverSentBeforeSend = true;
        else delete next.neverSentBeforeSend;
        if (e.due === undefined || e.due > Date.now()) return undefined;
      } else {
        const earlierUnknown =
          r.status === "sending" ? r.uncertainBeforeSend : r.certainty === "unknown";
        if (earlierUnknown && next.certainty !== "decided" && next.certainty !== "unknown")
          throw new Error("Cannot erase an earlier uncertain dispatch");
        if (
          next.certainty === "never-sent" &&
          r.certainty !== "never-sent" &&
          !(r.status === "sending" && r.neverSentBeforeSend === true)
        )
          throw new Error("Cannot erase an earlier dispatch");
        delete next.uncertainBeforeSend;
        delete next.neverSentBeforeSend;
      }
      if (
        !valid(next) ||
        !sameContent(r, next) ||
        next.id !== r.id ||
        next.intentId !== r.intentId ||
        next.digest !== r.digest ||
        next.sequence !== r.sequence ||
        next.birth !== r.birth ||
        (r.key !== undefined && r.key !== next.key)
      )
        throw new Error("Invalid transition of durable action");
      const lane = r.orderKey && range([r.scope, r.orderKey]);
      const first: Envelope | undefined = lane
        ? await read(records.index("lane").get(lane))
        : undefined;
      const head = !lane || first?.id === r.id;
      if (next.status === "sending" && !head) return undefined;
      const replacement = pack(next, head);
      if (e.reserved !== undefined) replacement.reserved = e.reserved;
      const m = await meta(tx, r.scope);
      // Keep at most four live claims even if many tabs fetched the same due
      // page before any of them took the write lock. Expired claims free slots
      // without changing their rows' uncertainty or permitting stale completion.
      const now = Date.now();
      const leases = (m.dispatches ?? []).filter(
        (l) =>
          l.until > now && !(l.id === r.id && l.birth === r.birth && l.generation === r.generation),
      );
      if (next.status === "sending" && next.nextAt !== undefined) {
        // A peer may have received Retry-After after this worker read its batch.
        if ((m.gate && m.gate.nextAt > now) || leases.length >= actionLimits.dispatches)
          return undefined;
        leases.push({
          id: next.id,
          birth: next.birth,
          generation: next.generation,
          until: next.nextAt,
        });
      }
      if (leases.length) m.dispatches = leases;
      else delete m.dispatches;
      if (!m.count || m.bytes < charge(e)) throw new Error("Invalid action journal accounting");
      m.bytes += charge(replacement) - charge(e);
      // The next claimant sees any server hold in the same commit that frees the slot.
      if (gate !== undefined) m.gate = mergeGate(m.gate, gate, now);
      checkLimit(m);
      guard(current);
      records.put(seal(replacement));
      tx.objectStore(META).put(m, r.scope);
      if (head && lane && terminal(next)) {
        const successor: Envelope | undefined = await read(records.index("lane").get(lane));
        if (successor) {
          const action = unpack(successor);
          const due = dueAt(action);
          guard(current);
          if (action.version && due !== undefined) records.put(seal({ ...successor, due }));
        }
      }
      return next;
    });
  },

  authPage(
    scope: string,
    limit: number,
    after = 0,
  ): Promise<{ items: StoredAction[]; next?: number }> {
    if (!uint(after)) throw new RangeError("Invalid action page cursor");
    return transaction("readonly", async (tx) => {
      const byStatus = tx.objectStore(RECORDS).index("status");
      const rows: Envelope[] = await read(
        byStatus.getAll(
          IDBKeyRange.bound([scope, "auth", after], [scope, "auth", []], true, true),
          size(limit) + 1,
        ),
      );
      const more = rows.length > limit;
      if (more) rows.pop();
      // Advance over the index records read, including unsupported envelopes.
      // Filtering first can permanently hide unrelated actions behind a damaged row.
      const last = rows.at(-1);
      const items = rows.map(unpack).filter((r) => r.version && r.status === "auth");
      return more && last ? { items, next: last.sequence } : { items };
    });
  },

  nextDue(scope: string): Promise<number | undefined> {
    return transaction("readonly", async (tx) => {
      const cursor = await read(
        tx
          .objectStore(RECORDS)
          .index("due")
          .openKeyCursor(range([scope])),
      );
      return cursor ? (cursor.key as [string, number, number])[1] : undefined;
    });
  },

  probeScope(scope: string, current: Guard = allowed): Promise<ScopeProbe> {
    return transaction("readwrite", async (tx) => {
      const m = await meta(tx, scope);
      guard(current);
      if (!m.generation) {
        m.generation = crypto.randomUUID();
        tx.objectStore(META).put(m, scope);
      }
      return {
        generation: m.generation,
        ...(m.identity && { identity: m.identity }),
        ...(m.gate && { gate: m.gate }),
      };
    });
  },

  gate(scope: string): Promise<ActionGate | undefined> {
    return transaction("readonly", async (tx) => (await meta(tx, scope)).gate);
  },

  setGate(
    scope: string,
    gate: ActionGate | undefined,
    current: Guard = allowed,
    expected?: ActionGate,
    scopeGeneration?: string,
  ): Promise<void> {
    if (gate !== undefined && !validGate(gate)) throw new Error("Invalid action queue gate");
    return transaction("readwrite", async (tx) => {
      const m = await meta(tx, scope);
      guard(current);
      if (scopeGeneration !== undefined && scopeGeneration !== m.generation) return;
      const previous = m.gate;
      if (gate === undefined) {
        // A successful probe or token rotation may clear only the hold it read.
        // Another tab can have received a longer Retry-After while it was waiting.
        if (
          !expected ||
          !previous ||
          previous.reason !== expected.reason ||
          previous.nextAt !== expected.nextAt ||
          previous.failures !== expected.failures ||
          previous.retryAfterUntil !== expected.retryAfterUntil
        )
          return;
        const hard = hardDeadline(previous);
        if (hard > Date.now())
          m.gate = { reason: "retry_after", nextAt: hard, failures: previous.failures };
        else delete m.gate;
      } else m.gate = mergeGate(previous, gate, Date.now());
      tx.objectStore(META).put(m, scope);
    });
  },

  identity(scope: string): Promise<RetryIdentity | undefined> {
    return transaction("readonly", async (tx) => (await meta(tx, scope)).identity);
  },

  remember(
    scope: string,
    identity: RetryIdentity,
    current: Guard = allowed,
    probe?: ScopeProbe,
  ): Promise<boolean> {
    if (!isRetryIdentity(identity) || !usableIdentity(identity))
      throw new Error("Retry identity is uninitialized");
    return transaction("readwrite", async (tx) => {
      const m = await meta(tx, scope);
      guard(current);
      if (probe && m.generation !== probe.generation) return false;
      const previous = m.identity;
      if (previous?.incarnation === identity.incarnation) {
        if (
          BigInt(identity.epoch) < BigInt(previous.epoch) ||
          BigInt(identity.minEpoch) < BigInt(previous.minEpoch)
        )
          return false;
      } else if (probe && previous?.incarnation !== probe.identity?.incarnation) {
        // A conflicting history was learned while this GET was in flight.
        // Another probe observes it before making a fresh decision.
        return false;
      }
      tx.objectStore(META).put({ ...m, identity }, scope);
      return true;
    });
  },

  forget(scope: string, id: string, current: Guard = allowed): Promise<boolean> {
    return transaction("readwrite", async (tx) => {
      const records = tx.objectStore(RECORDS);
      const e: Envelope | undefined = await read(records.get([scope, id]));
      if (!e || !terminal(unpack(e))) return false;
      const m = await meta(tx, scope);
      guard(current);
      if (!m.count || m.bytes < charge(e)) throw new Error("Invalid action journal accounting");
      records.delete([scope, id]);
      tx.objectStore(META).put({ ...m, count: m.count - 1, bytes: m.bytes - charge(e) }, scope);
      return true;
    });
  },

  purge(scope: string, current: Guard = allowed): Promise<void> {
    return transaction("readwrite", async (tx) => {
      const scopes = tx.objectStore(META);
      // Wait until we hold the write lock before consulting the active identity.
      await read(scopes.getKey(scope));
      guard(current);
      tx.objectStore(RECORDS).delete(range([scope]));
      scopes.delete(scope);
    });
  },
};
