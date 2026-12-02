// Optional entry point. The ordinary client never imports the journal or starts a worker.
import {
  type ActionDecision,
  actionBody,
  classifyReply,
  decodeRetryIdentity,
  freezeArgs,
  intentDigest,
  networkFailure,
  type RetryIdentity,
  scopedKey,
  usableIdentity,
} from "./action-protocol.js";
import { type ActionGate, actionStore, type StoredAction } from "./action-store.js";
import type { Alias, Args, Contract } from "./client.js";
import { normalizeEndpoint } from "./endpoint.js";
import type { Json } from "./json.js";
import { type OfflineScope, scopeKey } from "./offline-key.js";
import type { CallMetadata } from "./protocol.js";

export interface ActionSession extends OfflineScope {
  /** Omit while signed in locally but unable to authenticate with Flower. */
  credentials?: Json;
}

export interface ActionQueueOptions<M extends Contract<M>> {
  endpoint: string | URL;
  db: string;
  module: string;
  contract: string;
  /** Return one coherent account, tenant and credential snapshot synchronously. */
  session(): ActionSession | undefined;
  /** Abort synchronously on logout, deployment or account switch. */
  signal?: AbortSignal;
  fetch?: typeof globalThis.fetch;
  onError?(code: "action_storage_unavailable" | "action_observer_failed"): void;
  decoders?: { [K in keyof M]?: (value: unknown) => M[K]["result"] };
}

export interface EnqueueOptions {
  intentId?: string;
  orderKey?: string;
  expectedRevision?: bigint;
}

type DeclaredCode<E> = E extends { code: infer Code extends string } ? Code : string;
export interface ActionRefusal<E> {
  code: string;
  message: string;
  details?: Json;
  declared(...codes: DeclaredCode<E>[]): E | undefined;
}

export type ActionReceipt<T, E> = {
  reason: string;
  metadata?: CallMetadata;
} & ({ state: "confirmed"; value: T } | { state: "rejected"; refusal: ActionRefusal<E> });

export interface ActionSnapshot<K extends string, T, E> {
  readonly id: string;
  readonly intentId?: string;
  readonly alias: K;
  readonly contract: string;
  readonly argsJson?: string;
  readonly requestId?: string;
  readonly expectedRevision?: bigint;
  readonly generation: number;
  readonly sequence: number;
  readonly status: StoredAction["status"];
  readonly certainty: StoredAction["certainty"];
  readonly reason: string;
  readonly attempts: number;
  readonly nextAt?: number;
  readonly proof?: string;
  readonly receipt?: ActionReceipt<T, E>;
  readonly metadata?: CallMetadata;
}
type Snapshot<M extends Contract<M>, K extends Alias<M>> = ActionSnapshot<
  K,
  M[K]["result"],
  M[K]["errors"]
>;
type Listed<M extends Contract<M>> = { [K in Alias<M>]: Snapshot<M, K> }[Alias<M>];
export interface ActionPageOptions {
  after?: number;
  limit?: number;
}
interface ActionPage<M extends Contract<M>> {
  items: Listed<M>[];
  next?: number;
}

export type ActionEvidence<T, E> = { actionId: string; source: string } & (
  | { state: "confirmed"; value: T }
  | { state: "rejected"; refusal: E & { code: string; message: string; details?: Json } }
);

export interface ActionQueue<M extends Contract<M>> {
  enqueue<K extends Alias<M>>(
    alias: K,
    args: NoInfer<Args<M, K>>,
    options?: EnqueueOptions,
  ): Promise<Snapshot<M, K>>;
  get<K extends Alias<M>>(alias: K, id: string): Promise<Snapshot<M, K> | undefined>;
  page(options?: ActionPageOptions): Promise<ActionPage<M>>;
  observe<K extends Alias<M>>(
    alias: K,
    id: string,
    callback: (action: Snapshot<M, K> | undefined) => void,
  ): () => void;
  waiting(): Promise<ActionGate | undefined>;
  observeWaiting(callback: (gate: ActionGate | undefined) => void): () => void;
  observeHead(orderKey: string, callback: (action: Listed<M> | undefined) => void): () => void;
  observePage(options: ActionPageOptions, callback: (page: ActionPage<M>) => void): () => void;
  cancel<K extends Alias<M>>(alias: K, id: string): Promise<void>;
  reconcile<K extends Alias<M>>(
    alias: K,
    id: string,
    evidence: ActionEvidence<NoInfer<M[K]["result"]>, NoInfer<M[K]["errors"]>>,
  ): Promise<void>;
  retire<K extends Alias<M>>(alias: K, id: string): Promise<void>;
  retry<K extends Alias<M>>(alias: K, id: string): Promise<void>;
  forget<K extends Alias<M>>(alias: K, id: string): Promise<void>;
  purge(): Promise<void>;
  pause(): void;
  resume(): Promise<void>;
  credentialsChanged(): Promise<void>;
  lock(): void;
}

const batch = 16;
const budget = 5;
const leaseMs = 8_000;
const pollMs = 2_000;
function delay(attempt: number, floor = 0n) {
  const jitter = (0.75 + Math.random() / 2) * Math.min(60_000, 500 * 2 ** Math.min(attempt - 1, 7));
  return Math.min(Number.MAX_SAFE_INTEGER, Date.now() + Math.max(Math.ceil(jitter), Number(floor)));
}

function frame(row: {
  id: string;
  scope: string;
  alias: string;
  argsJson: string;
  contract: string;
  precondition?: string;
  orderKey?: string;
  intentId?: string;
}) {
  return JSON.stringify([
    1,
    row.scope,
    row.id,
    row.contract,
    row.alias,
    row.argsJson,
    row.precondition ?? null,
    row.orderKey ?? null,
    row.intentId ?? null,
  ]);
}

export function createActionQueue<M extends Contract<M>>(
  options: ActionQueueOptions<M>,
): ActionQueue<M> {
  const { db, module, contract, session, signal, decoders, onError } = options;
  const endpoint = normalizeEndpoint(options.endpoint);
  const request = options.fetch ?? globalThis.fetch.bind(globalThis);
  if (!contract || !db || !module) throw new TypeError("Missing action destination or contract");
  const first = session();
  if (!first || signal?.aborted) throw new Error("action_session_locked");
  const scope = scopeKey(endpoint, db, module, first);
  let locked = false;
  let paused = false;
  let controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  let running: Promise<void> | undefined;
  let requested = false;
  let lastProbe = 0;
  let nextWake = pollMs;
  let channel: BroadcastChannel | undefined;
  const observers = new Set<() => void>();
  const retryUrl = new URL("v1/retry", endpoint);
  retryUrl.searchParams.set("db", db);
  const mutateUrl = new URL("v1/mutate", endpoint);

  function readSession() {
    if (signal?.aborted) lock();
    if (locked) throw new Error("action_session_locked");
    try {
      const current = session();
      if (current && scopeKey(endpoint, db, module, current) === scope && !locked) return current;
    } catch {
      /* An unreadable identity cannot own work in this scope. */
    }
    lock();
    throw new Error("action_session_locked");
  }
  function current() {
    try {
      readSession();
      return true;
    } catch {
      return false;
    }
  }
  function changed() {
    if (!current()) return;
    for (const refresh of observers) refresh();
    try {
      channel?.postMessage(1);
    } catch {
      /* Indexed reads also run at the foreground poll. */
    }
  }
  function wake() {
    if (locked || paused) return;
    if (timer !== undefined) clearTimeout(timer);
    timer = setTimeout(tick, 0);
  }
  function tick() {
    timer = undefined;
    if (!current()) return;
    for (const refresh of observers) refresh();
    if (paused) {
      if (observers.size) timer = setTimeout(tick, pollMs);
    } else void pump().catch(reportStorage);
  }
  function reportStorage() {
    if (current()) onError?.("action_storage_unavailable");
  }
  function foreground() {
    if (!current()) return;
    if (paused) for (const refresh of observers) refresh();
    lastProbe = 0;
    wake();
  }
  function onMessage() {
    if (!current()) return;
    for (const refresh of observers) refresh();
    // An idle peer will discover pending work on its bounded poll. A wake on every
    // settlement would turn competing tabs into a busy loop.
  }
  function pause() {
    paused = true;
    if (timer !== undefined) clearTimeout(timer);
    timer = undefined;
    controller.abort();
    controller = new AbortController();
    if (!locked && observers.size) timer = setTimeout(tick, pollMs);
  }
  function lock() {
    if (locked) return;
    locked = true;
    pause();
    observers.clear();
    channel?.close();
    channel = undefined;
    signal?.removeEventListener("abort", lock);
    for (const event of ["online", "pageshow", "focus"])
      globalThis.removeEventListener?.(event, foreground);
    globalThis.document?.removeEventListener("visibilitychange", foreground);
  }

  function snapshot<K extends Alias<M>>(row: StoredAction): Snapshot<M, K> {
    const base = {
      id: row.id,
      contract: row.contract,
      ...(row.version === 1 && { argsJson: row.argsJson }),
      ...(row.key !== undefined && { requestId: row.key }),
      ...(row.precondition !== undefined && { expectedRevision: BigInt(row.precondition) }),
      alias: row.alias as K,
      generation: row.generation,
      sequence: row.sequence,
      status: row.status,
      certainty: row.certainty,
      attempts: row.attempts,
      reason: row.reason,
      ...(row.intentId !== undefined && { intentId: row.intentId }),
      ...(row.nextAt !== undefined && { nextAt: row.nextAt }),
      ...(row.proof !== undefined && { proof: row.proof }),
    };
    if (row.contract !== contract)
      return {
        ...base,
        status:
          row.certainty === "decided" || row.status === "cancelled" || row.status === "retired"
            ? row.status
            : "blocked",
        ...(row.receipt?.metadata && { metadata: row.receipt.metadata }),
        reason: row.version === 0 ? row.reason : "contract_changed",
      };
    const r = row.receipt;
    if (!r) return base;
    const meta = r.metadata ? { metadata: r.metadata } : {};
    if (r.state === "confirmed" && "value" in r) {
      try {
        const decoder =
          decoders && Object.hasOwn(decoders, base.alias) ? decoders[base.alias] : undefined;
        const value = decoder ? decoder(r.value) : (r.value as M[K]["result"]);
        return {
          ...base,
          ...meta,
          receipt: { state: "confirmed", value, reason: r.reason, ...meta },
        };
      } catch {
        return { ...base, ...meta, reason: "application_decode_failed" };
      }
    }
    if (r.state === "rejected" && r.refusal) {
      const failure = r.refusal;
      const refusal: ActionRefusal<M[K]["errors"]> = {
        ...failure,
        declared: (...codes) =>
          codes.some((code) => code === failure.code) ? (failure as M[K]["errors"]) : undefined,
      };
      return {
        ...base,
        ...meta,
        receipt: { state: "rejected", reason: r.reason, ...meta, refusal },
      };
    }
    return base;
  }

  async function load<K extends Alias<M>>(alias: K, id: string) {
    readSession();
    const row = await actionStore.get(scope, id);
    readSession();
    return row?.alias === alias ? row : undefined;
  }
  async function get<K extends Alias<M>>(alias: K, id: string) {
    const row = await load(alias, id);
    const value = row && snapshot<K>(row);
    readSession();
    return value;
  }
  async function page(opts: ActionPageOptions = {}) {
    readSession();
    const result = await actionStore.page(scope, opts);
    readSession();
    const items = result.items.map((row) => snapshot(row) as Listed<M>);
    readSession();
    return { ...result, items };
  }

  // At most one read per observer is in flight. A notification during a read
  // requests another pass. Missed broadcasts are covered by indexed polling.
  function observe<T>(
    read: () => Promise<T>,
    stamp: (value: T) => string,
    callback: (value: T) => void,
  ) {
    readSession();
    let busy = false;
    let dirty = false;
    let last: string | undefined;
    async function refresh() {
      if (busy) {
        dirty = true;
        return;
      }
      busy = true;
      try {
        do {
          dirty = false;
          const value = await read();
          if (!observers.has(refresh) || !current()) break;
          const version = stamp(value);
          if (last !== version) {
            last = version;
            try {
              callback(value);
            } catch {
              if (current()) onError?.("action_observer_failed");
            }
          }
        } while (dirty);
      } catch {
        reportStorage();
      } finally {
        busy = false;
      }
    }
    observers.add(refresh);
    if (paused && timer === undefined) timer = setTimeout(tick, pollMs);
    void refresh();
    return () => {
      observers.delete(refresh);
    };
  }

  async function enqueue<K extends Alias<M>>(
    alias: K,
    args: NoInfer<Args<M, K>>,
    opts: EnqueueOptions = {},
  ) {
    readSession();
    const argsJson = freezeArgs(args);
    const { intentId, orderKey, expectedRevision } = opts;
    if (
      expectedRevision !== undefined &&
      (typeof expectedRevision !== "bigint" ||
        expectedRevision < 0n ||
        expectedRevision > 0xffffffffffffffffn)
    )
      throw new TypeError("Expected a u64 revision");
    const input = {
      scope,
      id: crypto.randomUUID(),
      alias,
      argsJson,
      contract,
      ...(intentId !== undefined && { intentId }),
      ...(orderKey !== undefined && { orderKey }),
      ...(expectedRevision !== undefined && { precondition: expectedRevision.toString() }),
    };
    const digest = await intentDigest(frame(input));
    readSession();
    const row = await actionStore.enqueue({ ...input, digest }, current);
    readSession();
    changed();
    wake();
    const value = snapshot<K>(row);
    readSession();
    return value;
  }

  async function change(row: StoredAction, patch: Partial<StoredAction>, guard = current) {
    const updated = await actionStore.update(
      row,
      (r) => {
        const next = { ...r, ...patch };
        if (!["sending", "auth", "retry", "queued"].includes(next.status)) delete next.nextAt;
        return next;
      },
      guard,
    );
    if (updated && current()) changed();
    return updated;
  }
  // An HTTP fetch and its body are both bounded, even with an injected transport
  // that ignores abort. Only the worker that still owns the generation can settle.
  async function exchange(url: URL, init: RequestInit, worker: AbortSignal) {
    const deadline = AbortSignal.timeout(6_000);
    const abort = AbortSignal.any([worker, deadline]);
    abort.throwIfAborted();
    let end!: () => void;
    const interrupted = new Promise<never>((_, reject) => {
      end = () => reject(new Error("action_exchange_interrupted"));
      abort.addEventListener("abort", end, { once: true });
    });
    try {
      return await Promise.race([
        interrupted,
        (async () => {
          const response = await request(url, {
            ...init,
            signal: abort,
            redirect: "error",
            cache: "no-store",
          });
          const raw = new TextDecoder("utf-8", { fatal: true }).decode(
            await response.arrayBuffer(),
          );
          return { response, raw };
        })(),
      ]);
    } finally {
      abort.removeEventListener("abort", end);
    }
  }

  async function send(row: StoredAction, identity: RetryIdentity, worker: AbortSignal) {
    const active = () => !worker.aborted && !paused && current();
    if (!active()) return;
    if (row.contract !== contract || row.digest !== (await intentDigest(frame(row)))) {
      await change(
        row,
        {
          status: "blocked",
          reason: row.contract !== contract ? "contract_changed" : "invalid_envelope",
        },
        active,
      );
      return;
    }
    const prior = row.certainty === "unknown";
    if (row.attempts >= budget) {
      await change(row, { status: "blocked", reason: "attempt_budget_exhausted" }, active);
      return;
    }
    const source = row.key
      ? row.source
      : row.source && row.source.incarnation !== identity.incarnation
        ? row.source
        : identity;
    if (!source || !usableIdentity(source)) {
      await change(row, { status: "blocked", reason: "retry_identity_unavailable" }, active);
      return;
    }
    // A move may accept its predecessor's incarnation. Only Flower can decide that.
    const key = scopedKey(source, row.digest);
    if (row.key && row.key !== key) {
      await change(row, { status: "blocked", reason: "invalid_envelope" }, active);
      return;
    }
    if (!active()) return;
    // Avoid claiming work for an offline-only login. Read the actual credential again at dispatch.
    if (readSession().credentials === undefined) return;
    const claim = await change(
      row,
      {
        status: "sending",
        certainty: "unknown",
        source,
        key,
        reason: "dispatch_claimed",
        attempts: row.attempts + 1,
        nextAt: Date.now() + leaseMs,
      },
      active,
    );
    if (!claim || !active()) return;
    let decision: ActionDecision;
    let started = false;
    try {
      const creds = readSession().credentials;
      if (creds === undefined) throw new Error("credentials_unavailable");
      const body = actionBody(
        db,
        module,
        row.alias,
        row.argsJson,
        key,
        row.precondition ?? null,
        creds,
      );
      if (!active()) return;
      started = true;
      const { response, raw } = await exchange(
        mutateUrl,
        {
          method: "POST",
          headers: { "content-type": "application/json", accept: "application/json" },
          body,
        },
        worker,
      );
      decision = classifyReply(raw, response, db, prior);
    } catch {
      decision = started
        ? networkFailure(prior)
        : { state: "auth", reason: "credentials_unavailable", uncertain: prior };
    }
    if (!active()) return;
    const auth = decision.state === "auth" || decision.reason === "access_denied";
    const nextAt = delay(claim.attempts, decision.retryAfterMs ?? 0n);
    const state =
      decision.state === "retry" && claim.attempts >= budget ? "blocked" : decision.state;
    const waiting = state === "retry" || state === "auth";
    const definitive = state === "confirmed" || state === "rejected";
    const until = auth ? Math.max(Date.now() + 60_000, nextAt) : nextAt;
    const settled = await actionStore.update(
      claim,
      (r) => {
        const { nextAt: _lease, ...rest } = r;
        return {
          ...rest,
          status: state,
          certainty: definitive ? "decided" : decision.uncertain ? "unknown" : "not-executed",
          reason: state !== decision.state ? "attempt_budget_exhausted" : decision.reason,
          ...(waiting && { nextAt: until }),
          ...(definitive && { receipt: decision }),
        };
      },
      active,
    );
    if (!settled || !active()) return;
    if (auth || decision.retryAfterMs) {
      await actionStore.setGate(
        scope,
        {
          reason: decision.retryAfterMs ? "retry_after" : "authorization_wait",
          nextAt: until,
          failures: 1,
        },
        active,
      );
    }
    changed();
    return auth || !!decision.retryAfterMs;
  }

  async function drain(worker: AbortSignal) {
    const active = () => !paused && !worker.aborted && current();
    if (!active()) return;
    const gate = await actionStore.gate(scope);
    if (!active() || (gate && gate.nextAt > Date.now())) return;
    const rows = await actionStore.due(scope, Date.now(), batch);
    if (!active()) return;
    if (readSession().credentials === undefined) {
      for (const row of rows) {
        if (row.status === "sending" || row.status === "retry" || row.status === "queued")
          await change(
            row,
            { status: "auth", reason: "credentials_unavailable", nextAt: Date.now() + 60_000 },
            active,
          );
      }
      return;
    }
    if (!rows.length && Date.now() - lastProbe < 60_000) return;
    let identity: RetryIdentity;
    let floor = 0n;
    let denied = false;
    let unavailable = "retry_identity_unavailable";
    try {
      const { response, raw } = await exchange(
        retryUrl,
        { method: "GET", headers: { accept: "application/json" } },
        worker,
      );
      if (!response.ok) {
        const seconds = response.headers.get("retry-after");
        if (seconds && /^\d+$/.test(seconds)) floor = BigInt(seconds) * 1000n;
        else if (seconds) {
          const date = Date.parse(seconds);
          if (Number.isFinite(date)) floor = BigInt(Math.max(0, date - Date.now()));
        }
        denied = response.status === 401 || response.status === 403;
        if (denied && floor < 60_000n) floor = 60_000n;
        throw new Error("retry_identity_unavailable");
      }
      identity = decodeRetryIdentity(raw);
      if (!usableIdentity(identity)) {
        unavailable = "retry_identity_uninitialized";
        throw new Error(unavailable);
      }
    } catch {
      if (!active()) return;
      const failures = Math.min(8, (gate?.failures ?? 0) + 1);
      await actionStore.setGate(
        scope,
        {
          reason: denied ? "authorization_wait" : unavailable,
          nextAt: delay(failures, floor),
          failures,
        },
        active,
      );
      return;
    }
    if (!active()) return;
    lastProbe = Date.now();
    await actionStore.remember(scope, identity, active);
    if (gate) await actionStore.setGate(scope, undefined, active, gate);
    let settledAny = false;
    for (const row of rows) {
      if (!active()) return;
      const hold = await send(row, identity, worker);
      if (hold) return;
      if (hold === false) settledAny = true;
    }
    if (rows.length) {
      const firstDue = await actionStore.nextDue(scope);
      // Another tab can hold every dispatch slot. Avoid a tight claim loop
      // when ready work exists but this worker made no progress.
      if (firstDue !== undefined)
        nextWake = Math.max(settledAny ? 0 : 250, Math.min(pollMs, firstDue - Date.now()));
    }
  }
  function pump(): Promise<void> {
    if (paused || locked) return Promise.resolve();
    if (running) {
      requested = true;
      return running;
    }
    const worker = controller.signal;
    nextWake = pollMs;
    running = drain(worker)
      .catch((error) => {
        if (!worker.aborted) throw error;
      })
      .finally(() => {
        running = undefined;
        if (!paused && !locked) {
          if (timer !== undefined) clearTimeout(timer);
          timer = setTimeout(tick, requested ? 0 : nextWake);
          requested = false;
        }
      });
    return running;
  }
  async function waiting() {
    readSession();
    const gate = await actionStore.gate(scope);
    readSession();
    return gate;
  }
  async function resume() {
    readSession();
    paused = false;
    await pump();
  }
  async function credentialsChanged() {
    readSession();
    const gate = await actionStore.gate(scope);
    if (gate?.reason === "authorization_wait")
      await actionStore.setGate(scope, undefined, current, gate);
    const rows = await actionStore.authPage(scope, batch);
    for (const row of rows)
      await change(row, {
        status: "retry",
        attempts: 0,
        reason: "credentials_renewed",
        nextAt: Date.now(),
      });
    await resume();
  }

  signal?.addEventListener("abort", lock, { once: true });
  for (const event of ["online", "pageshow", "focus"])
    globalThis.addEventListener?.(event, foreground);
  globalThis.document?.addEventListener("visibilitychange", foreground);
  if (typeof BroadcastChannel !== "undefined") {
    void intentDigest(scope)
      .then((hash) => {
        if (locked) return;
        channel = new BroadcastChannel(`flower-actions-v1-${hash}`);
        channel.onmessage = onMessage;
      })
      .catch(() => {});
  }
  wake();
  return {
    enqueue,
    get,
    page,
    pause,
    resume,
    credentialsChanged,
    lock,
    observe: (alias, id, cb) =>
      observe(
        () => get(alias, id),
        (s) => (s ? String(s.generation) : "absent"),
        cb,
      ),
    waiting,
    observeWaiting: (cb) => observe(waiting, (g) => JSON.stringify(g) ?? "ready", cb),
    observeHead: (orderKey, cb) =>
      observe(
        async () => {
          readSession();
          const head = await actionStore.head(scope, orderKey);
          readSession();
          const value = head && (snapshot(head) as Listed<M>);
          readSession();
          return value;
        },
        (head) => JSON.stringify(head && [head.id, head.generation]) ?? "absent",
        cb,
      ),
    observePage: (opts, cb) =>
      observe(
        () => page(opts),
        (p) => JSON.stringify([p.next, p.items.map((a) => [a.id, a.generation])]),
        cb,
      ),
    async cancel(alias, id) {
      const row = await load(alias, id);
      if (
        !row ||
        row.certainty !== "never-sent" ||
        row.key ||
        row.status === "cancelled" ||
        !(await change(row, { status: "cancelled", reason: "cancelled_locally" }))
      )
        throw new Error("action_cannot_cancel");
    },
    async retire(alias, id) {
      const row = await load(alias, id);
      if (
        !row ||
        row.status !== "blocked" ||
        row.certainty !== "not-executed" ||
        !(await change(row, { status: "retired", reason: "retired_by_user" }))
      )
        throw new Error("action_cannot_retire");
      wake();
    },
    async retry(alias, id) {
      const row = await load(alias, id);
      if (
        !row ||
        row.contract !== contract ||
        row.reason !== "attempt_budget_exhausted" ||
        !(await change(row, {
          status: "retry",
          attempts: 0,
          nextAt: Date.now(),
          reason: "manual_retry",
        }))
      )
        throw new Error("action_cannot_retry");
      wake();
    },
    async reconcile(alias, id, evidence) {
      const row = await load(alias, id);
      if (
        !row ||
        row.contract !== contract ||
        row.certainty !== "unknown" ||
        evidence.actionId !== id ||
        typeof evidence.source !== "string" ||
        !evidence.source.trim()
      )
        throw new Error("action_evidence_mismatch");
      const reason = "business_evidence";
      const receipt: ActionDecision =
        evidence.state === "confirmed"
          ? {
              state: "confirmed",
              uncertain: false,
              reason,
              value: JSON.parse(freezeArgs(evidence.value)),
            }
          : {
              state: "rejected",
              uncertain: false,
              reason,
              refusal: JSON.parse(freezeArgs(evidence.refusal)),
            };
      if (
        !(await change(row, {
          status: receipt.state === "confirmed" ? "confirmed" : "rejected",
          certainty: "decided",
          reason,
          receipt,
          proof: evidence.source,
        }))
      )
        throw new Error("action_changed");
    },
    async forget(alias, id) {
      const row = await load(alias, id);
      if (!row || !(await actionStore.forget(scope, row.id, current)))
        throw new Error("action_cannot_forget");
      changed();
    },
    async purge() {
      readSession();
      pause();
      await actionStore.purge(scope, current);
      changed();
    },
  };
}
