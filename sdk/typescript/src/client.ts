import { normalizeEndpoint } from "./endpoint.js";
import { type Json, sortJsonObject } from "./json.js";
import { type OfflineScope, scopeKey, viewKey } from "./offline-key.js";
import {
  invalidateOfflineScope,
  type OfflineSubscription,
  type OfflineWatchOptions,
  startOfflineWatch,
} from "./offline-watch.js";
import {
  type CallResult,
  decodeCall,
  invalidResponse,
  transportError,
  type WriteResult,
} from "./protocol.js";
import { startWatch, type WatchOptions, type WatchSubscription } from "./watch.js";

export type { Json } from "./json.js";
export interface ClientOptions {
  /** Absolute HTTP(S) base URL, optionally including a reverse proxy path. */
  endpoint: string | URL;
  db: string;
  module: string;
  credentials?: () => Json | undefined;
  fetch?: typeof globalThis.fetch;
}

export interface RequestOptions {
  signal?: AbortSignal;
}

export interface MutationOptions extends RequestOptions {
  idempotencyKey?: string;
}

export type MutationResult<T, E> = WriteResult<T, E> & { idempotencyKey: string };

export interface PreparedMutation<T, E> {
  readonly idempotencyKey: string;
  send(options?: RequestOptions): Promise<MutationResult<T, E>>;
}

interface Method {
  args: unknown;
  result: unknown;
  errors: unknown;
}
type Contract<C> = { [K in keyof C]: Method };
type Alias<C> = Extract<keyof C, string>;
// A dynamic alias can only be called with arguments accepted by every possible method.
type Args<C extends Contract<C>, K extends Alias<C>> = {
  [P in K]: (args: C[P]["args"]) => void;
}[K] extends (args: infer A) => void
  ? A
  : never;

export interface FlowerClient<Q extends Contract<Q>, M extends Contract<M>> {
  /** Clear all watches and retire prepared intents when switching accounts. */
  invalidateIdentity(): void;
  watch<K extends Alias<Q>>(
    name: K,
    args: NoInfer<Args<Q, K>>,
    options: WatchOptions<Q[K]["result"], Q[K]["errors"]>,
  ): WatchSubscription<Q[K]["result"]>;
  watchOffline<K extends Alias<Q>>(
    name: K,
    args: NoInfer<Args<Q, K>>,
    options: OfflineWatchOptions<Q[K]["result"], Q[K]["errors"]>,
  ): OfflineSubscription<Q[K]["result"]>;
  invalidateOfflineScope(scope: OfflineScope): Promise<void>;
  query<K extends Alias<Q>>(
    name: K,
    args: NoInfer<Args<Q, K>>,
    options?: RequestOptions,
  ): Promise<CallResult<Q[K]["result"], Q[K]["errors"]>>;
  mutate<K extends Alias<M>>(
    name: K,
    args: NoInfer<Args<M, K>>,
    options?: MutationOptions,
  ): Promise<MutationResult<M[K]["result"], M[K]["errors"]>>;
  prepareMutation<K extends Alias<M>>(
    name: K,
    args: NoInfer<Args<M, K>>,
    options?: Pick<MutationOptions, "idempotencyKey">,
  ): PreparedMutation<M[K]["result"], M[K]["errors"]>;
}

// Reject inputs that JSON.stringify would silently replace or drop.
// Optional members can be omitted. An explicit JSON null travels unchanged.
function serialize(value: unknown): string {
  return JSON.stringify(value, (key, member: unknown) => {
    if (
      member === undefined ||
      typeof member === "function" ||
      typeof member === "symbol" ||
      (typeof member === "number" && !Number.isFinite(member))
    ) {
      throw new TypeError(`Expected a JSON value at ${key || "the root"}`);
    }
    return member;
  });
}

function newKey(): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (n) =>
    n.toString(16).padStart(2, "0"),
  ).join("");
}

export function createClient<Q extends Contract<Q>, M extends Contract<M>>(
  options: ClientOptions,
): FlowerClient<Q, M> {
  const { db, module, credentials } = options;
  const endpoint = normalizeEndpoint(options.endpoint);
  const request = options.fetch ?? globalThis.fetch.bind(globalThis);
  let identity = new AbortController();
  let lastCredentials: string | undefined;

  function replaceIdentity(encoded: string | undefined) {
    const previous = identity;
    const next = new AbortController();
    identity = next;
    lastCredentials = encoded;
    // Aborting can synchronously re-enter the client through an observer.
    previous.abort();
    return next.signal;
  }

  function invalidateIdentity() {
    replaceIdentity(undefined);
  }

  function currentCredentials() {
    const owner = identity.signal;
    try {
      const provided = credentials?.();
      // Compare and send the same JSON snapshot. Object key order has no
      // meaning to Flower, and getters/toJSON must only run once per read.
      const snapshot: Json | undefined =
        provided === undefined ? undefined : JSON.parse(serialize(provided), sortJsonObject);
      const encoded = JSON.stringify(snapshot);
      return {
        value: snapshot,
        owner: owner.aborted || encoded === lastCredentials ? owner : replaceIdentity(encoded),
      };
    } catch (cause) {
      if (!owner.aborted) invalidateIdentity();
      throw cause;
    }
  }

  function body(name: string, args: unknown, extra: Record<string, unknown> = {}) {
    const { value: credential, owner } = currentCredentials();
    const payload = serialize({
      db,
      module,
      name,
      args,
      ...extra,
      ...(credential === undefined ? {} : { credentials: credential }),
    });
    return { payload, owner };
  }

  function post(path: "query" | "mutate" | "watch", payload: string, signal?: AbortSignal) {
    return request(new URL(`v1/${path}`, endpoint), {
      method: "POST",
      headers: {
        "content-type": "application/json",
        accept: path === "watch" ? "text/event-stream" : "application/json",
      },
      redirect: "error",
      body: payload,
      ...(signal && { signal }),
    });
  }

  function call<T, E>(
    path: "mutate",
    payload: string,
    options: RequestOptions,
  ): Promise<WriteResult<T, E>>;
  function call<T, E>(
    path: "query",
    payload: string,
    options: RequestOptions,
  ): Promise<CallResult<T, E>>;
  async function call<T, E>(
    path: "query" | "mutate",
    payload: string,
    { signal }: RequestOptions,
  ): Promise<CallResult<T, E>> {
    if (signal?.aborted)
      return {
        ok: false,
        error: { ...transportError(signal.reason, "not_started"), retryable: false },
      };
    let response: Response | undefined;
    let bytes: ArrayBuffer;
    try {
      response = await post(path, payload, signal);
      bytes = await response.arrayBuffer();
    } catch (cause) {
      return {
        ok: false,
        error: { ...transportError(cause, "unknown", response), retryable: !signal?.aborted },
      };
    }
    let raw: string;
    try {
      raw = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
    } catch {
      return { ok: false, error: invalidResponse("Call response is not valid UTF-8", response) };
    }
    return decodeCall<T, E>(raw, response, path === "mutate");
  }

  function mutation(
    name: string,
    args: unknown,
    { idempotencyKey = newKey() }: Pick<MutationOptions, "idempotencyKey">,
  ) {
    if (typeof idempotencyKey !== "string" || !idempotencyKey) {
      throw new TypeError("A mutation needs a nonempty string idempotency key");
    }
    return { idempotencyKey, ...body(name, args, { idempotency_key: idempotencyKey }) };
  }

  function changedIdentity() {
    return {
      ok: false,
      error: {
        kind: "authorization",
        code: "client_identity_changed",
        message: "This request belongs to a previous credential context",
        execution: "not_started",
        retryable: false,
      },
    } as const;
  }

  async function deliver<T, E>(
    intent: ReturnType<typeof mutation>,
    options: RequestOptions,
  ): Promise<MutationResult<T, E>> {
    const { idempotencyKey, payload, owner } = intent;
    if (owner.aborted) return { ...changedIdentity(), idempotencyKey };
    const outcome = await call<T, E>("mutate", payload, options);
    return { ...outcome, idempotencyKey };
  }

  function watchPayload<T, E>(
    request: ReturnType<typeof body>,
    options: WatchOptions<T, E>,
    onAccessRefused?: () => void,
  ) {
    // An offline watch can spend time opening local storage before dispatch.
    // Revalidate its captured credentials on that first request as well.
    let checkCredentials = onAccessRefused !== undefined;
    return startWatch(
      (signal) => {
        if (checkCredentials) currentCredentials();
        checkCredentials = true;
        signal.throwIfAborted();
        return post("watch", request.payload, signal);
      },
      request.owner,
      options,
      onAccessRefused,
    );
  }

  return {
    invalidateIdentity,
    watch<K extends Alias<Q>>(
      name: K,
      args: NoInfer<Args<Q, K>>,
      options: WatchOptions<Q[K]["result"], Q[K]["errors"]>,
    ) {
      const request = body(name, args, { deltas: false });
      return watchPayload(request, options);
    },
    watchOffline<K extends Alias<Q>>(
      name: K,
      args: NoInfer<Args<Q, K>>,
      options: OfflineWatchOptions<Q[K]["result"], Q[K]["errors"]>,
    ) {
      const scope = scopeKey(endpoint, db, module, options.scope);
      const request = body(name, args, { deltas: false });
      const key = viewKey(options.version, name, JSON.parse(request.payload).args);
      return startOfflineWatch<Q[K]["result"], Q[K]["errors"]>(
        scope,
        key,
        request.owner,
        (observer, onAccessRefused) => watchPayload(request, observer, onAccessRefused),
        options,
      );
    },
    invalidateOfflineScope(scope: OfflineScope) {
      return invalidateOfflineScope(scopeKey(endpoint, db, module, scope));
    },
    async query<K extends Alias<Q>>(
      name: K,
      args: NoInfer<Args<Q, K>>,
      options: RequestOptions = {},
    ): Promise<CallResult<Q[K]["result"], Q[K]["errors"]>> {
      const { payload, owner } = body(name, args);
      if (owner.aborted) return changedIdentity();
      return call<Q[K]["result"], Q[K]["errors"]>("query", payload, options);
    },
    prepareMutation<K extends Alias<M>>(
      name: K,
      args: NoInfer<Args<M, K>>,
      options: Pick<MutationOptions, "idempotencyKey"> = {},
    ): PreparedMutation<M[K]["result"], M[K]["errors"]> {
      const intent = mutation(name, args, options);
      return Object.freeze({
        idempotencyKey: intent.idempotencyKey,
        async send(options: RequestOptions = {}) {
          if (!intent.owner.aborted && !options.signal?.aborted) currentCredentials();
          return deliver<M[K]["result"], M[K]["errors"]>(intent, options);
        },
      });
    },
    async mutate<K extends Alias<M>>(
      name: K,
      args: NoInfer<Args<M, K>>,
      options: MutationOptions = {},
    ): Promise<MutationResult<M[K]["result"], M[K]["errors"]>> {
      return deliver<M[K]["result"], M[K]["errors"]>(mutation(name, args, options), options);
    },
  };
}
