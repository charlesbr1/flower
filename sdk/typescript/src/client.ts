import { type OfflineScope, scopeKey, viewKey } from "./offline-key.js";
import {
  invalidateOfflineScope,
  type OfflineWatchOptions,
  startOfflineWatch,
} from "./offline-watch.js";
import { type CallResult, decodeCall, transportError } from "./protocol.js";
import { startWatch, type WatchOptions } from "./watch.js";

/** JSON carried by the module's authorization hook. Omit credentials for anonymous calls. */
export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
export interface ClientOptions {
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

export type MutationResult<T, E> = CallResult<T, E> & { idempotencyKey: string };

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

export function createClient<Q extends Contract<Q>, M extends Contract<M>>(options: ClientOptions) {
  const { db, module, credentials } = options;
  const endpoint = new URL(options.endpoint);
  const request = options.fetch ?? globalThis.fetch.bind(globalThis);
  let identity = new AbortController();
  let lastCredentials: string | undefined;

  function invalidateIdentity() {
    const previous = identity;
    identity = new AbortController();
    lastCredentials = undefined;
    previous.abort();
  }

  function currentCredentials() {
    try {
      const value = credentials?.();
      const encoded = value === undefined ? undefined : serialize(value);
      if (encoded !== lastCredentials) {
        invalidateIdentity();
        lastCredentials = encoded;
      }
      return value;
    } catch (cause) {
      invalidateIdentity();
      throw cause;
    }
  }

  function body(name: string, args: unknown, extra: Record<string, unknown> = {}) {
    const credential = currentCredentials();
    return serialize({
      db,
      module,
      name,
      args,
      ...extra,
      ...(credential === undefined ? {} : { credentials: credential }),
    });
  }

  function post(path: "query" | "mutate" | "watch", payload: string, signal?: AbortSignal) {
    return request(new URL(`/v1/${path}`, endpoint), {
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

  async function call<T, E>(
    path: "query" | "mutate",
    payload: string,
    { signal }: RequestOptions,
  ): Promise<CallResult<T, E>> {
    if (signal?.aborted) return { ok: false, error: transportError(signal.reason, "not_started") };
    let response: Response | undefined;
    try {
      response = await post(path, payload, signal);
      const raw = await response.text();
      return decodeCall<T, E>(raw, response, path === "mutate");
    } catch (cause) {
      return { ok: false, error: transportError(cause, "unknown", response) };
    }
  }

  function prepareMutation<K extends Alias<M>>(
    name: K,
    args: NoInfer<M[K]["args"]>,
    options: Pick<MutationOptions, "idempotencyKey"> = {},
  ): PreparedMutation<M[K]["result"], M[K]["errors"]> {
    const idempotencyKey = options.idempotencyKey ?? newKey();
    if (!idempotencyKey) throw new TypeError("A mutation needs a nonempty idempotency key");
    const payload = body(name, args, { idempotency_key: idempotencyKey });
    return Object.freeze({
      idempotencyKey,
      async send(options: RequestOptions = {}) {
        const outcome = await call<M[K]["result"], M[K]["errors"]>("mutate", payload, options);
        return { ...outcome, idempotencyKey };
      },
    });
  }

  function watchPayload<T, E>(payload: string, options: WatchOptions<T, E>) {
    let first = true;
    return startWatch(
      (signal) => {
        // The first request already captured its credentials. Never continue a
        // subscription in a new identity, even after a disconnected interval.
        if (!first) currentCredentials();
        first = false;
        signal.throwIfAborted();
        return post("watch", payload, signal);
      },
      identity.signal,
      options,
    );
  }

  return {
    /** Clear all active and reconnecting watches synchronously at an account switch. */
    invalidateIdentity,
    watch<K extends Alias<Q>>(
      name: K,
      args: NoInfer<Q[K]["args"]>,
      options: WatchOptions<Q[K]["result"], Q[K]["errors"]>,
    ) {
      const payload = body(name, args, { deltas: false });
      return watchPayload(payload, options);
    },
    watchOffline<K extends Alias<Q>>(
      name: K,
      args: NoInfer<Q[K]["args"]>,
      options: OfflineWatchOptions<Q[K]["result"], Q[K]["errors"]>,
    ) {
      const scope = scopeKey(endpoint, db, module, options.scope);
      const payload = body(name, args, { deltas: false });
      const key = viewKey(options.version, name, JSON.parse(payload).args);
      return startOfflineWatch<Q[K]["result"], Q[K]["errors"]>(
        scope,
        key,
        identity.signal,
        (observer) => watchPayload(payload, observer),
        options,
      );
    },
    invalidateOfflineScope(scope: OfflineScope) {
      return invalidateOfflineScope(scopeKey(endpoint, db, module, scope));
    },
    query<K extends Alias<Q>>(name: K, args: NoInfer<Q[K]["args"]>, options: RequestOptions = {}) {
      return call<Q[K]["result"], Q[K]["errors"]>("query", body(name, args), options);
    },
    prepareMutation,
    mutate<K extends Alias<M>>(
      name: K,
      args: NoInfer<M[K]["args"]>,
      options: MutationOptions = {},
    ) {
      return prepareMutation(name, args, options).send(options);
    },
  };
}
