import { type CallResult, decodeCall, transportError } from "./protocol.js";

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

  function body(name: string, args: unknown, extra: Record<string, unknown> = {}) {
    const identity = credentials?.();
    return serialize({
      db,
      module,
      name,
      args,
      ...extra,
      ...(identity === undefined ? {} : { credentials: identity }),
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
      response = await request(new URL(`/v1/${path}`, endpoint), {
        method: "POST",
        headers: { "content-type": "application/json", accept: "application/json" },
        redirect: "error",
        body: payload,
        ...(signal && { signal }),
      });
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

  return {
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
