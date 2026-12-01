/** A failed request's certainty and its retry advice describe different things. */
export type Execution = "not_started" | "decided" | "unknown";
export type Origin = "application" | "authorization" | "admission" | "host" | "protocol";

export interface ReadToken {
  version: 1;
  database: string;
  group: string;
  incarnation: string;
  revision: string;
  position: string;
}

interface Ordering {
  revision?: bigint | null;
  position?: bigint | null;
  duplicate?: boolean;
  revisions?: Record<string, bigint> | null;
  positions?: Record<string, bigint> | null;
  readToken?: ReadToken | null;
}

type HttpResponse = Pick<Response, "status" | "headers">;
type DeclaredCode<E> = E extends { code: infer Code extends string } ? Code : string;

interface FailureInfo extends Ordering {
  message: string;
  execution: Execution;
  retryable: boolean;
  code?: string;
  details?: unknown;
  status?: number;
  headers?: Headers;
  origin?: Origin;
  retryAfterMs?: bigint | null;
  leader?: bigint | null;
}

export type CallError<E> =
  | (FailureInfo & {
      kind: "business";
      code: string;
      /** Match a module's declared codes before using its generated error shape. */
      declared(...codes: DeclaredCode<E>[]): E | undefined;
    })
  | (FailureInfo & { kind: "authorization" | "server"; code: string })
  | (FailureInfo & { kind: "transport"; cause: unknown })
  | (FailureInfo & { kind: "invalid-response" });

export type CallResult<T, E> =
  | ({ ok: true; value: T } & Ordering & HttpResponse)
  | { ok: false; error: CallError<E> };

type WireObject = Record<string, unknown>;

// Keep original numeric tokens out of application data. Engines with the JSON.parse
// source-text extension can recover all 64 bits, even when the JS number was rounded.
const numberSources = new WeakMap<object, Map<string, string>>();

function object(value: unknown): WireObject {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new TypeError("Expected a JSON object");
  }
  return value as WireObject;
}

export function parseWireObject(text: string): WireObject {
  return object(
    JSON.parse(
      text,
      function (this: object, key: string, value: unknown, context?: { source?: string }) {
        if (
          typeof value === "number" &&
          context?.source !== undefined &&
          (!Number.isSafeInteger(value) || context.source !== String(value))
        ) {
          let sources = numberSources.get(this);
          if (!sources) {
            sources = new Map();
            numberSources.set(this, sources);
          }
          sources.set(key, context.source);
        }
        return value;
      },
    ),
  );
}

const maxU64 = "18446744073709551615";

export function decimalCounter(value: unknown): string {
  if (
    typeof value !== "string" ||
    value.length === 0 ||
    value.length > maxU64.length ||
    /[^0-9]/.test(value) ||
    (value.length > 1 && value[0] === "0") ||
    (value.length === maxU64.length && value > maxU64)
  ) {
    throw new TypeError("Expected a canonical u64 decimal");
  }
  return value;
}

export function counter(body: WireObject, key: string): bigint {
  const value = body[key];
  if (typeof value !== "number") throw new TypeError(`Expected numeric ${key}`);
  const raw = numberSources.get(body)?.get(key);
  if (raw !== undefined) return BigInt(decimalCounter(raw));
  if (!Number.isSafeInteger(value) || value < 0 || Object.is(value, -0)) {
    throw new TypeError(`Cannot represent ${key} as an exact unsigned integer`);
  }
  return BigInt(value);
}

function readToken(value: unknown): ReadToken {
  const token = object(value);
  if (
    token.version !== 1 ||
    typeof token.database !== "string" ||
    !token.database ||
    typeof token.group !== "string" ||
    !token.group ||
    token.incarnation === "0"
  ) {
    throw new TypeError("Invalid or unsupported read token");
  }
  return {
    version: 1,
    database: token.database,
    group: token.group,
    incarnation: decimalCounter(token.incarnation),
    revision: decimalCounter(token.revision),
    position: decimalCounter(token.position),
  };
}

function headerToken(encoded: string): ReadToken {
  if (!encoded || encoded.length > 8192 || /[^A-Za-z0-9_-]/.test(encoded)) {
    throw new TypeError("Invalid encoded read token");
  }
  const bytes = Uint8Array.from(atob(encoded.replace(/-/g, "+").replace(/_/g, "/")), (c) =>
    c.charCodeAt(0),
  );
  return readToken(parseWireObject(new TextDecoder("utf-8", { fatal: true }).decode(bytes)));
}

function ordering(body: WireObject, response: HttpResponse): Ordering {
  const result: Ordering = {};
  for (const key of ["revision", "position"] as const) {
    if (key in body) result[key] = body[key] === null ? null : counter(body, key);
  }
  for (const key of ["revisions", "positions"] as const) {
    if (!(key in body)) continue;
    if (body[key] === null) {
      result[key] = null;
    } else {
      const counters = object(body[key]);
      result[key] = Object.fromEntries(
        Object.keys(counters).map((name) => [name, counter(counters, name)]),
      );
    }
  }
  if ("duplicate" in body) {
    if (typeof body.duplicate !== "boolean") throw new TypeError("Invalid duplicate flag");
    result.duplicate = body.duplicate;
  }
  if ("read_token" in body)
    result.readToken = body.read_token === null ? null : readToken(body.read_token);
  const encoded = response.headers.get("x-flower-read-token");
  if (encoded !== null) {
    const header = headerToken(encoded);
    const bodyToken = result.readToken;
    if (
      bodyToken &&
      (Object.keys(header) as (keyof ReadToken)[]).some((key) => header[key] !== bodyToken[key])
    ) {
      throw new TypeError("Contradictory read tokens in response header and body");
    }
    result.readToken = header;
  }
  return result;
}

function oneOf<T extends string>(value: unknown, choices: readonly T[]): value is T {
  return choices.some((choice) => choice === value);
}

function nativeProblem(problem: WireObject, response: HttpResponse) {
  const { status, code, message, origin, execution, retryable } = problem;
  if (
    typeof status !== "number" ||
    !Number.isInteger(status) ||
    status < 100 ||
    status > 999 ||
    status !== response.status ||
    typeof code !== "string" ||
    typeof message !== "string" ||
    !oneOf(origin, ["application", "authorization", "admission", "host", "protocol"] as const) ||
    !oneOf(execution, ["not_started", "decided", "unknown"] as const) ||
    typeof retryable !== "boolean"
  ) {
    throw new TypeError("Invalid Flower problem");
  }
  return { code, message, origin, execution, retryable };
}

// These receipt refusals cannot decide whether a previous delivery applied
// (flower_protocol::unresolved_outcome).
const unresolvedReceipt = new Set([
  "wrong_history",
  "epoch_retired",
  "receipt_released",
  "already_acknowledged",
  "retry_session_closed",
  "retry_session_unknown",
  "retry_session_mismatch",
  "outcome_unavailable",
]);

function legacyProblem(code: string, message: string, status: number) {
  let origin: Origin = "host";
  let execution: Execution = "unknown";
  let retryable = [429, 502, 503, 504].includes(status) && code !== "unavailable";
  if (status === 401 || status === 403) {
    origin = "authorization";
    execution = "not_started";
  } else if (status === 422 || status === 200) {
    origin = "application";
    execution = "decided";
  } else if ([400, 404, 413, 415].includes(status)) {
    origin = "protocol";
    execution = "not_started";
  }
  if (code === "overloaded") {
    origin = "admission";
    execution = "not_started";
  }
  if (code === "queue_purging") {
    origin = "host";
    execution = "not_started";
    retryable = true;
  }
  if (unresolvedReceipt.has(code)) execution = "unknown";
  return { code, message, origin, execution, retryable };
}

export function decodeFailure<E>(body: WireObject, response: HttpResponse): CallError<E> {
  const { code } = body;
  // ApiError::Forward sends {ok:false, code:"forward", leader} without a message.
  const forward = response.status === 503 && code === "forward";
  const message =
    forward && !("message" in body) ? "Request must be forwarded to the leader" : body.message;
  if (typeof code !== "string" || typeof message !== "string") {
    throw new TypeError("Failed call has no code or message");
  }
  const problem = "problem" in body ? object(body.problem) : undefined;
  const parsed = problem
    ? nativeProblem(problem, response)
    : legacyProblem(code, message, response.status);
  const info: FailureInfo & { code: string } = {
    ...parsed,
    status: response.status,
    headers: response.headers,
    ...ordering(body, response),
  };
  if (forward && "leader" in body)
    info.leader = body.leader === null ? null : counter(body, "leader");
  if (problem && "details" in problem) info.details = problem.details;
  else if ("details" in body) info.details = body.details;
  const advice = problem && "retry_after_ms" in problem ? problem : body;
  if ("retry_after_ms" in advice) {
    info.retryAfterMs = advice.retry_after_ms === null ? null : counter(advice, "retry_after_ms");
  } else {
    const seconds = response.headers.get("retry-after");
    if (seconds && /^[0-9]+$/.test(seconds) && seconds.length <= 20) {
      info.retryAfterMs = BigInt(seconds) * 1000n;
    }
  }

  if (
    parsed.origin === "authorization" ||
    response.status === 401 ||
    response.status === 403 ||
    parsed.code === "ACCESS_DENIED" ||
    parsed.code === "unauthorized"
  ) {
    return { ...info, kind: "authorization" };
  }
  if (parsed.origin === "application") {
    const failure = {
      code: parsed.code,
      message: parsed.message,
      ...("details" in info ? { details: info.details } : {}),
    };
    return {
      ...info,
      kind: "business",
      declared: (...codes) =>
        codes.some((code) => code === failure.code) ? (failure as E) : undefined,
    };
  }
  return { ...info, kind: "server" };
}

export function transportError(
  cause: unknown,
  execution: Execution = "unknown",
  response?: HttpResponse,
): CallError<never> {
  return {
    kind: "transport",
    cause,
    message: cause instanceof Error ? cause.message : String(cause),
    execution,
    retryable: true,
    ...(response && { status: response.status, headers: response.headers }),
  };
}

export function invalidResponse(message: string, response?: HttpResponse): CallError<never> {
  return {
    kind: "invalid-response",
    message,
    execution: "unknown",
    retryable: false,
    ...(response && { status: response.status, headers: response.headers }),
  };
}

export function decodeCall<T, E>(
  text: string,
  response: HttpResponse,
  write: boolean,
): CallResult<T, E> {
  try {
    const version = response.headers.get("x-flower-protocol-version");
    if (version !== null && version !== "1")
      throw new TypeError(`Unsupported protocol version ${version}`);
    const body = parseWireObject(text);
    if (body.ok === false) {
      const error = decodeFailure<E>(body, response);
      // A refused HTTP request can precede the write. Recorded outcomes include both counters.
      if (
        write &&
        (response.status === 200 ||
          "revision" in body ||
          "position" in body ||
          "duplicate" in body) &&
        (error.revision == null || error.position == null)
      ) {
        throw new TypeError("Mutation outcome has no revision or position");
      }
      return { ok: false, error };
    }
    for (const key of ["code", "message"]) {
      if (key in body && body[key] !== null && typeof body[key] !== "string") {
        throw new TypeError(`Invalid ${key} in call outcome`);
      }
    }
    if (body.ok !== true || !("value" in body) || response.status < 200 || response.status >= 300) {
      throw new TypeError("Invalid call outcome or HTTP status");
    }
    const meta = ordering(body, response);
    if (write && (meta.revision == null || meta.position == null)) {
      throw new TypeError("Mutation outcome has no revision or position");
    }
    return {
      ok: true,
      value: body.value as T,
      status: response.status,
      headers: response.headers,
      ...meta,
    };
  } catch (cause) {
    return {
      ok: false,
      error: invalidResponse(cause instanceof Error ? cause.message : String(cause), response),
    };
  }
}
