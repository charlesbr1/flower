import { frozenMutationBody, type Json } from "./json.js";
import {
  type CallMetadata,
  counter,
  decimalCounter,
  decodeCall,
  hasUnpairedSurrogate,
  parseWireObject,
} from "./protocol.js";

export { freezeArgs } from "./json.js";

export interface RetryIdentity {
  incarnation: string;
  epoch: string;
  minEpoch: string;
  epochMs: string | null;
  initialized: boolean;
}

function record(value: unknown): value is Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === null || proto === Object.prototype;
}

function decimal(value: unknown): value is string {
  try {
    decimalCounter(value);
    return true;
  } catch {
    return false;
  }
}

function hex(value: unknown, length: number): value is string {
  return typeof value === "string" && value.length === length && !/[^0-9a-f]/.test(value);
}

export function isRetryIdentity(value: unknown): value is RetryIdentity {
  return (
    record(value) &&
    hex(value.incarnation, 16) &&
    typeof value.initialized === "boolean" &&
    decimal(value.epoch) &&
    decimal(value.minEpoch) &&
    BigInt(value.minEpoch) <= BigInt(value.epoch) &&
    (value.epochMs === null || decimal(value.epochMs))
  );
}

export function usableIdentity(value: RetryIdentity): boolean {
  return isRetryIdentity(value) && value.initialized && value.incarnation !== "0000000000000000";
}

export function decodeRetryIdentity(raw: string): RetryIdentity {
  const body = parseWireObject(raw);
  const identity = {
    incarnation: body.incarnation,
    initialized: body.initialized,
    epoch: String(counter(body, "epoch")),
    minEpoch: String(counter(body, "min_epoch")),
    epochMs: body.epoch_ms === null ? null : String(counter(body, "epoch_ms")),
  };
  if (!isRetryIdentity(identity)) throw new TypeError("Invalid Flower retry identity");
  return identity;
}

/** Equivalent to Rust RetryIdentity::request_id for the same UTF-8 intent bytes. */
export async function intentDigest(text: string): Promise<string> {
  if (hasUnpairedSurrogate(text)) throw new TypeError("Invalid Unicode in intent");
  const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return Array.from(new Uint8Array(bytes), (n) => n.toString(16).padStart(2, "0")).join("");
}

export function scopedKey(identity: RetryIdentity, digest: string): string {
  if (!usableIdentity(identity) || !hex(digest, 64)) throw new TypeError("Invalid scoped identity");
  return `f1:${identity.incarnation}:${identity.epoch}:${digest}`;
}

export function isScopedKey(value: unknown): value is string {
  if (typeof value !== "string" || value.length > 105) return false;
  const [prefix, incarnation, epoch, digest, ...tail] = value.split(":");
  return (
    prefix === "f1" &&
    hex(incarnation, 16) &&
    incarnation !== "0000000000000000" &&
    decimal(epoch) &&
    hex(digest, 64) &&
    tail.length === 0
  );
}

export function actionBody(
  db: string,
  module: string,
  name: string,
  argsWire: string,
  key: string,
  expectedRevision: string | null,
  credentials: Json | undefined,
): string {
  if (!isScopedKey(key)) throw new TypeError("Invalid offline action key");
  if (expectedRevision !== null) decimalCounter(expectedRevision);
  // A stored token must be exactly one JSON value before interpolation in the
  // envelope. Do not stringify the parse result: JS can round valid wire numbers.
  JSON.parse(argsWire);
  return frozenMutationBody(db, module, name, argsWire, key, expectedRevision, credentials);
}

export interface ActionRefusal {
  code: string;
  message: string;
  details?: Json;
}

export interface ActionDecision {
  state: "confirmed" | "rejected" | "retry" | "auth" | "verify" | "blocked";
  /** A previous attempt may have produced an effect for which we have no proof. */
  uncertain: boolean;
  reason: string;
  retryAfterMs?: bigint;
  metadata?: CallMetadata;
  value?: Json;
  refusal?: ActionRefusal;
}

function unsigned(value: unknown): value is bigint {
  return typeof value === "bigint" && value >= 0n && value <= 18446744073709551615n;
}

export function isActionMetadata(value: unknown): value is CallMetadata {
  if (!record(value)) return false;
  for (const key of ["revision", "position"]) {
    if (key in value && value[key] !== null && !unsigned(value[key])) return false;
  }
  for (const key of ["revisions", "positions"]) {
    const counters = value[key];
    if (
      key in value &&
      counters !== null &&
      !(record(counters) && Object.values(counters).every(unsigned))
    )
      return false;
  }
  if ("duplicate" in value && typeof value.duplicate !== "boolean") return false;
  const token = value.readToken;
  if (!("readToken" in value) || token === null) return true;
  return (
    record(token) &&
    token.version === 1 &&
    typeof token.database === "string" &&
    token.database.length > 0 &&
    typeof token.group === "string" &&
    token.group.length > 0 &&
    decimal(token.incarnation) &&
    token.incarnation !== "0" &&
    decimal(token.revision) &&
    token.revision === String(value.revision) &&
    decimal(token.position) &&
    (token.position === String(value.position) ||
      (value.duplicate === true && token.position === "0"))
  );
}

// Stored wire values come from JSON. IndexedDB can also hold cycles, typed
// arrays, NaN and other values which cannot be values of a Flower method.
function json(value: unknown): value is Json {
  const pending = [value];
  const seen = new WeakSet<object>();
  while (pending.length) {
    const member = pending.pop();
    if (member === null || typeof member === "boolean") continue;
    if (typeof member === "string" && !hasUnpairedSurrogate(member)) continue;
    if (typeof member === "number" && Number.isFinite(member)) continue;
    if (!Array.isArray(member) && !record(member)) return false;
    if (seen.has(member)) return false;
    seen.add(member);
    for (const [k, v] of Object.entries(member)) {
      if (hasUnpairedSurrogate(k)) return false;
      pending.push(v);
    }
  }
  return true;
}

export function isActionRefusal(value: unknown): value is ActionRefusal {
  return (
    record(value) &&
    typeof value.code === "string" &&
    typeof value.message === "string" &&
    (!("details" in value) || json(value.details))
  );
}

export function isActionDecision(value: unknown): value is ActionDecision {
  if (
    !record(value) ||
    typeof value.reason !== "string" ||
    typeof value.uncertain !== "boolean" ||
    ("retryAfterMs" in value && !unsigned(value.retryAfterMs)) ||
    ("metadata" in value && !isActionMetadata(value.metadata))
  )
    return false;
  if (value.state === "confirmed" || value.state === "rejected") {
    const meta = value.metadata;
    return (
      value.uncertain === false &&
      ((record(meta) && unsigned(meta.revision) && unsigned(meta.position)) ||
        (value.reason === "business_evidence" && !("metadata" in value))) &&
      (value.state === "confirmed"
        ? json(value.value) && !("refusal" in value)
        : isActionRefusal(value.refusal) && !("value" in value))
    );
  }
  if ("value" in value || "refusal" in value || "metadata" in value) return false;
  switch (value.state) {
    case "verify":
      return value.uncertain;
    case "blocked":
      return !value.uncertain;
    case "retry":
    case "auth":
      return true;
    default:
      return false;
  }
}

function receipt(from: CallMetadata): CallMetadata {
  const { revision, position, duplicate, revisions, positions, readToken } = from;
  return {
    ...(revision !== undefined && { revision }),
    ...(position !== undefined && { position }),
    ...(duplicate !== undefined && { duplicate }),
    ...(revisions !== undefined && { revisions }),
    ...(positions !== undefined && { positions }),
    ...(readToken !== undefined && { readToken }),
  };
}

export function networkFailure(_previouslyUncertain?: boolean): ActionDecision {
  // Called after crossing the fetch boundary, including an AbortError or a lost body.
  return { state: "retry", uncertain: true, reason: "network_failure" };
}

// Some server versions decorate all 422 responses (including scoped receipt
// refusals) as application/decided. These reserved codes have stronger semantics.
const unsafeReceipt = new Set([
  "wrong_history",
  "epoch_not_admitted",
  "epoch_retired",
  "identity_conflict",
  "receipt_released",
  "already_acknowledged",
  "retry_session_closed",
  "retry_session_forbidden",
  "retry_session_unknown",
  "retry_session_mismatch",
  "outcome_unavailable",
]);

export function classifyReply(
  raw: string,
  response: Pick<Response, "headers" | "status">,
  db: string,
  previouslyUncertain: boolean,
): ActionDecision {
  const result = decodeCall<Json, ActionRefusal>(raw, response, true);
  const metadata = result.ok ? result : result.error;
  const wrongDb = metadata.readToken && metadata.readToken.database !== db;
  if (wrongDb) return { state: "retry", uncertain: true, reason: "invalid_response" };
  if (result.ok) {
    return {
      state: "confirmed",
      uncertain: false,
      reason: "server_receipt",
      value: result.value,
      metadata: receipt(result),
    };
  }
  const error = result.error;
  const wait = error.retryAfterMs == null ? {} : { retryAfterMs: error.retryAfterMs };
  if (error.kind === "authorization" || response.status === 401 || response.status === 403) {
    // An auth gateway can use a non-JSON body. In that case the status gives
    // actionable access advice but cannot establish nonexecution.
    const uncertain = previouslyUncertain || error.execution !== "not_started";
    return { state: uncertain ? "verify" : "auth", uncertain, reason: "access_denied", ...wait };
  }
  if (error.code && unsafeReceipt.has(error.code)) {
    const uncertain = previouslyUncertain || error.code === "outcome_unavailable";
    return { state: uncertain ? "verify" : "blocked", uncertain, reason: error.code };
  }
  if (error.code === "receipt_budget_exceeded") {
    return { state: "retry", uncertain: previouslyUncertain, reason: error.code, ...wait };
  }
  if (
    error.kind === "business" &&
    error.execution === "decided" &&
    error.revision != null &&
    error.position != null
  ) {
    return {
      state: "rejected",
      uncertain: false,
      reason: error.code,
      metadata: receipt(error),
      refusal: {
        code: error.code,
        message: error.message,
        ...("details" in error && { details: error.details as Json }),
      },
    };
  }
  const uncertain = previouslyUncertain || error.execution !== "not_started";
  if (error.kind === "invalid-response")
    return { state: "retry", uncertain: true, reason: "invalid_response", ...wait };
  // Keep protocol diagnostics free of arbitrary body texts, policy headers
  // and transport exceptions. Only a correlated business refusal exposes data.
  if (error.retryable) return { state: "retry", uncertain, reason: "server_retry", ...wait };
  return { state: uncertain ? "verify" : "blocked", uncertain, reason: "server_refused", ...wait };
}
