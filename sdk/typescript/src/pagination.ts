import {
  type CallError,
  type CallResult,
  counter,
  decodeFailure,
  invalidResponse,
  parseWireObject,
  transportError,
  watchHistory,
} from "./protocol.js";
import { InvalidEventStream, readErrorText } from "./sse.js";
import {
  isWatchScopeChanged,
  startWatch,
  type WatchSubscription,
  waitForHeaders,
} from "./watch.js";

export interface PageVersion {
  readonly revision: bigint;
  readonly history: { readonly group: string; readonly incarnation: string };
}

export interface NumberedPage<T> extends PageVersion {
  readonly rows: readonly T[];
  readonly total: number;
  readonly page: number;
  readonly pageCount: number;
  readonly pageSize: number;
  readonly hasPrevious: boolean;
  readonly hasNext: boolean;
}

export interface CursorPage<T> extends PageVersion {
  readonly rows: readonly T[];
  readonly cursor: string | null;
  /** In export mode this marks successful validation of the whole attempt. */
  readonly done: boolean;
}

export type PageState<T, E> =
  | { status: "live"; value: NumberedPage<T> }
  | { status: "synchronizing" | "closed" }
  | { status: "offline" | "denied" | "error"; error: CallError<E> };

export interface PageNavigation {
  /** The target is absolute and corresponds to the screen that received the gesture. */
  goTo(page: number): void;
  /** Resizing starts at page one. */
  resize(pageSize: number): void;
  cancel(): void;
}

export interface CursorOptions {
  mode: "moving" | "export";
  pageSize: number;
  cursor?: string;
  signal?: AbortSignal;
}

export interface NumberedOptions {
  page: number;
  pageSize: number;
  signal?: AbortSignal;
}

export function pageSize(value: number) {
  if (!Number.isSafeInteger(value) || value < 1 || value > 256)
    throw new RangeError("Page size must be an integer from 1 to 256");
  return value;
}

function positive(value: number) {
  if (!Number.isSafeInteger(value) || value < 1) throw new RangeError("Expected a positive page");
  return value;
}

function numbered<T>(
  raw: unknown,
  size: number,
  target: number,
  version: PageVersion,
): NumberedPage<T> {
  if (!raw || typeof raw !== "object") throw new TypeError("Expected a numbered page");
  const p = raw as Record<string, unknown>;
  if (
    typeof p.total !== "number" ||
    !Number.isSafeInteger(p.total) ||
    p.total < 0 ||
    p.page_size !== size ||
    p.page_count !== Math.ceil(p.total / size) ||
    typeof p.page !== "number" ||
    !Number.isSafeInteger(p.page) ||
    p.page < 1 ||
    p.page !== Math.min(target, Math.max(1, p.page_count as number)) ||
    p.has_previous !== p.page > 1 ||
    p.has_next !== p.page < (p.page_count as number) ||
    !Array.isArray(p.rows) ||
    p.rows.length !== Math.min(size, p.total - (p.page - 1) * size)
  ) {
    throw new TypeError("Invalid numbered page metadata");
  }
  return {
    ...version,
    rows: p.rows,
    total: p.total,
    page: p.page,
    pageSize: size,
    pageCount: p.page_count as number,
    hasPrevious: p.has_previous,
    hasNext: p.has_next,
  };
}

function cursorPage<T>(
  p: Record<string, unknown>,
  size: number,
  version: PageVersion,
): CursorPage<T> {
  if (
    !Array.isArray(p.rows) ||
    p.rows.length > size ||
    typeof p.done !== "boolean" ||
    (p.done
      ? p.cursor !== null
      : typeof p.cursor !== "string" || p.cursor.length === 0 || p.rows.length === 0)
  )
    throw new TypeError("Invalid cursor page");
  return { ...version, rows: p.rows, cursor: p.cursor as string | null, done: p.done };
}

export function fields(options: CursorOptions | NumberedOptions) {
  const size = pageSize(options.pageSize);
  if ("page" in options) return { mode: "numbered", page: positive(options.page), page_size: size };
  if (options.cursor !== undefined && (!options.cursor || options.cursor.length > 16 * 1024))
    throw new RangeError("Invalid cursor length");
  return {
    mode: options.mode,
    page_size: size,
    ...(options.cursor !== undefined && { cursor: options.cursor }),
  };
}

export async function receivePage<T, E>(
  send: (signal: AbortSignal) => Promise<Response>,
  opts: CursorOptions,
  signal: AbortSignal,
  verifyOwner: () => boolean,
): Promise<CallResult<CursorPage<T>, E>>;
export async function receivePage<T, E>(
  send: (signal: AbortSignal) => Promise<Response>,
  opts: NumberedOptions,
  signal: AbortSignal,
  verifyOwner: () => boolean,
): Promise<CallResult<NumberedPage<T>, E>>;
export async function receivePage<T, E>(
  send: (signal: AbortSignal) => Promise<Response>,
  opts: NumberedOptions | CursorOptions,
  signal: AbortSignal,
  verifyOwner: () => boolean,
): Promise<CallResult<NumberedPage<T> | CursorPage<T>, E>> {
  const clientSignal = signal;
  const request = new AbortController();
  const cancel = () => request.abort(clientSignal.reason);
  clientSignal.addEventListener("abort", cancel, { once: true });
  // A slow peer cannot keep one page alive indefinitely by trickling a few bytes.
  const deadline = setTimeout(
    () => request.abort(new Error("Page read exceeded 30 seconds")),
    30_000,
  );
  let response: Response | undefined;
  try {
    clientSignal.throwIfAborted();
    signal = request.signal;
    response = await waitForHeaders(send(signal), request);
    if (signal.aborted) {
      void response.body?.cancel().catch(() => {});
      signal.throwIfAborted();
    }
    const raw = await readErrorText(response.body, signal, 256 * 1024);
    if (!verifyOwner())
      return {
        ok: false,
        error: {
          kind: "authorization",
          code: "client_identity_changed",
          message: "Page credentials changed",
          execution: "not_started",
          retryable: false,
        },
      };
    signal.throwIfAborted();
    try {
      const protocol = response.headers.get("x-flower-protocol-version");
      if (protocol !== null && protocol !== "1")
        throw new TypeError("Unsupported page protocol version");
      const p = parseWireObject(raw);
      if (response.status !== 200) return { ok: false, error: decodeFailure<E>(p, response) };
      const history = watchHistory(p.history);
      if (!history) throw new TypeError("Page requires a database history");
      const version = { history, revision: counter(p, "revision") };
      const value =
        "page" in opts
          ? numbered<T>(p, opts.pageSize, opts.page, version)
          : cursorPage<T>(p, opts.pageSize, version);
      return {
        ok: true,
        value,
        revision: value.revision,
        status: response.status,
        headers: response.headers,
      };
    } catch (cause) {
      return {
        ok: false,
        error: invalidResponse(cause instanceof Error ? cause.message : "Invalid page", response),
      };
    }
  } catch (cause) {
    if (cause instanceof InvalidEventStream)
      return { ok: false, error: invalidResponse(cause.message, response) };
    return { ok: false, error: transportError(cause, "unknown", response) };
  } finally {
    clearTimeout(deadline);
    clientSignal.removeEventListener("abort", cancel);
  }
}

/** Every subscription owns its credentials, connection-local patch baseline and absolute target.
 * Generation checks also fence queued callbacks after a navigation in an observer. */
export function navigate<T, E>(
  open: (target: number, size: number, deltas: boolean, signal: AbortSignal) => Promise<Response>,
  owner: AbortSignal,
  options: NumberedOptions,
  observe: (state: PageState<T, E>) => void,
): PageNavigation {
  let size = pageSize(options.pageSize);
  let target = positive(options.page);
  const scope = AbortSignal.any(options.signal ? [owner, options.signal] : [owner]);
  let generation = 0;
  let retry: ReturnType<typeof setTimeout> | undefined;
  let retryDelay = 250;
  let closed = false;
  let version: PageVersion | undefined;
  let subscription: WatchSubscription<unknown> | undefined;
  function end() {
    if (closed) return false;
    closed = true;
    clearTimeout(retry);
    ++generation;
    scope.removeEventListener("abort", aborted);
    subscription?.cancel();
    return true;
  }
  function aborted() {
    if (!end()) return;
    if (owner.aborted) {
      observe({
        status: "denied",
        error: {
          kind: "authorization",
          code: "client_identity_changed",
          message: "Page credentials changed",
          retryable: false,
          execution: "not_started",
        },
      });
    } else observe({ status: "closed" });
  }
  function connect(announce: boolean) {
    if (closed) return;
    clearTimeout(retry);
    const id = ++generation;
    subscription?.cancel();
    if (announce) observe({ status: "synchronizing" });
    if (id !== generation) return;
    subscription = startWatch<unknown, E>(
      (signal, deltas) => open(target, size, deltas, signal),
      owner,
      {
        deltas: true,
        signal: scope,
        onSnapshot(snapshot) {
          if (id !== generation) return;
          let value: NumberedPage<T>;
          try {
            if (!snapshot.history) throw new TypeError("Page watch requires a database history");
            const sameHistory =
              version?.history.group === snapshot.history.group &&
              version?.history.incarnation === snapshot.history.incarnation;
            if (version && sameHistory && snapshot.revision < version.revision) {
              subscription?.cancel();
              const retired = ++generation;
              observe({ status: "synchronizing" });
              if (generation === retired) {
                retry = setTimeout(() => connect(false), retryDelay);
                retryDelay = Math.min(10_000, 2 * retryDelay);
              }
              return;
            }
            retryDelay = 250;
            version = { history: snapshot.history, revision: snapshot.revision };
            value = numbered<T>(snapshot.value, size, target, {
              ...version,
              history: { ...version.history },
            });
          } catch (cause) {
            end();
            observe({ status: "error", error: invalidResponse(String(cause)) });
            return;
          }
          const clamped = target !== value.page;
          target = value.page;
          observe({ status: "live", value });
          if (clamped && id === generation) connect(false);
        },
        onError(error, reconnecting) {
          if (id !== generation) return;
          const denied =
            error.kind === "authorization" ||
            error.status === 401 ||
            error.status === 403 ||
            isWatchScopeChanged(error);
          if (!reconnecting || denied) end();
          observe({ status: denied ? "denied" : reconnecting ? "offline" : "error", error });
        },
      },
    );
  }
  scope.addEventListener("abort", aborted, { once: true });
  if (scope.aborted) aborted();
  else connect(true);
  return {
    goTo(page) {
      target = positive(page);
      connect(true);
    },
    resize(newSize) {
      size = pageSize(newSize);
      target = 1;
      connect(true);
    },
    cancel() {
      if (end()) observe({ status: "closed" });
    },
  };
}

/** A private attempt owns a staging object until publish atomically makes it visible. */
export interface ExportAttempt<T> {
  append(rows: readonly T[], signal: AbortSignal): Promise<void>;
  publish(signal: AbortSignal): Promise<void>;
  discard(): Promise<void>;
}

export interface ExportOptions<T> {
  pageSize: number;
  begin(signal: AbortSignal): Promise<ExportAttempt<T>>;
  maxAttempts?: number;
  signal?: AbortSignal;
}

async function delay(ms: number, signal: AbortSignal) {
  signal.throwIfAborted();
  await new Promise<void>((resolve, reject) => {
    const abort = () => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, ms);
    signal.addEventListener("abort", abort, { once: true });
  });
}

/** Stage at most one page per read; the final successful server response commits the attempt. */
export async function exportPages<T, E>(
  read: (cursor: string | null) => Promise<CallResult<CursorPage<T>, E>>,
  signal: AbortSignal,
  options: ExportOptions<T>,
  verifyOwner: () => boolean,
): Promise<PageVersion> {
  const limit = options.maxAttempts ?? 3;
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 100)
    throw new RangeError("Invalid export attempt limit");
  for (let attempt = 1; ; ++attempt) {
    signal.throwIfAborted();
    const sink = await options.begin(signal);
    let published = false;
    try {
      let cursor: string | null = null;
      let opened: PageVersion | undefined;
      let retries = 0;
      for (;;) {
        signal.throwIfAborted();
        const result = await read(cursor);
        signal.throwIfAborted();
        if (!result.ok) {
          if (result.error.retryable && retries++ < 2) {
            await delay(100 * retries, signal);
            continue;
          }
          if (
            attempt < limit &&
            ["cursor_restart", "cursor_expired"].includes(result.error.code ?? "")
          )
            break;
          throw Object.assign(new Error(result.error.message), { cause: result.error });
        }
        retries = 0;
        const page = result.value;
        if (
          opened &&
          (opened.history.group !== page.history.group ||
            opened.history.incarnation !== page.history.incarnation ||
            opened.revision !== page.revision)
        )
          throw new Error("Export reference revision changed");
        opened ??= { revision: page.revision, history: page.history };
        await sink.append(page.rows, signal);
        if (page.done) {
          signal.throwIfAborted();
          if (!verifyOwner()) throw new Error("Export credentials changed");
          await sink.publish(signal);
          published = true;
          return { revision: page.revision, history: page.history };
        }
        cursor = page.cursor;
      }
    } finally {
      if (!published) await sink.discard();
    }
    await delay(Math.min(2_000, 100 * 2 ** (attempt - 1)), signal);
  }
}
