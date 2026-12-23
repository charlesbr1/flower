import { type Json, serialize } from "./json.js";

/** Only application data crosses this boundary. Pass confirmed rows from one
 * scope and history, plus the outstanding actions for those rows in order. */
export interface OfflineModel<Snapshot, Action, Query, Result> {
  evaluate(input: { snapshot: Snapshot; actions: readonly Action[]; query: Query }): Result;
}

/** Default limit for each JSON request and response, measured in UTF-8 bytes. */
export const defaultOfflineModelBytes = 1 << 20;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

/**
 * Load an application-owned model built with flower-offline. Use a fresh
 * instance for each login. Like JavaScript, the model must be trusted code.
 * The application can cache the artifact alongside its JS for cold starts.
 */
export async function loadOfflineModel<Snapshot = Json, Action = Json, Query = Json, Result = Json>(
  source: URL | WebAssembly.Module,
  options: {
    signal?: AbortSignal;
    decode?: (result: unknown) => Result;
    /** Independent limit on each encoded input and output. Defaults to 1 MiB. */
    maxBytes?: number;
  } = {},
): Promise<OfflineModel<Snapshot, Action, Query, Result>> {
  const { signal, decode, maxBytes = defaultOfflineModelBytes } = options;
  signal?.throwIfAborted();
  if (!Number.isInteger(maxBytes) || maxBytes < 1 || maxBytes > 0x7fff_ffff)
    throw new RangeError("Offline model maxBytes must be an integer from 1 to 2147483647");
  const limit = maxBytes === defaultOfflineModelBytes ? "1 MiB" : `${maxBytes} bytes`;
  let module: WebAssembly.Module;
  if (source instanceof URL) {
    const response = await fetch(source, {
      mode: "same-origin",
      credentials: "omit",
      redirect: "error",
      ...(signal && { signal }),
    });
    if (!response.ok) throw new Error(`Offline model request failed (${response.status})`);
    module = await WebAssembly.compile(await response.arrayBuffer());
  } else {
    module = source;
  }
  signal?.throwIfAborted();
  if (WebAssembly.Module.imports(module).length)
    throw new TypeError("An offline model must have no host imports");
  const { memory, flower_input, flower_output, flower_evaluate, flower_version, flower_configure } =
    (await WebAssembly.instantiate(module)).exports;
  signal?.throwIfAborted();
  if (
    !(memory instanceof WebAssembly.Memory) ||
    typeof flower_input !== "function" ||
    typeof flower_evaluate !== "function" ||
    typeof flower_output !== "function" ||
    typeof flower_version !== "function" ||
    typeof flower_configure !== "function" ||
    flower_version() !== 1
  ) {
    throw new TypeError("Unsupported offline model ABI");
  }
  if (flower_configure(maxBytes) !== 1)
    throw new RangeError("Offline model refused the byte limit");

  return {
    evaluate({ snapshot, actions, query }) {
      signal?.throwIfAborted();
      const bytes = encoder.encode(serialize({ snapshot, actions, query }));
      if (bytes.length > maxBytes) throw new RangeError(`Offline model input exceeds ${limit}`);
      signal?.throwIfAborted();
      const start = flower_input(bytes.length);
      if (start !== (start | 0) || start === 0) throw new Error("Offline model refused input");
      // wasm32 pointers arrive as signed i32 values, including offsets above 2 GiB.
      new Uint8Array(memory.buffer, start >>> 0, bytes.length).set(bytes);
      const length = flower_evaluate();
      if (!Number.isInteger(length) || length <= 0)
        throw new Error("Offline model could not evaluate this view");
      if (length > maxBytes) throw new RangeError(`Offline model output exceeds ${limit}`);
      // Either call may grow memory and detach the preceding buffer.
      const offset = flower_output();
      if (offset !== (offset | 0) || offset === 0) throw new Error("Missing offline model output");
      const value = JSON.parse(decoder.decode(new Uint8Array(memory.buffer, offset >>> 0, length)));
      return decode ? decode(value) : value;
    },
  };
}
