import type { Json } from "./json.js";
import { counter, parseWireObject } from "./protocol.js";
import type { WatchSnapshot } from "./watch.js";

const MAX_OPERATIONS = 256;
const MAX_PATH_BYTES = 16 * 1024;
const MAX_TOTAL_PATH_BYTES = 64 * 1024;
const utf8 = new TextEncoder();

function arrayIndex(segment: string, length: number, insert: boolean): number {
  if (insert && segment === "-") return length;
  if (!/^(0|[1-9][0-9]*)$/.test(segment)) throw new TypeError("Invalid patch array index");
  const index = Number(segment);
  if (insert ? index > length : index >= length) throw new TypeError("Patch index out of bounds");
  return index;
}

// The server renders object keys in UTF-8 byte order. JavaScript enumerates its
// integer keys first, then other strings in insertion order. After an addition,
// reproduce the order a caller would get by parsing the next full snapshot.
function compareKeys(a: string, b: string): number {
  for (let i = 0; i < Math.min(a.length, b.length); ) {
    const x = a.codePointAt(i) as number;
    const y = b.codePointAt(i) as number;
    if (x !== y) return x - y;
    i += x > 0xffff ? 2 : 1;
  }
  return a.length - b.length;
}

function setMember(object: Record<string, Json>, key: string, value: Json) {
  // JSON.parse creates ordinary own data properties, including "__proto__".
  Object.defineProperty(object, key, {
    value,
    writable: true,
    enumerable: true,
    configurable: true,
  });
}

/** Mutate the connection's private JSON tree. On failure the caller discards
 * the entire connection. No part of this tree belongs to an observer. */
export function applyWatchPatch<T>(
  text: string,
  previous: WatchSnapshot<T> | undefined,
): WatchSnapshot<T> {
  const frame = parseWireObject(text, true);
  const base = counter(frame, "base");
  const id = counter(frame, "id");
  const revision = counter(frame, "revision");
  if (previous?.id !== base || base === id) throw new TypeError("Watch patch has no matching base");
  if (revision < previous.revision) throw new TypeError("Watch patch revision moved backwards");
  if (!Array.isArray(frame.patch) || frame.patch.length > MAX_OPERATIONS) {
    throw new TypeError("Invalid watch patch operation list");
  }

  let value = previous.value as Json;
  let pathBytes = 0;
  let added: Set<Record<string, Json>> | undefined;
  for (const operation of frame.patch) {
    if (!operation || typeof operation !== "object" || Array.isArray(operation)) {
      throw new TypeError("Expected a patch operation");
    }
    if (!Object.hasOwn(operation, "op") || !Object.hasOwn(operation, "path")) {
      throw new TypeError("Watch patch operation needs an op and a path");
    }
    const { op, path } = operation;
    if (op !== "add" && op !== "remove" && op !== "replace") {
      throw new TypeError("Unsupported watch patch operation");
    }
    if (op !== "remove" && !Object.hasOwn(operation, "value")) {
      throw new TypeError("Watch patch operation has no value");
    }
    if (typeof path !== "string" || path.length > MAX_PATH_BYTES || /~(?![01])/.test(path)) {
      throw new TypeError("Invalid JSON Pointer");
    }
    if (path === "") {
      if (op === "remove") throw new TypeError("Cannot remove the entire watch result");
      value = operation.value;
      continue;
    }
    const bytes = utf8.encode(path).length;
    pathBytes += bytes;
    if (!path.startsWith("/") || bytes > MAX_PATH_BYTES || pathBytes > MAX_TOTAL_PATH_BYTES) {
      throw new TypeError("Invalid watch patch path");
    }

    const segments = path.slice(1).split("/");
    let parent = value;
    for (const [i, token] of segments.entries()) {
      if (parent === null || typeof parent !== "object")
        throw new TypeError("Invalid patch parent");
      const key = token.replaceAll("~1", "/").replaceAll("~0", "~");
      const last = i === segments.length - 1;
      if (Array.isArray(parent)) {
        const index = arrayIndex(key, parent.length, last && op === "add");
        if (!last) parent = parent[index] as Json;
        else if (op === "add") parent.splice(index, 0, operation.value);
        else if (op === "remove") parent.splice(index, 1);
        else parent[index] = operation.value;
      } else {
        const exists = Object.hasOwn(parent, key);
        if (!exists && !(last && op === "add")) throw new TypeError("Patch member is missing");
        if (!last) parent = parent[key] as Json;
        else if (op === "remove") delete parent[key];
        else {
          if (!exists) {
            added ??= new Set();
            added.add(parent);
          }
          setMember(parent, key, operation.value);
        }
      }
    }
  }
  for (const object of added ?? []) {
    for (const key of Object.keys(object).sort(compareKeys)) {
      const member = object[key] as Json;
      delete object[key];
      setMember(object, key, member);
    }
  }
  return { ...previous, id, revision, value: value as T, reset: false };
}
