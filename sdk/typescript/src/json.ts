/** JSON carried by the module's authorization hook and call arguments. */
export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

/** Sort wire objects without rounding explicit raw JSON numbers in identity or view keys. */
export function parseSortedJson(text: string): Json {
  return JSON.parse(text, (_key: string, value: Json, context?: { source?: string }) => {
    if (typeof value === "number" && context?.source && context.source !== String(value)) {
      // The input was produced by JSON.stringify. A different numeric token
      // can only come from a raw JSON value supplied by the application.
      const raw = (JSON as JSON & { rawJSON?: (source: string) => Json }).rawJSON;
      if (!raw) throw new TypeError("Cannot preserve the original JSON number");
      return raw(context.source);
    }
    if (value === null || typeof value !== "object" || Array.isArray(value)) return value;
    const entries = Object.entries(value);
    entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    return Object.fromEntries(entries);
  });
}
